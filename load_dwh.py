# load_dwh.py
from db import tx, exec_sql
from scd2 import scd2_upsert_dim

def ensure_dim_date(min_date='2020-01-01', max_date='2035-12-31'):
    with tx() as conn:
        exec_sql(conn, f"""
        insert into dwh.dim_date(date_key, date_value, year, quarter, month, day)
        select
          (extract(year from d)::int * 10000 + extract(month from d)::int * 100 + extract(day from d)::int) as date_key,
          d::date,
          extract(year from d)::int,
          extract(quarter from d)::int,
          extract(month from d)::int,
          extract(day from d)::int
        from generate_series('{min_date}'::date, '{max_date}'::date, interval '1 day') d
        on conflict (date_key) do nothing
        """)

def upsert_reference_dims():
    scd2_upsert_dim("dwh.dim_portfolio", "portfolio_id", ["name","desk","manager"], "raw.portfolio", "now()")
    scd2_upsert_dim("dwh.dim_counterparty", "counterparty_id", ["name","rating","country","group_name"], "raw.counterparty", "now()")
    scd2_upsert_dim("dwh.dim_instrument", "instrument_id", ["type","ticker","currency","maturity_date","issuer"], "raw.instrument", "now()")

    # metric/scenario — проще как справочники (без SCD2)
    with tx() as conn:
        exec_sql(conn, """
          insert into dwh.dim_metric(metric_name)
          select distinct metric from raw.risk_result where metric is not null
          on conflict (metric_name) do nothing
        """)
        exec_sql(conn, """
          insert into dwh.dim_scenario(scenario_name)
          select distinct coalesce(scenario,'BASE') from raw.risk_result
          on conflict (scenario_name) do nothing
        """)

def dq_checks():
    # Пример: котировки <= 0
    with tx() as conn:
        bad = exec_sql(conn, """
          select count(*) from raw.market_quote where price is not null and price <= 0
        """).scalar_one()
        if bad and bad > 0:
            exec_sql(conn, """
              insert into meta.dq_issue(table_name, issue_type, severity, details)
              values ('raw.market_quote','NON_POSITIVE_PRICE','HIGH', jsonb_build_object('count', :c))
            """, c=int(bad))

def load_fact_trade():
    with tx() as conn:
        exec_sql(conn, """
        insert into dwh.fact_trade(
          trade_id, trade_ts, date_key, portfolio_key, instrument_key, counterparty_key,
          side, qty, price, notional, currency
        )
        select
          t.trade_id,
          t.trade_dt,
          (extract(year from t.trade_dt)::int*10000 + extract(month from t.trade_dt)::int*100 + extract(day from t.trade_dt)::int),
          p.portfolio_key,
          i.instrument_key,
          c.counterparty_key,
          t.side,
          t.qty,
          t.price,
          (t.qty * t.price),
          t.currency
        from raw.trade t
        join dwh.dim_portfolio p on p.portfolio_id = t.portfolio_id and p.is_current
        join dwh.dim_instrument i on i.instrument_id = t.instrument_id and i.is_current
        join dwh.dim_counterparty c on c.counterparty_id = t.counterparty_id and c.is_current
        on conflict (trade_id) do nothing
        """)

def load_fact_market_quote():
    with tx() as conn:
        exec_sql(conn, """
        insert into dwh.fact_market_quote(quote_ts, date_key, instrument_key, price, source)
        select
          q.quote_dt,
          (extract(year from q.quote_dt)::int*10000 + extract(month from q.quote_dt)::int*100 + extract(day from q.quote_dt)::int),
          i.instrument_key,
          q.price,
          q.source
        from raw.market_quote q
        join dwh.dim_instrument i on i.instrument_id = q.instrument_id and i.is_current
        on conflict do nothing
        """)

def load_fact_position_eod():
    with tx() as conn:
        exec_sql(conn, """
        insert into dwh.fact_position_eod(date_key, portfolio_key, instrument_key, qty, avg_price, market_value)
        select
          (extract(year from p.snap_dt)::int*10000 + extract(month from p.snap_dt)::int*100 + extract(day from p.snap_dt)::int),
          dp.portfolio_key,
          di.instrument_key,
          p.qty,
          p.avg_price,
          (p.qty * coalesce(q.price, p.avg_price, 0))
        from raw.position_snapshot p
        join dwh.dim_portfolio dp on dp.portfolio_id = p.portfolio_id and dp.is_current
        join dwh.dim_instrument di on di.instrument_id = p.instrument_id and di.is_current
        left join lateral (
          select price
          from raw.market_quote mq
          where mq.instrument_id = p.instrument_id
          order by mq.quote_dt desc
          limit 1
        ) q on true
        on conflict (date_key, portfolio_key, instrument_key) do update
        set qty = excluded.qty,
            avg_price = excluded.avg_price,
            market_value = excluded.market_value
        """)

def load_fact_risk_result():
    with tx() as conn:
        exec_sql(conn, """
        insert into dwh.fact_risk_result(
          date_key, portfolio_key, instrument_key, counterparty_key,
          metric_key, scenario_key, value, calc_run_id, data_version
        )
        select
          (extract(year from r.calc_dt)::int*10000
           + extract(month from r.calc_dt)::int*100
           + extract(day from r.calc_dt)::int),

          coalesce(dp.portfolio_key, 0)    as portfolio_key,
          coalesce(di.instrument_key, 0)   as instrument_key,
          coalesce(dc.counterparty_key, 0) as counterparty_key,

          dm.metric_key,
          ds.scenario_key,
          r.value,
          r.calc_run_id,
          r.data_version
        from raw.risk_result r
        left join dwh.dim_portfolio dp
          on dp.portfolio_id = r.portfolio_id and dp.is_current
        left join dwh.dim_instrument di
          on di.instrument_id = r.instrument_id and di.is_current
        left join dwh.dim_counterparty dc
          on dc.counterparty_id = r.counterparty_id and dc.is_current
        join dwh.dim_metric dm
          on dm.metric_name = r.metric
        join dwh.dim_scenario ds
          on ds.scenario_name = coalesce(r.scenario,'BASE')
        on conflict do nothing
        """)


def load_fact_alert():
    with tx() as conn:
        exec_sql(conn, """
        insert into dwh.fact_alert(
          alert_id, alert_ts, date_key, severity, metric_key,
          object_type, object_id, value, limit_value, status, calc_run_id, data_version
        )
        select
          a.alert_id,
          a.alert_dt,
          (extract(year from a.alert_dt)::int*10000 + extract(month from a.alert_dt)::int*100 + extract(day from a.alert_dt)::int),
          a.severity,
          dm.metric_key,
          a.object_type,
          a.object_id,
          a.value,
          a.limit_value,
          a.status,
          a.calc_run_id,
          a.data_version
        from raw.alert a
        join dwh.dim_metric dm on dm.metric_name = a.metric
        on conflict (alert_id) do nothing
        """)

def build_marts():
    with tx() as conn:
        exec_sql(conn, """
        create table if not exists mart.risk_daily as
        select
          d.date_value as calc_date,
          p.portfolio_id,
          p.name as portfolio_name,
          m.metric_name,
          s.scenario_name,
          sum(f.value) as total_value
        from dwh.fact_risk_result f
        join dwh.dim_date d on d.date_key = f.date_key
        left join dwh.dim_portfolio p on p.portfolio_key = f.portfolio_key
        join dwh.dim_metric m on m.metric_key = f.metric_key
        join dwh.dim_scenario s on s.scenario_key = f.scenario_key
        group by 1,2,3,4,5;
        """)
        # Пересоздание витрины можно сделать аккуратнее (create view/materialized view), но это минимально.
