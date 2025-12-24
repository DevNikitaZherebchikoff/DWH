#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
generate_demo_data.py
---------------------
Генератор демо-данных "как будто из системы контроля финансовых рисков"
для дальнейшего ETL: src → raw → dwh → mart.

Требования:
  pip install sqlalchemy psycopg2-binary python-dotenv

Запуск:
  export PG_DSN="postgresql+psycopg2://user:pass@localhost:5432/risks"
  python generate_demo_data.py --days 180 --seed 42 --truncate

После этого:
  python run_etl.py
  -- и можно смотреть витрины mart.*
"""
from __future__ import annotations

import os
import uuid
import math
import random
import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, date, timezone
from collections import defaultdict, deque

from sqlalchemy import create_engine, text

from dotenv import load_dotenv
load_dotenv()

UTC = timezone.utc


def dt_to_date_key(ts: datetime | date) -> int:
    if isinstance(ts, date) and not isinstance(ts, datetime):
        y, m, d = ts.year, ts.month, ts.day
    else:
        y, m, d = ts.year, ts.month, ts.day
    return y * 10000 + m * 100 + d


def quantile(sorted_vals, q: float) -> float:
    """q in [0,1]. sorted_vals must be sorted ascending."""
    if not sorted_vals:
        return 0.0
    n = len(sorted_vals)
    idx = int(q * (n - 1))
    return float(sorted_vals[idx])


def now_utc() -> datetime:
    return datetime.now(tz=UTC)


EPS_QTY = 1e-6          # если позиция почти 0 — считаем закрытой
MAX_ABS_PRICE = 1e9     # защитный порог для avg_price, чтобы не было переполнений

def safe_update_position(q0: float, a0: float | None, side: str, qty: float, price: float):
    """
    Возвращает (new_qty, new_avg). Гарантирует, что avg_price не улетит в космос.
    """
    qty = round(float(qty), 6)
    price = float(price)

    if a0 is None:
        a0 = price

    if side == "BUY":
        new_qty = q0 + qty
        if abs(new_qty) < EPS_QTY:
            return 0.0, None
        new_avg = (a0 * q0 + price * qty) / new_qty
    else:  # SELL
        new_qty = q0 - qty
        if abs(new_qty) < EPS_QTY:
            return 0.0, None
        new_avg = a0  # при продаже среднюю цену не пересчитываем (для демо достаточно)

    # защита от бесконечностей/NaN/гигантских значений
    if new_avg is not None:
        if (not math.isfinite(new_avg)) or abs(new_avg) > MAX_ABS_PRICE:
            new_avg = None

    # доп. защита по qty (чтобы никогда не переполнять numeric(18,6))
    if abs(new_qty) > 1e11:
        # слишком большая позиция для демо — обнуляем
        return 0.0, None

    return round(new_qty, 6), new_avg



@dataclass
class Instrument:
    instrument_id: str
    type: str      # STOCK / FX / BOND
    ticker: str
    currency: str


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=180, help="Сколько календарных дней генерировать (включая сегодня).")
    p.add_argument("--seed", type=int, default=42, help="Seed для детерминированной генерации.")
    p.add_argument("--truncate", action="store_true", help="Очистить src.* таблицы перед генерацией.")
    p.add_argument("--portfolios", type=int, default=3)
    p.add_argument("--counterparties", type=int, default=6)
    p.add_argument("--instruments", type=int, default=12)
    p.add_argument("--trades_per_day", type=int, default=25)
    args = p.parse_args()

    dsn = os.environ.get("PG_DSN")
    if not dsn:
        raise SystemExit("Не найден PG_DSN. Пример: postgresql+psycopg2://user:pass@localhost:5432/risks")

    random.seed(args.seed)

    engine = create_engine(dsn, future=True)

    end_day = date.today()
    start_day = end_day - timedelta(days=args.days - 1)
    run_uuid = uuid.uuid4().hex[:12]
    calc_run_id = f"DEMO_RUN_{run_uuid}"
    data_version = f"demo_seed{args.seed}_{start_day.isoformat()}_{end_day.isoformat()}"

    # ---------- truncate ----------
    if args.truncate:
        with engine.begin() as conn:
            conn.execute(text("""
                truncate table
                  src.alert,
                  src.risk_limit,
                  src.risk_result,
                  src.position_snapshot,
                  src.market_quote,
                  src.trade,
                  src.instrument,
                  src.counterparty,
                  src.portfolio
                """))

    # ---------- reference data ----------
    portfolios = []
    for i in range(args.portfolios):
        pid = f"PF{i+1:02d}"
        portfolios.append({
            "portfolio_id": pid,
            "name": f"Portfolio {i+1}",
            "desk": random.choice(["FX", "EQUITIES", "RATES"]),
            "manager": random.choice(["Ivanov", "Petrov", "Sidorov", "Smirnov"]),
            "updated_at": now_utc()
        })

    counterparties = []
    for i in range(args.counterparties):
        cid = f"CP{i+1:02d}"
        counterparties.append({
            "counterparty_id": cid,
            "name": f"Counterparty {i+1}",
            "rating": random.choice(["AAA", "AA", "A", "BBB"]),
            "country": random.choice(["NL", "DE", "FR", "US"]),
            "group_name": random.choice(["Group A", "Group B", "Group C"]),
            "updated_at": now_utc()
        })

    instruments: list[Instrument] = []
    for i in range(args.instruments):
        if i < args.instruments * 0.5:
            itype = "STOCK"
            ticker = random.choice(["AAPL", "MSFT", "TSLA", "AMZN", "NVDA", "SAP", "ASML", "AIR"])
            ccy = random.choice(["USD", "EUR"])
        elif i < args.instruments * 0.8:
            itype = "FX"
            ticker = random.choice(["EURUSD", "USDJPY", "GBPUSD", "EURGBP"])
            ccy = "USD"
        else:
            itype = "BOND"
            ticker = random.choice(["BOND_US10Y", "BOND_DE10Y", "BOND_FR10Y"])
            ccy = random.choice(["USD", "EUR"])
        iid = f"INS{i+1:03d}"
        instruments.append(Instrument(iid, itype, ticker, ccy))

    instruments_rows = []
    for ins in instruments:
        maturity = None
        issuer = None
        if ins.type == "BOND":
            maturity = (end_day + timedelta(days=365 * random.randint(2, 10))).isoformat()
            issuer = random.choice(["US GOV", "DE GOV", "FR GOV"])
        instruments_rows.append({
            "instrument_id": ins.instrument_id,
            "type": ins.type,
            "ticker": ins.ticker,
            "currency": ins.currency,
            "maturity_date": maturity,
            "issuer": issuer,
            "updated_at": now_utc()
        })

    # ---------- insert reference ----------
    with engine.begin() as conn:
        conn.execute(text("""
            insert into src.portfolio(portfolio_id, name, desk, manager, updated_at)
            values (:portfolio_id, :name, :desk, :manager, :updated_at)
        """), portfolios)

        conn.execute(text("""
            insert into src.counterparty(counterparty_id, name, rating, country, group_name, updated_at)
            values (:counterparty_id, :name, :rating, :country, :group_name, :updated_at)
        """), counterparties)

        conn.execute(text("""
            insert into src.instrument(instrument_id, type, ticker, currency, maturity_date, issuer, updated_at)
            values (:instrument_id, :type, :ticker, :currency, CAST(:maturity_date AS date), :issuer, :updated_at)
        """), instruments_rows)

    # ---------- начальные цены ----------
    price0 = {}
    for ins in instruments:
        if ins.type == "STOCK":
            price0[ins.instrument_id] = random.uniform(50, 250)
        elif ins.type == "FX":
            price0[ins.instrument_id] = random.uniform(0.7, 1.5)
        else:
            price0[ins.instrument_id] = random.uniform(80, 115)

    quotes_by_day: dict[date, dict[str, float]] = {}
    prev_prices = dict(price0)

    trade_rows = []
    quote_rows = []

    # лимиты
    limit_rows = []
    for pf in portfolios:
        limit_rows.append({
            "limit_id": f"LIM_VAR_{pf['portfolio_id']}",
            "object_type": "PORTFOLIO",
            "object_id": pf["portfolio_id"],
            "metric": "VAR99",
            "limit_value": random.uniform(15_000, 60_000),
            "valid_from": start_day.isoformat(),
            "valid_to": None,
            "updated_at": now_utc()
        })
        limit_rows.append({
            "limit_id": f"LIM_STRESS_{pf['portfolio_id']}",
            "object_type": "PORTFOLIO",
            "object_id": pf["portfolio_id"],
            "metric": "STRESS_PNL",
            "limit_value": random.uniform(40_000, 120_000),
            "valid_from": start_day.isoformat(),
            "valid_to": None,
            "updated_at": now_utc()
        })
    for cp in counterparties:
        limit_rows.append({
            "limit_id": f"LIM_EXP_{cp['counterparty_id']}",
            "object_type": "COUNTERPARTY",
            "object_id": cp["counterparty_id"],
            "metric": "EXPOSURE",
            "limit_value": random.uniform(150_000, 600_000),
            "valid_from": start_day.isoformat(),
            "valid_to": None,
            "updated_at": now_utc()
        })

    with engine.begin() as conn:
        conn.execute(text("""
            insert into src.risk_limit(limit_id, object_type, object_id, metric, limit_value, valid_from, valid_to, updated_at)
            values (:limit_id, :object_type, :object_id, :metric, :limit_value, CAST(:valid_from AS date), CAST(:valid_to AS date), :updated_at)
        """), limit_rows)

    portfolio_ids = [p["portfolio_id"] for p in portfolios]
    counterparty_ids = [c["counterparty_id"] for c in counterparties]
    instruments_list = instruments[:]

    # Позиции для snapshot (на лету по сделкам)
    pos_qty = defaultdict(float)
    pos_avg = defaultdict(lambda: None)

    day = start_day
    while day <= end_day:
        quote_ts = datetime(day.year, day.month, day.day, 17, 0, tzinfo=UTC)
        quotes_for_day = {}
        for ins in instruments_list:
            p_prev = prev_prices[ins.instrument_id]
            if ins.type == "STOCK":
                sigma = 0.012; mu = 0.0002
            elif ins.type == "FX":
                sigma = 0.003; mu = 0.0
            else:
                sigma = 0.004; mu = 0.00005
            r = random.gauss(mu, sigma)
            p_new = max(0.0001, p_prev * math.exp(r))
            prev_prices[ins.instrument_id] = p_new
            quotes_for_day[ins.instrument_id] = p_new

            quote_rows.append({
                "quote_dt": quote_ts,
                "instrument_id": ins.instrument_id,
                "price": p_new,
                "source": "DEMO",
                "updated_at": quote_ts + timedelta(seconds=1)
            })

        quotes_by_day[day] = quotes_for_day

        for t in range(args.trades_per_day):
            ins = random.choice(instruments_list)
            pf = random.choice(portfolio_ids)
            cp = random.choice(counterparty_ids)

            trade_ts = datetime(day.year, day.month, day.day, 10, 0, tzinfo=UTC) + timedelta(minutes=random.randint(0, 420))
            base_price = quotes_for_day[ins.instrument_id]
            price = base_price * (1.0 + random.gauss(0.0, 0.001))

            if ins.type == "STOCK":
                qty = random.randint(10, 800)
            elif ins.type == "FX":
                qty = float(random.randint(50, 500))
            else:
                qty = random.randint(1, 200) * 10

            side = random.choice(["BUY", "SELL"])
            trade_id = f"T{day.strftime('%Y%m%d')}_{t:03d}_{run_uuid}"

            trade_rows.append({
                "trade_id": trade_id,
                "trade_dt": trade_ts,
                "portfolio_id": pf,
                "instrument_id": ins.instrument_id,
                "counterparty_id": cp,
                "side": side,
                "qty": qty,
                "price": price,
                "currency": ins.currency,
                "updated_at": trade_ts + timedelta(seconds=5)
            })

            # позиции для snapshot (грубая модель)
            # позиции для snapshot (грубая модель)
            key = (pf, ins.instrument_id)
            q0 = float(pos_qty[key])
            a0 = pos_avg[key]

            new_qty, new_avg = safe_update_position(
                q0=q0,
                a0=a0,
                side=side,
                qty=float(qty),
                price=float(price),
            )

            pos_qty[key] = new_qty
            pos_avg[key] = new_avg

        day += timedelta(days=1)

    with engine.begin() as conn:
        conn.execute(text("""
            insert into src.market_quote(quote_dt, instrument_id, price, source, updated_at)
            values (:quote_dt, :instrument_id, :price, :source, :updated_at)
            on conflict (quote_dt, instrument_id) do nothing
        """), quote_rows)

        conn.execute(text("""
            insert into src.trade(trade_id, trade_dt, portfolio_id, instrument_id, counterparty_id, side, qty, price, currency, updated_at)
            values (:trade_id, :trade_dt, :portfolio_id, :instrument_id, :counterparty_id, :side, :qty, :price, :currency, :updated_at)
            on conflict (trade_id) do nothing
        """), trade_rows)

    # ---------- snapshots (пересчёт по дням) ----------
    pos_qty = defaultdict(float)
    pos_avg = defaultdict(lambda: None)

    trades_by_day = defaultdict(list)
    for tr in trade_rows:
        trades_by_day[tr["trade_dt"].date()].append(tr)

    snapshot_rows = []
    day = start_day
    while day <= end_day:
        for tr in trades_by_day.get(day, []):
            key = (tr["portfolio_id"], tr["instrument_id"])

            q0 = float(pos_qty[key])
            a0 = pos_avg[key]

            new_qty, new_avg = safe_update_position(
                q0=q0,
                a0=a0,
                side=tr["side"],
                qty=float(tr["qty"]),
                price=float(tr["price"]),
            )

            pos_qty[key] = new_qty
            pos_avg[key] = new_avg

        for (pf, ins_id), qty in pos_qty.items():
            if abs(qty) < 1e-9:
                continue
            snapshot_rows.append({
                "snap_dt": day.isoformat(),
                "portfolio_id": pf,
                "instrument_id": ins_id,
                "qty": qty,
                "avg_price": pos_avg[(pf, ins_id)],
                "updated_at": datetime(day.year, day.month, day.day, 18, 0, tzinfo=UTC)
            })

        day += timedelta(days=1)

    with engine.begin() as conn:
        conn.execute(text("""
            insert into src.position_snapshot(snap_dt, portfolio_id, instrument_id, qty, avg_price, updated_at)
            values (CAST(:snap_dt AS date), :portfolio_id, :instrument_id, :qty, :avg_price, :updated_at)
            on conflict (snap_dt, portfolio_id, instrument_id) do update
            set qty = excluded.qty,
                avg_price = excluded.avg_price,
                updated_at = excluded.updated_at
        """), snapshot_rows)

    # ---------- risk + alerts ----------
    # доходности
    returns = defaultdict(dict)
    day = start_day + timedelta(days=1)
    while day <= end_day:
        prev_day = day - timedelta(days=1)
        for ins in instruments_list:
            p1 = quotes_by_day[day][ins.instrument_id]
            p0 = quotes_by_day[prev_day][ins.instrument_id]
            returns[ins.instrument_id][day] = math.log(p1 / p0) if p0 > 0 else 0.0
        day += timedelta(days=1)

    pf_var_limit = {}
    pf_stress_limit = {}
    cp_exp_limit = {}
    for lim in limit_rows:
        if lim["object_type"] == "PORTFOLIO" and lim["metric"] == "VAR99":
            pf_var_limit[lim["object_id"]] = float(lim["limit_value"])
        if lim["object_type"] == "PORTFOLIO" and lim["metric"] == "STRESS_PNL":
            pf_stress_limit[lim["object_id"]] = float(lim["limit_value"])
        if lim["object_type"] == "COUNTERPARTY" and lim["metric"] == "EXPOSURE":
            cp_exp_limit[lim["object_id"]] = float(lim["limit_value"])

    # экспозиция: abs(notional) сделок по (day,pf,cp) с окном 30 дней
    abs_notional_by_day_pf_cp = defaultdict(float)
    for tr in trade_rows:
        k = (tr["trade_dt"].date(), tr["portfolio_id"], tr["counterparty_id"])
        abs_notional_by_day_pf_cp[k] += abs(float(tr["qty"]) * float(tr["price"]))

    window = 30
    exp_window = defaultdict(deque)
    exp_sum = defaultdict(float)

    snap_map = defaultdict(list)
    for s in snapshot_rows:
        snap_map[date.fromisoformat(s["snap_dt"])].append((s["portfolio_id"], s["instrument_id"], float(s["qty"])))

    shocks = {"STOCK": -0.05, "FX": +0.02, "BOND": -0.02}
    type_by_id = {ins.instrument_id: ins.type for ins in instruments_list}
    lookback = 60

    risk_rows = []
    alert_rows = []

    day = start_day
    while day <= end_day:
        # update exp window
        for pf in portfolio_ids:
            for cp in counterparty_ids:
                v = abs_notional_by_day_pf_cp.get((day, pf, cp), 0.0)
                if v > 0:
                    exp_window[(pf, cp)].append((day, v))
                    exp_sum[(pf, cp)] += v

        cutoff = day - timedelta(days=window)
        for k, dq in list(exp_window.items()):
            while dq and dq[0][0] <= cutoff:
                _, oldv = dq.popleft()
                exp_sum[k] -= oldv
            if not dq:
                exp_window.pop(k, None)
                exp_sum.pop(k, None)

        prices = quotes_by_day.get(day)
        if prices is None:
            day += timedelta(days=1)
            continue

        # portfolio risk
        for pf in portfolio_ids:
            positions = [(ins_id, qty) for (pf_id, ins_id, qty) in snap_map.get(day, []) if pf_id == pf]
            if not positions:
                continue

            mv = {ins_id: qty * float(prices.get(ins_id, 0.0)) for ins_id, qty in positions}

            pnl_series = []
            for i in range(1, lookback + 1):
                hist_day = day - timedelta(days=i)
                if hist_day < start_day + timedelta(days=1):
                    continue
                pnl = 0.0
                for ins_id, mv_i in mv.items():
                    pnl += mv_i * returns[ins_id].get(hist_day, 0.0)
                pnl_series.append(pnl)

            pnl_series.sort()
            var99 = -quantile(pnl_series, 0.01) if pnl_series else 0.0

            risk_rows.append({
                "calc_dt": day.isoformat(),
                "portfolio_id": pf,
                "instrument_id": None,
                "counterparty_id": None,
                "metric": "VAR99",
                "scenario": "BASE",
                "value": var99,
                "calc_run_id": calc_run_id,
                "data_version": data_version,
                "updated_at": datetime(day.year, day.month, day.day, 19, 0, tzinfo=UTC)
            })

            stress_pnl = 0.0
            for ins_id, mv_i in mv.items():
                stress_pnl += mv_i * shocks.get(type_by_id.get(ins_id, "STOCK"), -0.03)

            risk_rows.append({
                "calc_dt": day.isoformat(),
                "portfolio_id": pf,
                "instrument_id": None,
                "counterparty_id": None,
                "metric": "STRESS_PNL",
                "scenario": "STRESS_MIX",
                "value": stress_pnl,
                "calc_run_id": calc_run_id,
                "data_version": data_version,
                "updated_at": datetime(day.year, day.month, day.day, 19, 1, tzinfo=UTC)
            })

            lim = pf_var_limit.get(pf)
            if lim is not None and var99 > lim:
                util = var99 / lim if lim else 0.0
                severity = "HIGH" if util >= 1.2 else "MEDIUM"
                alert_rows.append({
                    "alert_id": f"A_VAR_{pf}_{day.strftime('%Y%m%d')}_{run_uuid}",
                    "alert_dt": datetime(day.year, day.month, day.day, 19, 5, tzinfo=UTC),
                    "severity": severity,
                    "metric": "VAR99",
                    "object_type": "PORTFOLIO",
                    "object_id": pf,
                    "value": var99,
                    "limit_value": lim,
                    "status": "OPEN",
                    "calc_run_id": calc_run_id,
                    "data_version": data_version,
                    "updated_at": now_utc()
                })

            slim = pf_stress_limit.get(pf)
            if slim is not None and abs(stress_pnl) > slim:
                util = abs(stress_pnl) / slim if slim else 0.0
                severity = "HIGH" if util >= 1.2 else "MEDIUM"
                alert_rows.append({
                    "alert_id": f"A_STRESS_{pf}_{day.strftime('%Y%m%d')}_{run_uuid}",
                    "alert_dt": datetime(day.year, day.month, day.day, 19, 6, tzinfo=UTC),
                    "severity": severity,
                    "metric": "STRESS_PNL",
                    "object_type": "PORTFOLIO",
                    "object_id": pf,
                    "value": stress_pnl,
                    "limit_value": slim,
                    "status": "OPEN",
                    "calc_run_id": calc_run_id,
                    "data_version": data_version,
                    "updated_at": now_utc()
                })

        # counterparty exposure
        for (pf, cp), used in exp_sum.items():
            if used <= 0:
                continue
            risk_rows.append({
                "calc_dt": day.isoformat(),
                "portfolio_id": pf,
                "instrument_id": None,
                "counterparty_id": cp,
                "metric": "EXPOSURE",
                "scenario": "BASE",
                "value": used,
                "calc_run_id": calc_run_id,
                "data_version": data_version,
                "updated_at": datetime(day.year, day.month, day.day, 19, 10, tzinfo=UTC)
            })

            lim = cp_exp_limit.get(cp)
            if lim is not None and used > lim:
                util = used / lim if lim else 0.0
                severity = "HIGH" if util >= 1.2 else "MEDIUM"
                alert_rows.append({
                    "alert_id": f"A_EXP_{pf}_{cp}_{day.strftime('%Y%m%d')}_{run_uuid}",
                    "alert_dt": datetime(day.year, day.month, day.day, 19, 11, tzinfo=UTC),
                    "severity": severity,
                    "metric": "EXPOSURE",
                    "object_type": "COUNTERPARTY",
                    "object_id": cp,
                    "value": used,
                    "limit_value": lim,
                    "status": "OPEN",
                    "calc_run_id": calc_run_id,
                    "data_version": data_version,
                    "updated_at": now_utc()
                })

        day += timedelta(days=1)

    with engine.begin() as conn:
        conn.execute(text("""
            insert into src.risk_result(calc_dt, portfolio_id, instrument_id, counterparty_id, metric, scenario, value, calc_run_id, data_version, updated_at)
            values (CAST(:calc_dt AS date), :portfolio_id, :instrument_id, :counterparty_id, :metric, :scenario, :value, :calc_run_id, :data_version, :updated_at)
        """), risk_rows)

        conn.execute(text("""
            insert into src.alert(alert_id, alert_dt, severity, metric, object_type, object_id, value, limit_value, status, calc_run_id, data_version, updated_at)
            values (:alert_id, :alert_dt, :severity, :metric, :object_type, :object_id, :value, :limit_value, :status, :calc_run_id, :data_version, :updated_at)
            on conflict (alert_id) do nothing
        """), alert_rows)

    print("✅ DEMO DATA GENERATED")
    print(f"Period: {start_day} → {end_day} (days={args.days})")
    print(f"calc_run_id={calc_run_id}")
    print(f"data_version={data_version}")
    print(f"Portfolios: {len(portfolios)} | Counterparties: {len(counterparties)} | Instruments: {len(instruments)}")
    print(f"Trades: {len(trade_rows)} | Quotes: {len(quote_rows)} | Snapshots: {len(snapshot_rows)}")
    print(f"Risk rows: {len(risk_rows)} | Alerts: {len(alert_rows)}")
    print("\nNext steps:")
    print("  python run_etl.py")
    print("  -- затем запрос: select * from mart.risk_daily limit 20;")


if __name__ == "__main__":
    main()
