# scd2.py
from db import tx, exec_sql

FAR_FUTURE = "9999-12-31 00:00:00+00"


def scd2_upsert_dim(dim_table: str, natural_key: str, attrs: list[str], src_table: str, as_of_ts: str):
    """
      1) берёт latest по natural_key из src_table
      2) находит changed относительно текущей записи dim (is_current=true)
      3) закрывает текущие записи (valid_to, is_current=false)
      4) вставляет новые версии для new + changed
    """
    attr_cols = ", ".join(attrs)
    compare = " or ".join([
        f"coalesce(d.{a}::text, '') <> coalesce(s.{a}::text, '')"
        for a in attrs
    ])

    sql = f"""
    with
    latest as materialized (
      select distinct on ({natural_key})
        {natural_key}, {attr_cols}
      from {src_table}
      order by {natural_key}, updated_at desc nulls last, load_ts desc
    ),
    changed as materialized (
      select s.*
      from latest s
      join {dim_table} d
        on d.{natural_key} = s.{natural_key}
       and d.is_current = true
      where {compare}
    ),
    to_insert as materialized (
      -- новые natural_key
      select s.*
      from latest s
      left join {dim_table} d
        on d.{natural_key} = s.{natural_key}
       and d.is_current = true
      where d.{natural_key} is null

      union all

      -- изменившиеся natural_key
      select * from changed
    ),
    closed as (
      update {dim_table} d
         set valid_to = ({as_of_ts}) - interval '1 microsecond',
             is_current = false
       where d.is_current = true
         and exists (select 1 from changed c where c.{natural_key} = d.{natural_key})
      returning 1
    )
    insert into {dim_table} ({natural_key}, {attr_cols}, valid_from, valid_to, is_current)
    select {natural_key}, {attr_cols}, {as_of_ts}, '{FAR_FUTURE}', true
    from to_insert;
    """

    with tx() as conn:
        exec_sql(conn, sql)
