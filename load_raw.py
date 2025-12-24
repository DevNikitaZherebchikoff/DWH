from db import tx, exec_sql
from etl_meta import ensure_watermark, get_watermark, set_watermark

SOURCES = [
    ("portfolio",       "updated_at"),
    ("counterparty",    "updated_at"),
    ("instrument",      "updated_at"),
    ("trade",           "updated_at"),
    ("market_quote",    "updated_at"),
    ("position_snapshot","updated_at"),
    ("risk_result",     "updated_at"),
    ("risk_limit",      "updated_at"),
    ("alert",           "updated_at"),
]

def load_one(source_name: str, cursor_field: str, batch_id: int):
    ensure_watermark(source_name, cursor_field)
    _, last_value = get_watermark(source_name)

    where = ""
    params = {"batch_id": batch_id}
    if last_value is not None:
        where = f"where {cursor_field} > :last_value"
        params["last_value"] = last_value

    sql_insert = f"""
        insert into raw.{source_name} (batch_id, load_ts, {", ".join(["*"])} )
        select :batch_id as batch_id, now() as load_ts, s.*
        from src.{source_name} s
        {where}
    """

    # В Postgres нельзя "select *" + добавить в insert список колонок без явного перечня.
    # Поэтому делаем безопасно: получаем колонки из information_schema и собираем SQL.
    with tx() as conn:
        cols = exec_sql(conn, """
            select column_name
            from information_schema.columns
            where table_schema = 'src' and table_name = :t
            order by ordinal_position
        """, t=source_name).scalars().all()

        col_list = ", ".join(cols)
        sql = f"""
            insert into raw.{source_name} (batch_id, load_ts, {col_list})
            select :batch_id, now(), {col_list}
            from src.{source_name}
            {where}
        """
        exec_sql(conn, sql, **params)

        # обновляем watermark по max(updated_at) загруженных строк
        r = exec_sql(conn, f"""
            select max({cursor_field}) from src.{source_name} {where}
        """, **{k:v for k,v in params.items() if k != "batch_id"}).scalar_one()

    if r is not None:
        set_watermark(source_name, r)

def load_all(batch_id: int):
    for name, cursor in SOURCES:
        load_one(name, cursor, batch_id)
