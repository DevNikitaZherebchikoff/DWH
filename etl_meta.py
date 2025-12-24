from sqlalchemy import text
from db import tx, exec_sql

def start_run() -> int:
    with tx() as conn:
        r = exec_sql(conn, "insert into meta.etl_run_log(status) values('RUNNING') returning run_id")
        return int(r.scalar_one())

def finish_run(run_id: int, status: str, message: str = None):
    with tx() as conn:
        exec_sql(conn, """
            update meta.etl_run_log
            set finished_at = now(), status = :status, message = :message
            where run_id = :run_id
        """, run_id=run_id, status=status, message=message)

def get_watermark(source_name: str):
    with tx() as conn:
        r = exec_sql(conn, """
            select cursor_field, last_value
            from meta.etl_watermark where source_name = :s
        """, s=source_name).first()
        return (r[0], r[1]) if r else (None, None)

def ensure_watermark(source_name: str, cursor_field: str):
    with tx() as conn:
        exec_sql(conn, """
            insert into meta.etl_watermark(source_name, cursor_field, last_value)
            values(:s, :f, null)
            on conflict (source_name) do nothing
        """, s=source_name, f=cursor_field)

def set_watermark(source_name: str, last_value):
    with tx() as conn:
        exec_sql(conn, """
            update meta.etl_watermark set last_value = :v where source_name = :s
        """, s=source_name, v=last_value)
