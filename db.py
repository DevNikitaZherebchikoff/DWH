import os
from contextlib import contextmanager
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
load_dotenv()


ENGINE = create_engine(os.environ["PG_DSN"], future=True)

@contextmanager
def tx():
    with ENGINE.begin() as conn:
        yield conn

def exec_sql(conn, sql: str, **params):
    return conn.execute(text(sql), params)
