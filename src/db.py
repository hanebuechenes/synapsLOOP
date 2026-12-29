import os
from contextlib import contextmanager
import psycopg
from psycopg.rows import dict_row

PG_DSN = os.environ.get(
    "SYNAPSLOOP_PG_DSN",
    "dbname=synaps_brain user=synaps_brain host=/var/run/postgresql",
)
PG_SCHEMA = os.environ.get("SYNAPSLOOP_PG_SCHEMA", "synapsloop")

@contextmanager
def get_conn():
    conn = psycopg.connect(PG_DSN, row_factory=dict_row, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {PG_SCHEMA}, public;")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
