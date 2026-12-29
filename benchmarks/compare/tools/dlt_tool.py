"""dlt: primary-key merge of the source query, three ways.

    python tools/dlt_tool.py --variant plain|connectorx|pyarrow --dest ch|bq --table NAME

- ``plain``: a Python generator resource over a streaming (server-side) PyMySQL
  cursor, yielding pages of dicts; ``write_disposition="merge"``, parquet loader.
- ``connectorx`` / ``pyarrow``: dlt's ``sql_database`` source (``sql_table``) with
  that extraction backend, the source query substituted through
  ``query_adapter_callback``; same merge disposition and loader.

On ClickHouse the dlt "dataset" is a table-name prefix: the destination table is
``<table>___<source name>``. On BigQuery the dataset is BENCH_BQ_DATASET and the
table is ``<table>``. dlt's loaded packages are deleted after the run
(``load/loaded`` grows ~0.5 GB per 10M rows otherwise).
"""

import argparse
import json
import os
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import common as c
import dlt

PAGE = 10_000


def plain_resource(sql: str):
    import pymysql
    import pymysql.cursors

    m = c.mysql()
    ssl = {"ca": c.mysql_ca()} if c.mysql_ca() else None

    @dlt.resource(name=c.SOURCE_TABLE_NAME, write_disposition="merge", primary_key=c.PK)
    def rows():
        conn = pymysql.connect(host=m["host"], port=m["port"], user=m["user"],
                               password=m["password"], database=m["database"], ssl=ssl,
                               cursorclass=pymysql.cursors.SSDictCursor)
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                while True:
                    page = cur.fetchmany(PAGE)
                    if not page:
                        break
                    yield page
        finally:
            conn.close()

    return rows


def sql_database_resource(sql: str, backend: str):
    import sqlalchemy as sa
    from dlt.sources.sql_database import sql_table

    q = "ssl_ca=" + c.mysql_ca() if c.mysql_ca() else ""
    url = c.mysql_url("mysql+pymysql", q)

    def adapter(query, table):
        return sa.text(sql)

    kw = {}
    if backend == "connectorx" and c.mysql_ca():
        # dlt hands ConnectorX a URL rebuilt from the SQLAlchemy one, which drops
        # PyMySQL's ssl_ca; ConnectorX takes its own TLS parameters instead.
        kw["backend_kwargs"] = {"conn": c.mysql_url(
            "mysql", f"ssl-mode=VERIFY_IDENTITY&ssl-ca={c.mysql_ca()}")}
    res = sql_table(credentials=url, table=c.SOURCE_TABLE_NAME, backend=backend,
                    query_adapter_callback=adapter, chunk_size=PAGE, **kw)
    res.apply_hints(write_disposition="merge", primary_key=c.PK)
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", choices=["plain", "connectorx", "pyarrow"], required=True)
    ap.add_argument("--dest", choices=["ch", "bq"], required=True)
    ap.add_argument("--table", required=True)
    a = ap.parse_args()

    sql = c.source_sql()
    if a.variant == "plain":
        res = plain_resource(sql)
    else:
        res = sql_database_resource(sql, a.variant)

    if a.dest == "ch":
        ch = c.clickhouse()
        dest = dlt.destinations.clickhouse(credentials={
            "host": ch["host"], "port": 9440, "http_port": 8443, "secure": 1,
            "username": ch["user"], "password": ch["password"], "database": c.CH_DATABASE,
        })
        dataset = a.table
    else:
        # A key-file path is not accepted here (dlt parses a str as OAuth user
        # info); pass the service-account JSON itself.
        with open(c.bq_key()) as f:
            sa = json.load(f)
        dest = dlt.destinations.bigquery(credentials=sa, location=c.BQ_LOCATION)
        dataset = c.BQ_DATASET
        res = res.with_name(a.table)  # returns a renamed copy; keep it

    pipelines_dir = c.env("BENCH_DLT_DIR")
    name = f"{c.PREFIX}dlt_{a.variant}_{a.dest}"
    p = dlt.pipeline(pipeline_name=name, destination=dest, dataset_name=dataset,
                     pipelines_dir=pipelines_dir)
    # A package whose load failed stays pending, and every later run retries it
    # first (and fails the same way). Start each run clean.
    dropped_pending = bool(p.has_pending_data)
    if dropped_pending:
        p.drop_pending_packages()
    t0 = time.monotonic()
    info = p.run(res, loader_file_format="parquet")
    took = time.monotonic() - t0
    rows = None
    try:
        rows = sum(v for k, v in p.last_trace.last_normalize_info.row_counts.items()
                   if not k.startswith("_dlt"))
    except Exception:  # noqa: BLE001, S110 - a missing count is reported as null
        pass
    shutil.rmtree(os.path.join(p.working_dir, "load", "loaded"), ignore_errors=True)
    c.emit({"tool_secs": took, "rows_normalized": rows, "dlt": dlt.__version__,
            "has_failed_jobs": info.has_failed_jobs,
            "dropped_pending_packages": dropped_pending})


if __name__ == "__main__":
    main()
