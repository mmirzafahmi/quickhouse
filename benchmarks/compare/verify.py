"""Verification, billing, footprint and clean-up queries for the benchmark.

Used by run.py, and on its own:

    python verify.py source                      # source aggregates (MySQL)
    python verify.py cleanup [--dlt-state]       # drop every BENCH_PREFIX table
    python verify.py list                        # list what cleanup would drop

Nothing here prints hostnames or credentials.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
import uuid
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common as c

TIB = 1024 ** 4
USD_PER_TIB = 6.25


# ---------------------------------------------------------------- source

def source_aggregates() -> dict:
    """COUNT, COUNT(DISTINCT pk) and SUM(money) over the source query, on MySQL."""
    import pymysql

    m = c.mysql()
    ssl = {"ca": c.mysql_ca()} if c.mysql_ca() else None
    conn = pymysql.connect(host=m["host"], port=m["port"], user=m["user"], password=m["password"],
                           database=m["database"], ssl=ssl)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*), COUNT(DISTINCT `{c.PK}`), SUM(`{c.MONEY}`), "
                        f"MIN(`{c.PK}`), MAX(`{c.PK}`) FROM ({c.source_sql()}) AS q")
            n, d, s, lo, hi = cur.fetchone()
    finally:
        conn.close()
    return {"rows": int(n), "distinct_pk": int(d), "sum_money": format(Decimal(str(s)).normalize(), "f"),
            "min_pk": int(lo), "max_pk": int(hi)}


def scrub(text: str) -> str:
    """Remove hostnames from an error message before it is stored."""
    import re

    for h in _hosts():
        text = text.replace(h, "<host>")
    return re.sub(r"[A-Za-z0-9.-]+\.(clickhouse\.cloud|rds\.amazonaws\.com)", "<host>", text)


def _hosts() -> list[str]:
    out = []
    for f in (c.mysql, c.clickhouse):
        try:
            d = f()
            out.append(d.get("host") or d.get("hostname"))
        except Exception:  # noqa: BLE001, S110 - no file, no host to scrub
            pass
    return [h for h in out if h]


def same_money(a: str, b: str) -> bool:
    return Decimal(a).normalize() == Decimal(b).normalize()


# ---------------------------------------------------------------- ClickHouse

def ch_client():
    import clickhouse_connect

    ch = c.clickhouse()
    return clickhouse_connect.get_client(host=ch["host"], port=8443, secure=True,
                                         username=ch["user"], password=ch["password"],
                                         database=c.CH_DATABASE,
                                         send_receive_timeout=1800)


def ch_tables(cl, like: str) -> list[tuple[str, str]]:
    assert like.startswith(c.PREFIX), like
    return [tuple(r) for r in cl.query(
        "SELECT name, engine FROM system.tables WHERE database = {db:String} AND startsWith(name, {p:String}) "
        "ORDER BY name", parameters={"db": c.CH_DATABASE, "p": like}).result_rows]


def ch_copy_warm(cl, src: str, dst: str) -> dict:
    """Create `dst` with `src`'s structure and engine and fill it server-side.

    The INSERT carries a unique insert_deduplication_token, so the block ids
    it registers in `dst` are derived from that token, not from the data. A
    tool's later insert of the same rows therefore cannot match one of them
    and be dropped as a duplicate (which a plain INSERT ... SELECT, whose
    blocks can mirror the tool's own earlier blocks byte for byte, risks).
    """
    assert src.startswith(c.PREFIX) and dst.startswith(c.PREFIX)
    db = c.CH_DATABASE
    t0 = time.monotonic()
    cl.command(f"DROP TABLE IF EXISTS `{db}`.`{dst}` SYNC")
    cl.command(f"CREATE TABLE `{db}`.`{dst}` AS `{db}`.`{src}`")
    cl.command(f"INSERT INTO `{db}`.`{dst}` SELECT * FROM `{db}`.`{src}` "
               f"SETTINGS insert_deduplication_token = 'warm-{uuid.uuid4().hex}'")
    n = cl.query(f"SELECT count() FROM `{db}`.`{dst}`").result_rows[0][0]
    return {"src": src, "dst": dst, "rows": int(n), "secs": round(time.monotonic() - t0, 2)}


def ch_part_log(cl, tables: list[str], t_start: float, t_end: float, expect_rows: int,
                main_table: str, wait_secs: int = 120) -> dict:
    """Prove no insert block was deduplicated during a run.

    Reads system.part_log (all replicas) for the run's tables in its time
    window: rows in new parts per table, and any part whose error is 389
    (INSERT_WAS_DEDUPLICATED). part_log is flushed every few seconds, so this
    polls until the main table's new-part rows reach `expect_rows` or
    `wait_secs` passes.
    """
    # Microsecond bounds: the untimed warm copy finishes just before t_start
    # and must not be counted as the run's writes.
    lo = dt.datetime.fromtimestamp(t_start, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    hi = dt.datetime.fromtimestamp(t_end + 5, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    q = ("SELECT table, countIf(error = 0) AS n_parts, sumIf(rows, error = 0) AS n_rows, "
         "countIf(error = 389) AS n_dedup_parts, sumIf(rows, error = 389) AS n_dedup_rows, "
         "countIf(error NOT IN (0, 389)) AS n_other_errors "
         "FROM clusterAllReplicas(default, system.part_log) "
         "WHERE event_type = 'NewPart' AND database = {db:String} AND table IN {t:Array(String)} "
         "AND event_time_microseconds BETWEEN toDateTime64({lo:String}, 6, 'UTC') "
         "AND toDateTime64({hi:String}, 6, 'UTC') "
         "GROUP BY table ORDER BY table")
    deadline = time.monotonic() + wait_secs
    while True:
        rows = cl.query(q, parameters={"db": c.CH_DATABASE, "t": tables, "lo": lo, "hi": hi}).result_rows
        per = {r[0]: {"parts": int(r[1]), "rows": int(r[2]), "dedup_parts": int(r[3]),
                      "dedup_rows": int(r[4]), "other_errors": int(r[5])} for r in rows}
        main = per.get(main_table, {}).get("rows", 0)
        if main >= expect_rows or time.monotonic() > deadline:
            break
        time.sleep(10)
    dedup = sum(v["dedup_parts"] for v in per.values())
    return {"tables": per, "main_table": main_table, "main_rows_written": main,
            "expect_rows": expect_rows, "dedup_parts_total": dedup,
            "ok": main >= expect_rows and dedup == 0}


def ch_verify(cl, table: str) -> dict:
    db = c.CH_DATABASE
    engine = cl.query("SELECT engine FROM system.tables WHERE database = {db:String} AND name = {t:String}",
                      parameters={"db": db, "t": table}).result_rows[0][0]
    final = " FINAL" if "Replacing" in engine or "Collapsing" in engine else ""
    n, d, s = cl.query(f"SELECT count(), uniqExact(`{c.PK}`), toString(sum(`{c.MONEY}`)) "
                       f"FROM `{db}`.`{table}`{final}").result_rows[0]
    ty = cl.query("SELECT type FROM system.columns WHERE database = {db:String} AND table = {t:String} "
                  "AND name = {c:String}", parameters={"db": db, "t": table, "c": c.MONEY}).result_rows[0][0]
    prow, pbytes, parts = cl.query(
        "SELECT sum(rows), sum(bytes_on_disk), count() FROM system.parts "
        "WHERE database = {db:String} AND table = {t:String} AND active",
        parameters={"db": db, "t": table}).result_rows[0]
    return {"table": table, "engine": engine, "final": bool(final), "rows": int(n), "distinct_pk": int(d),
            "sum_money": s, "money_type": ty, "physical_rows": int(prow), "bytes_on_disk": int(pbytes),
            "active_parts": int(parts)}


# ---------------------------------------------------------------- BigQuery

def bq_client(key: str | None = None):
    from google.cloud import bigquery
    from google.oauth2 import service_account

    creds = service_account.Credentials.from_service_account_file(key or c.bq_key())
    return bigquery.Client(project=c.bq_project(), credentials=creds, location=c.BQ_LOCATION)


def bq_verify(bq, table: str, dataset: str | None = None) -> dict:
    ds = dataset or c.BQ_DATASET
    fq = f"`{c.bq_project()}.{ds}.{table}`"
    r = next(iter(bq.query(f"SELECT COUNT(*) n, COUNT(DISTINCT `{c.PK}`) d, "
                           f"CAST(SUM(CAST(`{c.MONEY}` AS BIGNUMERIC)) AS STRING) s FROM {fq}").result()))
    t = bq.get_table(f"{c.bq_project()}.{ds}.{table}")
    ty = next(f.field_type for f in t.schema if f.name == c.MONEY)
    return {"table": f"{ds}.{table}", "rows": r.n, "distinct_pk": r.d, "sum_money": r.s, "money_type": ty,
            "num_bytes": t.num_bytes, "partitioning": str(t.time_partitioning.field if t.time_partitioning else None)}


def bq_bytes(bq, t_start: float, t_end: float, email: str) -> dict:
    """Bytes billed by the benchmark's own query jobs inside one run's window.

    The service account may be shared with other workloads, so only jobs that
    touch a BENCH_PREFIX table (by query text or destination) or dlt's
    bookkeeping tables (`_dlt_*`) in the benchmark datasets are counted.
    SCRIPT parents are excluded: a script restates its children's bytes.
    """
    region = f"region-{c.BQ_LOCATION}"
    q = f"""
    SELECT job_id, statement_type, parent_job_id IS NOT NULL AS child,
           IFNULL(total_bytes_billed, 0) AS billed, IFNULL(total_bytes_processed, 0) AS processed
    FROM `{c.bq_project()}`.`{region}`.INFORMATION_SCHEMA.JOBS
    WHERE creation_time BETWEEN TIMESTAMP_SECONDS(@lo) AND TIMESTAMP_SECONDS(@hi)
      AND user_email = @email AND job_type = 'QUERY'
      AND IFNULL(statement_type, '') != 'SCRIPT'
      AND (STRPOS(query, @prefix) > 0
           OR STARTS_WITH(IFNULL(destination_table.table_id, ''), @prefix)
           OR EXISTS (SELECT 1 FROM UNNEST(referenced_tables) rt
                      WHERE STARTS_WITH(rt.table_id, @prefix)
                         OR (STARTS_WITH(rt.table_id, '_dlt_')
                             AND rt.dataset_id IN (@ds, @sds))))
    """
    from google.cloud import bigquery

    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("lo", "INT64", int(t_start) - 2),
        bigquery.ScalarQueryParameter("hi", "INT64", int(t_end) + 2),
        bigquery.ScalarQueryParameter("email", "STRING", email),
        bigquery.ScalarQueryParameter("prefix", "STRING", c.PREFIX),
        bigquery.ScalarQueryParameter("ds", "STRING", c.BQ_DATASET),
        bigquery.ScalarQueryParameter("sds", "STRING", c.BQ_STAGING_DATASET),
    ])
    rows = list(bq.query(q, job_config=cfg).result())
    billed = sum(r.billed for r in rows)
    by_type: dict[str, int] = {}
    for r in rows:
        by_type[r.statement_type or "?"] = by_type.get(r.statement_type or "?", 0) + r.billed
    return {"jobs": len(rows), "bytes_billed": billed, "gib_billed": round(billed / 1024 ** 3, 3),
            "usd": round(billed / TIB * USD_PER_TIB, 4), "by_statement_type": by_type}


# ---------------------------------------------------------------- clean-up

def cleanup(dry: bool = False, dlt_state: bool = False) -> list[str]:
    dropped = []
    cl = ch_client()
    for name, _ in ch_tables(cl, c.PREFIX):
        dropped.append(f"clickhouse:{c.CH_DATABASE}.{name}")
        if not dry:
            cl.command(f"DROP TABLE IF EXISTS `{c.CH_DATABASE}`.`{name}` SYNC")
    bq = bq_client()
    for ds in (c.BQ_DATASET, c.BQ_STAGING_DATASET):
        for t in bq.list_tables(ds):
            if t.table_id.startswith(c.PREFIX):
                dropped.append(f"bigquery:{ds}.{t.table_id}")
                if not dry:
                    bq.delete_table(t.reference, not_found_ok=True)
    if dlt_state:
        # dlt keeps its bookkeeping in unprefixed _dlt_* tables of the dataset;
        # remove only the rows the benchmark's pipelines/schemas wrote.
        for ds in (c.BQ_DATASET, c.BQ_STAGING_DATASET):
            names = {t.table_id for t in bq.list_tables(ds)}
            for tbl, col in (("_dlt_pipeline_state", "pipeline_name"), ("_dlt_version", "schema_name"),
                             ("_dlt_loads", "schema_name")):
                if tbl in names:
                    q = (f"DELETE FROM `{c.bq_project()}.{ds}.{tbl}` "
                         f"WHERE STARTS_WITH({col}, '{c.PREFIX}')")
                    dropped.append(f"bigquery-rows:{ds}.{tbl} ({col})")
                    if not dry:
                        bq.query(q).result()
    return dropped


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["source", "cleanup", "list"])
    ap.add_argument("--dlt-state", action="store_true")
    a = ap.parse_args()
    if a.cmd == "source":
        print(json.dumps(source_aggregates(), indent=1))
    else:
        for x in cleanup(dry=a.cmd == "list", dlt_state=a.dlt_state):
            print(x)


if __name__ == "__main__":
    main()
