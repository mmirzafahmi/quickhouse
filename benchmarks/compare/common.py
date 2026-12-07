"""Shared configuration for the head-to-head benchmark harness.

Everything sensitive comes from files named by environment variables, never
from this repository:

  BENCH_MYSQL_FILE     JSON with host (or hostname), port, user, password, database
  BENCH_MYSQL_CA_FILE  optional CA bundle; when set every tool verifies TLS with it
  BENCH_CH_FILE        JSON with host, user, password (ClickHouse Cloud; HTTPS 8443,
                       native 9440)
  BENCH_BQ_KEY_FILE    a service-account JSON key. run.py copies it once per tool
                       process (see tool_env), so no process can delete another's.
  BENCH_BQ_PROJECT     BigQuery project id
  BENCH_SQL_FILE       the source query, one line, read byte-identically by every tool

Optional:
  BENCH_BQ_DATASET (bi_dev), BENCH_BQ_STAGING_DATASET (bi_dev_staging),
  BENCH_BQ_LOCATION (asia-southeast1), BENCH_CH_DATABASE (bi_de_sandbox),
  BENCH_PK (uor_id), BENCH_MONEY_COL (uor_subtotal), BENCH_PARTITION_BY (created_date),
  BENCH_TYPE_OVERRIDES_FILE (JSON {col: type}, quickhouse's production overrides),
  BENCH_PREFIX (bench10m_). Every table the harness creates starts with BENCH_PREFIX.
"""

from __future__ import annotations

import json
import os
from urllib.parse import quote


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None:
        raise SystemExit(f"missing environment variable {name}")
    return v


def _json(path_var: str) -> dict:
    with open(env(path_var)) as f:
        return json.load(f)


PREFIX = os.environ.get("BENCH_PREFIX", "bench10m_")
PK = os.environ.get("BENCH_PK", "uor_id")
MONEY = os.environ.get("BENCH_MONEY_COL", "uor_subtotal")
PARTITION_BY = os.environ.get("BENCH_PARTITION_BY", "created_date")
BQ_DATASET = os.environ.get("BENCH_BQ_DATASET", "bi_dev")
BQ_STAGING_DATASET = os.environ.get("BENCH_BQ_STAGING_DATASET", "bi_dev_staging")
BQ_LOCATION = os.environ.get("BENCH_BQ_LOCATION", "asia-southeast1")
CH_DATABASE = os.environ.get("BENCH_CH_DATABASE", "bi_de_sandbox")
SOURCE_TABLE_NAME = os.environ.get("BENCH_SOURCE_NAME", "user_order")


def source_sql() -> str:
    with open(env("BENCH_SQL_FILE")) as f:
        sql = f.read().strip()
    if "\n" in sql:
        raise SystemExit("BENCH_SQL_FILE must hold a single-line query")
    return sql


def type_overrides() -> dict:
    p = os.environ.get("BENCH_TYPE_OVERRIDES_FILE")
    if not p:
        return {}
    with open(p) as f:
        return json.load(f)


def mysql() -> dict:
    d = _json("BENCH_MYSQL_FILE")
    return {
        "host": d.get("host") or d["hostname"],
        "port": int(d.get("port", 3306)),
        "user": d["user"],
        "password": d["password"],
        "database": d["database"],
    }


def mysql_ca() -> str | None:
    return os.environ.get("BENCH_MYSQL_CA_FILE") or None


def mysql_url(scheme: str = "mysql", query: str = "") -> str:
    m = mysql()
    url = (f"{scheme}://{quote(m['user'], safe='')}:{quote(m['password'], safe='')}"
           f"@{m['host']}:{m['port']}/{m['database']}")
    return url + (f"?{query}" if query else "")


def clickhouse() -> dict:
    return _json("BENCH_CH_FILE")


def bq_key() -> str:
    return env("BENCH_BQ_KEY_FILE")


def bq_project() -> str:
    return env("BENCH_BQ_PROJECT")


def emit(result: dict) -> None:
    """Tools report back to run.py through one tagged JSON line on stdout."""
    print("BENCH_RESULT " + json.dumps(result, default=str), flush=True)
