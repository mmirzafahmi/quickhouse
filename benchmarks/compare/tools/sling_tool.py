"""Sling: primary-key merge of the source query, via the `sling` CLI.

    python tools/sling_tool.py --dest ch|bq --table NAME

Connections are passed as JSON in environment variables of the child process
only. ClickHouse goes over the native protocol (9440, TLS): Sling's ClickHouse
driver does not speak HTTP. `--primary-key` alone (no `--update-key`) is the
pk-merge without a watermark: with `--update-key` and custom SQL, Sling demands
an `{incremental_where_cond}` placeholder in the query.
"""

import argparse
import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import common as c


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dest", choices=["ch", "bq"], required=True)
    ap.add_argument("--table", required=True)
    a = ap.parse_args()

    m = c.mysql()
    src = {"type": "mysql", **m}
    ca = c.mysql_ca()
    if ca:
        src.update(tls="true", cert_ca_file=ca)
    if a.dest == "ch":
        ch = c.clickhouse()
        tgt = {"type": "clickhouse", "host": ch["host"], "port": 9440, "secure": True,
               "user": ch["user"], "password": ch["password"], "database": c.CH_DATABASE}
        obj = f"{c.CH_DATABASE}.{a.table}"
    else:
        tgt = {"type": "bigquery", "project": c.bq_project(), "dataset": c.BQ_DATASET,
               "location": c.BQ_LOCATION, "key_file": c.bq_key()}
        obj = f"{c.BQ_DATASET}.{a.table}"

    envv = dict(os.environ, BENCH_SRC=json.dumps(src), BENCH_TGT=json.dumps(tgt),
                SLING_DISABLE_TELEMETRY="true")
    sling = os.environ.get("BENCH_SLING_BIN") or shutil.which("sling")
    cmd = [sling, "run", "--src-conn", "BENCH_SRC", "--src-stream", c.source_sql(),
           "--tgt-conn", "BENCH_TGT", "--tgt-object", obj,
           "--mode", "incremental", "--primary-key", c.PK]
    # Replace this interpreter with sling, so the measured process tree is sling
    # alone (plus the few milliseconds of Python that built the command line).
    os.execve(sling, cmd, envv)


if __name__ == "__main__":
    main()
