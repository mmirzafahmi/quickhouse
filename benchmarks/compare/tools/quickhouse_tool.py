"""quickhouse: primary-key merge of the source query into one destination table.

    python tools/quickhouse_tool.py --dest ch|bq --table NAME

Production's options for this table: ``partition_by`` on BigQuery and a
``ReplacingMergeTree`` ordered by the key on ClickHouse, plus production's
``type_overrides``. ``advance_watermark=False`` so every run re-reads and
re-merges the same window instead of reading nothing after the first.
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import common as c
import quickhouse as qh


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dest", choices=["ch", "bq"], required=True)
    ap.add_argument("--table", required=True)
    a = ap.parse_args()

    m = c.mysql()
    ca = c.mysql_ca()
    source = qh.MySQL(host=m["host"], port=m["port"], user=m["user"], password=m["password"],
                      database=m["database"], ca_cert_file=ca, require_tls=bool(ca))
    kw = {}
    if a.dest == "ch":
        ch = c.clickhouse()
        target = qh.ClickHouse(f"https://{ch['host']}:8443", database=c.CH_DATABASE,
                               user=ch["user"], password=ch["password"])
        kw.update(engine="ReplacingMergeTree", order_by=[c.PK])
    else:
        target = qh.BigQuery(c.bq_project(), credentials_file=c.bq_key(),
                             dataset_id=c.BQ_DATASET, write_method="storage_write")
        kw.update(partition_by=c.PARTITION_BY)

    t0 = time.monotonic()
    r = qh.sync(
        source=source, target=target, dest_table=a.table,
        source_query=c.source_sql(),
        mode="incremental", key=[c.PK], watermark=c.PK, advance_watermark=False,
        state_key=f"{c.PREFIX}{a.table}", state_table_name=f"{c.PREFIX}qh_state",
        create_if_missing=True, type_overrides=c.type_overrides() or None,
        **kw,
    )
    c.emit({
        "tool_secs": time.monotonic() - t0,
        "rows_read": r.rows_read, "rows_written": r.rows_written,
        "read_secs": r.read_secs, "stage_secs": r.stage_secs, "promote_secs": r.promote_secs,
        "duration_secs": r.duration_secs,
        "warnings": [str(w) for w in r.warnings],
        "quickhouse": qh.__version__ if hasattr(qh, "__version__") else None,
    })


if __name__ == "__main__":
    main()
