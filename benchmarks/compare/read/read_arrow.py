"""Read the source query into a pyarrow.Table, with quickhouse or ConnectorX.

    python read/read_arrow.py --tool qh|cx [--parallel N]

No destination: the table is built in memory, then checked (row count,
distinct primary keys, SUM of the money column) and dropped. The timing that
matters is run_read.py's, from outside the process; `read_secs` here is the
in-process time of the read call alone.
"""

import argparse
import os
import sys
import time
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import common as c
import pyarrow as pa
import pyarrow.compute as pc


def read_qh(sql: str, n: int) -> pa.Table:
    import quickhouse as qh

    m = c.mysql()
    ca = c.mysql_ca()
    src = qh.MySQL(host=m["host"], port=m["port"], user=m["user"], password=m["password"],
                   database=m["database"], ca_cert_file=ca, require_tls=bool(ca))
    if n > 1:
        # partition_column alone is inert on a source_query in 0.23.0 (quickhouse
        # logs "parallelism=N is inert" and reads single-stream): the range
        # predicate also needs the raw base-table column to bind to.
        kw = {"parallelism": n, "partition_column": c.PK, "partition_source_expr": f"`{c.PK}`"}
    else:
        kw = {"parallelism": 1}
    return qh.read(src, source_query=sql, **kw)


def read_cx(sql: str, n: int) -> pa.Table:
    import connectorx as cx

    ca = c.mysql_ca()
    # ConnectorX's MySQL driver takes TLS options as URL parameters.
    q = f"ssl-mode=VERIFY_IDENTITY&ssl-ca={ca}" if ca else ""
    url = c.mysql_url("mysql", q)
    kw = {"partition_on": c.PK, "partition_num": n} if n > 1 else {}
    return cx.read_sql(url, sql, return_type="arrow", **kw)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tool", choices=["qh", "cx"], required=True)
    ap.add_argument("--parallel", type=int, default=1)
    a = ap.parse_args()
    sql = c.source_sql()
    t0 = time.monotonic()
    t = (read_qh if a.tool == "qh" else read_cx)(sql, a.parallel)
    read_secs = time.monotonic() - t0
    money = t.column(c.MONEY)
    s = pc.sum(money).as_py()
    c.emit({
        "read_secs": read_secs,
        "num_rows": t.num_rows,
        "distinct_pk": pc.count_distinct(t.column(c.PK)).as_py(),
        "sum_money": format(Decimal(str(s)).normalize(), "f") if s is not None else None,
        "money_type": str(money.type),
        "pk_type": str(t.column(c.PK).type),
        "nbytes": t.nbytes,
        "schema": {f.name: str(f.type) for f in t.schema},
    })


if __name__ == "__main__":
    main()
