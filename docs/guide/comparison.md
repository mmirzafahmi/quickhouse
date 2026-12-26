# quickhouse vs Sling, dlt, ConnectorX and PeerDB

*Last updated: 2026-12-26, against quickhouse 0.23.0. The speed figures come
from the [benchmark](benchmark.md), which ran quickhouse 0.20.4, Sling 1.6.4
and dlt 1.30.0 on 2026-09-29.*

```{note}
quickhouse's author wrote this page. It tries to say when each tool is the
better choice, not only when quickhouse is. If something here is wrong or
out of date, please open an issue or a PR.
```

quickhouse does one job: it copies whole tables, full refresh or incremental,
from PostgreSQL, MySQL, BigQuery, ClickHouse and a few HTTP APIs into
ClickHouse, BigQuery or CSV. It does this from a Python call, with a Rust
engine and nothing else to run. The tools below overlap with that job in
different ways.

## At a glance

| | quickhouse | Sling | dlt | ConnectorX | PeerDB |
|---|---|---|---|---|---|
| What it is | Python library, Rust engine | Go CLI (single binary) with a Python wrapper | Python library | Rust library: SQL into DataFrames | CDC service |
| How you run it | `qh.sync()` in your job, or a TOML CLI | CLI with YAML replications | Pipeline code in your job | `read_sql()` in your code | Self-hosted service (Temporal, a catalog Postgres, S3 staging), or ClickPipes in ClickHouse Cloud |
| MySQL → ClickHouse, 10M-row upsert | 35 s (provisional) | 295–302 s (provisional) | ~1,256 s (plain Python resource, provisional) | n/a (it doesn't write) | continuous |
| MySQL → BigQuery, 10M-row merge | 90–111 s | 282–284 s | ~1,221–1,253 s (plain Python resource) | n/a | not a destination |
| Freshness | each run (polling) | each run (polling) | each run (polling) | each call | seconds (CDC) |
| Hard deletes in the source | caught by replacing a recent window, or a full refresh | polling; see its docs for delete options | polling; see its docs for delete options | n/a | captured |
| Quality gate before data is promoted | Great Expectations suite on the staged data | basic checks | schema contracts | none | none |
| Connectors | a few, deep | many databases, files, object stores, APIs | many, including REST/SaaS | many database sources | Postgres, MySQL, MongoDB and a few more |
| Read into Arrow / pandas / Polars | `qh.read()` | no | yes | yes (its core job) | no |

The dlt timings use a plain Python resource. dlt's faster `sql_database`
backends weren't benchmarked; see the benchmark's
[Limitations](benchmark.md#limitations). The next edition will include them.

The ClickHouse timings are provisional, for two reasons. ClickHouse Cloud may
have dropped the repeated insert blocks, so they may measure parsing rather than
writing. And the tools don't do the same work inside the run: quickhouse inserts
into a `ReplacingMergeTree` and leaves deduplication to background merges, so
exact reads need `FINAL` until those finish, while Sling and dlt delete the old
rows before the run ends.

## Sling

**Where it's strong**
- One binary with no runtime to install.
- A long list of connectors, still growing (SAP HANA arrived in 1.6.6).
- YAML replications that cover many streams with wildcards.
- Frequent releases.
- A paid tier and a hosted platform, if you want a vendor.

**Where quickhouse differs**
- Faster into BigQuery: 2.5–3.2× on the benchmark's 10M-row merge. It was also
  faster into ClickHouse, but those timings are provisional (see above).
- Designed to be called from Python.
- Runs a Great Expectations suite before promotion.

**Pick Sling when** your sources or destinations include systems quickhouse
doesn't support (SQL Server, Oracle, Snowflake, files in S3, SAP HANA), or
when you want a single binary in a shell script or CI step more than you want
the fastest possible copy of a few big tables.

## dlt

**Where it's strong**
- An excellent Python experience for messy sources: a REST API source,
  normalization of nested JSON, schema evolution and data contracts.
- Many destinations, including Snowflake, Databricks, DuckDB and Iceberg.
- A large community and a funded company behind it.

**Where quickhouse differs**
- quickhouse is built for bulk copies between databases, and its Rust engine
  is much faster at that than dlt's plain Python path.
- The configuration is smaller: a `sync()` call or a TOML file, without
  pipelines, resources and state to learn.

**Pick dlt when** most of your data comes from SaaS APIs or JSON, when you need
a destination quickhouse doesn't support, or when you want a large plugin
ecosystem. quickhouse's README sends SaaS-heavy users to dlt for the same
reason.

## ConnectorX

**Where it's strong**
- A fast path from SQL into pandas, Polars or Arrow, with partitioned parallel
  reads.
- It is what Polars' `read_database_uri` uses.
- It reads from more database engines than quickhouse, including SQL Server,
  Oracle, SQLite and Redshift.

**Where quickhouse differs**
- ConnectorX only reads. It has no destinations, no incremental state, no merge
  and no promotion.
- For the read-only case, {func}`quickhouse.read` returns a `pyarrow.Table`
  through the same decoders `sync()` uses.
- Partitioned reads in both tools take a snapshot per partition. A single
  stream (`parallelism=1` in quickhouse) reads from one snapshot; see
  [Reading into Arrow](reading.md).

**Pick ConnectorX when** you want a DataFrame from SQL Server, Oracle or
another source quickhouse doesn't read, or when you already use it through
Polars.

## PeerDB (and ClickPipes)

**Where it's strong**
- True change data capture: changes arrive within seconds, including deletes
  and updates that don't touch a watermark column.
- ClickHouse owns it, and it powers ClickPipes' Postgres and MySQL CDC in
  ClickHouse Cloud.

**Where quickhouse differs**
- quickhouse polls, so it needs no source-side setup. CDC needs logical
  replication on Postgres or a row-based binlog on MySQL. Read replicas and
  managed databases often have these turned off, and enabling them is a
  change for the database's owners.
- Self-hosting PeerDB means running Temporal, a catalog Postgres and S3
  staging. quickhouse is a `pip install`.
- quickhouse also writes to BigQuery and CSV.

**Pick PeerDB or ClickPipes when** you control the source database's settings
and need freshness under a minute, or deletes mirrored. A polling tool can't
give you either.

## Polling limits to know about

Every polling tool, quickhouse included, can miss a row whose id or
`updated_at` was assigned before an earlier row's but committed after it.
quickhouse re-reads a margin below the cursor on every run to catch these:
`lookback_ids` for integer watermarks, `lookback_seconds` for timestamps. See
[Out-of-order commits](sync-modes.md#out-of-order-commits).

A polling cursor also never sees a hard delete. quickhouse can replace a
recent window and drop rows the source no longer has (see
{ref}`delete-stale-in-window`), and a periodic full refresh converges
everything. Use CDC when deletes have to show up within seconds.
