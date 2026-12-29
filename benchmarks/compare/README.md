# Head-to-head EL benchmark harness

Times quickhouse against Sling and dlt (three ways), moving one fixed source
window into ClickHouse Cloud and BigQuery with a primary-key merge, plus a
read-to-Arrow comparison of `quickhouse.read()` against ConnectorX.

This harness has no published results yet. The figures in
[docs/guide/benchmark.md](../../docs/guide/benchmark.md) came from earlier
scripts that aren't published, so running this one doesn't reproduce them.

| File | What it does |
|---|---|
| `run.py` | Orchestrator: priming runs, timed rounds, part_log dedup proof, billing, verification. Resumable. |
| `tools/quickhouse_tool.py` | `quickhouse.sync()`, production's options for the table |
| `tools/sling_tool.py` | builds the `sling run` command line, then `exec`s Sling |
| `tools/dlt_tool.py` | dlt: `plain` generator resource, or `sql_database` with `connectorx` / `pyarrow` |
| `read/read_arrow.py`, `read/run_read.py` | read-to-Arrow comparison (no destination) |
| `verify.py` | source aggregates, destination checks, BigQuery bytes billed, ClickHouse footprint, clean-up |
| `results/<date>/` | raw results of an edition (`runs.json`, `read.json`, `versions.txt`, `machine.json`) |

## What a run measures

- Each tool runs as a subprocess. Wall clock is end to end, interpreter
  start-up and credential lookup included. Peak RSS is summed over the whole
  process tree, sampled every 0.2 s with psutil. The 1-minute load average is
  recorded before and at its peak during every run.
- One untimed priming run per tool per destination creates and fills the
  tool's own table. Then `--rounds` timed rounds. Each round visits both
  destinations, the first one alternating every round, and the tool order
  rotates every round.
- **ClickHouse: a fresh warm table per timed run.** ClickHouse Cloud drops an
  insert block identical to one already stored in the same table (part_log
  error 389), and `insert_deduplicate = 0` does not stop it on 26.x. So
  re-merging the same window into the same table would make every timed run
  after the first parse-and-discard. Before each timed run, untimed, `run.py`
  copies the tool's primed table (for dlt, its whole dataset: data table and
  `_dlt_*` tables) into a new table server-side, with a unique
  `insert_deduplication_token` so the copy's block ids cannot match the tool's
  blocks. The timed run merges into that copy. Afterwards `run.py` reads
  `system.part_log` for the run's window and records, per table, the rows in
  new parts and any part deduplicated. A timed run whose target table did not
  receive every source row as new parts, or that had any deduplicated part, is
  marked failed.
- **BigQuery** has no such dedup: timed runs merge into the primed table, as
  in earlier editions. Bytes billed come from
  `region-<loc>.INFORMATION_SCHEMA.JOBS` for the run's window, for the
  benchmark's service account, counting only query jobs that touch a
  `BENCH_PREFIX` table or dlt's `_dlt_*` tables in the benchmark datasets
  (the service account may be shared), and excluding `SCRIPT` parents (a
  script restates its children's bytes). Cost is at $6.25/TiB.
- **Verification**, after each tool's last timed run per destination: row
  count, distinct primary keys and `SUM(<money column>)` against the same
  aggregates computed on MySQL over the same query (`FINAL` on ClickHouse for
  a Replacing engine). ClickHouse physical rows and bytes come from
  `system.parts WHERE active`.

## Reproducing

Requirements: Python 3.12 and [uv](https://docs.astral.sh/uv/); network access
to the source MySQL, a ClickHouse Cloud service and a BigQuery project.

```bash
uv venv -p 3.12 .bench && . .bench/bin/activate
uv pip install "quickhouse==0.23.0" "dlt[bigquery,clickhouse,parquet,sql_database]" \
    connectorx sqlalchemy pymysql psutil clickhouse-connect google-cloud-bigquery sling
sling --version            # the pip package downloads the Sling binary on first use
uv pip freeze > results/<date>/versions.txt
```

Credentials are read only from files named by environment variables (keep
them outside the repository, mode 600):

```bash
export BENCH_MYSQL_FILE=/secure/mysql.json     # {"host","port","user","password","database"}
export BENCH_MYSQL_CA_FILE=/secure/ca.pem      # optional: verified TLS for every tool
export BENCH_CH_FILE=/secure/clickhouse.json   # {"host","user","password"}
export BENCH_BQ_KEY_FILE=/secure/sa.json       # copied per tool process by run.py
export BENCH_BQ_PROJECT=<project>
export BENCH_SQL_FILE=/secure/source.sql       # the one-line source query
export BENCH_TYPE_OVERRIDES_FILE=/secure/overrides.json   # optional, quickhouse only
export BENCH_DLT_DIR=/scratch/dlt              # dlt pipelines' local working dirs
export BENCH_KEY_DIR=/secure/keys              # per-process copies of the BigQuery key
export BENCH_SLING_BIN=$(ls ~/.sling/bin/sling/*/sling | tail -1)   # optional
# defaults: BENCH_BQ_DATASET=bi_dev BENCH_BQ_STAGING_DATASET=bi_dev_staging
#           BENCH_BQ_LOCATION=asia-southeast1 BENCH_CH_DATABASE=bi_de_sandbox
#           BENCH_PK=uor_id BENCH_MONEY_COL=uor_subtotal BENCH_PARTITION_BY=created_date
#           BENCH_PREFIX=bench10m_
```

The source query is production's own for the table: built by
`build_cast_source_query()` from the deployment's table config, with the
window appended as `WHERE uor_id BETWEEN <lo> AND <hi>`. Check the window
first: `python verify.py source` must report exactly the row count you
expect.

Then, from this directory (each takes hours at 10M rows; run under `nohup`):

```bash
python run.py --out results/<date>/runs.json            # 5 tools x 2 destinations
python read/run_read.py --out results/<date>/read.json --parallel 4
python verify.py list                                   # what clean-up will drop
python verify.py cleanup --dlt-state                    # drop every BENCH_PREFIX table
```

Both orchestrators skip runs already recorded as ok, so re-running the same
command after a crash continues where it stopped (`--retry-failed` re-runs
failed entries too). The dlt tool deletes its loaded packages after every
run (`load/loaded`, ~0.5 GB per 10M rows).

Every table the harness writes starts with `BENCH_PREFIX`. On ClickHouse
dlt's "dataset" is a table-name prefix (`<dataset>___<table>`), so its
bookkeeping tables are prefixed too. On BigQuery dlt writes its `_dlt_*`
bookkeeping tables into the dataset under their fixed names; `cleanup
--dlt-state` deletes only the rows whose pipeline or schema name starts with
`BENCH_PREFIX`.

## Integration notes found while building the harness

Found on a local MySQL 8.4 fixture of the same shape (`DECIMAL(15,3)` money
columns), with quickhouse 0.23.0, dlt 1.33.0, ConnectorX 0.4.6 and Sling 1.6.8:

- **dlt, BigQuery credentials:** `dlt.destinations.bigquery(credentials=<path>)`
  fails with `InvalidNativeValue` (`GcpOAuthCredentials` cannot parse the
  value): a string is parsed as OAuth user info, not a key-file path. Pass the
  parsed service-account JSON instead.
- **dlt `sql_database` + `connectorx`, BigQuery:** the load fails with
  `Provided Schema does not match Table ... Field uor_subtotal has changed type
  from NUMERIC(15, 3) to BIGNUMERIC`. dlt declares the staging column from the
  reflected `DECIMAL(15,3)`, but ConnectorX returns `decimal128(38, 10)` (not
  the `FLOAT` older versions produced), and the Parquet file carries that type.
  `reflection_level="minimal"` did not help. The same pipeline into ClickHouse
  loads and checks out exactly. `backend="pyarrow"` loads into both.
- **dlt, ConnectorX TLS:** dlt rebuilds the ConnectorX URL from the SQLAlchemy
  one, so PyMySQL's `ssl_ca` does not reach ConnectorX. Pass ConnectorX's own
  URL (`ssl-mode=VERIFY_IDENTITY&ssl-ca=<file>`) through
  `backend_kwargs={"conn": ...}`.
- **dlt, failed loads:** a package whose load failed stays pending, and every
  later `run()` of that pipeline retries it first and fails the same way.
  `dlt_tool.py` drops pending packages before each run.
- **quickhouse `read()` / `sync()` partitioning on a `source_query`:**
  `parallelism=N, partition_column=<pk>` alone is inert: quickhouse logs
  (at INFO) that the read runs single-stream. Adding
  `partition_source_expr="<pk>"` splits it into ranges.
- **Types into Arrow:** quickhouse returns `DECIMAL(15,3)` as
  `decimal128(15, 3)` and `DATETIME` as `timestamp[us, tz=UTC]`; ConnectorX
  returns `decimal128(38, 10)` and naive `timestamp[us]`.
