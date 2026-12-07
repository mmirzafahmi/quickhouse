# Performance & safety

## How it's fast

Rows are decoded straight off the wire into Apache Arrow, in Rust — no per-row
Python, no intermediate DataFrame. Tables are split into ranges and read in
parallel, and decoding overlaps uploading. On a laptop-class box a 1M-row,
20-column full refresh runs at **hundreds of thousands of rows per second**,
and memory is bounded by `max_memory_bytes` rather than by table size (see
[what memory scales with](#what-memory-scales-with) below). Reproduce it with
`python benchmarks/bench_transfer.py`. For quickhouse measured head-to-head
against other tools, see the [Benchmark](benchmark.md) page.

## Parallelism and batching

```{raw} html
<div class="qh-params">
  <div>
    <div>
      <div class="qh-params__name">parallelism</div>
      <div class="qh-params__type">int</div>
    </div>
    <p class="qh-params__desc">Number of concurrent read streams. The source table is split into ranges read in parallel (Postgres/MySQL/ClickHouse); for BigQuery it's a server-side stream hint.</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">batch_rows / batch_bytes</div>
      <div class="qh-params__type">int</div>
    </div>
    <p class="qh-params__desc">How big each individual Arrow batch (and thus each insert) is &mdash; a throughput/overhead granularity knob.</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">max_memory_bytes</div>
      <div class="qh-params__type">int = 512 MiB</div>
    </div>
    <p class="qh-params__desc">The <strong>hard ceiling</strong> on total in-flight batch memory across all partitions and uploads, measured against each batch's real Arrow allocation. Decoding overlaps with concurrent uploads and blocks (backpressure) when the ceiling is reached, so batch memory stays bounded regardless of <code>parallelism</code> or row width. Each stream also has working memory outside it; see below. <code>0</code> disables the ceiling.</p>
  </div>
</div>
```

(what-memory-scales-with)=
## What memory scales with

Memory never grows with table size, but it does grow with `parallelism`. Each
stream collects up to `insert_bytes` (32 MiB) of batches before it sends an
insert, and those count against `max_memory_bytes`. Each stream also has
working memory the ceiling doesn't cover: the batch being decoded and the insert
being serialized.

Peak RSS measured on a 2-vCPU VM, PostgreSQL → ClickHouse, TPC-H `lineitem`
(6M rows, 16 columns), default settings:

| `parallelism` | 1 | 2 | 4 | 8 | 16 |
| --- | --- | --- | --- | --- | --- |
| Peak RSS | ~300–390 MB | ~350–450 MB | ~490–540 MB | ~620–700 MB | ~850–930 MB |

On that box the extra streams added no speed: every one of those runs took
about 25 s, because the source, ClickHouse and quickhouse shared two cores. More
streams pay off when the source has idle cores to serialize `COPY` output. To
hold memory down, lower `insert_bytes` or `max_memory_bytes` before lowering
`parallelism`.

## Being gentle on a small production database

Set `read_max_rows_per_sec` and quickhouse paces the read to that aggregate rate
across all partitions. Because `COPY`/streaming results only produce as fast as
the client consumes, the source scan itself backs off — you're throttling the
database's work, not just your own.

For the lightest possible footprint on a small instance, combine:

```python
qh.sync(
    qh.Postgres("postgresql://user@replica:5432/db", statement_timeout_secs=300),
    dst,
    dest_table="orders", source_table="orders",
    mode="incremental", watermark="updated_at", key=["id"],  # only new rows
    parallelism=1,                # one connection, one scan
    read_max_rows_per_sec=50_000, # cap the aggregate read rate
)
```

- `read_max_rows_per_sec` applies to PostgreSQL, MySQL and ClickHouse; it's ignored for a
  BigQuery source (its read path is a separately-metered managed API).
- The Postgres connection reports itself as `application_name = 'quickhouse'`, so
  a DBA can see and kill it in `pg_stat_activity` (override with
  `application_name=`).

## When the watermark column has no index

An incremental run probes the watermark column before any data moves: a
`MAX(watermark)` to pin the window's upper bound, and — on a nullable column —
a `count(*) WHERE watermark IS NULL` to catch rows a `>` predicate would
silently exclude forever. With an index both are trivial. Without one, each is
a full sequential scan of the whole table, **every run**.

Measured against a PostgreSQL 16 standby, on a 14.9 GB table:

| Probe | Unindexed | Indexed (same server) |
| --- | --- | --- |
| `count(*) WHERE wm IS NULL` | 56.65s (planner cost 3,031,034) | cost 2.07 |
| `MAX(wm)` | 57.19s (cost 3,031,091) | cost 0.65 |

quickhouse asks the planner what each would cost — `EXPLAIN`, never `ANALYZE`,
so nothing is executed — and skips those above `probe_max_cost`. Asking the
planner rather than the catalog matters: an index lookup has no base table to
consult when the transfer reads through a `source_query`, whereas `EXPLAIN`
plans the real statement.

When the `MAX` probe is skipped, the cursor is taken from the rows actually
read. That needs `lookback_seconds > 0` (`lookback_ids > 0` for an integer
watermark) — see below. A skipped `MAX` is what
`unindexed_watermark` reports, and what switches the read to a sweep of bounded
key windows; a skipped NULL count alone does neither (an indexed watermark with
many `NULL`s prices that count high too), and is reported as
`null_check_skipped`.

Through a `source_query`, the `MAX` inherits the query's filter: `MAX(id)` over
`... WHERE is_test = 0` can't come from the primary key, even though the read
itself, `WHERE id > x` pushed into the query, is a range scan. Set `source_table`
as well, and a `MAX` too costly through the query is probed on the table,
unfiltered. It then only bounds the read: the cursor saved is the largest
watermark the read actually returned, so a row the filter excludes can't carry
the cursor past rows not read yet. This assumes `source_query` projects the
table's watermark column unchanged; for one it converts (a time-zone shift,
say), set `probe_max_cost=0` and the query's own `MAX` is always used. The
table is not probed for a `chunk_rows` read, a `watermark_source_expr`, a
watermark the transfer leaves out, transforms or overrides, a `skip_to_max`
first run, or a table whose `MAX` doesn't read as the query column's own type:
those keep the query's plan. With a cursor, a watermark that is the window key
itself is never swept either: the read's own `key > cursor` already bounds it.

```{admonition} The skipped check is a real check
:class: warning
Where the nullable-watermark completeness count is skipped, quickhouse can no
longer tell you whether rows hold a NULL watermark — and such rows are excluded
from this and every future incremental run. The `null_check_skipped` warning
says so, and quotes the estimate that caused it. (A read that returns rows with
no watermark at all is still reported, as `null_watermark`, except into a
destination that can't hold a NULL watermark, such as a ClickHouse
`ReplacingMergeTree` whose version column is the watermark: a first read leaves
those rows out unread, so only the count can report them.) Treat the warning
as a prompt to add the index:

    CREATE INDEX CONCURRENTLY ON your_table (your_watermark_column);  -- PostgreSQL
    ALTER TABLE your_table ADD INDEX (your_watermark_column),
        ALGORITHM=INPLACE, LOCK=NONE;                                 -- MySQL
```

```{admonition} Why the stream cursor needs a lookback
:class: note
Without the frozen upper bound, rows written mid-read with high watermarks are
read too, so the cursor can land *above* the `MAX` that bound would have used —
and anything in that widened band which was not read would then be skipped. A
lookback exceeding the read's own duration re-covers it on the next run. With
`lookback_seconds=0` quickhouse pays for the `MAX` scan rather than take that
risk. A read of several statements (a sweep of windows, range partitions,
`chunk_rows`) can take longer than the lookback, so its cursor is moved back by
the difference: a row updated in a window already read is then read on the next
run. A `DATE` is the day of a change, up to a day earlier than the change, so
for a `DATE` watermark the lookback counts a day less: with a lookback of a day
or less, such a read moves its cursor back at least a day, in case it crossed
midnight. An integer watermark takes `lookback_ids` instead (new in 0.23.0):
seconds don't convert to ids, so a read of several statements moves its cursor
back by `lookback_ids`, never below the cursor the run started from.
```

The filter itself still scans — nothing but an index fixes that. On a hot
standby the cost is not only time: a multi-second scan is a candidate for
`max_standby_streaming_delay` cancellation (`SQLSTATE 40001, canceling
statement due to conflict with recovery`). Retrying does not rescue it — every
attempt restarts from zero against the same ceiling and re-pays the same scan,
and the backoff schedule is far shorter than the conflict window. Remove the
scan, or raise the standby's tolerance.

## A long read with a cheap probe: bounded backfills

The sweep above switches on by itself only when the `MAX(watermark)` probe is
too costly. A read can be long for other reasons, and the commonest is a
bounded backfill on an indexed primary key: its probe is cheap, so it is read in
one pass, and on a hot standby that pass is cancelled with `SQLSTATE 40001` once
it outlives `max_standby_streaming_delay`. Retrying doesn't help, since every
attempt restarts the same scan. `window_bounds` sweeps it anyway:

```python
qh.sync(
    qh.Postgres("postgresql://user@replica:5432/db"),
    dst,
    dest_table="orders", source_table="orders",
    mode="incremental", watermark="id", key=["id"],
    advance_watermark=False,                  # the schedule's cursor stays put,
    state_key="orders:backfill",              # and isn't this run's lower bound
    window_bounds=(1, 50_000_000),            # the ids to read, in windows
)
```

The bounds stand in for a `MIN`/`MAX` probe of the key, and they are the range
the run reads: a row whose key is outside them, or `NULL`, isn't read, whatever
`source_query` selects. A `source_query` that bounds the same range, as a
hand-written backfill does, reads the same rows. Each window is sized by
`window_target_secs` and capped by `read_window_rows`, and one the standby
cancels is read again at half the width, so one call works through the whole
range instead of failing on its first long statement.

`windowed=True` forces the same sweep with the bounds probed instead, on
`source_table` when it is set: for a long read of the whole key range, a first
pull of a large table whose watermark is indexed, say.

The window key is `partition_column`, else the first `key` column: an integer
column, read untransformed, that an index serves. Both settings are for
incremental runs from PostgreSQL or MySQL, and the sweep reads single-stream.
So a key that can't bound a window is a config error, as are `mode="full"`,
`chunk_rows`, `parallelism` above 1 and `partition_source_expr`. So are
`window_bounds` without `advance_watermark=False`, or with
`delete_stale_in_window`: the cursor a run computes, and the window that delete
scopes, both reach rows outside the bounds that the run never read.

```{admonition} Windows or chunks?
:class: note
`chunk_rows` reads in bounded statements too, and works for a backfill: with
`advance_watermark=False` and a `state_key` of its own, each chunk records a
resume marker under that key, a run retried after a failure resumes after the
last chunk it committed, and a finished run clears the marker, so the next run
reads the whole range again. Use one `state_key` per range: a run resumes from
whatever marker its key holds, and a marker another range left behind holds the
read to that range's bound, so it can read nothing and still succeed. What
decides between them is a cancellation. A chunk has a fixed size, so one the
standby cancels is read again, after a whole-transfer retry, at the same size,
and each cancellation spends one of `retry_max_attempts`. A window is read
again on the spot, with no retry: narrower when it was cancelled near or past
`window_target_secs`, at the same width after a short backoff when it was
cancelled well before it, as a burst of recovery conflicts cancels statements
however short. Within one `sync()` call, a whole-transfer retry
(`retry_max_attempts`) resumes the sweep after the last window whose rows
landed (see below). But a new call doesn't resume: a run that fails for good
reads its range again from the start, so keep each call's range to what you are
willing to read twice.
```

## Two timeouts, and which one you actually want

```{admonition} `statement_timeout_secs` bounds the whole transfer, not the query
:class: warning
quickhouse streams the source result set straight into the destination, so the
statement producing it stays open from the first row read to the last one
written. The server counts **read + decode + destination write + backpressure**
against `statement_timeout_secs` — it is a ceiling on the transfer, not on the
query, despite the name.

Two consequences bite in production. The failure **points at the wrong
subsystem**: a measured 0.64s source scan (EXPLAIN ANALYZE, all shared-buffer
hits) failed 9 consecutive times against a 90s ceiling because the *destination*
was throttling that day, and it failed as `57014 canceling statement due to
statement timeout` — sending an operator hunting for a slow query and a missing
index that did not exist. And **retries cannot rescue it**: every attempt
restarts from zero against the same ceiling, so a table that crosses the line
fails every attempt, on a condition that has nothing to do with the source.
```

`read_idle_timeout_secs` (new in 0.15.0) is the knob the name above suggests:
fail when **no source rows arrive** for that long.

```python
qh.sync(
    qh.Postgres(dsn, statement_timeout_secs=1800),  # guard the source database
    dst, ...,
    read_idle_timeout_secs=120,                     # detect a hung source
)
```

The timer wraps the awaits on the source stream and nothing else. Time spent
decoding, inserting, or blocked on the memory budget doesn't count toward it, so
a slow destination can't trip it — which is what makes it safe to set tightly —
while a genuinely hung source does. The resulting error is classified transient,
so `retry_max_attempts` retries the whole transfer.

Set both, and `statement_timeout_secs` goes back to meaning what it should: a
guard on the source database against a runaway scan, sized for that database
rather than for the destination's worst day.

## Safety with real, messy data

- **Atomic full refresh.** A crash mid-run never leaves the destination partial
  — the staging table is swapped in only once fully written.
- **Idempotent incremental.** Safe to re-run or retry; the cursor advances only
  on success.
- **Automatic retries.** Transient sink/write blips are retried with backoff.
  `retry_max_attempts` (default `1` = no retry) additionally re-runs the whole
  transfer on a *transient source* error — PostgreSQL hot-standby
  recovery-conflict/statement-cancel, MySQL server-gone-away/lock-wait/deadlock/
  interrupted query/`MAX_EXECUTION_TIME`. Each retry starts clean, so rows a
  failed attempt already inserted are inserted again. A windowed read is the
  exception: its retry resumes the sweep after the last window whose rows
  landed, at that window's width, under the upper watermark bound the failed
  attempt read under, and keeps writing into its staging table when it has
  one, so nothing is read or written twice. It starts clean instead when the
  retry's read differs from the failed one's (its filter, upper bound, columns
  or target), when the transfer archives (`archive=`), when the destination is
  CSV, or when the failed window had already sent rows (under memory pressure).
  Into a ClickHouse engine
  that keeps those copies (a `MergeTree` other than `ReplacingMergeTree`), an
  incremental run with retries stages each attempt and moves it into the
  destination at the end, so a failed one leaves nothing behind. Anywhere else
  a retry after a partial write raises `retried_after_partial_write` and counts
  the rows in `TransferResult.rows_written_failed_attempts`.
- **Messy data is coerced, not fatal.** MySQL zero-dates and out-of-range
  timestamps become `NULL` with a warning instead of aborting the run (see
  [Type mapping](type-mapping.md)).
- **...and since 0.15.0 those warnings are data, not just log text.** Every
  coercion quickhouse performs, plus the conditions it can only warn about
  (rows excluded forever by a NULL watermark; a permitted full-refresh shrink;
  an unclustered MERGE target), lands on `TransferResult.warnings` — see
  [Failing a run on a warning](#failing-a-run-on-a-warning) below.

(failing-a-run-on-a-warning)=
## Failing a run on a warning

Some things quickhouse detects can't be errors — the transfer succeeded, the
rows landed, and stopping would be worse than continuing. But they changed what
the destination holds, and only the caller knows whether that's acceptable.

Since 0.15.0 those reach you as data on `TransferResult.warnings`, not just as
log lines an orchestrator can't branch on:

```python
result = qh.sync(...)
for w in result.warnings:
    print(f"{w.kind} {w.column}: {w.count}")
```

To fail a run on some of them, name them in `fail_on_warnings` (0.20.7):

```python
qh.sync(..., fail_on_warnings={"collapsed_bool", "null_watermark", "coerced_decimal"})
```

The check runs inside the transfer, before each step that makes anything
permanent: before a full refresh's swap, before an incremental `MERGE` or
insert-select, before the cursor is saved, and before each `chunk_rows` chunk is
committed. Stopped before its `MERGE` or swap, the destination is untouched (or,
if the run created it, left empty). An
incremental that inserts straight into ClickHouse has written its rows, but the
cursor isn't saved, so once the cause is fixed the next run reads the same range
again (a `ReplacingMergeTree` converges on it). The error names the kind, the
column, the count and what was left in place. Kinds counted while reading, such
as `null_key`, `null_defaulted` and the `coerced_*` kinds, are checked at the
first of those steps after the read, so `fail_on_warnings={"null_key"}` stops a
full refresh before its swap and an incremental run before its `MERGE` or
cursor. An append, and a
DataFrame written straight into the destination, have nothing left to hold back
by then: they write as they read, so the check comes after the write. A warning
about the destination rather than about rows, such as those raised before
anything is written, has a `count` of 0, and the error leaves it out.

Raising on `result.warnings` after `sync()` returns can't do that. By then the
cursor is saved: the run goes red once, the orchestrator's retry starts past
the rows the warning was about, and goes green.

Each warning carries `.kind` (stable, machine-readable — match on this, never on
`.message`), `.column`, `.count`, `.sample` and `.message`, aggregated per
`(kind, column)` across the run and ordered most-affected first.

| `kind` | What happened |
| --- | --- |
| `null_watermark` | The watermark column is nullable and rows hold `NULL` there. `WHERE watermark > x` never matches `NULL`, so those rows are excluded from this and **every future** incremental run. The most dangerous one — the transfer reports success while permanently dropping rows. Also raised when an incremental read returns rows and none has a watermark: there is no cursor to save, so every run re-reads them all. And raised, with the count, for rows the run read and left out because their watermark was `NULL` where the destination's can't be, such as a `ReplacingMergeTree`'s version column: from a source with no read filter (an API, a DataFrame), or a value quickhouse couldn't read (a `coerced_date`). Those rows used to land with `1970-01-01` and lose to the row already stored (0.20.12). |
| `null_key` | Rows were left out because a `key` column was `NULL` in them. No destination can hold a `NULL` key: ClickHouse sorts and replaces rows by it, and a `NULL` never matches in a BigQuery `MERGE`, so the row would be added again on every run. `column` is the key column and `count` the rows left out; a row with several `NULL` keys counts once. A value quickhouse couldn't read there counts too, beside its `coerced_*` warning. `rows_read` includes these rows and `rows_written` doesn't, and an incremental cursor still moves past them. A database source used to fail the write with an Arrow error, and an API source stored `''` or `0`, so such rows collapsed into one (0.20.12). |
| `null_defaulted` | A column the plan makes `NOT NULL`, other than a `key` or the version watermark, was `NULL` in rows the run read, and the column type's default was written in its place: `''`, `0`, `false`, `1970-01-01`, an `Enum`'s lowest value, the zero `UUID`. Such a column is one `order_by`, `primary_key` or `not_null` names, or a ClickHouse engine's sign or version column (on BigQuery, a `REQUIRED` column quickhouse created from the same options). `column` is the destination column and `count` the rows; the message says which option made it `NOT NULL`. A value quickhouse couldn't read there counts too, beside its `coerced_*` warning. The rows are written, and an archive holds the default as written. A database source or a DataFrame used to fail the write with an Arrow error, and an API source stored the default without a word (0.20.13). |
| `collapsed_bool` | A MySQL `tinyint(1)` value outside `{0, 1}` was flattened to a boolean, losing e.g. the difference between 2 and 3. `type_overrides` can't repair it after the fact, so early detection is the only defence — see `tinyint1_as_bool=False`. |
| `coerced_decimal` | A decimal became `NULL`: it exceeded the declared `Decimal(P,S)`, or was NaN/Infinity. Silent data loss with a correct-looking row count. In a column the destination can't hold `NULL` in, the message says what happened instead: the row was left out (`null_key`, `null_watermark`), or the column type's default was written (`null_defaulted`, which counts it too). |
| `coerced_date` | A date/datetime became `NULL` — a zero-date, or a year outside ClickHouse's representable 1900–2299 window. In a column the destination can't hold `NULL` in, as for `coerced_decimal`. |
| `coerced_scalar` | An API source's scalar didn't parse as its declared type and became `NULL`. In a column the destination can't hold `NULL` in, as for `coerced_decimal`. |
| `full_refresh_shrink` | A full refresh left the destination smaller than it was, permitted by `allow_full_refresh_shrink=True`. (Without that flag the same condition is a hard error.) |
| `unclustered_merge_target` | A BigQuery `MERGE` ran against a destination not clustered by the merge key, so the key bound pruned nothing and the statement scanned the whole table. A cost problem, not a data one. |
| `watermark_not_advanced` | The `MAX(watermark)` probe found a value past the run's lower bound, yet the read returned 0 rows. The row holding that MAX matches the filter, so the cursor and the predicate disagree: the cursor may never advance again. Only raised when the probe ran. |
| `watermark_ahead_of_source` | The saved cursor (or `seed_watermark`) is past the source's `MAX(watermark)`: shifted by a time-zone conversion, seeded from another table, or the source's newest rows were deleted. Rows between the cursor's true position and the MAX may have been skipped. Raised whenever the run reads that MAX: every incremental run but a resumed `chunk_rows` read and one whose cursor comes from the rows it reads. A `source_query` that filters out the newest rows also has a MAX below a correct cursor: set `source_table` too and the cursor is checked against the unfiltered table instead, with nothing raised unless it is ahead of that as well; without it, the message names the filter as a possible cause. Either way the cursor goes back to the MAX. For a timestamp that costs a re-read at most. For an integer watermark the source's id generator (MySQL `AUTO_INCREMENT`, the PostgreSQL sequence behind a `serial` or identity column) is asked first: past the cursor, the newest rows were deleted and the move is a re-read; at or below it, the run fails with `source_key_reset` instead. When the generator can't be read (no `AUTO_INCREMENT` or sequence on the column, no `source_table`, a ClickHouse or BigQuery source, no privilege on the sequence) the cursor still goes back, and the message says a recreated table's rows up to the MAX would be skipped: name the kind in `fail_on_warnings` to stop such a run before the cursor moves. |
| `decimal_mapping_mixed` | The destination mixes exact `Decimal` and `Float64` columns that are all fed by declared-precision source decimals. ClickHouse has no arithmetic or common type across the two. |
| `shifted_timestamp` | A MySQL `TIMESTAMP` column is read in a session whose time zone isn't UTC. MySQL renders each value in that zone and quickhouse stores the wall-clock time as UTC, so every value lands shifted by the offset (the `sample`, e.g. `UTC+07:00`). Fix it with `utc_session=True` on `MySQL(...)`: see [type mapping](type-mapping.md). |
| `window_bounds_unavailable` | The read plans as a sequential scan and should have been swept in key windows, but the key-bounds probe that windowing needs failed (after retries, for a transient error), so the read ran in one pass: the long scan a hot standby tends to cancel. Set `source_table` alongside a filtered `source_query` so the bounds come from the table. |
| `null_check_skipped` | The nullable watermark's completeness count was too costly to run (see `probe_max_cost`), so the run can't say whether rows hold a `NULL` watermark. Its own kind since 0.20.7: an indexed watermark with many `NULL`s prices the count high too, and that says nothing about the read. |
| `retried_after_partial_write` | `retry_max_attempts` re-ran the transfer after an attempt that had already written `count` rows into the destination, and the retry writes them again. A `ReplacingMergeTree` collapses the copies at its next merge; an engine that keeps duplicates keeps them. |
| `storage_write_count_mismatch` | A BigQuery Storage Write stream finalized with a row count other than the rows appended to it: a retried append was duplicated, or one was lost. `count` is the difference. It fails the run before the `MERGE` or swap that would promote that staging table, and before a `chunk_rows` chunk is committed, whether or not `fail_on_warnings` names it; an append, whose rows are in the destination already, reports it. Use `write_method="insert_all"` if it recurs. |
| `unsourced_destination_column` | The existing destination has a column that no source column feeds (after `rename`/`include`/`exclude`) and that it doesn't fill itself (no `DEFAULT`; on ClickHouse, no `MATERIALIZED`, `ALIAS` or `EPHEMERAL` expression). The rows the run writes carry no value there. On ClickHouse they land with the type's default (`NULL` when `Nullable`), and in a `ReplacingMergeTree` each replaces the stored row, so a value already there is lost. On BigQuery the `MERGE` keeps it on updated rows and leaves it `NULL` on inserted ones. A full refresh rebuilds every row without it. Raised once per column before anything is written; `column` is the destination column. See [schema evolution](type-mapping.md#schema-evolution). |
| `abandoned_resume_marker` | The state key held the resume marker of an unfinished `chunk_rows` read of a different query, which this run didn't resume: resuming it read only where the two queries' ranges overlap, often nothing, and reported success. The run reads from the saved cursor instead. The other query's rows past its marker stay unread until it runs again, which matters with `advance_watermark=False`: give each backfill range its own `state_key`. |
| `dropped_source_column` | A source column (after `rename`/`include`/`exclude`) has no column in the existing ClickHouse destination, and `evolve_schema` is off, so every row the run writes leaves it out. Turning `evolve_schema` on later adds the column but leaves it `NULL` on those rows, which the cursor has passed. Raised once per column before anything is written; `column` is the source column. Not raised where the write fails instead: BigQuery, or a ClickHouse incremental run that stages. See [schema evolution](type-mapping.md#schema-evolution). |
| `recreated_destination` | The destination didn't exist, so the run created it, but its state key still held a saved cursor or a `chunk_rows` resume marker from the table it replaces, typically one dropped to change its `engine` or `order_by`. Reading past it would fill the new table with only the rows after it, so the run starts over as a first run does (`seed_watermark`/`skip_to_max` apply) and clears the old cursor, unless `advance_watermark=False`. `sample` is the old cursor: pass it as `seed_watermark` to start past it on purpose. |
| `non_replacing_incremental_target` | An incremental run with a `key` writes into an existing ClickHouse table whose engine (the `sample`) keeps every row it is sent, such as the plain `MergeTree` that `mode="full"` creates, so each changed row lands as another copy instead of replacing the old one; a run with nothing to start from (no saved cursor, `seed_watermark` or `skip_to_max`) writes the whole source again, and the message says so only then. Not raised when `engine=` names such an engine, nor for a table the run creates. Drop the table and let the next run create a `ReplacingMergeTree`. |
| `ignored_type_override` | A `type_overrides` entry names a column the existing destination already has, as another type. An override only applies when quickhouse creates the table (or adds the column with `evolve_schema`), so the column keeps its type and the run's values are converted to it. The same type spelled another way isn't reported: `Decimal(12,2)` for `Nullable(Decimal(12, 2))`, `numeric(12, 2)`, or `FLOAT64` for BigQuery's `FLOAT`. Also raised for a column `numeric_as_decimal` would type, when that setting is passed. `column` is the `type_overrides` key (or, for `numeric_as_decimal`, the destination column) and `sample` the existing type. Raised once per column before anything is written, on either destination. ALTER the column, or drop the table so the next run creates it with the override. See [schema evolution](type-mapping.md#schema-evolution). |
| `source_key_reset` | An integer watermark's saved cursor is past the source's `MAX`, and the source's id generator has handed out ids only up to the cursor or below it: the table was recreated, or its ids reset (a MySQL `AUTO_INCREMENT` or PostgreSQL sequence starting over), so ids the destination already holds are handed out again. Keeping the cursor would skip every new row up to it, and moving it back would skip the rows up to the MAX, so **the run fails** before anything is read or written, and the cursor stays where it was, whether or not `fail_on_warnings` names it. Also raised for a table recreated empty, which holds no rows yet. `sample` is the cursor. Reload the destination: drop it so the next run creates it and reads from the start, or run `mode="full"`. MySQL's counter is read with `information_schema_stats_expiry = 0`, so MySQL 8's statistics cache can't serve the old table's. |
| `parallelism_inert` | `parallelism` above 1 was asked for, but the read runs single-stream: a `source_query` hides the key column range partitioning probes and bounds, and no `partition_source_expr` names the raw key the query projects. `sample` is the `parallelism` asked for; table-level, so `column` is `None`. Project the key under a second name (`id AS id_raw`) and set `partition_source_expr="id_raw"`, or set `parallelism=1`. Not raised for a chunked or windowed read, which is single-stream by design, nor for the default `parallelism=0`, whose host-derived fan-out wasn't asked for (it only logs). PostgreSQL, MySQL and ClickHouse sources; raised at setup, before anything is read. New in 0.23.1. |

Unless you name them in `fail_on_warnings`, nothing is raised for you: these
are values, and which of them should fail a pipeline is a decision about your
data, not about quickhouse.

## Where the time actually went

`TransferResult` also breaks the run down by phase, so you can tell which
subsystem to tune instead of inferring it from job metadata afterwards:

```python
r = qh.sync(...)
print(f"read {r.read_secs:.1f}s  stage {r.stage_secs:.1f}s  promote {r.promote_secs:.1f}s")
```

- **`read_secs`** — time spent *waiting on source rows*: the awaits on the source
  stream alone, excluding decode, insert and backpressure. Summed across parallel
  readers, so with `parallelism > 1` it can legitimately exceed `stage_secs`;
  compare `read_secs / parallelism` against `stage_secs`.
- **`stage_secs`** — the streaming phase: reading, decoding and writing every row
  into the destination (or this run's staging table).
- **`promote_secs`** — what follows: the full-refresh swap, the incremental
  `MERGE` or insert-select, the window-scoped delete, the watermark persist. On a
  BigQuery destination it dominates small runs — a measured 299,540-row window
  spent 70–85% of its time in the `MERGE` and ~9% in the read — while a
  10M-row run spent most of its time in `stage_secs` (76–96 s, against an
  11–12 s `MERGE`).

If `promote_secs` dominates, tune the destination DDL (clustering, the merge
prunes above). If `read_secs / parallelism` approaches `stage_secs`, the source
query is the bottleneck.

## Watching progress and diagnosing failures

`on_progress` is a plain callback you can point at anything:

```python
qh.sync(..., on_progress=lambda p: print(f"{p.rows_written:,} @ {p.rows_per_sec:,.0f}/s"))
```

`quickhouse.progress_bar()` wraps [tqdm](https://github.com/tqdm/tqdm) for a
ready-made bar (`pip install "quickhouse[progress]"`):

```python
with qh.progress_bar() as on_progress:
    qh.sync(..., on_progress=on_progress)
```

Every `sync()` also logs each step to stderr; set
`RUST_LOG=quickhouse_core=debug` to see the actual SQL/DDL text.

When something goes wrong, `sync()` raises a `RuntimeError` written to be
actionable on its own: it names the table involved, and for a bad config or an
unmappable column it says exactly what's wrong and how to fix it (e.g. `exclude=`
the column or cast it in a `source_query`). Underlying database errors are
surfaced verbatim rather than wrapped in something generic. A `validate=`
gate's rejection is the exception the gate raised: `quickhouse.ValidationFailed`
(a `RuntimeError` subclass, with the validation `.result`) or a custom gate's
own type (see [Data quality](data-quality.md)).

Verbatim cuts both ways when those errors go to a shared log. Without a
`source_table`, the table an error names at its front is the whole
`source_query`, and a server certificate that doesn't match its host is
reported with the host name and every name on the certificate. Scrub what you
log if either is sensitive.
