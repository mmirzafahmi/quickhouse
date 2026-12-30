# Changelog

All notable changes to **quickhouse** are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
While quickhouse is pre-1.0 the public API may change between minor versions;
any breaking change is called out explicitly.

## [Unreleased]

## [0.25.1] — 2026-12-29

### Added
- **`benchmarks/compare/`** times quickhouse against Sling and dlt on the same
  source rows, into ClickHouse and BigQuery, and `quickhouse.read()` against
  ConnectorX. Each timed ClickHouse run writes to a fresh, already filled table
  and is marked failed if ClickHouse dropped any insert as a duplicate. It has no
  published results yet: the figures on the benchmark page came from earlier
  scripts.

### Performance
- **gzip output is about twice as fast.** The gzip backend is now `zlib-rs`
  instead of `miniz_oxide`; both are pure Rust. Measured on a 1.5M-row Arrow
  table, median of three runs: `Csv(compression="gzip")` went from 10.1s to
  5.4s with files the same size, and `ClickHouse(compression="gzip")` from
  14.4s to 6.7s with inserts about 7% larger. `"zstd"` remains the default and
  the better choice for ClickHouse.

### Documentation
- The ClickHouse insert compression speeds are measured again, on quickhouse's
  own encoders and current column types. The old gzip figure came from Python's
  zlib, not the encoder quickhouse used. gzip is now about four times slower
  than zstd, not ten, and no longer compresses better, so the advice to avoid it
  stands. The speeds for zstd and lz4 are lower than before because the machine
  was busier, not because they got slower.
- The landing page's full-refresh and quality-gate examples now pass `mode=`,
  required since 0.15.0. As printed, both failed with `sync() requires mode=`.
- The README suggests pinning `quickhouse~=0.25.0` instead of `~=0.7`, which
  accepted every later 0.x release, breaking ones included.
- The speed claims now lead with the BigQuery result against Sling (2.5–3.2×).
  The ClickHouse timings are marked provisional, because ClickHouse Cloud may
  have dropped the benchmark's repeated insert blocks, and the dlt timings are
  labelled as its plain Python path.
- `BigQuery(write_method="storage_write")` is no longer listed as experimental.
  It has been the default since 0.14.0.
- The README no longer says a table can't be read back into a DataFrame:
  `quickhouse.read()` does that since 0.23.0.

## [0.25.0] — 2026-12-24

### Added
- **`Postgres(require_tls=True)`** fails instead of connecting in plaintext when
  the server declines TLS, as `sslmode=require` in a DSN does. The discrete
  `host`/`user`/`password` fields had no way to ask for that: they always used
  `prefer`, which falls back. It outranks an `sslmode` in the DSN. The default
  is unchanged.

### Changed
- The GitHub Actions workflows, the one that publishes the package included,
  pin every action to a commit instead of a tag. Dependabot keeps them current.

## [0.24.2] — 2026-12-24

### Security
- **A secret in a URL no longer reaches errors, logs, `repr()` or the state
  table.** An `HttpApi` or `ClickHouse` URL can hold one in a query value
  (`?api_key=...`) or a login (`https://user:password@host`).
  - Errors and log lines about a failed request name only the server.
  - `repr()` shows `***` for the login and for each query value other than
    `{from}`, `{to}` and `{id}`.
  - Without a `state_id`, an `HttpApi` cursor was saved under the whole URL. A
    URL with something to hide is now saved masked, with a hash that tells two
    such URLs apart. Any other URL keeps its key.

  **After upgrading,** the first run finds the position saved under the old
  key, carries on from it and logs a warning. The old row stays, and still
  holds the URL: delete it once that run has succeeded, and replace the secret.
  "Any other API: HttpApi" in the HTTP APIs tutorial has the SQL.

  A secret in the path (`/bot<token>/`) can't be recognised: errors leave the
  path out, but `repr()` and the saved key still show it. Use a header, or set
  `state_id`.
- **A `FanOut` id can no longer change the request it is put in.** `{id}` was
  replaced as is, so an id read from a table that held `/`, `?`, `&` or `"`
  could reach another path, parameter or host. An id is now percent-encoded in
  the `url` and in a form body, and escaped in a JSON body. The ids `.` and
  `..` are refused in a `url`.

  **This changes what is sent for some ids:** `a/b` is now sent as `a%2Fb`, and
  an id you encoded yourself is encoded twice, so give the ids as they are.
  Ids made of letters, digits, `-`, `.`, `_` and `~` are sent as before.

## [0.24.1] — 2026-12-23

### Added
- **`benchmarks/bench_pg_table.py`** times a real PostgreSQL table into
  ClickHouse. Unlike `bench_transfer.py` it seeds nothing, so it can point at a
  read replica: it reads the last `--rows` rows by `id`, fully refreshes a
  scratch `bench_<table>` `--runs` times, prints wall clock and the read, stage
  and promote split per run plus the median, and drops the table at the end.
  Run it once per build to compare `main` against a branch.

### Security
- **Credentials no longer follow a redirect to another server.** When a server
  answered with a redirect to another host, `ClickHouse` (as a source or a
  destination) sent it `X-ClickHouse-User`, `X-ClickHouse-Key` and the query,
  `CleverTap` its account id and passcode, and `HttpApi` its custom headers
  (`X-Api-Key`, say). Only `Authorization` was left out. These three now follow
  a redirect only on the same scheme, host and port, or from `http` to `https`
  on the same host with default ports. Any other redirect fails the run, naming
  the server it pointed to.

  **This changes what an `HttpApi` can read:** an endpoint that redirects to
  another host, such as a download link on object storage, now fails instead of
  being followed. Use the final address as the `url`.

### Changed
- The CleverTap test fixtures hold the structure of a response, with a
  placeholder for every value in a record. `capture.py` writes nothing else, and
  a test checks the committed files.

## [0.24.0] — 2026-12-22

### Added
- **`HttpApi` covers APIs with one endpoint per id, page numbers, a range cap,
  a rate firewall and signed requests.** Six new options, none of which
  changes a default (#67):
  - `fan_out=qh.FanOut(ids=[...] | ids_query="...", as_column=...,
    max_workers=4, retry_failed=False)` requests the endpoint once per id,
    with `{id}` in the URL or body. `ids_query` runs against the destination
    (ClickHouse or BigQuery). `as_column` writes each record's id into a
    declared column. A failed id fails the run and names the id and window;
    `retry_failed=True` retries failed ids once more after the others, and
    reports any still failing as `incomplete_export`.
  - `page=qh.PageParams(page="page", size="limit", size_value=100, start=1)`
    and `offset=qh.OffsetParams(offset="offset", size="limit",
    size_value=100)`: pagination driven by the request. Both stop on an empty
    or short page, never on a `total` field, and a page identical to an
    earlier one stops paging with `incomplete_export`.
  - `window_days=N` splits the run's `[from, to]` into requests of at most N
    days each, both ends inclusive.
  - `max_requests_per_second` caps the request rate across every worker of
    the transfer.
  - `retry=qh.RetryPolicy(attempts=4, statuses=[...], body_contains={...},
    block_page=qh.BlockPage(...))`. `statuses` replaces the default set (`429`
    and `5xx`). `body_contains` retries a response whose body contains a given
    text, `200` included. `block_page` treats a matching response, by default
    an HTML `403`, as a firewall block: every request of the transfer pauses
    `pause_secs` without using up its attempts, and the run fails once the
    pauses pass `pause_budget_secs`.
  - `auth=callable(method, path_and_query, date) -> dict` computes headers for
    every request, for HMAC signing or a refreshed token. quickhouse sends the
    `Date` header it passed unless the callable returns one.

  Each id and window is one request chain, followed through its pages, and its
  records are written only once every page is read: a chain that fails leaves
  nothing behind. Chains run concurrently and hand their records to the
  writer as they finish, so memory is bounded by the chains in flight rather
  than by the whole window.

### Changed
- **Wheels are built from a committed `Cargo.lock`.** CI and the release
  builds run with `--locked`, so a wheel contains exactly the Rust dependency
  versions CI tested, and the sdist carries the same lockfile. Dependencies
  were updated to their latest compatible versions; rustls stays at 0.23.49,
  with the `ring` crypto provider.

## [0.23.1] — 2026-12-22

### Changed — please read before upgrading
- **`HttpApi` fails a run when a JSON response has nothing at `records_path`.**
  Such a page used to read as zero records, with no warning. Vendors answer
  `200` with an error body, such as
  `{"errors": ["Undefined property: stdClass::$data"]}`, and in
  `mode="incremental"` that empty read still saved the window end as the
  watermark. The next run started there, so the window the error hid was never
  requested again; in `mode="full"`, a first load created an empty table and
  reported success. The run now fails with a message that names the path and
  quotes the start of the body, as a non-2xx response already did, and saves
  no watermark. A path that resolves to `[]` or `null` is still a genuinely
  empty page. For an API that leaves the key out when it has nothing to
  return, set `allow_missing_records_path=True`: the page then reads as empty
  and raises an `incomplete_export` warning, which `fail_on_warnings` can act
  on before the watermark moves. (#66)

### Fixed
- **`HttpApi` pagination that stops advancing is reported, and a page served
  twice is no longer added twice.** When a response's next cursor repeated
  one already sent, pagination stopped silently, after the repeated page's
  records had been appended again: two records came back as `rows_read=4`. A
  page byte-identical to an earlier one is now dropped, and a repeated cursor
  (also one further back, `A → B → A`) stops pagination with an
  `incomplete_export` warning, since a stuck paginator usually means pages
  were skipped. (#66)
- **Builds against rustls 0.23.49.** That release deprecates
  `ClientConfig::builder()`, which the PostgreSQL TLS setup called; it now
  passes the process's crypto provider explicitly, with the same
  configuration.

### Added
- **A new warning kind, `parallelism_inert`.** With a `source_query`,
  `parallelism` above 1 reads single-stream unless `partition_source_expr`
  names the raw key column the query projects. That was by design, but the
  only sign was an INFO log line, so a caller who asked for a parallel read
  got a single stream with nothing on `TransferResult.warnings`. It is now a
  `TransferWarning` (`sample` is the `parallelism` asked for), logged at WARN,
  so `fail_on_warnings=["parallelism_inert"]` can turn it into an error. It
  is not raised for a chunked or windowed read, which is single-stream by
  design, nor for the default `parallelism=0`, whose host-derived fan-out
  nobody asked for (that still only logs). Applies to `sync()` and `read()`.
  (#64)

## [0.23.0] — 2026-12-07

### Added
- **`lookback_ids`: an overlap re-read for an integer watermark.** An
  incremental run reads `id > cursor AND id <= MAX`, then saves the MAX as the
  cursor. An auto-increment id is handed out at insert but visible only at
  commit, so a row whose id is below that MAX but whose transaction committed
  after the run read was skipped for good. `lookback_seconds` already re-reads
  such a margin for a date or timestamp watermark, but was refused for an
  integer one. Now `lookback_ids=N` moves an integer watermark's lower bound
  to `cursor - N` (saturating at the column type's minimum), so the ids handed
  out up to `N` below the cursor are read again on every run and replaced by
  the key merge. Size it to at least the ids handed out during the longest
  write transaction. It takes what `lookback_seconds` takes: incremental mode,
  `key` or `order_by`, and no API or DataFrame source; it needs an integer
  watermark, and the two lookbacks are mutually exclusive. Like
  `lookback_seconds`, it lets a run whose `MAX` probe is too costly take its
  cursor from the rows read; a read of several statements moves that cursor
  back by `N`.
- **`quickhouse.read(source, *, source_table=None, source_query=None, ...)`
  reads a source into a `pyarrow.Table`, with no destination.** Every source
  works (PostgreSQL, MySQL, ClickHouse, BigQuery, CleverTap, AppsFlyer,
  HttpApi), through the same engine as `sync()`: it is a full-refresh transfer
  into memory, so parallel range partitions, `column_transforms`,
  `include`/`exclude`/`rename`, `numeric_as_decimal`, `retry_max_attempts`,
  `fail_on_warnings` and `on_progress` work as they do there.
  `return_result=True` returns `(table, TransferResult)`. A read that matches
  no rows returns an empty table with the planned schema. A single-stream
  read keeps the order the source sends (so an `ORDER BY` in `source_query`
  holds); a parallel read's partitions interleave. The columns keep
  the Arrow types the decoders produce and the source's nullability.
  `type_overrides` changes a decimal's precision and scale or a timestamp's
  time zone; an override that wouldn't change the Arrow type is refused rather
  than ignored. The options that shape a destination (`mode`, `watermark`,
  `key`, `validate`, `chunk_rows`, the windowed-read options, ...) are not
  parameters. The whole result is held in memory, outside the
  `max_memory_bytes` budget. Needs pyarrow: `pip install 'quickhouse[arrow]'`
  (a new extra). In Rust, `read_blocking` and a `DestinationConfig::Memory`
  destination (`MemorySink`) back it. See the new guide page "Read into Arrow,
  pandas or Polars".

## [0.22.0] — 2026-12-02

### Fixed
- **A burst of hot-standby recovery conflicts no longer sizes a windowed read
  down to its floor and fails it.** A standby replaying a conflicting WAL
  record cancels every statement running at that moment, however short
  (`40001 canceling statement due to conflict with recovery`, or a `FATAL`
  40001 that closes the connection). The sweep halved its window on every
  such cancel: a burst of ~24 in 3 seconds took an 872k-key window to its
  floor, and the next cancel there failed the transfer. Now a window cancelled
  in under a quarter of `window_target_secs` is read again at the same width;
  one cancelled near or past the target is still halved, which is what a
  window too wide for the standby gets. Every cancelled window waits before
  it is read again (0.5 s, doubling with each cancel in a row, up to 5 s), so
  the retry doesn't land in the same burst. A window still cancelled quickly
  after 3 such retries is halved after all, and at the floor a window is read
  again up to 5 times before the transfer fails. (#59)
- **A retried windowed read resumes where the failed attempt stopped, instead
  of starting the sweep over at the minimum key.** `retry_max_attempts`
  re-ran the whole transfer, so a sweep that failed at key 127M of 160M read
  those 127M keys again, and one with a failure every hour never finished.
  Now a failing sweep first lands the rows of every window it finished, and
  the retry resumes after them, at the width the last finished window left,
  under the upper watermark bound the failed attempt read under (the cursor is
  still saved only on success). A staged run (BigQuery, or a ClickHouse
  `MergeTree` that keeps duplicates, a `validate=` gate,
  `delete_stale_in_window`) keeps its staging table across the attempts and
  promotes it once; a `ReplacingMergeTree` keeps the rows already inserted, so
  `rows_written_failed_attempts` and `retried_after_partial_write` no longer
  count them. `rows_written` counts every row the run wrote. A retry starts
  clean, as before, when its read differs from the failed attempt's (its
  filter, upper bound, columns or target), with `archive=` (the failed
  attempt's files are aborted), into a CSV destination, or when the failed
  window had already sent rows under memory pressure. This holds within one
  `sync()` call: a new call still reads the range from the start (persisting
  the resume point across calls isn't done). (#60)
- **An incremental run with an integer watermark no longer skips the rows of
  a source table recreated under the same name.** When the table's ids
  started over (a MySQL `AUTO_INCREMENT` or PostgreSQL sequence back at 1),
  the source's `MAX` fell below the saved cursor, and the run moved the
  cursor back to that `MAX`, with a `watermark_ahead_of_source` warning that
  called the move "a re-read at most". It was not: every id from the new
  table's first one up to its `MAX` was a row never read, and it was skipped
  for good (in production, 495,172 rows). Before moving an integer cursor
  back, the run now asks the source's id generator why the `MAX` fell: MySQL's
  `information_schema.TABLES.AUTO_INCREMENT` (read with
  `information_schema_stats_expiry = 0`, so MySQL 8's statistics cache can't
  serve the dropped table's counter; MySQL 5.7 and MariaDB have no such cache),
  or PostgreSQL's sequence behind a `serial` or identity column
  (`pg_get_serial_sequence`, `pg_sequence_last_value`). If it has handed out
  ids past the cursor, the newest rows were deleted, and the cursor moves back
  as before, the warning now saying so. If not, the run fails before anything
  is read or written, with a new kind, **`source_key_reset`**, whatever
  `fail_on_warnings` says, and the cursor stays where it was: neither keeping
  it nor moving it back is safe while the destination holds the old table's
  rows under the same keys. Reload the destination (drop it, or run
  `mode="full"`). A table recreated empty fails the same way. When the
  generator can't be read (a column with no `AUTO_INCREMENT` or sequence, a
  `source_query` with no `source_table`, `watermark_source_expr`, a ClickHouse
  or BigQuery source, no privilege on the sequence), the cursor still moves
  back, and `watermark_ahead_of_source` says that a recreated table's rows up
  to the `MAX` would be skipped: name it in `fail_on_warnings` to stop such a
  run. Timestamp watermarks are unchanged. The check runs whenever the `MAX`
  is read, including when the planner's estimate failed or priced the probe
  out. (#58)
- **A decimal override for an existing BigQuery `FLOAT` column no longer
  fails the run with Storage Write.** A `type_overrides` entry such as
  `{"amount": "NUMERIC"}`, or `numeric_as_decimal`, for a column the table
  already has as `FLOAT` had the column read as a decimal, which Storage Write
  sends as a proto `string`, and BigQuery refused it after the read: `The proto
  field mismatched with BigQuery field ... the proto field type string,
  BigQuery field type FLOAT`. `write_method="insert_all"` converted it, as the
  docs say an existing column's values are. The column is now planned as the
  `FLOAT` it is, as a declared decimal with no override already was, so the
  values convert before the write on both write methods, and the run raises
  `ignored_type_override` as before. A `NUMERIC`, `BIGNUMERIC` or `STRING`
  column still takes the decimal. Database, BigQuery and API sources. (#57)

## [0.21.0] — 2026-10-26

### Added
- **A CSV destination: `quickhouse.Csv(path, *, delimiter=",", header=True,
  compression=None, max_rows_per_file=1_000_000)`.** Every source writes into
  it with the same `sync()` (and `from_pandas()`, and the CLI's `[target]
  type = "csv"`). Each table is a folder on a local path,
  `<path>/<dest_table>/`, of part files named `part-<run_id>-<n>.csv` (or
  `.csv.gz` with `compression="gzip"`), each with its own header row, plus a
  `_quickhouse_manifest.json` that lists the columns, the format and each
  part's rows. A part closes every `max_rows_per_file` rows, and a parallel
  read writes at least one part per partition. `mode="full"` writes the parts
  into a staging folder and swaps it into place (one
  `renameat2(RENAME_EXCHANGE)` on Linux, two renames elsewhere), deleting the
  old folder; `mode="append"` stages its parts the same way and moves them in
  once every row is read. A run that fails leaves the table as it was and no
  parts behind. An append with `watermark=` keeps its cursor in
  `<path>/_quickhouse_state.json`, keyed by `state_key` and `dest_table` like
  the state table, so a database source can append only the rows past it
  (a row whose watermark is NULL is left out, with `null_watermark`, since no
  cursor can hold it); `state_keys()` lists it. The text is UTF-8 with RFC 4180 quoting: a NULL is
  an empty field and an empty string `""`, dates are `YYYY-MM-DD`, timestamps
  ISO 8601 (UTC with `Z` when timezone-aware, no offset when naive), decimals
  exact, booleans `true`/`false`, binary base64. `mode="incremental"` is
  refused before anything runs (CSV can't update rows; the error points at
  `mode="append"` with a `watermark`), and so are the options that can't apply:
  `engine`, `order_by`, `partition_by`, `primary_key`, `not_null`, the
  `merge_prune_*` options, `delete_stale_in_window`, `type_overrides`,
  `evolve_schema` and `validate=`. An append whose columns or format differ
  from the folder's is refused, naming the difference. Nothing is NOT NULL on
  a CSV destination, so a NULL `key` is written as an empty field rather than
  left out. `reconcile_keys()` and `reconcile_values()` refuse it. New in
  0.21.0. (#54)

## [0.20.13] — 2026-10-26

### Changed — please read before upgrading
- **A NULL in an `order_by`, `primary_key` or `not_null` column is written as
  the column type's default, and counted in a new warning, `null_defaulted`,
  on every source.** Such a column can't be NULL at the destination:
  ClickHouse doesn't allow NULL in a sorting key, nor in an engine's sign or
  version column, and quickhouse creates these columns `REQUIRED` on
  BigQuery. A database source (PostgreSQL, MySQL, ClickHouse, BigQuery) that
  read a NULL there failed the write partway, with Arrow's `Column 'grp' is
  declared as non-nullable but contains null values` (a ClickHouse source:
  `Code: 349 ... Cannot convert NULL value to non-Nullable type`), which named
  neither the option nor a fix; a DataFrame failed the same way, and so did a
  value a decoder couldn't read there, such as a MySQL zero-date. Unlike a
  NULL key (#49), such a row can be stored meaningfully, so every source now
  writes it, in every mode, with the column type's default in place of the
  NULL: `''`, `0`, `false`, `1970-01-01` for a date or timestamp, zero for a
  decimal, an `Enum`'s lowest value, the zero `UUID`. `null_defaulted` names
  the destination column, with `count` the rows, and says which option made
  it NOT NULL; it is raised once per column per run. A column that is also a
  `key`, or the watermark of a `ReplacingMergeTree`, is still left out and
  counted once, in `null_key` or `null_watermark`. `rows_written` includes
  these rows, and an `archive` holds the default as written.
  `fail_on_warnings={"null_defaulted"}` stops the run where it stops one on
  `null_key`: a full refresh before its swap, an incremental run before its
  `MERGE` or its cursor, a `chunk_rows` read before the chunk is committed. A
  run that failed with the Arrow error now succeeds: name `null_defaulted` in
  `fail_on_warnings` to keep it failing. quickhouse fills the default itself
  rather than leave it to ClickHouse's `input_format_null_as_default`, which
  for an Arrow insert reads `''` into an `Enum`, `UUID` or IP column and fails
  the insert, so a column `DEFAULT` expression on an existing table isn't
  used, and a caller's `settings` don't change what is stored. (#53)

### Fixed
- **An API source's NULL in an `order_by`, `primary_key` or `not_null` column
  is reported.** `HttpApi`, `CleverTap` and `AppsFlyer` already stored the
  type's default there on ClickHouse, which filled it in, but a record that
  simply lacked the field raised no warning: `rows_written=3, warnings []`
  for a row that landed with `''`. `null_defaulted` counts it now, as on
  every source. A text column quickhouse plans as an `Enum`, a `UUID` or an
  IP address (a ClickHouse source's column, or `type_overrides`) gets that
  type's own default, where ClickHouse's `''` failed the insert. (#53)
- **`coerced_date`, `coerced_decimal` and `coerced_scalar` point at
  `null_defaulted`.** A value the decoder couldn't read in such a column is
  counted by its `coerced_*` kind and by `null_defaulted`. The `coerced_*`
  message names the default written and leaves why to `null_defaulted`, whose
  message points back at the `coerced_*` warning, rather than both
  explaining it. (#53)
- **`numeric_as_decimal` on an existing table says when it is ignored.** It
  only types a column quickhouse creates, so on a table that already held an
  unconstrained `numeric` as `Float64`, `numeric_as_decimal="Decimal(38, 9)"`
  left the column `Nullable(Float64)` and the run's warnings empty. It now
  raises `ignored_type_override` for each column it would have typed whose
  existing type differs, before anything is written, with `column` the
  destination column and `sample` its type. It is raised only when the
  setting is passed, so a `Float64` column kept under the default mapping
  stays quiet, and not for a column `type_overrides` names, whose own entry
  is checked as before. On BigQuery the type compared is the one the setting
  creates (`NUMERIC`). The message suggests pinning the column's type with
  `type_overrides`, which keeps the setting for the other columns. (#52)

## [0.20.12] — 2026-10-25

### Changed — please read before upgrading
- **A row with a NULL `key` is left out and counted in a new warning,
  `null_key`, on every source.** No destination can hold a NULL key:
  ClickHouse doesn't allow NULL in a sorting key, and in a BigQuery `MERGE` a
  NULL key never matches, so the row would be inserted again on every run. A
  database source (PostgreSQL, MySQL, ClickHouse, BigQuery) with a nullable
  key column failed the write partway, with Arrow's `Column 'code' is
  declared as non-nullable but contains null values`, which named neither
  `key` nor a fix; a DataFrame failed the same way. An API source (`HttpApi`,
  `CleverTap`, `AppsFlyer`) stored the type's default instead (`''`, or `0`
  for an INTEGER key that didn't parse), with no warning, so such records
  shared one key and collapsed into one row. Every source now leaves the row
  out, in every mode, and raises `null_key` naming the key column (as `key`
  names it), with `count` the rows left out; a row with several NULL keys
  counts once. `rows_read` includes them and `rows_written` doesn't, an
  `archive` doesn't hold them either, and an incremental cursor moves past
  them, as a cursor taken from the source's `MAX` always did.
  `fail_on_warnings={"null_key"}` stops the run at the first step that would
  make anything permanent after the read: a full refresh before its swap, an
  incremental run before its `MERGE` or its cursor, a `chunk_rows` read
  before the chunk is committed. A run that failed with the Arrow error now
  succeeds, without those rows: name `null_key` in `fail_on_warnings` to keep
  it failing. A DataFrame's incremental de-duplication on `key` leaves rows
  with a NULL key alone, so `null_key` counts each of them. (#49, #45)
- **A ClickHouse `source_table` whose engine merges rows is read with
  `FINAL`.** A `ReplacingMergeTree` (every table quickhouse creates for an
  incremental sync is one), `CollapsingMergeTree`,
  `VersionedCollapsingMergeTree`, `SummingMergeTree` or `AggregatingMergeTree`,
  `Replicated*` forms included, keeps old versions of a row until a background
  merge removes them, and quickhouse copied those too: a full copy of 10 keys
  with 2 unmerged versions wrote 12 rows into a `MergeTree`, where they never
  collapse. The engine is now read from `system.tables`, and every read of such
  a table adds `FINAL`: the one-stream read, each parallel range, each
  `chunk_rows` chunk and an incremental read. The run logs it, naming the
  engine. **What it costs:** ClickHouse merges the versions as it reads, so a
  read uses more CPU and memory and takes longer. A filter on a column outside
  the sorting key, such as an incremental `watermark` or a `chunk_rows` key,
  no longer narrows what is merged: ClickHouse applies it after the merge
  (checked on 24.8), so each incremental read merges the whole table, less what
  the primary key and partition pruning leave out. **To keep the old
  behaviour**, pass `final=False` to the source's `ClickHouse(...)`. A
  `source_query` is still sent as written, so put `FINAL` in it yourself. (#39)
- **A parallel range read of a table read with `FINAL` splits on its sorting
  key.** Every version of a row shares its sorting-key values, so a range over
  a sorting-key column holds them all, and one over the sorting key's first
  column reads and merges only its own slice. A range over any other column
  would merge the whole table once per range. When `partition_column` (or the
  first `key`) is outside the sorting key, the read now splits on the sorting
  key's first column instead, or runs in one stream when that column isn't an
  integer, and logs which. (#39)

### Added
- **A warning for a `type_overrides` entry an existing table ignores:
  `ignored_type_override`.** `type_overrides` only applies when quickhouse
  creates the table, or adds the column with `evolve_schema`, so an entry
  naming a column the existing destination already has, as another type, did
  nothing, and the run said nothing: `type_overrides={"amount": "Decimal(12, 2)"}`
  left a `Nullable(Decimal(38, 9))` column as it was, with `warnings` empty.
  The run now raises the warning once per such column, before anything is
  written, naming the column, its type (also the `sample`) and the override,
  so `fail_on_warnings={"ignored_type_override"}` stops it with the
  destination untouched. `column` is the `type_overrides` key. The same type
  spelled another way isn't reported: spaces and a `Nullable(...)` wrapper
  don't count, ClickHouse resolves an alias such as `numeric(12, 2)` or
  `Decimal64(2)` when the spellings still differ (one query, made only then),
  and BigQuery's `INT64`/`INTEGER`, `FLOAT64`/`FLOAT`, `BOOL`/`BOOLEAN` and
  `DECIMAL`/`NUMERIC` count as the same. Both destinations, and every source:
  database, BigQuery, API and DataFrame. The declared types of an API source,
  which quickhouse passes to a BigQuery destination as overrides of its own,
  aren't checked. It costs one query against the destination's metadata per
  run that passes `type_overrides`. (#50)
- **`ClickHouse(final=...)`** chooses whether a source's reads of
  `source_table` add `FINAL`: `None` (the default) by the table's engine, as
  above; `True` always, for a `Distributed` table or a materialized view,
  whose own engine doesn't merge rows but whose underlying table does; `False`
  never. ClickHouse refuses `FINAL` on a plain `MergeTree` (`ILLEGAL_FINAL`),
  so `final=True` there stops the run before anything is written, with an
  error naming `final=True`. Ignored when the descriptor is a destination.
  (#39)

### Fixed
- **A NULL watermark is left out of a `ReplacingMergeTree`, as on a database
  source, instead of landing as `1970-01-01`.** The watermark is a
  `ReplacingMergeTree`'s version column, which can't be NULL. An API source's
  watermark that was missing, or that couldn't be read (a 12-digit number, a
  year past 2299), landed as `1970-01-01 00:00:00`, so a newer version of a
  row lost to the one already stored, with only a `coerced_date` warning that
  said the value was "coerced to NULL" and no `null_watermark`. A database
  source's read already leaves NULL watermarks out; a value its decoder
  couldn't read (a MySQL zero-date) failed the insert with an Arrow error.
  Every source now leaves those rows out and reports them in
  `null_watermark`, with `count` the rows. Where the destination's watermark
  can hold NULL (BigQuery, or a ClickHouse table whose version column isn't
  the watermark), the row still lands with a NULL there. (#49)
- **A ClickHouse source with a nullable watermark reads into a
  `ReplacingMergeTree`.** The read casts each column to its destination type,
  and ClickHouse evaluates that cast on rows the `IS NOT NULL` filter goes on
  to drop, so a NULL watermark failed the whole read with
  `Code: 349 CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN`, as did a NULL in a
  nullable key column. The cast keeps NULL in those two columns now; the
  filter leaves the NULL-watermark rows out, `null_watermark` counts them as
  before, and a NULL key is left out with `null_key`. (#49)
- **`coerced_date`, `coerced_decimal` and `coerced_scalar` say what became of
  the value.** They said the value was "coerced to NULL" even where the row
  was then left out, or, from an API source into a ClickHouse column that
  can't be NULL (an `order_by` column, say), where ClickHouse stored the
  column's default instead. The message now says the row was left out (and
  which warning counts it), or that the default was stored. A refused full
  refresh, and the `full_refresh_shrink` warning, also say how many rows the
  run left out for a NULL key or watermark, since those count as lost
  there. (#49)
- **A `fail_on_warnings` error no longer says `(count 0)`.** A warning about
  the destination rather than about rows, such as `recreated_destination`,
  `dropped_source_column` or `non_replacing_incremental_target`, is raised
  before anything is written and has no row count, so its `count` is 0, and
  the error read `fail_on_warnings: recreated_destination (count 0) stopped
  the run`. The error now leaves a count of 0 out. `count` itself is
  unchanged, and is documented as 0 for such warnings. `dropped_source_column`
  stays at 0 as well: the rows written without the column are known only
  after the check that can stop the run. (#50)
- **`non_replacing_incremental_target` says a run writes the whole source only
  when it does.** Its message said that a first run, with no cursor yet,
  writes the whole source again, including on a first run with
  `skip_to_max=True` or `seed_watermark`, which starts past the rows already
  there: with `skip_to_max=True` that run wrote 0 rows. The clause is now
  there only when the run reads from the start, with no saved cursor, no
  `chunk_rows` resume marker and no seed. (#50)
- **A ClickHouse source's incremental cursor comes from the rows it read.** The
  `MAX(watermark)` probe that sets the read's upper bound and the next cursor
  is read with `FINAL` too. Read as stored, it could come from a version a
  newer one had replaced: a stale version with a later watermark moved the
  cursor past every row the run read, and a row written afterwards between the
  two was skipped. The count behind the `null_watermark` warning counts the
  merged rows the same way, and asks for `FINAL` only when the stored count
  isn't 0. (#39)
- **`reconcile_keys()` finds a key a ClickHouse source deleted through its
  engine.** A `CollapsingMergeTree` cancel row or a
  `ReplacingMergeTree(ver, is_deleted)` delete removes a key only from the
  merged rows, and the source's keys were read as stored, so such a key was
  never reported as an orphan. They are read with `FINAL` by the same rule.
  `reconcile_values()` already read a merging source table with `FINAL`; it now
  follows the source's `final=` too. (#39)

### Documentation
- **ClickHouse sources.** The source guide and the tutorials described a table
  read without `FINAL` and the `source_query="SELECT * FROM t FINAL"`
  workaround. They now describe `final=`, its cost and the range-read
  choice. (#39)

## [0.20.11] — 2026-10-25

### Changed — please read before upgrading
- **A `key` that names no destination column is a config error.** `key` takes
  destination names, after `rename`, `include` and `exclude`. A source name
  that `rename` changes, a column left out, or a typo reached the DDL and
  failed there with ClickHouse's `Missing columns: 'id' ... (UNKNOWN_IDENTIFIER)`,
  which named neither the argument nor the rename. The run now stops before
  anything is read or written, naming the column, the rename that changed it
  (or that `include`/`exclude` left it out), and the columns the transfer
  writes. Both destinations; BigQuery column names compare case-insensitively.
  A run that got past such a key before, because nothing it did used the key
  (a ClickHouse destination that already existed, or one created with an
  explicit `order_by`), now fails with this error: fix the key. (#45)

### Fixed
- **A BigQuery table quickhouse creates for an incremental sync is clustered by
  `key` first.** The generated clustering put `order_by` before `key`, so with
  `order_by=["created_at"], key=["id"]` the table was clustered
  `(created_at, id)`. The `MERGE`'s key bound only prunes when the key leads
  the clustering, so every merge into it scanned the whole table, and
  quickhouse raised `unclustered_merge_target` against a table it had created
  itself. An incremental table is now clustered by `key`, then the `order_by`
  columns not already in it, still at most 4 columns. A full refresh or an
  append runs no `MERGE`, so `order_by` keeps the lead there. Partitioning is
  unchanged, so a `merge_prune_partition_by` window on the partition column
  prunes as before. Only tables quickhouse creates from now on are affected:
  an existing table keeps its clustering, and quickhouse doesn't alter it.
  One clustered `(order_by, key)` keeps raising `unclustered_merge_target`
  until it is recreated or its clustering is changed in BigQuery. (#44)
- **Python reprs read like Python.** `repr(TransferResult)` showed
  `new_watermark=Some("2026-10-23 17:09:09.692213+00")` and
  `repr(TransferWarning)` `column=Some("priority")`, Rust's formatting of an
  optional string, though the attributes are a plain `str` or `None`. Every
  repr now quotes its strings as Python's `repr()` does and writes a missing
  one as `None`: `TransferResult`, `TransferWarning`, `StagedInfo`,
  `ColumnDrift`, `StateKey`, and the `BigQuery`, `ClickHouse`, `CleverTap`,
  `AppsFlyer`, `HttpApi`, `S3Archive` and `GcsArchive` descriptors. (#45)
- **A typo in the CLI's `[sync]` table is a one-line error.** `keys = ["id"]`
  ended in `TypeError: sync() got an unexpected keyword argument 'keys'` and a
  traceback, while a typo in `[source]` or `[target]` got a one-line error. An
  unknown key now stops the job before `sync()` is called, naming it and the
  closest key `sync()` takes: `[sync] config error: unknown key 'keys' (did you
  mean 'key'?)`. A value of the wrong type (`key = "id"`) gets
  `[sync] config error: ...` instead of a traceback, too. (#45)
- **The CLI names an unset `${VAR}` instead of running with it.**
  `os.path.expandvars` leaves an unset variable as literal text, so
  `dsn = "${PG_DSN}"` with `PG_DSN` unset failed later as
  `postgres error: invalid connection string: unexpected EOF`. A job that uses
  an unset `${VAR}` now stops before anything runs, listing each one and
  where it is (`PG_DSN ([source] dsn)`). An unset bare `$NAME` still stays as
  written, since it can be text: a `$1` placeholder, or a `$` in a
  password. (#45)
- **A `fail_on_warnings` stop no longer calls a table the run created
  untouched.** A full refresh or a staged incremental run into a destination
  that didn't exist creates it, empty, before it reads, so a run stopped at
  the swap or the merge left that table behind while the error said "The
  destination is untouched". It now says the destination this run created is
  left empty. (#45)
- **`reconcile_keys()` refuses a BigQuery or API source before it reads the
  destination.** It read the destination first, so with the destination table
  missing it failed with ClickHouse's `Unknown table expression identifier`
  instead of saying it doesn't support the source. (#45)
- **An `HttpApi` CSV error names the HTTP source, not AppsFlyer.** The CSV
  parser is shared with the AppsFlyer source, and its errors said
  `which the AppsFlyer report doesn't have` for an `HttpApi` too. They now
  name the source: `which the HTTP CSV doesn't have`. (#45)
- **`S3Archive` and `GcsArchive` check `compression` when they are built.**
  `S3Archive(compression="lz4")` was accepted and failed only at `sync()`, with
  `invalid archive compression "lz4"`. The constructor now raises that
  `RuntimeError` itself, the way `backup()` already checks `format` up
  front. (#45)

### Documentation
- **Tutorials.** Fifteen step-by-step pages, from a first sync to running
  quickhouse in production, built around one example business: choosing
  columns, incremental syncs, deleted rows, ClickHouse table design, database
  and API sources, DataFrames, data quality, BigQuery, performance and
  backups. Linked from the top navigation, the home page and the quickstart.
- **Fixes found while writing them.** pandas `NaN` arrives as `NULL` (pyarrow
  and polars keep it as a value); an all-null DataFrame column becomes a
  nullable string with a warning rather than being refused; ClickHouse `Date`,
  `Date32`, `DateTime` and `DateTime64` columns keep their declared types at a
  ClickHouse destination; a ClickHouse source table is read without `FINAL`;
  `AppsFlyer` writes to ClickHouse as well as BigQuery; `S3Archive` attaches to
  a BigQuery destination too; and BigQuery's full-refresh swap is a
  `TRUNCATE` plus `INSERT` transaction, not a copy job. (#46)

## [0.20.10] — 2026-10-25

### Changed — please read before upgrading
- **`delete_stale_in_window` is refused unless `watermark` is the
  `merge_prune_partition_by` column.** Configurations 0.20.9 accepted now fail
  with a config error, because they were deleting rows the source still has.
  The delete removes every destination row in the staged batch's range of the
  window column that the batch doesn't hold. An incremental read on an update
  watermark such as `write_date` holds only the rows that changed, so two
  changed rows far apart on `create_date` took every unchanged row between
  them: 989 of 1,000 in one run, reported as a success with no warning. A read
  on the window column returns every row past `cursor - lookback_seconds`
  there, so its batch holds the whole range. The error gives that set-up:
  `watermark` set to the window column, a `lookback_seconds` that covers how
  long a row can still change or be deleted, and a `state_key` of its own.
  `watermark_source_expr` is refused with it as well, since quickhouse can't
  tell which column an expression reads. Both destinations, as it is a config
  check; a DataFrame source, which nothing filters, is exempt. If an affected
  sync ran, its destination is missing rows in the windows it touched:
  re-sync them, or find them with `reconcile_keys`. (#34)

### Added
- **A warning for source columns a ClickHouse destination drops:
  `dropped_source_column`.** With `evolve_schema=False`, the default, a source
  column the existing ClickHouse destination lacks was left out of every row
  written, in incremental and full mode, and the run succeeded with no
  warning. ClickHouse's `INSERT ... FORMAT ArrowStream` names no columns and
  skips an Arrow column the table doesn't have, and a full refresh stages a
  copy of the destination's structure. Turning `evolve_schema` on afterwards
  added the column but left it `NULL` on the rows synced in between, which the
  cursor had passed. A comment in `prepare_target` and the docs said this case
  was an error. The run now raises the warning once per such source column
  (after `rename`, `include` and `exclude`), before anything is written, so
  `fail_on_warnings={"dropped_source_column"}` stops it with the destination
  untouched. BigQuery refuses such a write instead, as does a ClickHouse
  incremental run that stages (its insert-select names the column), so
  neither raises it. It costs one query against the destination's metadata per
  run. (#35)
- **A warning for an incremental run into a table that keeps duplicates:
  `non_replacing_incremental_target`.** An incremental run with a `key`
  creates a `ReplacingMergeTree`, but into an existing table whose engine keeps
  every row, such as the plain `MergeTree` that `mode="full"` creates, it
  appended instead, and nothing said so. The first incremental run after a
  full refresh, with no cursor yet, doubled the table, and every later run
  added another copy of each changed row. The run now raises the warning,
  naming the engine, before anything is written. A `Replicated` engine that
  keeps duplicates counts too, though retries still don't stage into one. Not
  raised for a table the run creates, nor when `engine=` names an engine that
  keeps duplicates, which says the copies are wanted. (#37)

### Fixed
- **A recreated incremental destination starts over instead of reading past
  the old table's cursor.** The cursor lives in `_quickhouse_state`, so
  dropping the destination, the usual way to change an `engine`, `order_by`,
  `partition_by` or `type_overrides` that only apply when a table is created,
  left it in place. The next run created the table again and read only the
  rows past that cursor: a 1,000-row table came back with 1 row, and the run
  succeeded without a warning. A run that is about to create the destination
  while its state key still holds a saved cursor or a `chunk_rows` resume
  marker now ignores both, before the source is probed, and reads as a first
  run does (`seed_watermark` and `skip_to_max` apply). It raises
  `recreated_destination`, naming the state key and the old cursor (also its
  `sample`), and clears the cursor before creating the table, so a run that
  fails after that leaves a first run behind it, not one past the old cursor;
  `advance_watermark=False` leaves it saved. The check costs one query, made
  only when a cursor exists. `fail_on_warnings={"recreated_destination"}`
  refuses the run before anything is created. To start the new table past the
  old cursor on purpose, pass it as `seed_watermark`. (#36)
- **The full-refresh shrink guard counts a `ReplacingMergeTree` as merged.**
  It compared the rows staged with the destination's plain `count()`, which
  includes an updated row's old versions until ClickHouse merges them away, so
  a refresh with every one of the source's rows was refused as a shrink. On an
  engine that merges rows (`ReplacingMergeTree`, `CollapsingMergeTree`,
  `SummingMergeTree` and the like, `Replicated*` and `Shared*` included), a
  refresh the plain counts would stop is counted again with `FINAL`, the
  destination and the staging table both, and decided on those numbers. A
  shrink once merged is still refused, and the error says the counts used
  `FINAL`. `FINAL` reads the table where the plain count reads metadata, so a
  refresh the plain counts pass costs nothing more. (#38)
- **`read_idle_timeout_secs` times the wait for a source's first row.**
  PostgreSQL starts a `COPY`, MySQL sends a result's header and ClickHouse
  sends its response headers only once the statement has produced its first
  rows, and none of those waits was timed. A query that produced nothing for 6
  seconds finished despite `read_idle_timeout_secs=2`, with `read_secs` 0.0,
  and a read stalled on a lock before its first row would have gone unnoticed
  the same way. The wait now counts as idle time and toward `read_secs`, for
  PostgreSQL, MySQL (the prepare too) and ClickHouse sources, in a one-pass,
  chunked or windowed read. (#41)
- **An API source reads a 13-digit integer `TIMESTAMP` or `DATE` as epoch
  milliseconds, and nulls a date outside 1900-2299.** Every integer was read
  as epoch seconds, so the milliseconds many APIs send, `1729750000000` for
  2024-10-24 06:06:40 UTC, became a date tens of thousands of years ahead, and
  ClickHouse stored it as 2299-12-31 with no warning. Length tells the two
  apart, as it already did for CleverTap's 14-digit packed civil form:
  13-digit epoch seconds would be past the year 33,000. A date or timestamp
  that parses but falls outside ClickHouse's 1900-2299 window, in any accepted
  form, now becomes NULL with a `coerced_date` warning, into either
  destination, as it does from the database sources. So the next unit
  mismatch shows: 12-digit milliseconds from before 2001 are read as seconds
  and come out NULL, counted, rather than at 2299. A `DATE` fared worse: a
  value outside the window failed the whole transfer into ClickHouse with
  `Code: 321 VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE`, and a far-future epoch value
  could wrap around to an arbitrary day inside it. Both are NULL now. (#42)
- **An API source's declared `NUMERIC` lands in ClickHouse as `Decimal(38, 9)`.**
  It was decoded exactly, as `Decimal128(38, 9)`, then created on ClickHouse as
  `Float64`, so `"123.45"` was stored as a float; into BigQuery it was already
  `NUMERIC`. It now follows the same rules as a PostgreSQL `numeric(P, S)`: the
  exact type for a table or column created fresh, while an existing column
  that is already `Float64` keeps its type and keeps receiving floats, with no
  `ALTER` and no failed insert, and a `NUMERIC` column new to such a table is
  `Float64` too. Pin `type_overrides={"col": "Float64"}` to keep the old type
  on a new table. (#43)
- **A `validate=` gate's exception reaches the caller unchanged.** `sync()`
  turned whatever the gate raised into a `RuntimeError` holding only its text,
  so `except quickhouse.ValidationFailed` never ran, its `.result` (the Great
  Expectations validation result) was out of reach, and a custom gate's
  exception lost its type. `sync()` now raises the gate's own exception, the
  same object, with a note naming the transfer
  (`orders -> orders: data-quality validation rejected the staged data`).
  The data-quality guide, the `quality` module and the docs home page already
  said it raised `ValidationFailed`; that is now true. `ValidationFailed` now
  subclasses `RuntimeError`, so code that caught `RuntimeError` around a gated
  `sync()`, as the guide's "Failure type across the boundary" note said to,
  still catches a rejection. A custom gate's own exception type is raised as
  it is. Every other failure is still a `RuntimeError`. (#40)

## [0.20.9] — 2026-10-24

### Added
- **A warning for destination columns the source doesn't feed:
  `unsourced_destination_column`.** A sync into an existing destination now
  checks the destination's columns against the ones it writes (after `rename`,
  `include` and `exclude`). It raises one warning per column that no source
  column feeds and that the destination doesn't fill itself with a `DEFAULT`,
  or on ClickHouse a `MATERIALIZED`, `ALIAS` or `EPHEMERAL` expression. Until
  now such a column changed silently, and differently per destination. On
  ClickHouse each row written carries the type's default (`NULL` when
  `Nullable`) and, in a `ReplacingMergeTree`, replaces the stored row. A
  `source_query` whose column list had drifted from the live tables NULLed
  values on 26 tables this way for two months, while row counts matched. On
  BigQuery the `MERGE` keeps the column on rows it updates and leaves it NULL
  on rows it inserts. A full refresh rebuilds every row without it. The check
  runs before anything is written, so
  `fail_on_warnings={"unsourced_destination_column"}` stops the run with the
  destination untouched. It costs one query against the destination's
  metadata per run. (#28)
- **`MySQL(..., read_only=True)` reads in a read-only session.** A MySQL
  source had no way to ask for one: the DSN takes no init statement, and a
  multi-statement `source_query` fails to prepare. So it rested on the user's
  grants alone, and on a misgranted user a function a `source_query` called
  could insert rows, and `SELECT ... FOR UPDATE` could take locks. The option
  adds `transaction_read_only = ON` to the `SET SESSION` every connection
  already starts with: the setup connection, each partition's, a chunked or
  windowed read's, a retried attempt's and `reconcile_keys`'. MySQL then
  refuses any statement that would write with error 1792; a `source_query`
  calling a function that inserts fails as the run starts, having written
  nothing. It needs MySQL 5.7.20 or later, and a server that doesn't know the
  variable fails the connection rather than reading without it. Off by
  default, which leaves the session as it was. PostgreSQL already does this
  through the DSN, `?options=-c%20default_transaction_read_only%3Don`, and the
  `Postgres` docs now say so. (#31)
- **`windowed=True` and `window_bounds=(lo, hi)` sweep a read in key windows
  whatever the probes cost.** The sweep switched on by itself only when the
  `MAX(watermark)` probe priced too high, so a read long for another reason
  couldn't ask for it. The main case is a bounded backfill on an indexed
  primary key (`watermark="id"`, `advance_watermark=False`): its probe is
  cheap, so it was read in one pass, and on a hot standby that pass was
  cancelled with `SQLSTATE 40001` once it outlived
  `max_standby_streaming_delay`, on every retry, since each restarted the same
  scan. Healing 487M ids took about 974 calls of 500k ids, and a call of 5M ids
  was cancelled on all 10 of its attempts. `window_bounds` gives the key range
  to sweep instead of a `MIN`/`MAX` probe, and is the range read: a row whose
  key is outside it isn't read, so it needs `advance_watermark=False`.
  `windowed=True` alone probes the bounds. A window the source cancels is read
  again at half the width, so one call can work through a large range.
  Incremental mode, PostgreSQL and MySQL sources. A combination the sweep can't
  serve is a config error: a key that isn't an untransformed integer,
  `mode="full"`, `chunk_rows`, `parallelism` above 1, `partition_source_expr`,
  and, with `window_bounds`, `delete_stale_in_window`. (#29)
- **`quickhouse.reconcile_values()` measures value drift, column by column.**
  `reconcile_keys` sees rows the source deleted, not keys on both sides whose
  columns differ, and those leave every count-based check green: a
  `source_query` that had lost columns made every incremental run write them as
  NULL for two months, on 26 tables, while key counts matched (#28). This reads
  a required key window from both sides through the sync's own readers and
  compares every shared column, or the `columns` named, as typed values. Per
  column it reports `compared`, `mismatched`, `null_in_dest_only` (that case's
  signature), `null_in_source_only` and sample keys, and it counts keys missing
  on either side. Integers and decimals compare exactly; a float compares as a
  double, within an optional `tolerance` (one number, or per column). Datetimes
  compare as instants at the destination column's precision. A `Bool` column
  compares by truth, so `tinyint(1)` matches it, and a `UInt8` one by value. In
  a column that can't hold NULL, the default a NULL is stored as counts as NULL.
  The destination is read with `FINAL` where its engine merges rows. Sources:
  PostgreSQL, MySQL and ClickHouse; destination: ClickHouse only, for now. It
  measures only: window hashing and `repair=True` come next. (#30)
- **`ValueReconcileResult`** and its per-column **`ColumnDrift`**. (#30)

### Fixed
- **A `chunk_rows` read no longer resumes another query's resume marker.** A
  marker was kept per state key and destination only, so a read of a
  different query under the same key resumed it. Two backfills of id ranges
  1-500 and 501-1000 on one `state_key`, the first failing after ids 1-200,
  left the second resuming past id 200 up to the first range's bound, 500. It
  read nothing, reported success and cleared the marker, so neither range was
  finished, and nothing said so. Reads that set the same `source_table` share
  a key even without a `state_key`. A marker now records which read wrote it
  (`source_table`, `source_query`, the keyset column, `watermark` and
  `watermark_source_expr`), and only that read resumes it. Another read
  starts from the saved cursor, which a chunked run doesn't move until it
  finishes, so nothing it selects is skipped, and raises the new
  `abandoned_resume_marker` warning. The state table gains a `chunk_read`
  column, added in place on first use; a marker written before this release
  resumes as before. (#32)
- **A `collapsed_bool` warning's message now gives the same number as its
  `count`.** Each partition of a parallel read, each `chunk_rows` chunk and
  each window of a sweep reports the values it flattened, and the run's warning
  summed their counts but kept the first report's message: two partitions that
  flattened one value each said "1 tinyint(1) value(s)" with `count` 2. The
  message now states the run's total, in `TransferResult.warnings` and in the
  error `fail_on_warnings` raises, as do those of `coerced_date`,
  `coerced_decimal` and `coerced_scalar`, which fold the same way. (#31)

### Documentation
- **What the TLS settings verify.** On `Postgres`, `sslmode` takes only
  `disable`, `prefer` and `require`; `require` checks the certificate chain and
  the host name, libpq's `verify-full` in effect; `prefer` reads in plaintext
  when the server declines TLS; `ca_cert_file` doesn't turn TLS on; and the
  discrete `host=` fields can't set an `sslmode`. On `MySQL`, a DSN's
  `?require_ssl=true&verify_ca=false` turns certificate verification off,
  unless `require_tls`, `ca_cert_file` or a client certificate is set, which
  replace the DSN's TLS settings and verify in full. (#31)
- **Errors can carry what a log shouldn't.** Without a `source_table`, a
  `sync()` error starts with the whole `source_query`, and a certificate that
  doesn't match its host is reported with the host name and the certificate's
  names. The performance guide's section on diagnosing failures says so. (#31)

## [0.20.8] — 2026-10-08

### Fixed
- **A `DATE` watermark's cursor no longer skips same-day updates after a read
  that crossed midnight.** With the `MAX(watermark)` probe skipped as too
  costly, the cursor is the newest watermark read. A `DATE` is the day of a
  change, up to a day earlier than the change itself, so a read of several
  statements (`chunk_rows` chunks, key windows, range partitions) that crossed
  midnight could save the next day as the cursor. A row read before midnight
  and changed again that day was then dated below the next run's
  `cursor - lookback_seconds`, for any lookback of a day or less, and was never
  read again. Such a read now moves a `DATE` cursor back as though the lookback
  were a day shorter: with a lookback of a day or less, by at least a day. A
  lookback longer than the read by a day or more changes nothing. (#26)
- **A first read into a ClickHouse `ReplacingMergeTree` no longer fails on a
  NULL watermark.** The watermark is the engine's version column, which can't
  be NULL. A first read bounded by the `MAX` leaves rows with a NULL watermark
  out and reports them. One whose `MAX` probe was skipped as too costly had no
  bound at all: it read them, and the insert failed with `arrow error: ...
  declared as non-nullable but contains null values`. It leaves them out as
  well now, and the NULL-count probe reports them: `null_watermark`, or
  `null_check_skipped` when the count costs too much. From a BigQuery source,
  whose MAX is NULL only when every watermark is, they are counted for free
  and reported as `null_watermark`. A resumed first read leaves them out
  too. Into a destination that can hold a NULL watermark (a
  `ReplacingMergeTree()` with no version column, say), a first read still
  lands them. (#27)

## [0.20.7] — 2026-10-06

### Fixed
- **A `chunk_rows` read into BigQuery no longer loses every row when its
  watermark is too costly to probe.** When the `MAX(watermark)` probe priced
  above `probe_max_cost`, the read was switched to a windowed sweep, and the
  sweep bypassed the chunk loop: every row went into the template staging table
  each chunk is cloned from, which was then dropped, while the cursor advanced
  past them. Measured on 0.20.6: `rows_written=120`, 0 rows in BigQuery, no
  error. Every such run since `chunk_rows` came to BigQuery in 0.20.2 lost its
  rows; re-sync the range those runs covered. A chunked read is now never
  swept (it is bounded per chunk already). Into ClickHouse the rows landed, but
  without chunking or resume.
- **`retry_max_attempts` no longer duplicates rows in a ClickHouse engine that
  keeps them.** Each attempt started over and inserted again what the failed one
  had written: a source connection killed part-way left 74,000 rows for 40,000
  ids in a plain `MergeTree`, with `rows_written` saying 40,000. An incremental
  run with retries into a `MergeTree` other than `ReplacingMergeTree` now stages
  each attempt and moves it into the destination with one `INSERT ... SELECT`
  at the end, so a failed attempt leaves nothing behind. A `Replicated*` engine
  isn't staged (a staging clone could collide on its ZooKeeper path); there,
  and in a `ReplacingMergeTree`, the retry is reported with the rows, and rows
  in `chunk_rows` chunks committed before the failure, which a retry resumes
  past, aren't counted. (#14)
- **An incremental whose watermark is NULL on every row now says so, on every
  run.** With no non-NULL watermark read there is no cursor to save, so each
  run had no lower bound and re-read the whole table, while logging "no rows
  read". The NULL-count probe that raises `null_watermark` is skipped as too
  costly on a big table, so nothing else caught it: in production a 23.6M-row
  table was re-read in full every day. The read now raises `null_watermark`
  itself, before any `MERGE`, with the rows read as `count`, unless the probe
  already reported the column. (#15)
- **A windowed read that outlasts `lookback_seconds` no longer loses updates.**
  With the `MAX` probe skipped as too costly, the cursor is the largest
  watermark read. A sweep reads one window after another, so a row updated in a
  window already read, followed by an update in a later window, left the
  cursor on the later one. The next run started at `cursor - lookback`, past
  the first update once the sweep took longer than the lookback, and that row
  was never read again: reproduced on MySQL with an 8 s sweep and a 1 s
  lookback. A read of several statements (windows, partitions, chunks) now
  moves the stream cursor back by what it took beyond the lookback, never
  below the cursor it started from. A `chunk_rows` read resumed past an
  interrupted run's marker, by a retry or by a later sync, took its cursor
  from the chunks after the marker alone, passing over rows in earlier chunks
  that changed in between. Each marker now records a cursor the read could
  safely have saved had it ended there, and the resume reads up to it and
  saves it.
  A resume past a marker that records none (one written by 0.20.6, say)
  keeps the committed cursor; on a first run, which has none to keep, it
  takes one from what it reads, as before. (#13)
- **A `source_query` that filters out the newest rows no longer raises a false
  `watermark_ahead_of_source`.** A rolling filter such as `write_date >= now() -
  interval '3 days'` on a quiet table puts the query's MAX below a correct
  cursor, and the warning blamed a time-zone shift (in production, a cursor at
  10-01 against a MAX of 09-21). With `source_table` set as well, the cursor is
  now checked against the unfiltered table, and nothing is raised unless it is
  ahead of that too (that MAX is held to `probe_max_cost` like any probe).
  Without it, the warning names the filter as a possible cause. The cursor
  still goes back to the MAX either way, which costs a re-read at most: keeping
  a cursor that really is ahead would skip every row that arrives below it.
  (#23)
- **A key-bounds probe that fails transiently is retried.** It was given up on
  at the first error, and the read fell back to the single long scan windowing
  exists to avoid, which a hot standby then cancelled. A recovery conflict, a
  statement timeout or a dropped connection is now retried twice with backoff,
  on a fresh connection. (#18)
- **BigQuery retries a job that fails at the HTTP level.** Only a job that
  finished with a rate limit was retried, so a `502` on submitting the state
  `INSERT` failed a run whose data was already merged. Submitting and polling a
  job are now retried on a 5xx, a 429 or a dropped connection with the same job
  id: if an attempt that looked failed had reached BigQuery, the retry gets
  `409 Already Exists` and polls that job, in the dataset's location, instead
  of running the statement again. A job that fails with `backendError` or
  `internalError` is retried like a rate-limited one, and opening a Storage
  Write stream on a staging table BigQuery doesn't see yet is retried too.
  (#19)
- **MySQL errors 1317 and 3024 are transient.** A query killed on a replica
  (1317) and one past `MAX_EXECUTION_TIME` (3024) now get the same treatment as
  PostgreSQL's statement cancel: a windowed read retries the window narrower,
  and `retry_max_attempts` re-runs the transfer. (#19)
- **A Storage Write stream that finalizes with the wrong row count no longer
  reaches the destination.** BigQuery reports how many rows a finalized stream
  holds, and a count other than the rows appended means a retried append was
  duplicated or one was lost. That was only logged, and the `MERGE` or swap
  then promoted the suspect staging table. It is now the
  `storage_write_count_mismatch` warning, and fails the run before any `MERGE`
  or swap; an append, whose rows are in the destination already, reports it.
  (#22)
- **A windowed sweep opens one source connection and writes one insert.** Each
  window opened its own connection (a TLS handshake against a remote source)
  and flushed its own insert: 18 updated rows spread over a key range cost 20
  MySQL connections and 18 ClickHouse parts, where a single pass took 4 and 2.
  The windows now share a connection, replaced only after a window fails, and
  an insert buffer sent between windows once it is full, so a window that fails
  and is read again has sent none of its rows. A failed window also aborts its
  archive upload, which a run that went on to succeed left in the bucket.
  (#20)
- **`read_max_rows_per_sec` paces each statement's last batch too.** It was
  applied to full batches only, so a window or `chunk_rows` chunk smaller than
  `batch_rows` was read unthrottled.
- **The BigQuery state table is clustered by `(source_table, dest_table)`.**
  Every cursor read filters on both, and unclustered it scanned the whole
  table: 616 GiB billed over 24,880 reads in 14 days in production. New state
  tables are created clustered and existing ones are patched once. (#21)
- **Fewer round trips on every sync.** (#24)
  - The lower-bound check runs on the connection setup already opened, rather
    than a new one.
  - With the watermark as the range-partition key, partitions split the keys
    above the cursor rather than the whole table, where every new row landed in
    the last partition and the rest opened connections to read nothing.
  - ClickHouse's `CREATE TABLE IF NOT EXISTS` and column probe for the state
    table run once per process, not per sync; a state table dropped by hand is
    created again.
  - BigQuery's clustering check behind `unclustered_merge_target` is read once
    per table every ten minutes, not per `MERGE` (each was a billed query).
  - A transient failure of the partition probe through `partition_source_expr`
    stays retryable rather than becoming a config error.
- **A PostgreSQL `timestamptz` watermark keeps its `+00` in a stream-derived
  cursor whatever its destination type.** Overridden to a naive type, the
  cursor was saved without an offset, and PostgreSQL read it back in the
  session's own `TimeZone`, which quickhouse doesn't set.
- **Log and error messages.** The `seed_watermark=skip_to_max` error no longer
  carries runs of spaces. On MySQL the `unindexed_watermark` warning recommends
  `ALTER TABLE … ADD INDEX …, ALGORITHM=INPLACE, LOCK=NONE` rather than
  PostgreSQL's `CREATE INDEX CONCURRENTLY`. With both `source_table` and
  `source_query` set, MySQL and ClickHouse no longer claim `source_table` is
  ignored, and every source says what it is still used for. (#25)

### Added
- **`sync(fail_on_warnings={...})` fails a run on the warning kinds you name,
  before anything they concern is made permanent.** The documented pattern,
  raising on `result.warnings` after `sync()` returns, couldn't stop the
  cursor: it was saved by then, so the orchestrator's retry started past the
  rows the warning was about and went green. The check now runs inside the
  transfer before a full refresh's swap, before an incremental `MERGE` or
  insert-select, before the cursor is saved, and before each `chunk_rows` chunk
  is committed. An append run saves its cursor first, since reading its rows
  again would append them twice, and a DataFrame run is checked once it has
  written. The error names the kind, the column, the count and what was left
  in place. An unknown kind is an error. (#17)
- **`quickhouse.compact_state(target)` and `quickhouse.state_keys(target)`.**
  Every incremental run appends a row to `_quickhouse_state` and nothing
  removed old ones; on BigQuery the table only grows (in production, 110k rows
  of which 96% of the bytes belonged to keys no sync used any more).
  `compact_state` keeps the newest row per cursor, leaving what every sync reads
  unchanged, and is safe between syncs. `state_keys` lists the cursors with
  their last write (UTC), and with `idle_days` only the idle ones. (#21)
- **`TransferResult.rows_written_failed_attempts`** and
  **`WarningKind::RetriedAfterPartialWrite`** (`"retried_after_partial_write"`):
  what attempts that then failed had written into the destination before
  `retry_max_attempts` ran the transfer again, which `rows_written` doesn't
  count. (#14)
- **`WarningKind::StorageWriteCountMismatch`**
  (`"storage_write_count_mismatch"`): see the Storage Write fix above. (#22)
- **`WarningKind::NullCheckSkipped`** (`"null_check_skipped"`) reports a
  NULL-watermark completeness count too costly to run. It used to be part of
  `unindexed_watermark`, which it isn't: see below. (#16)
- **`WarningKind::WindowBoundsUnavailable`** (`"window_bounds_unavailable"`).
  A read that should be swept in key windows but whose key-bounds probe
  failed ran in one pass with only a log line, so an orchestrator couldn't see
  why the run took several attempts. It is now a warning, with the window key
  as `column`. (#18)

### Changed
- **A costly NULL count no longer reports a missing index or sweeps the read.**
  An indexed, nullable watermark with many NULLs has its `MAX` from the index
  but prices the NULL count high, and either costly probe raised
  `unindexed_watermark` and switched the read to a windowed sweep. In
  production three syncs swept 18 to 60 windows on every run of a read that was
  a range scan. Windowing and `unindexed_watermark` now follow the `MAX` probe
  alone, and a skipped count is `null_check_skipped`. Match on both if you
  matched on `unindexed_watermark` for the skipped check. (#16)
- **With both `source_table` and `source_query` set, a `MAX(watermark)` too
  costly through the query is probed on the table.** Through a filter such as
  `WHERE is_test = 0`, `MAX(id)` can't come from the primary key: measured at a
  planner cost of 308,743 and 1.5 s, where the read itself is a range scan, and
  it switched on an 18-window sweep. The table's MAX now bounds the read, and
  the cursor saved is the largest watermark the read returned, so a row the
  filter excludes can't carry the cursor past rows not read yet. Only when that
  MAX reads as the query column's own type, and not for a `chunk_rows` read, a
  watermark the transfer leaves out or overrides, or a `skip_to_max` first run.
  A query whose own MAX is affordable reads exactly as before, as does every
  run with `probe_max_cost=0`, the way to opt out for a `source_query` that
  converts its watermark. (#16)
- **A primary-key watermark through a filtered `source_query` is no longer
  swept once it has a cursor.** The read's own `id > cursor` is the range a
  window bounds; the sweep added a full-scan `MIN`/`MAX` for its bounds on top
  of the `MAX`. (#16)

## [0.20.6] — 2026-10-06

### Fixed
- **A `chunk_rows` read that fails and resumes no longer leaves rows out of its
  archive.** A chunked read commits its cursor after every chunk, but archived
  the whole run as one file, finished only after the last chunk. A run that
  failed part-way left no object, the run that resumed archived only the chunks
  it read itself, and nothing said so. On GCS, a ClickHouse → ClickHouse run
  killed after 4 of 20 chunks and resumed left 2,000,000 of 10,000,000 rows out
  of the backup; one that hit an insert error and was retried in the same
  process, the way a retry wrapper does it, left 1,200,000 out. Each chunk now
  gets its own file, `part-keyset-<n>.parquet`, finished after the chunk lands
  and before its cursor commits, so every committed chunk survives a resume. A
  chunk that reads nothing writes no file. Read the table's whole prefix: a
  resumed run's chunks sit under two `run=` directories. Finishing a file per
  chunk costs a little: a 10M-row Postgres read in 500,000-row chunks wrote 20
  files, 5% more bytes than one, and its run without retries took 119.0 s
  against 112.1–115.3 s with no archive.
- **A failed run no longer leaves multipart uploads in the bucket.** A file
  bigger than 10 MiB goes up as a multipart upload, which becomes an object only
  when it is completed. A run that failed with one open neither completed nor
  aborted it, so its parts stayed in the bucket, invisible and billed, with
  nothing to remove them but a lifecycle rule; on GCS, each failed 10M-row
  chunked run in testing left one. A failed run now aborts every upload it hadn't finished before it
  returns its error. A process killed outright still can't, so the ClickHouse
  destination guide now recommends that lifecycle rule.
- **State rows are no longer dropped as duplicates on ClickHouse Cloud.** A
  replicated table drops an insert whose block it has seen before (on ClickHouse
  Cloud, within a week for an async insert), and a `_quickhouse_state` row can
  repeat an earlier one byte for byte: a chunk's marker when a window is read
  again, or the cleared marker a run ends on. Dropped, it left an older row as
  the latest, so a retry after a failure started over from the first chunk
  instead of resuming. `run_ts` didn't tell the rows apart, because ClickHouse
  Cloud leaves a column default out of the hash, and `insert_deduplicate = 0`
  doesn't help on 26.6, where `deduplicate_insert` overrides it. Every state
  write now carries its own `insert_deduplication_token`, in the statement's own
  `SETTINGS`, where it also outranks a fixed token passed in `settings=`.

### Documentation
- **The benchmark measures the GCS archive.** Each source moved the same 10M
  rows into a ClickHouse `Null` table, with and without
  `archive=qh.backup(destination="gcs")`, so the archived arm is effectively
  source → GCS: MySQL 33–40 s against 24–30 s without the archive, ClickHouse
  19–31 s against 17–32 s, and Postgres ~111 s either way, its replica read
  being the bottleneck. The archive cost 8–10 s of CPU per 10M rows and
  150–350 MB of extra peak memory, and every archived file was checked against
  the source. The page also notes that re-sending the same window into a warm
  ClickHouse Cloud table gets every insert after the first deduplicated, which
  likely flattered the ClickHouse timings this page reports.

## [0.20.5] — 2026-10-01

### Added
- **`MySQL(..., utc_session=True)` reads a `TIMESTAMP` as the instant it
  stores.** MySQL sends a `TIMESTAMP` rendered in the session's time zone, and
  quickhouse stores the wall-clock time it receives as UTC, so on a server whose
  zone isn't UTC every value landed shifted by the offset: at `+07:00`, the
  instant `01:00 UTC` as `08:00 UTC`. The option runs every connection with
  `SET time_zone = '+00:00'`. It is off by default because switching moves
  values already landed, and a cursor saved from a `TIMESTAMP` watermark, by
  the same offset; the type-mapping guide says how to switch an existing
  pipeline. `DATETIME` columns read the same either way.
- **`WarningKind::ShiftedTimestamp`** (`"shifted_timestamp"`) names each MySQL
  `TIMESTAMP` column a run lands shifted, with the session's offset as `sample`
  (`"UTC+07:00"`). When a run reads a `TIMESTAMP` column, one query that
  touches no table checks the session's offset in January and July, so a zone
  on UTC for only half the year is caught too. A
  column overridden to a naive `DATETIME` keeps the wall-clock time on purpose
  and isn't reported.

### Fixed
- **A MySQL incremental on an indexed watermark no longer sweeps the whole
  table.** MySQL evaluates `MAX()` over an indexed column while planning, and
  explains it as `"Select tables optimized away"`, with neither a cost nor an
  access path. The probe gate read that plan as one it couldn't price. Since
  0.18.0, every MySQL incremental on a primary key or an indexed column
  reported `unindexed_watermark` and recommended creating the index it already
  had. Since 0.20.0, it also read the table in key windows from `MIN` to `MAX`,
  opening a connection for each. Measured locally, 100 rows with ids spread to
  1e9 took 216–217 connections and 0.36–0.72 s per run; they now take 3–4
  connections and 0.03–0.04 s. A
  plan whose message says the optimizer answered without reading the table
  (MySQL 8.4's `zero_result_cause` values) now counts as cheap. Until you
  upgrade, `probe_max_cost=0` avoids it.
- **The type-mapping guide no longer promises a correct MySQL `TIMESTAMP`.** It
  said reading the wall-clock value as UTC matched "how a `TIMESTAMP` column
  expects it", which holds only when the session runs in UTC.

### Documentation
- **The benchmark moves 10 million rows, not ~300k.** Same tables, same
  identical-SQL and primary-key-merge method, with quickhouse 0.20.4, Sling
  1.6.4 and dlt 1.30.0 on a 2 vCPU VM, every destination table checked against
  the source's own row count, distinct-key count and checksum. Into ClickHouse
  quickhouse took 35 s against Sling's 300 s and dlt's 1,256 s; into BigQuery
  90–111 s against 282 s and 1,244 s, billing 1.3–1.5× fewer bytes. Two of the
  300k-row conclusions did not hold and the page says so: at 10M rows the
  BigQuery `MERGE` is ~12% of quickhouse's run (streaming the rows in is ~85%),
  and Sling, like dlt, takes the same time into either destination. The landing
  page, the design notes and the performance guide quote the new run.

## [0.20.4] — 2026-09-29

### Fixed
- **A PostgreSQL `numeric` decoded to `Float64` is correctly rounded.** Each
  base-10000 digit was multiplied by an inexact `10000^power` and summed, so
  values often landed one ulp off the nearest double: `-0.03` as
  `-0.030000000000000002`, `0.12` as `0.12000000000000001`. The digits are now
  read as one exact integer and scaled once (Clinger's fast path), falling back
  to Rust's correctly rounded parser for wider values, and match `::float8` bit
  for bit. Affects unconstrained `numeric` and declared ones that don't take
  the exact `Decimal(P, S)` path. (#8)
- **`watermark_source_expr` is refused with a stream-derived cursor.** When the
  `MAX` probe was skipped as too costly, the cursor came from the projected
  `watermark`, while the filter compared `watermark_source_expr`: a projection
  shifted 7h ahead persisted a cursor 7h ahead of the filter and skipped those
  rows for good. The run now fails with the same fix as the `column_transforms`
  case: an index, or `probe_max_cost=0`. (#9)
- **`type_overrides` `DATETIME` / `TIMESTAMP` keep microseconds on ClickHouse.**
  Written into the DDL verbatim, ClickHouse read them as its second-precision
  `DateTime` and truncated every value. A new table now gets `DateTime64(6)` /
  `DateTime64(6, 'UTC')`. `DateTime` spelled ClickHouse's way still means
  seconds, and existing columns keep their type. (#10)
- **A ClickHouse engine's version and sign columns are created non-nullable.**
  `engine="ReplacingMergeTree(ver)"` (and `is_deleted`, a `CollapsingMergeTree`
  sign, a `VersionedCollapsingMergeTree` sign and version) now get the same
  treatment as the sort key. Every `source_query` column resolves as nullable,
  so a computed version column failed the `CREATE` with `Code: 169`. (#11)

## [0.20.3] — 2026-09-29

### Added
- **`chunk_rows` works with `source_query`.** Every column of a PostgreSQL
  `source_query` resolves as nullable, so a keyset column there was always
  refused, even a bare pass-through of a `NOT NULL` primary key. It is now
  accepted when the column is a plain reference to a `NOT NULL` table column
  and the query's plan (`EXPLAIN`, nothing runs) has no outer join and no
  grouping sets. Both checks are needed: PostgreSQL attributes a column to its
  table straight through the nullable side of a `LEFT JOIN` and through
  `GROUPING SETS`, and either can return `NULL` there. A MySQL `source_query`
  was already judged by its result metadata, which gets both cases right.
  (#7)
- **`keyset_not_null=True`** asserts the keyset is never `NULL` where quickhouse
  can't prove it (a view, a join). A `NULL` key is silently skipped by the
  cursor, so the assertion is yours to make. Only with `chunk_rows` and
  `source_query`. (#7)

## [0.20.2] — 2026-09-29

### Changed — please read before upgrading
- **An incremental run whose lower bound evaluates to NULL now fails.** It
  used to read 0 rows and report success, and every run after it did the same
  (see #2). The error names the `state_key` and the cursor to repair. A
  pipeline that was silently frozen this way will start failing on upgrade
  instead, unless its cursor is one of the MySQL `+00` cursors this release
  heals on its own.
- **The BigQuery `_quickhouse_state` table gains two nullable columns,**
  `chunk_cursor` and `chunk_upper`. The first incremental run after upgrading
  adds them in place with one schema patch (the credentials need
  `bigquery.tables.update` on the dataset, which BigQuery Data Editor has).
  Earlier versions keep reading and writing the table unchanged.

### Fixed
- **`chunk_rows` with `delete_stale_in_window` is refused up front.** On
  ClickHouse the pair failed with a message about `validate=`, which wasn't
  set; the real conflict is that a window-scoped delete can't be split across
  chunks. (#4)
- **MySQL incremental syncs no longer freeze on a stream-derived cursor.**
  When the `MAX(watermark)` probe was skipped as too costly (`probe_max_cost`)
  and `lookback_seconds > 0`, the cursor was taken from the read stream and a
  tz-aware watermark (the default for MySQL `DATETIME`/`TIMESTAMP`) was saved
  as `...+00`. MySQL can't parse that offset, so the next run's lower bound was
  NULL (or failed with `1525 Incorrect DATETIME value` in strict mode): it read
  0 rows and succeeded, and so did every run after it. The cursor is now saved
  with no offset, the same form the MAX-probe path saves. A `+00` / `+00:00`
  cursor already saved is read back without its zero offset (nothing is
  converted), so a frozen table resumes on upgrade with no state edit.
  PostgreSQL cursors are unchanged. Affects 0.18.0 to 0.20.1. (#2)
- **A decimal column added to an existing table follows the table.** In
  0.20.1, `evolve_schema` added a new declared-precision column (`numeric(P, S)`
  / `DECIMAL(P, S)`) as `Decimal(P, S)` even when every other such column in
  the table was `Float64`, and ClickHouse has no arithmetic or common type
  across the two. A new column now lands as `Float64` when its siblings all
  are. A new table, or one whose declared-precision columns are already
  decimals, keeps the 0.20.1 mapping. `type_overrides` and
  `numeric_as_decimal` still win. (#5)

### Added
- **`chunk_rows` works with a BigQuery destination.** Keyset resumable reads
  were ClickHouse-only, so a large table on a source that cancels long queries
  (a hot standby's recovery-conflict window) needed a hand-written chunking
  loop to land in BigQuery. Each chunk is now loaded into a staging table of
  its own, `MERGE`d into the destination and dropped, and only then is its
  cursor committed; a run cut short resumes at the next chunk from its own
  `state_key`. Each chunk is a separate `MERGE`: on a destination clustered by
  `key` each scans about its own key range, while an unclustered destination
  is scanned in full once per chunk. The BigQuery state table gains two
  nullable columns, `chunk_cursor` and `chunk_upper`, added in place the first
  time a run sees it. A BigQuery query job that fails with `rateLimitExceeded`
  is now retried with a backoff. (#4)
- **An incremental run fails when its lower bound evaluates to NULL.** Before
  reading, the lower bound is evaluated on the source (`SELECT (<bound>) IS
  NULL`: one round trip, no table touched). A `NULL` bound matches no row, so
  such a run used to read 0 rows and succeed, and so did every run after it
  (this is how #2 went unnoticed for 12 days). It is now an error naming the
  `state_key` and the cursor. PostgreSQL, MySQL and ClickHouse sources;
  BigQuery's typed literals already fail outright. (#3)
- **`WarningKind::WatermarkNotAdvanced`** (`"watermark_not_advanced"`) and
  **`WarningKind::WatermarkAheadOfSource`** (`"watermark_ahead_of_source"`).
  When the `MAX(watermark)` probe ran, it is now compared with the cursor as
  the watermark's type orders them. The first is raised when the MAX is past
  the lower bound but the read returned 0 rows; the second when the cursor is
  past the MAX. No extra query. (#3)
- **`WarningKind::DecimalMappingMixed`** (`"decimal_mapping_mixed"`). Raised
  when the destination already mixes exact decimals and `Float64` among the
  columns fed by a declared-precision source column, as 0.20.1 could leave it.
  Columns with their own `type_overrides` entry don't count. (#5)

## [0.20.1] — 2026-09-29

### Changed — please read before upgrading
- **Declared-precision decimals land as exact `Decimal(P, S)`.** A PostgreSQL
  `numeric(P, S)` or MySQL `DECIMAL(P, S)` column (`P <= 38`) used to land as
  `Float64`, so a stored `32.9` could arrive as `32.89999999999999`. It now
  lands as `Decimal(P, S)` (BigQuery `NUMERIC`) and is decoded exactly.
  - **Existing tables are unaffected.** This applies to a table or column
    created fresh, and to a column that is already a decimal. A column an
    earlier version created as `Float64` / `FLOAT64` keeps its type and keeps
    receiving floats. quickhouse now reads the destination's column types to
    tell; if it can't read them, it keeps the old mapping.
  - **BigQuery `NUMERIC` limits apply.** A declared type with more than 9
    fractional or 29 integer digits stays `FLOAT64`.
  - **Unchanged:** an unconstrained PostgreSQL `numeric` (it declares no
    precision), MySQL `DECIMAL` wider than 38 digits, and BigQuery `NUMERIC`
    sources all stay `Float64`.
  - **The new columns are created `Nullable`,** as `numeric_as_decimal` columns
    always were: a value that overflows its declared type coerces to NULL with
    a `coerced_decimal` warning.
  - **To keep the old mapping everywhere,** pass `numeric_as_decimal="Float64"`.

### Added
- **`compression="lz4"` for ClickHouse inserts.** It sends the body in the LZ4
  frame format (`Content-Encoding: lz4`), at ~610 MB/s per core against zstd's
  ~280, with a 2.35× ratio against 4.2×. It suits a fast network, where
  compression CPU rather than bandwidth is the limit. A transfer that uses
  `compression="gzip"` now logs a warning: gzip compresses at ~22 MB/s per core,
  which caps every insert near that rate.

### Performance
- **PostgreSQL reads decode many rows per hand-off instead of one.** PostgreSQL
  sends a binary `COPY` as one message per row, and since 0.14.0 each message
  went to the blocking pool as its own decode task: a thread wake-up in each
  direction per row, several times the cost of parsing the row. On a large
  table that hand-off, not the source or the destination, was most of the
  transfer. Messages that have already arrived are now decoded together, in
  chunks of up to 256 KiB; no row is held back to fill a chunk, so a slow source
  still streams. Measured PostgreSQL → ClickHouse, one stream: a 44-column Odoo
  `sale_order_line` read from a PostgreSQL 16 replica went from 4.86s to 1.98s
  for 300k rows and from 15.3s to 6.2s for 1M rows; TPC-H `lineitem` (6M rows)
  from 72–78s to 23s. MySQL, ClickHouse and BigQuery sources are unchanged.
- **MySQL rows are decoded without copying every value.** The decoder cloned
  each cell out of the row before converting it, so every string and `DECIMAL`
  cell was allocated and copied twice. Measured MySQL → ClickHouse, TPC-H
  `lineitem` (6M rows): 23.0s to 22.0s.

### Documentation
- **The memory claim is corrected.** The README and performance guide said peak
  memory stays flat, under ~180 MB, however far you parallelize. Since insert
  batching (0.14.0) it doesn't: each stream buffers up to `insert_bytes` before
  an insert, and has working memory outside `max_memory_bytes`. The performance
  guide now says what memory scales with and gives measured numbers: ~300–390 MB
  at `parallelism=1` rising to ~850–930 MB at 16, on TPC-H `lineitem`.

## [0.20.0] — 2026-09-26

### Fixed — silent data loss and corruption

- **ClickHouse source, timezones.** An incremental read of a `DateTime` watermark
  compared the cursor in the wrong timezone whenever the column declares its own
  zone (`DateTime('Asia/Jakarta')`) and lookback was on, or the server's timezone
  is not UTC. The read window came out empty or shifted, rows were skipped, and the
  cursor still advanced. The cursor is now read back as
  `CAST('...' AS <watermark type>)`, in the same zone it was written in. Saved
  cursors keep working unchanged.
- **Chunked reads, resume.** A run interrupted after its first chunk, with no
  frozen upper bound (the MAX probe skipped as too costly, or MAX was NULL), left a
  resume marker whose empty upper bound came back as `watermark <= ''`. Every later
  run then failed (PostgreSQL) or read nothing and reported success (MySQL). An
  empty upper bound now means "no bound", and a chunked run that finishes without a
  new watermark clears the marker.
- **PostgreSQL `uuid` columns** failed with "invalid utf8": binary COPY sends 16
  raw bytes, which are now rendered as the canonical text form.
- **MySQL `BINARY`/`VARBINARY` columns** were decoded as text, replacing invalid
  bytes with U+FFFD. That corrupted the values and could make distinct keys
  identical. They now map to Binary, like `BLOB` already did. **Behavior change:**
  on a BigQuery destination these columns are now `BYTES`, not `STRING`.
- **PostgreSQL `column_transforms`** were decoded using the source column's type:
  `payload->>'user_id'` on a jsonb column lost its first character, and
  `ROUND(ratio::numeric, 2)` on a float8 column came out as a denormal. Each
  transformed expression is now cast to the type it is decoded as. A transform
  whose result cannot be cast that way now fails in PostgreSQL instead of being
  decoded as garbage.
- **Decimals with many digits** (BigQuery `BIGNUMERIC`, MySQL `DECIMAL(65,30)`,
  long unconstrained PostgreSQL `numeric`) were NULLed even when they fit the
  target `Decimal(P,S)`, because every digit was accumulated before rounding.
  Fraction digits past what fits are now dropped before rounding, which gives the
  same correctly rounded result.
- **DataFrame decimals narrowed by `type_overrides` / `numeric_as_decimal`**
  went through arrow's cast. On a same-scale narrowing it added one unit to every
  value (12.34 became 12.35), and values that no longer fit became NULL with no
  warning. The conversion now rounds half away from zero and reports overflows as
  `coerced_decimal` warnings.
- **`reconcile_keys(delete=True)` deleted live rows** in three cases:
  - A BigQuery window containing `OR` (or a trailing `--` comment) escaped the
    key filter. The window is now parenthesized.
  - MySQL keys that differ only in case or accents collapsed into one. The source
    key list is now compared byte-exactly.
  - PostgreSQL `char(n)` keys lost their padding at the source but kept it in
    the destination. The padding is now kept on both sides.

  Also, the destination keys are now read before the source keys, so a row that
  lands during the reconcile is at worst reported as missing, never deleted.
- **BigQuery `source_query`** waited for its job by re-running the query as a new,
  separately billed job every 10 seconds. A query that took longer and could not
  be served from cache never finished. It now waits on the job it submitted.

## [0.19.0] — 2026-09-21

### Added — back a transfer up to Google Cloud Storage, not just S3

The Parquet data-lake archive now writes to GCS as well as S3, and a `backup()`
factory names the cloud in one call:

```python
dst = qh.ClickHouse(
    "http://host:8123", database="analytics",
    archive=qh.backup(destination="gcs", format="parquet", bucket="my-lake"),
)
```

`qh.GcsArchive(...)` is the explicit spelling, mirroring `S3Archive`. Layout is
unchanged — `gs://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
part-<partition>.parquet`, one streamed file per parallel partition, never
fully buffered. Credentials resolve through Application Default Credentials and
the `SERVICE_ACCOUNT`/`GOOGLE_SERVICE_ACCOUNT` environment, with
`credentials_file=` / `credentials_json=` overrides, matching the `BigQuery`
descriptor. `format=` accepts only `"parquet"` and rejects anything else at the
call rather than mid-transfer.

This costs no new dependencies: `object_store` was already pinned at `=0.11.2`
for the S3 path and merely gains its `gcp` feature, which adds `cloud` (already
enabled by `aws`) and `rustls-pemfile` (already in the tree). `Cargo.lock` is
unchanged.

### Fixed — three ways a configured backup wrote nothing, silently

Archiving was wired for a ClickHouse destination reading from a database
source. Every other combination accepted `archive=` and quietly produced no
files — which is the one way a backup fails that nobody notices until they
need it. All three now archive:

- **A BigQuery destination.** `sync.rs` read the archive off a ClickHouse
  destination and hardcoded `None` for BigQuery.
- **HTTP API sources** (CleverTap, AppsFlyer, `HttpApi`) and **DataFrame
  sources** (`from_pandas`, and any Arrow frame). Both built their write
  context with `archive: None`. Like the BigQuery-source path they have no
  discrete partitions, so each run writes a single `part-all.parquet`.

An archive set on the descriptor passed as the **source** still does nothing —
archiving is a write-path option — but it is no longer silent: it raises the
new `"ignored_source_archive"` warning kind on `TransferResult.warnings`.

### Fixed — a stray `"""` in the type stub

`_quickhouse.pyi` closed the `TransferWarning.kind` docstring one bullet early,
leaving `"incomplete_export"` and everything after it as bare code and making
the stub invalid Python. Unrelated to the rest of this release; found because
this change adds a bullet to that same list.

### Known, not changed

There is no local emulator for the GCS archive path. `object_store` writes GCS
objects through Google's XML API, and fake-gcs-server implements only the JSON
upload API, answering with `400 invalid uploadType`. The GCS client and its
credential precedence are covered by Rust unit tests, the Parquet writer by an
in-memory round trip, and the archive plumbing by the MinIO suite (that code is
backend-blind — it holds an `Arc<dyn ObjectStore>` and never learns which cloud
it is). A real end-to-end GCS run is covered by tests that activate when
`QUICKHOUSE_GCS_BUCKET` is set, and skip otherwise.


## [0.18.2] — 2026-09-21

### Fixed — a CleverTap export that read only part of the data reported success

`WarningKind` exists because these conditions "used to be `tracing::warn!`
lines only, which meant an orchestrator could not act on them: a Dagster asset
reported success while a column quietly rotted." The CleverTap reader had
exactly that gap and raised none of the eight kinds.

It detected two anomalies and wrote both only to the log — the code itself says
"treat the result as incomplete", in a line nothing is required to read:

- the paging chain stopped on a cursor that was not advancing
- the chain ended after a single page, the signature of every paging defect this
  module has had (one measured reading 4,991 of 146,852 records — 3.40% — and
  reporting the run clean)

**Added — `WarningKind::IncompleteExport`** (`"incomplete_export"`). Raised when
an export finishes in a state that means the destination holds fewer records
than the source has, with the records actually read as `count`. The run still
succeeds; the rows it read are real. What changes is that a caller inspecting
`result.warnings` can now see it, instead of a clean success.

A single page is only flagged when records came back: a genuinely empty day
remains a legitimate zero rather than a false alarm.

### Fixed — a paging cycle longer than one page looped forever

The non-advancing-cursor guard compared each cursor against only its immediate
predecessor, so `a -> a` was caught but `a -> b -> a` was not. With no page cap
and no time budget, such a cycle re-appended the same records indefinitely,
growing the destination until the process was killed.

Every fetched cursor is now remembered and any revisit stops the chain — as a
hash per cursor, since an observed cursor runs to ~1,900 characters.

### Fixed — a `partial` page status could not be seen

`PageStatus::Partial` was parsed and then reached only a `tracing::debug!` line,
off at default levels. The module documents `"partial"` as undocumented for this
API and "a contract change worth seeing"; seeing it was not actually
implemented. It now raises `IncompleteExport`.

### Known, not changed

`create_export`'s POST is retried by the shared transient-retry path along with
the GET page reads. A lost response could therefore ask the vendor to
materialise the same export more than once. Leaving it retried trades a possible
duplicate export for a spurious hard failure, and the vendor's POST semantics
are not documented well enough to choose from here; it is recorded rather than
guessed at.

## [0.18.1] — 2026-09-16

### Fixed — a first run on a large unindexed table could never complete

0.18.0 made the watermark probes conditional on planner cost, but kept one
exception: the nullable-watermark completeness count ran on a **first** run
regardless of cost. The reasoning was that such a run reads the whole table
anyway, and it is the moment the condition matters most.

The exception does not survive contact with a hot standby. That count is a full
sequential scan, and on a large table it does not merely cost — it never
finishes:

| Table | Probe | Result |
| --- | --- | --- |
| `account_move_line` 41 GB | `count(*) IS NULL` | **never completed — 3× `SQLSTATE 40001`** |
| `account_move_line` | `MAX(write_date)` | 162.42s |
| `sale_order` | `count(*) IS NULL` | 75.67s (1× `40001`) |
| `account_move` | `MAX(write_date)` | **never completed — 3× `40001`** |

So every first run died at the probe, before reading a row — and because it
died, no watermark was ever committed, so the next run was a first run too. The
table could never be loaded at all.

The count is now gated on cost like every other probe. The skip is reported by
`WarningKind::UnindexedWatermark`, which states the check did not run rather
than implying it passed. A check that cannot run is not a check.

### Added — windowed reads (`read_window_rows`, `window_target_secs`)

Even with the probes fixed, the read's own `WHERE watermark > x` is still a
sequential scan, and a scan longer than `max_standby_streaming_delay` is
cancelled with `40001`. Retrying cannot converge: every attempt restarts the
same scan against the same limit.

When the planner says the watermark cannot be served by an index, quickhouse now
sweeps the read in **bounded key ranges** — `key > lo AND key <= hi` over the
primary key — instead of attempting it in one pass. A window bounds the *key
range examined*, not the rows returned, so with an index on the key its duration
is predictable whatever the rest of the `WHERE` selects. This is not
`chunk_rows`, which bounds by `ORDER BY key LIMIT n` — that bounds matching rows
*found*, and is unbounded work when matches are rare.

Each window is timed and the next is resized toward `window_target_secs`
(default `5.0`), backing off to a quarter on a cancellation and creeping back at
1.25x. The asymmetry is deliberate: window duration is far more variable than
width — measured p50 3.2s against a max of 82s at a fixed width — because it
tracks how many rows in a range actually match, so symmetric growth oscillates
straight back over the limit. `read_window_rows` (default `5_000_000`) is only a
runaway ceiling; the sweep starts at 50,000 and grows into it.

Measured against the same PostgreSQL 16 hot standby, where a one-pass read of
each table is cancelled:

| Table | Result |
| --- | --- |
| `account_move` 47.9M keys | 396.5s, 57,322 rows — 93 windows, 0 shrinks |
| `sale_order` 84.6M keys | 237.6s, 419,135 rows — 61 windows, 0 shrinks |
| `account_move_line` 144.7M keys, 41 GB | 695.9s, 477,656 rows — 148 windows, 0 shrinks |

The whole key space is still swept, so the total work is unchanged. The gain is
that the run *completes*.

**Windowing needs bounds it can afford.** The sweep needs the key range, and any
superset is correct since an empty window returns no rows. Read through a
`source_query` that embeds its own unindexed filter, a `min()`/`max()` probe
inherits that filter and costs what the read costs — the probe that decides
whether to avoid a doomed scan becomes one. Pass **`source_table` alongside
`source_query`** and the bounds are read from the table's index instead. Without
it, windowing declines and says so.

`ORDER BY key LIMIT 1` was tried as an index-friendly alternative and is worse:
it walks the key index testing each row against the relation's own filter, so a
recent-rows filter steps over millions of old keys first. Measured on the 41 GB
table — aggregate 5.6s, ordered `LIMIT 1` cancelled after 111s.

### Changed

- Windowing replaces range fan-out for that read. Composing them made every
  partition sweep the whole key space, multiplying the work by `parallelism`.
- `source_table` set alongside `source_query` is no longer simply "ignored":
  schema and data still come from the query, but the table now supplies the
  key-bounds probe, and the warning says so.
- The redundant `read_last_watermark` call that existed only to derive a
  `first_run` flag is gone, along with the flag — which also settles its
  recomputation on every retry attempt.

## [0.18.0] — 2026-09-15

### Performance — incremental runs whose watermark has no index

An incremental run probes the watermark column before any data moves: a
`MAX(watermark)` snapshot bound, and on a nullable column a
`count(*) WHERE watermark IS NULL` completeness check. Both assumed an index
that quickhouse never verified. Without one, each is a full sequential scan of
the whole table, on every scheduled run.

Measured against a PostgreSQL 16 hot standby:

| Table | Probe | Result |
| --- | --- | --- |
| `account_move` 14.9 GB | `count(*) IS NULL` | 56.65s |
| `account_move` | `MAX(write_date)` | 57.19s |
| `sale_order` 19.4 GB | `count(*) IS NULL` | **cancelled at 37.51s — `SQLSTATE 40001`** |
| `mail_message` 56.7 GB | `MAX(write_date)` | **cancelled at 78.63s — `SQLSTATE 40001`** |

Three of six measured probe runs were killed by the standby's
`max_standby_streaming_delay` (`canceling statement due to conflict with
recovery`), which ends the transfer. On the same server, where the watermark
*is* indexed, the same two probes plan at cost 2.07 and 0.65.

**Added — `probe_max_cost`** (default `50000`, `0` disables). Before running
either probe, quickhouse asks the planner what it would cost — `EXPLAIN
(FORMAT JSON)` on PostgreSQL, `EXPLAIN FORMAT=JSON` on MySQL, never `ANALYZE`,
so nothing is executed — and skips it when the estimate exceeds this.

Two design points, both settled by measurement rather than reasoning:

- **The planner, not the catalog.** An index lookup in `pg_index` cannot see
  through a `source_query`'s derived table, so such a check is inert for
  exactly the non-trivial transfers that need it. `EXPLAIN` has no blind spot:
  through a production-shaped `source_query` wrapper it still reported cost
  3,031,034 for an unindexed probe and 2.07 for an indexed one.
- **Cost, not plan shape.** A MySQL probe reporting `access_type: ref` —
  nominally an indexed access — measured a cost of 3,951,736. "Is it a full
  scan?" waves that through.

An `EXPLAIN` that fails or is itself cancelled counts as *too costly*, not as
cheap: when the planner cannot be reached, the full-scan query is the one thing
that must not then be attempted.

**Changed — the cursor can now come from the read stream.** When the
`MAX(watermark)` probe is skipped, the run reads with no frozen upper bound and
persists the largest watermark value it actually read. This requires
`lookback_seconds > 0`: without the frozen bound the cursor can land above the
`MAX` that bound would have used, and a trailing re-scan is what re-covers
anything written mid-read. With no lookback configured, the `MAX` scan is paid
for instead. The maximum is folded as the raw Arrow integer and rendered once,
so PostgreSQL's habit of dropping trailing zeros in `timestamp::text` cannot
affect ordering.

**Changed — the nullable-watermark completeness count is conditional.** It runs
when cheap, and on a **first** run regardless — that run reads the whole table
anyway, and it is the moment the condition matters most, since a pipeline that
starts out excluding rows excludes them forever. Bounding it with a `LIMIT`
instead was measured and does not work: with no NULL row the planner must still
scan everything to prove it, for identical cost.

**Added — `WarningKind::UnindexedWatermark`** (`"unindexed_watermark"`). Quotes
the planner's estimate, and states plainly when the completeness check was
skipped — reporting a skipped check as a clean one is how that condition goes
unnoticed.

## [0.17.0] — 2026-09-15

A DataFrame was the one thing quickhouse could not move. You could point it at
four databases and three APIs, but not at the frame already sitting in front of
you — which meant dropping out to `to_sql`, a hand-rolled `clickhouse-connect`
insert, or `pandas_gbq`, each of which gives up the type guarantees this crate
is most exacting about.

### Added — `quickhouse.from_pandas`

- **`from_pandas(df, target, dest_table=..., mode=...)`** writes an in-memory
  frame into ClickHouse or BigQuery. Everything after the frame is the `sync()`
  you already know: `**sync_kwargs` is forwarded verbatim, so `engine`,
  `order_by`, `partition_by`, `type_overrides`, `include`/`exclude`,
  `on_progress` and `validate` all work unchanged, and the return value is the
  same `TransferResult` with the same warnings. `pip install
  'quickhouse[pandas]'`.

- **pandas is the headline, not the requirement.** The conversion is Arrow, so a
  `pyarrow.Table` or `RecordBatch`, a `polars.DataFrame`, a DuckDB relation, or
  anything exposing the Arrow PyCapsule interface (`__arrow_c_stream__`) goes
  through the same call. All three are tested against a live ClickHouse and
  asserted to produce byte-identical destination tables.

- **`mode="incremental"` needs no watermark**, which no other source can say. A
  database source needs one to know where to resume *reading*; a frame does not,
  because the caller already holds every row — the frame IS the delta. `key`
  takes over the watermark's old job of making incremental meaningful and is
  required in its place, with an error that says so rather than failing later in
  DDL generation. `full` and `append` work too; `append` is now legal for a
  frame as well as an API source.

- **Rows sharing a key within one frame are deduped last-wins, with a warning.**
  Neither destination can order duplicates inside a single batch without a
  version column — ClickHouse keeps whichever part merged last, BigQuery
  whichever row `ROW_NUMBER` saw first. Resolving it in Python, before any SQL
  is generated, is what makes "upsert" true rather than nearly true. Pass
  `watermark=` to order by a column instead.

### The type contract

Normalisation happens in Python, where the *pandas* dtype behind an Arrow type
is still visible — so the message can say "column 'ts' is datetime64[ns]; round
it with `.dt.floor('us')`" instead of "Timestamp(Nanosecond, None) is
unsupported". Rust keeps a matching closed allow-list as the backstop.

- Converted: nanosecond (and second/millisecond) timestamps → microseconds,
  categoricals → their values, nullable `Int64`/`boolean`/`string` extension
  dtypes, `Decimal` objects → exact `Decimal(P, S)`, `float16` → `Float32`,
  `date64` → `Date32`, time-of-day → text, and the
  `large_string`/`string_view`/`large_binary` family that `pd.ArrowDtype` and
  polars produce.
- A **fixed-offset timezone** (`+07:00`) is converted to UTC with a warning:
  ClickHouse's `DateTime64` takes a zone *name* and rejects an offset outright.
  The instant is preserved; only the rendering zone changes.
- A **naive** `datetime64` stays naive (`DateTime64(6)`), the way PostgreSQL's
  `timestamp` does — not silently relabelled UTC.
- Refused by column name, with the fix: sub-microsecond precision, values
  outside ClickHouse's 1900–2299 window (caught with one vectorised pass, rather
  than letting the server abort the insert partway through), nested
  `list`/`struct`/`map`, `Decimal256`, durations and intervals, all-null
  columns, duplicate column names and non-string column names.
- The **index is dropped by default**, with a warning when it looked meaningful
  (a `MultiIndex`, a named index, anything but a plain `RangeIndex`). pandas'
  own `to_sql` writes it, so the difference is worth hearing about. `index=True`
  brings it back as properly-named columns — never pyarrow's
  `__index_level_0__`.

### Internals

- Transport is an Arrow IPC stream of bytes, which keeps the binding's standing
  invariant intact: no live Python object crosses `Python::allow_threads`. The
  zero-copy alternative (the `arrow` crate's `pyarrow` feature) was deliberately
  not taken — `FFI_ArrowArray`'s `Drop` re-enters CPython, and the transfer runs
  on a multi-threaded Tokio runtime, so a batch dropped on a worker would take
  the GIL from a thread Python has never seen.
- `SourceConfig::Arrow` holds `Arc<[u8]>`, because `run_transfer` clones the
  source config once per retry attempt — including the first. `Debug` is
  hand-written and prints a byte count; the derived one would have dumped the
  caller's entire frame into a tracing span.
- `validate_impl`'s `is_api: bool` became a three-variant `SourceShape` enum. Two
  bools would have made a four-state truth table out of a three-state question,
  and the two impossible states are exactly where a silent validation gap lives.
- Knobs that cannot apply to a frame — `source_table`, `source_query`,
  `chunk_rows`, `lookback_seconds`, `read_max_rows_per_sec`,
  `read_idle_timeout_secs`, `partition_column`, `partition_source_expr`,
  `watermark_source_expr`, `seed_watermark`, `retry_max_attempts` — are rejected
  with a message naming the knob and why, never silently ignored. That
  enforcement lives in Rust, so a kwarg added to `sync()` later is still caught
  without the Python layer knowing about it.
- `ChArrowDecoder`'s schema-adaptation and byte-splitting are now free functions
  shared with the frame path. The frame reads through `StreamReader` instead of
  the push-based decoder: that one copies every chunk it is handed (right for an
  HTTP body, pure waste for a buffer already in hand) and takes a column
  projection natively, which is what makes `include=`/`exclude=` free here.

### Known limits

- **`from_pandas` is not bounded-memory.** The frame is in RAM by definition;
  expect a transient peak of roughly 3–4x its Arrow footprint while it is
  converted, serialized and decoded. Split a very large frame and use
  `mode="append"`.
- `Decimal` precision and scale are inferred from the values present, so two
  runs of differently-distributed data can produce different DDL. Pin it with
  `type_overrides={"amount": "Decimal(18, 4)"}`.
- `NaN` in a float column is a *value*, not a null: ClickHouse stores a NaN,
  BigQuery converts it to NULL. Use `pd.NA` or a nullable dtype for missing.
- **Reading a table back into a DataFrame (`to_pandas`) is not implemented.** It
  is a genuinely different problem — an in-process collector is shared across
  retry attempts, `max_memory_bytes` stops bounding anything once batches are
  accumulated rather than sent, and pandas' `datetime64[ns]` range is *narrower*
  than the window this library deliberately supports on write. Planned for
  0.18.0 with its own guards.

## [0.16.0] — 2026-09-15

ClickHouse could be written to but not read from, which made the one transfer a
ClickHouse shop most obviously wants — moving a table from one cluster or
database to another — the only one quickhouse couldn't do. It can now, and it
turns out to be the *simplest* source in the crate rather than the fourth
variation on a wire decoder: ClickHouse speaks Arrow natively in both
directions.

### Added — ClickHouse as a source

- **`quickhouse.ClickHouse(...)` now works as `sync()`'s `source=` as well as
  its `target=`**, the way `BigQuery` already did. That makes a cross-cluster or
  cross-database ClickHouse copy, and publishing a ClickHouse mart into
  BigQuery, ordinary transfers rather than something to script by hand:

  ```python
  src = qh.ClickHouse("http://ch-a:8123", database="raw")
  dst = qh.ClickHouse("http://ch-b:8123", database="analytics")
  qh.sync(src, dst, dest_table="orders", source_table="orders",
          mode="incremental", watermark="updated_at", key=["id"], parallelism=4)
  ```

  Everything the Postgres and MySQL sources support works here: range
  partitioning across `parallelism` connections, full-refresh and incremental
  modes, `chunk_rows` resumable reads, `lookback_seconds`,
  `partition_source_expr` / `watermark_source_expr`, `column_transforms`,
  `read_max_rows_per_sec`, the S3 Parquet archive, and `reconcile_keys`.

- **No new wire decoder.** ClickHouse serves `FORMAT ArrowStream`, so reads go
  straight into the Arrow IPC decoder the rest of the crate already moves rows
  in — the one source that needs no hand-written protocol decoding. What makes
  that safe is that every projected column is `CAST` server-side to a ClickHouse
  type whose Arrow output type is pinned: ClickHouse's Arrow writer emits `Date`
  as `UINT16`, `DateTime` as `UINT32`, `Enum8` as its backing `INT8`,
  `FixedString` as `FIXED_SIZE_BINARY`, and a `DateTime64(P)` at `P`'s own time
  unit, none of which the destination schema expects. The cast target is derived
  from the *destination* column, so `type_overrides`, `numeric_as_decimal` and
  `column_transform_types` are honoured with no extra machinery.

- **Types that only ClickHouse has survive a ClickHouse → ClickHouse copy.**
  `UUID`, `IPv4`/`IPv6`, `Enum8`/`Enum16`, `FixedString(N)` and
  `LowCardinality(...)` are recreated as themselves at the destination rather
  than flattened to `String` (and land as `STRING` in BigQuery).
  `LowCardinality(Nullable(T))` keeps its dictionary encoding, with the
  nullability lifted out to where the rest of the pipeline expects it.
  `Decimal(P, S)` is read exactly — no `Float64` round-trip, unlike the other
  engines' unparameterised decimals. `Date`, `Date32`, `DateTime` and
  `DateTime64(P[, tz])` all resolve UTC-aware, since a ClickHouse datetime is an
  absolute instant whatever timezone its type names;
  `type_overrides={"col": "DATETIME"}` is the per-column opt-out, as it is for
  MySQL.

- **Unsupported types fail loudly, naming the column.** `Array`, `Map`, `Tuple`,
  `Nested`, `JSON`, the 256-bit integers and `Decimal256` are rejected during
  schema resolution with the workaround in the message (`exclude=`, or a
  `source_query` that casts to `String`) — never silently dropped. And here
  `exclude=["col"]` genuinely works: the ClickHouse source drops an unmappable
  column that the transfer was never going to carry instead of failing the run.
  (The error's advice has always been false for the other sources, where column
  selection happens well after schema resolution has already errored — unchanged
  here, but ClickHouse is where it bites, since `Array` and `Map` columns are
  ordinary in a real schema rather than exotic.)

- **`NOT NULL` survives a ClickHouse → ClickHouse copy.** Every other source's
  decoder can turn an otherwise-valid value into NULL — a zero-date, a year
  outside ClickHouse's window, a decimal past its declared precision — so the
  planner widens every `Date`/`DateTime`/`Decimal` destination column to
  `Nullable(...)` defensively. This source reads Arrow the server already
  produced, from values already inside ClickHouse's representable window,
  through a `CAST` that is exact or a hard error; `transform::plan_with` lets it
  say so, and those columns stay as declared.

- Three smaller things the source has to get right, each of which would
  otherwise be a quiet wrong answer rather than an error:
  - The schema probe is `DESCRIBE (SELECT * FROM t)`, not `DESCRIBE TABLE t`.
    The latter also reports `MATERIALIZED`, `ALIAS` and `EPHEMERAL` columns,
    which `SELECT *` does not return — resolving those would leave the
    destination with columns no row ever fills.
  - ClickHouse's `max()`/`min()` over zero rows return the column type's
    *default* (the epoch, or `0`) rather than SQL NULL, so the watermark and
    partition-bound probes count rows alongside the aggregate. Without that, an
    empty source persists a 1970 watermark as though it had genuinely read up
    to there.
  - A response body that ends mid-IPC-message is an error, not a short read. A
    server aborting after the `200` has already been sent arrives as a clean
    EOF, which would otherwise look like a successful partial transfer — and get
    swapped into place.

- `quickhouse.ClickHouse(...)` gains `statement_timeout_secs` (the server's
  `max_execution_time`, read-path only), matching the other sources. Like
  theirs, it is a ceiling on the whole transfer rather than on the query; use
  `read_idle_timeout_secs` for the source-stalled case. `settings={...}` still
  wins over it.

- The CLI job file accepts `type = "clickhouse"` under `[source]`, and
  `examples/clickhouse_to_clickhouse.py` shows the round trip.

- `tests/test_clickhouse_source.py` runs the whole path against a live
  ClickHouse 24.8 (the one in `docker-compose.yml`) — full refresh across four
  read partitions, incremental idempotency, the empty-source watermark,
  `chunk_rows` keyset chunking at a row count deliberately not a multiple of the
  chunk size, `lookback_seconds` re-reading a row restated exactly at the
  committed watermark, a `source_query` with a `column_transforms` value
  transform, the unsupported-type error and its `exclude=` escape hatch,
  `reconcile_keys`, and the type round trip column by column. Two of those tests caught real bugs before this shipped:
  the missing LZ4 feature and the `Nullable(LowCardinality(...))` DDL below.

### Fixed

- **A nullable `LowCardinality` column generated invalid DDL.**
  `ColumnType::clickhouse_type()` wrapped it as
  `Nullable(LowCardinality(String))`, which ClickHouse rejects outright
  (`Code: 43 ILLEGAL_TYPE_OF_ARGUMENT`) — the only legal spelling puts `Nullable`
  on the inside. Reachable before this release through
  `type_overrides={col: "LowCardinality(String)"}` on any nullable column, and
  unavoidably by every nullable low-cardinality column read from a ClickHouse
  source.

### Changed

- The `arrow` dependency gains the `ipc_compression` feature. ClickHouse
  compresses its `FORMAT ArrowStream` buffers with LZ4 by default, and without
  the feature every read of a ClickHouse source fails on the first buffer with
  *"lz4 IPC decompression requires the lz4 feature"*. No new crate enters the
  dependency graph — `lz4_flex` and `zstd` were already there. Writers are
  unaffected: IPC compression is opt-in per `IpcWriteOptions`, and the ClickHouse
  sink doesn't ask for it.

## [0.15.0] — 2026-08-31

Four things a production fleet could see and quickhouse could not: a destination
that silently diverges from a source that deletes rows, a timeout knob that
measures the wrong subsystem, a MERGE prune that is correct and useless at the
same time, and every silent-corruption signal reaching the caller only as log
text.

### Verified against live services

Every path below was exercised against a real service before release, which is
new: 0.14.1's `MERGE` fix shipped with its live tests unrun, and 0.14.0's
outage was caused by a change no live test covered.

- **BigQuery** — the four live `MERGE`/reconcile tests now pass against a real
  dataset. They had **never once been executed**, and running them surfaced two
  bugs in the harness itself: the live sink bypassed the entry points that
  install rustls' `CryptoProvider` (so every test panicked before a request left
  the process), and the assertions compared `insert_batches`' approximate
  wire-**bytes** return against a row count of 2. Both fixed; the suite now
  covers the default-on key-range prune, the new key-list prune and its
  over-limit fallback, the partition prune with `WHEN NOT MATCHED BY SOURCE`,
  the clustering probe, and `reconcile_keys`' `distinct_keys`/`delete_keys`.
- **CleverTap** — 146,864 records across 32 pages at 100.00% coverage against an
  independent raw walk of the same window.
- **PostgreSQL/MySQL → ClickHouse** — the window-scoped delete and
  `reconcile_keys` measure/repair cycle, end to end against live services
  (`tests/test_reconcile.py`), including the assertion that an ordinary
  incremental sync does *not* remove a hard-deleted row.

### Fixed — CleverTap paging (the contract is no longer disputed)

- **The CleverTap events source could not read a single page, and the two
  contract defects behind the "reads one page" symptom are both confirmed and
  fixed.** Verified live against sg1 on 2026-08-31; the captured chain is
  committed as fixtures in `crates/quickhouse-core/tests/fixtures/clevertap/`
  and the tests now run against those rather than against hand-written JSON that
  restated the code's own assumptions.

  Three separate defects, each independently fatal:

  1. **The cursor was percent-encoded before being sent.** CleverTap hands it
     back *already* encoded — an observed cursor is ~1,900 characters of
     alphanumerics plus `%2B`, `%2F` and `%3D` and nothing else. Encoding it
     again turns `%2B` into `%252B`, and the vendor answers every such request
     with HTTP **200** carrying
     `{"status":"fail","error":"Incorrect Usage","code":3}`. This was a total
     outage of the source, not a truncation: **no page ever loaded.** The
     encoding was added for a sound-sounding reason — an opaque base64-ish
     token "routinely contains `+`, `/` and `=`" — which is true of the decoded
     token and never of the wire form.
  2. **The next cursor was read from `cursor` on data pages, which key it
     `next_cursor`.** A data page carries no `cursor` key at all, so the parsed
     cursor was always `None`. (The *create* response does key it `cursor` —
     that asymmetry is real, and both are now accepted in both places.)
  3. **`status == "success"` was treated as terminal.** Every real page says
     `"success"`, final or not; `"partial"` is never sent. The chain ends when
     `next_cursor` is absent, and only then — the real terminal page of a
     32-page export is literally `{"status":"success"}`, with no `records` key.

  Defects 2 and 3 produce the identical symptom, which is why a short table
  could never say which was at fault and why the rule was deliberately frozen
  pending evidence. Measured on the captured account, the old rule would have
  read **4,991 of 146,852 records (3.40%)** for one event-day and reported it a
  clean success. After the fix, the same window reads 146,864 records across 32
  pages at 100.00% coverage against an independent raw walk.

- **Two vendor states that arrive as HTTP 200 with a `fail` body are now
  retried instead of failing the transfer**: `code: 2` ("export still
  materialising") and an `error` of "Too many requests". Bounded retries against
  the same cursor. Both are asserted by the production audit; neither was
  reproduced during capture, so this is the defensive reading — it costs a
  bounded wait if they never occur and prevents a spurious hard failure if they
  do.

- **A cursor that stops advancing now ends the chain with a loud warning**
  rather than spinning forever.

### Added — CleverTap benchmarking and contract tooling

- **`benchmarks/bench_clevertap.py`** benchmarks the source against a real
  account in two lanes over the same window: a tolerant raw walk that
  establishes ground truth, and `sync()` timed against it. The headline is
  **coverage**, not throughput, because a truncated read produces a
  great-looking rows/s figure that describes nothing — at less than full
  coverage it says so and points at the capture tooling. Reads credentials from
  Secret Manager or the environment, never printing them.
- **`crates/quickhouse-core/tests/fixtures/clevertap/capture.py` now works.**
  Three bugs kept it from ever writing a fixture: it double-encoded the cursor
  like the source did; its scrubber substituted an *email-shaped* placeholder
  for emails and a *10-digit* placeholder for digit runs, so its own leak check
  rejected what it had just written; and long identifiers arriving as JSON
  numbers or floats bypassed the string-only scrubber (a float's shortest
  round-trip rendering reads as a 16-digit run). It also now redacts opaque
  tokens by *shape* — a real capture surfaced a 64-character `push_token` that
  every key-name and digit rule waved through — and truncates `records` to a
  couple of rows (recording the true count as `_records_total`), so a fixture
  proving a cursor key is 44 KB rather than 3 MB.

### Added — deletes and reconciliation

- **`reconcile_keys()`: measure, and optionally repair, drift against a source
  that hard-deletes.** An incremental sync is insert-and-update only. It finds
  rows whose watermark moved; a row the source *deleted* has no watermark to
  move, so nothing about it ever reaches the destination again and it stays
  there forever. For an ERP cancelling reservations, a queue draining, or a
  "soft delete" that is really a `DELETE`, the destination drifts
  one-directionally and without bound, and there was no supported way to detect
  it or repair it.

  The drift also hides well, because it is lopsided: a measured production table
  carried **+1.30% phantom rows against +0.0168% on a quantity sum**, so every
  COUNT-based model over-reported materially while every SUM-based one looked
  fine. Row counts alone do not tell you the exposure.

  `reconcile_keys()` reads the source's keyset over a bounded window, reads the
  destination's over the same window, and reports `orphan_keys` (in the
  destination, gone from the source — the drift) and `missing_keys` (in the
  source, absent from the destination — sync lag, or an incomplete load). With
  `delete=True` it removes the orphans and reports `rows_deleted`. Measuring is
  the default because it is the part worth running continuously; deleting is the
  part worth approving.

  Guards, because a reconcile is only as good as its window: `delete=True`
  requires a window (an unbounded delete is a full refresh with a race in it, not
  a reconcile); `max_delete_keys` refuses to act above a ceiling you set; and a
  diff that finds *no keys in common at all* is refused outright rather than
  reported as 100% drift — genuine drift is one-directional, so total
  disagreement means the two sides rendered the key differently or the window
  predicates disagreed, not that everything is deletable.

  PostgreSQL and MySQL sources, ClickHouse and BigQuery destinations,
  single-column keys.

- **`delete_stale_in_window=True` now works for a ClickHouse destination**, not
  just BigQuery — the in-sync half of the same problem. BigQuery expresses it as
  a `WHEN NOT MATCHED BY SOURCE` clause inside its own `MERGE` (atomic with the
  upsert, but BigQuery reports one combined affected-row count for the statement,
  so no separate delete count is attributable). ClickHouse runs a lightweight
  `DELETE FROM dest WHERE <window> AND key NOT IN (SELECT key FROM staging)` just
  before the staged rows are promoted: this forces the run to stage (ClickHouse
  incremental otherwise inserts directly, and the delete needs a materialised
  batch to subtract from), is *not* atomic with the insert, and reports the exact
  count. It still requires `merge_prune_partition_by` to scope the window — an
  unscoped delete would remove the destination's entire history outside the
  batch. Setting the flag against a ClickHouse destination previously did
  nothing at all, silently.

### Added — timeouts that measure what their names say

- **`read_idle_timeout_secs` (default `0` = off): fail when *no source rows
  arrive* for that long.** `statement_timeout_secs` reads as a cap on query
  duration, but quickhouse streams the source result set straight into the
  destination, so the statement producing it stays open from the first row read
  to the last one written. The server therefore counts read + decode +
  destination write + backpressure against it. Measured here: a **0.64s**
  server-side sequential scan (EXPLAIN ANALYZE, all shared-buffer hits) failed
  **9 consecutive times** against a 90s `statement_timeout_secs`, because the
  BigQuery Storage Write path was throttling that day — and it failed as
  `57014 canceling statement due to statement timeout`, sending an operator
  hunting for a slow query and a missing index that did not exist. Retries were
  structurally unable to help: every attempt restarts from zero against the same
  ceiling.

  The new timer wraps the awaits on the source stream and nothing else. Time
  spent decoding, inserting, or blocked on the memory budget does not count, so
  a slow destination cannot trip it — which is what makes it safe to set
  tightly — while a genuinely hung source does. The resulting error is
  classified transient, so `retry_max_attempts` retries the whole transfer.
  PostgreSQL, MySQL and BigQuery source reads.

- **`statement_timeout_secs`' docstring now says what it actually bounds.** It
  is a ceiling on the whole streamed transfer, not on the source statement, and
  it says so — along with the reason a retry cannot rescue a table that crosses
  it.

### Added — MERGE pruning that binds

- **`merge_prune_key_list_max` (default `0` = off): bound a BigQuery `MERGE` to
  the batch's exact key list instead of its key range.** `merge_prune_key_range`
  (on by default since 0.14.0) is sound and it is a tautology — a destination row
  can only match a key the batch holds. But its *effectiveness* collapses when
  the changed rows are scattered across the key space rather than clustered at
  the top of it, which is the normal shape for any table whose rows are updated
  after insert.

  Measured across 7 days of production MERGEs: 12,718 statements, 1.451 TiB
  billed, 12.98 hours of MERGE time. One table — correctly clustered on its merge
  key — still scanned roughly half of itself per run and accounted for 2.34 of
  those hours, because its updates span the whole id range and so `[MIN, MAX]`
  covers nearly the entire table. The prune was correct and useless at once.

  When the staging batch holds at most `merge_prune_key_list_max` distinct key
  values, the bound becomes `T.k IN (v1, v2, …)` instead. Same tautology, no
  immutability contract, and it does not degrade when the keys are scattered.
  Costs one small extra query per merge; if the batch exceeds the ceiling the
  list is abandoned and the range bound is used, so the limit really bounds the
  generated statement. Single-column keys only (a composite would need an
  `IN UNNEST([STRUCT(…)])` form whose pruning behaviour is not the same), and
  skipped under `delete_stale_in_window` for the same reason the range bound is.
  Off by default: 0.14.0 shipped a default-on prune change that broke every
  BigQuery merge, and this one earns its default in the field first.

- **quickhouse now warns when it MERGEs into a destination that is not clustered
  by the merge key.** There the key bound has nothing to prune with and every run
  scans the whole table — invisible from the caller's side until it appears on a
  bill. In the same 7 days, one unclustered 11.3 GiB table scanned ~10.4 GiB per
  run across 42 runs: **0.428 TiB**, the single largest MERGE cost measured.
  quickhouse generates clustered DDL itself, so it knows what good looks like;
  this only fires for a destination created some other way. Surfaces as a
  `TransferWarning` with kind `"unclustered_merge_target"`.

### Added — `TransferResult` you can act on

- **`TransferResult.warnings: list[TransferWarning]`.** Every silent-corruption
  signal quickhouse already computes reached the caller only as log text, where
  an orchestrator could not act on it: a Dagster asset succeeded while a column
  rotted. Each warning carries `.kind` (stable, machine-readable), `.column`,
  `.count`, `.sample` and `.message`, aggregated per `(kind, column)` across the
  run and ordered most-affected first. Nothing is raised — these are values, and
  the caller decides which should fail their pipeline.

  The kinds: `collapsed_bool` (a MySQL `tinyint(1)` outside `{0,1}` flattened,
  losing e.g. 2 vs 3), `null_watermark` (rows excluded from this and every future
  incremental run, permanently — the most dangerous one), `coerced_decimal`,
  `coerced_date`, `coerced_scalar`, `full_refresh_shrink`, and
  `unclustered_merge_target`.

- **Coercions are now attributed per column, not just counted per table.** The
  four decoders tracked a handful of scalar totals, which was enough to log a
  sentence and not enough to act on — "9 columns across 8 tables were genuine
  small integers flattened to `1`" cannot be reconstructed from a per-table
  total. The column index was already in hand at every increment site, so
  attribution is free; the log lines now name the columns too.

- **`TransferResult.read_secs` / `.stage_secs` / `.promote_secs`.**
  `duration_secs` alone could not tell a caller whether to tune the source query,
  the insert path, or the destination DDL — that had to be reconstructed from
  BigQuery job metadata after the fact, and not at all for a ClickHouse
  destination. `read_secs` is the time spent *waiting on source rows* (the source
  awaits alone, excluding decode, insert and backpressure), summed across
  parallel readers; `stage_secs` is the streaming phase's wall time;
  `promote_secs` is the swap / `MERGE` / insert-select / delete / watermark
  persist that follows.

- **`TransferResult.rows_deleted`**, for the ClickHouse window-scoped delete and
  a `reconcile_keys` repair. `0` for a BigQuery `delete_stale_in_window`, which
  performs its delete inside the `MERGE` and reports only one combined
  affected-row count — there is no way to attribute the delete portion, so this
  reports `0` rather than a number that is really the merge's total.


### Changed — BREAKING
- **`mode=` is now required.** It used to default to `"full"`, which REPLACES the
  destination table wholesale — the most destructive of the three modes, handed
  to anyone who did not think about the argument. `sync()` now raises unless you
  name `"full"`, `"incremental"` or `"append"`.
- **A full refresh that would shrink the destination is now refused.**
  `mode="full"` resolves to `atomic_swap` — ClickHouse `EXCHANGE TABLES`,
  BigQuery `TRUNCATE` + `INSERT ... SELECT` — and **neither is partition-aware**.
  A run covering one partition therefore destroyed every other partition,
  atomically, and exited successfully. This was previously a `tracing::warn!` on
  the API path only (and nothing at all on the DB path), so it never stopped
  anything: a Postgres full refresh scoped to one month, swapped into a
  monthly-partitioned table, lost the other eleven by the identical code path.
  The new `guard_full_refresh_shrink` runs before *every* swap site. Set
  `allow_full_refresh_shrink=True` for a shrink that is genuinely intended, or
  use `mode="incremental"` with `key=` / `mode="append"` to add rather than
  replace. A row count the sink cannot report is logged and does not block.

### Added
- CleverTap contract-capture tooling, because the paging contract is disputed
  (see below): `crates/quickhouse-core/tests/fixtures/clevertap/capture.py`
  captures and scrubs real pages into fixtures, and
  `examples/clevertap_contract_probe.py` walks a whole export chain and reports
  what each candidate termination rule *would* have read, as a percentage of the
  real chain. Both read-only.

### Fixed
- **CleverTap/HTTP-API error paths could panic on a non-ASCII response body.**
  Both sources built their error message with `&body[..body.len().min(200)]`,
  which slices a `String` at a fixed *byte* offset and panics outright when that
  offset falls inside a multi-byte UTF-8 sequence. Any sufficiently long vendor
  error message in a non-Latin script crashed the process instead of producing
  the error it was assembling. Replaced with a shared `source::body_head` that
  truncates bytes and decodes lossily.
- **CleverTap paging cursors are now percent-encoded.** The data-page URL was
  built by interpolation (`?cursor={cursor}`); an opaque vendor cursor
  containing `+`, `/`, `=` or `&` was silently corrupted on the wire — `+`
  decodes server-side as a space, and `&` truncates the parameter outright.
  Now built with `Url::query_pairs_mut`, matching `appsflyer::report_url`.
- **A CleverTap page whose `records` field is present but not an array is now an
  error** rather than a silent zero-row page. The previous
  `.and_then(as_array).unwrap_or_default()` turned a vendor protocol change into
  an invisible empty read that the caller reported as a clean success.

### Changed
- **CleverTap page errors now carry `code` and the full `error` value.** A
  `{"status":"fail","code":2}` response used to render as `unexpected status
  'fail' ` — a dangling empty field, with the one value indicating whether the
  condition is retryable dropped entirely, along with any non-string `error`.
  The response body head is now echoed too.
- **The CleverTap paging loop logs what it read and why it stopped**: page
  count, records per page, and the termination reason. It warns when it stops
  while still holding an unfollowed cursor, and when an export ends after a
  single page — the signature of a paging failure rather than an empty day.
  Every exit from this loop was previously a bare `break` that logged nothing.

### Documentation
- **The CleverTap paging contract is recorded as disputed and unverified.** The
  module previously asserted a contract "verified live against the sg1 region";
  a later production audit asserts a materially different one for the same
  region (`next_cursor` rather than `cursor`, `status:"success"` on every page,
  `code:2` as retryable, HTTP-200-shaped throttling). Neither is reproducible
  from this repository — there is no captured page or fixture, and the unit
  tests were hand-written from the same assumption as the code they test. The
  termination rule is deliberately left unchanged pending a captured raw page
  rather than swapped for an equally unverified one.
- Removed stale "BigQuery-only destination" claims left over from before
  `bc1ab45` (API sources gained ClickHouse support). One of them was
  load-bearing: `decode_api.rs` justified its *absence* of a `ch_range` clamp on
  the destination being BigQuery, which stopped being true. That is now recorded
  as a KNOWN GAP — an API source declaring a DATE/TIMESTAMP value outside
  ClickHouse's representable window is passed through rather than nulled with a
  counter, unlike every other decode path.
- Deleted an orphaned comment on `api_columns_of` describing a destination
  rejection (`ensure_api_dest_supported`) that was removed a release earlier.

## [0.14.1] - 2026-08-20

A single-defect patch release. 0.14.0's `merge_prune_key_range` shipped on by
default emitting SQL BigQuery refuses, so **every** BigQuery `MERGE` failed from
the moment it was deployed. Upgrade straight past 0.14.0 if you write to
BigQuery in `mode="incremental"`.

### Fixed
- **`merge_prune_key_range` (default `True` since 0.14.0) broke every BigQuery
  `MERGE`.** It expressed its bound as two scalar subqueries over the staging
  table inside the `ON` clause, and BigQuery rejects a subquery that references a
  table in a join predicate: `Unsupported subquery with table in join predicate`.
  That is an *analysis*-time rejection, so it did not depend on the data — every
  incremental transfer to BigQuery failed on its first merge after 0.14.0 went
  out, zero-row no-op runs included. Bounds are now resolved from the staging
  batch up front and pasted in as literals, which is legal in a join predicate
  and is also the form BigQuery prunes partitions and clustering blocks on, so
  the feature does what it was written to do. The literals are rendered by
  BigQuery itself (`FORMAT('%T', …)`): every type comes back in exact constant
  syntax, and the `MIN`/`MAX` that picks a bound is evaluated by the same engine,
  over the same table, as the `BETWEEN` that uses it.

  No data was lost by the outage: the watermark is persisted only *after* a
  successful merge, so each failed run left its cursor untouched and the next run
  re-read the same window. Catch-up is automatic on upgrade. If you worked around
  it by passing `merge_prune_key_range=False` on BigQuery-target syncs, you can
  drop the override — it is no longer doing anything for you.
- **`merge_prune_partition_by` had the identical defect, latent since 0.4.0**,
  both in the `ON` clause and in the `WHEN NOT MATCHED BY SOURCE` condition that
  scopes `delete_stale_in_window`. It went unnoticed only because it is opt-in;
  anyone who had adopted it would have hit this in 0.4.0. Both knobs now use the
  literal form.
- An empty staging batch (or a bound column that is all-`NULL` in it) leaves
  `MIN`/`MAX` NULL and now emits no bound at all rather than an unsatisfiable
  one. With `delete_stale_in_window` the `WHEN NOT MATCHED BY SOURCE` clause is
  dropped in that case — never emitted unscoped, which would delete the
  destination's whole history — matching what the old form evaluated to on an
  empty batch.

### Added
- **Live BigQuery `MERGE` tests that execute the generated statement**, covering
  key-range pruning, the partition-prune + `delete_stale_in_window` pair, and the
  zero-row case. Skipped unless `QUICKHOUSE_BQ_PROJECT` and
  `QUICKHOUSE_BQ_DATASET` name a dataset the test may create and drop tables in.
  Plus a credential-free assertion that no merge condition ever contains a
  subquery, in any combination of the prune knobs. The 0.14.0 form was rejected
  when BigQuery analysed it, so no assertion on the statement's text could have
  caught it — only handing it to BigQuery, even as a dry run, can.

### Changed
- A merge with pruning active now runs one extra small query first: `MIN`/`MAX`
  over the bounded columns of the staging table, which holds only the delta. Set
  `merge_prune_key_range=False`, and leave `merge_prune_partition_by` unset, to
  skip it.

## [0.14.0] - 2026-08-20

A performance release. Three independent measurements agreed that the reader was
never the bottleneck — quickhouse's entire extract-load-merge into ClickHouse
finished faster than a purpose-built Arrow reader took to *extract* the same
slice — so nothing here touches the read transport. What it does instead is turn
on parallelism that was structurally switched off, stop the BigQuery `MERGE`
full-scanning a table quickhouse itself clustered, and get the decode loop off
the async reactor.

### Changed — please read before upgrading
Four defaults changed. None of them reject a configuration that used to work,
but each changes what a call does:

- **`BigQuery(write_method=...)` now defaults to `"storage_write"`** instead of
  `"insert_all"`. The legacy `insertAll` path bills $0.01 per 200 MiB against
  Storage Write's $0.025/GB with 2 TiB/month free — roughly double, and slower.
  Storage Write uses a different API call on the same write permission
  (`CreateWriteStream`), so smoke-test a throwaway dataset before a large run,
  and pass `write_method="insert_all"` explicitly to keep the old path.
- **`parallelism` now defaults to `0`, meaning "derive from the host"** (CPUs
  available to this process, container CPU quota included) rather than a fixed
  `4`. An explicit value is still honoured exactly as before. Note this only
  raises a ceiling: whether a read actually fans out depends on it being
  partitionable at all — see `partition_source_expr` below.
- **Inserts are now coalesced.** Decoded batches accumulate to `insert_bytes`
  (new, default 32 MiB) before being sent, instead of one insert per batch.
  `batch_bytes` had silently been setting both, so at its 4 MiB default a
  19.4M-row table meant 900+ HTTP round-trips and 900+ new ClickHouse parts —
  against ClickHouse's own guidance of fewer, larger inserts, since part count
  drives background merge work that on Cloud competes with query memory. Set
  `insert_bytes=0` to restore one-insert-per-batch. This does not raise peak
  memory; see *Performance* below for why.
- **The generated BigQuery `MERGE` now bounds its destination scan to the
  staging batch's key range** (`merge_prune_key_range`, new, default `True`).
  Unlike `merge_prune_partition_by` this needs no immutability contract and is
  therefore safe to have on: bounding on the *join key* is a tautology, not an
  assumption — a destination row can only match by holding a staging row's exact
  key value, which is inside that batch's own `[MIN, MAX]` by construction — so
  no configuration exists in which it changes which rows merge. It is
  automatically skipped when `delete_stale_in_window` is set, where narrowing the
  `ON` clause would quietly reduce "replace this window" to "replace this key
  range". Pass `merge_prune_key_range=False` to restore the unbounded join.

### Added
- **`partition_source_expr` — parallel reads for `source_query` transfers.**
  This was the single largest unrealised speedup in the project. Range
  partitioning needs a key column it can probe `MIN`/`MAX` on and bound with an
  indexable predicate, and `source_query` hides that column behind its own
  projection, so *any* custom-query transfer silently ran single-stream however
  large it was — and since a `CAST` can only live in `source_query`, that covered
  essentially every non-trivial table. `parallelism` was simply inert for them.
  Have `source_query` additionally project the raw, indexed key column under a
  second name (e.g. `id AS id_raw`) and set `partition_source_expr="id_raw"`;
  the planner then probes and bounds on that bare pass-through column, exactly
  as `watermark_source_expr` already does for the incremental filter. Two costs
  are documented on the parameter: the probe now runs against the wrapped query,
  and an expression that is missing or non-integer is a hard error rather than a
  silent fallback — an explicitly requested fan-out that quietly collapses to one
  stream is the bug this exists to fix. Leaving it unset keeps the old
  single-stream behaviour, now logged rather than invisible.
- **`ClickHouse(settings={...})` — arbitrary ClickHouse settings passthrough**,
  sent as query parameters on every request (DDL, inserts, reads, swaps). Server
  behaviour that only ClickHouse can decide was previously unreachable from the
  client at any price. One concrete case it fixes today: on a Cloud service with
  lagging replicas, quickhouse's own post-swap row-count guard can read a stale
  replica, see 0 rows, and fail a run that in fact succeeded — now fixable from
  the caller with `{"select_sequential_consistency": "1"}`.
- **`max_memory_fraction` — size the memory ceiling from the host** instead of an
  absolute byte count, read from the cgroup limit where there is one. An absolute
  ceiling is the wrong *unit* once containers share a VM: four containers capped
  at 4 GiB on one 16 GiB box each need to size against their own 4 GiB, and only
  the container knows which it is. If the host won't report a limit (notably off
  Linux), `max_memory_bytes` is kept as configured rather than silently becoming
  unbounded.
- **`ClickHouse(insert_dedup_token=True)` — exactly-once inserts, opt-in.**
  Attaches a generated `insert_deduplication_token` that is unique per insert and
  identical across that insert's own retries, so a retry whose original the
  server had already committed is discarded rather than duplicating rows. It ships
  **off by default** on purpose: ClickHouse deduplicates per *block*, not per
  request, and a single insert large enough to be split server-side shares one
  token across its blocks — if that makes later blocks look like duplicates of
  the first they are dropped silently, which is data loss rather than a visible
  error. Coalesced inserts make multi-block inserts more likely. Verify on a
  `Replicated*MergeTree` with a large insert, comparing row counts, before
  enabling it in production.

### Performance
- **Decode no longer runs on the async reactor.** `CopyDecoder::feed` is a
  two-pass per-tuple parse into Arrow builders — the CPU-heaviest step in the
  pipeline — and it ran inline on the Tokio worker that owns the socket. That
  worker could poll nothing else for the duration of every parse, and the `COPY`
  stream sat idle between chunks instead of draining. The parse now runs on the
  blocking pool while the next chunk is pulled off the socket concurrently. One
  consequence worth knowing: `read_max_rows_per_sec` now bites one chunk later
  than it used to, since a chunk is already in hand when the throttle is checked.
  It still bounds the sustained rate. (The MySQL path is unchanged — it decodes
  per row between awaits, so it has no long inline CPU block to move.)
- **The Arrow IPC payload is serialized incrementally rather than materialized.**
  Compression already streamed; the serialization built a complete `Vec<u8>`
  first. Harmless at 4 MiB batches, which is why it had never mattered — but it
  would have become the dominant allocation of the pipeline the moment inserts
  were coalesced to tens of MiB, multiplied by `parallelism`. Peak serialization
  memory is now flat in the payload size, which is what lets `insert_bytes` grow
  without RSS following it, and keeps `max_memory_bytes` the honest single number
  it claims to be.

## [0.13.0] - 2026-07-31

### Changed — please read before upgrading
Two changes reject configurations that earlier versions accepted. Both were
silently destroying data, which is why they're now errors rather than warnings,
but each can turn a currently-"working" call into a startup failure:

- **A row-merging ClickHouse engine with no `key`/`order_by` is now a config
  error.** If you have a `sync()` that creates a table in `mode="incremental"`
  (which defaults to `ReplacingMergeTree`) without passing `key` or `order_by`,
  it will now fail up front instead of creating a table whose first background
  merge collapses it to a single row. Any table already created that way is
  already damaged — the error is telling you about a latent bug, not causing
  one. See the entry under *Fixed* below.
- **`mode="full"` against an existing ClickHouse table no longer rewrites its
  engine/`ORDER BY`/`PARTITION BY`** from the `engine`/`order_by`/`partition_by`
  arguments (or their defaults, when omitted). Full-refresh staging clones the
  destination's actual DDL instead. If you were relying on a full refresh to
  change an existing table's structure, drop the table first — passing different
  arguments no longer has that effect.

Also note, for `write_method="storage_write"` users: writes now go to a
per-call *committed* stream rather than the `_default` stream. This is what makes
the exactly-once fix possible (`_default` cannot carry offsets) and needs no
config change, but it is a different BigQuery API call
(`CreateWriteStream` rather than `GetWriteStream`) on the same write permission
— worth a smoke test on a throwaway dataset before a large run.

### Fixed
- **BigQuery writes could permanently duplicate rows.** Both write paths retry a
  transient failure, and "transient" includes the case where the server
  committed the rows but the acknowledgement was lost — so a retry rewrote them.
  Nothing caught it afterwards: `insertAll` sent `insert_id: None`, disabling
  BigQuery's own row-level dedup; the Storage Write path appended to the
  offset-less `_default` stream; and the incremental `MERGE` read its staging
  table directly, where `WHEN NOT MATCHED THEN INSERT` fires once per source row
  (BigQuery only rejects a *target* row matched more than once). A key not yet in
  the destination was therefore inserted twice, the watermark still advanced, the
  sync still reported success, and no later run could repair it — a subsequent
  merge updates both copies identically. Now: `insertAll` sends a deterministic
  per-row `insert_id` (stable across a request's retries, distinct between rows);
  the Storage Write path appends at an explicit offset on a committed stream, so
  a re-append the server already has comes back `ALREADY_EXISTS` and is treated
  as the success it is; and the `MERGE` deduplicates staging by `key` first, so a
  duplicate reaching staging by any route still can't reach the destination.
  The dedup keeps the highest-watermark row per key, which also fixes a source
  batch legitimately holding two rows for one key — previously a hard
  "MERGE must match at most one source row" failure, now last-write-wins,
  matching what `ReplacingMergeTree(<watermark>)` does with the same input.
- **A multi-line `source_query` broke incremental sync into BigQuery.** The
  GoogleSQL escaping for the hand-built watermark statements escaped backslashes
  and quotes but not newlines, and a quoted (non-triple) GoogleSQL literal can't
  carry a raw newline. Since the default state key *is* the `source_query` text,
  any query written across several lines produced an unclosed string literal.
  Confusingly ordered, too: `read_last_watermark` returns `Ok(None)` while the
  state table doesn't exist yet, so run 1 read the whole table and succeeded,
  and only run 2 onward failed — permanently, with the cursor frozen. Newlines
  and carriage returns are now escaped in both copies of that function.
- **ClickHouse incremental sync with no `key`/`order_by` could empty the table.**
  Incremental mode defaults to `ReplacingMergeTree`, and `key` was only mandatory
  for a destination that stages its incremental writes (BigQuery) — so a
  ClickHouse table created without either got
  `ReplacingMergeTree(<watermark>) ORDER BY (tuple())`. That's a genuinely empty
  sorting key, and a row-merging engine treats rows equal on the sorting key as
  the same row: with no columns in it, every row in a part compares equal, and
  the first background merge collapses the part to a single row. Runs up to that
  point all reported success with matching row counts. `create_table` now refuses
  the combination, naming `key`/`order_by`, for every engine whose merge
  semantics depend on the sorting key (`Replacing`/`Collapsing`/
  `VersionedCollapsing`/`Summing`/`AggregatingMergeTree`, including
  `Replicated*` and any explicit parameter list). Plain `MergeTree` keeps every
  row, so an unsorted table there is still allowed.
- **Passing both `source_table` and `source_query` decoded data with the wrong
  types.** `source_table`'s documented contract is "ignored if `source_query` is
  set", and `copy_sql`/`max_watermark`/`select_sql` all honour it — but the
  schema probe alone inverted the precedence, resolving column types from the
  bare table while the rows came from the query. PostgreSQL's binary `COPY`
  carries no per-field type tag, so the query's bytes were decoded against the
  table's OIDs, and because the field readers take a byte-count prefix, a widened
  column was silently truncated rather than erroring (`id::bigint` over an `int4`
  column read the high 4 bytes of each `i64` — every value `0`). The probe now
  follows the query, matching every other consumer, and warns that
  `source_table` is being ignored. When both are set the table is no longer
  consulted for `NOT NULL` either, since a join in the query can make a
  `NOT NULL` base column nullable in the result.
- The ClickHouse sink re-ran the `_quickhouse_state` chunk-resume migration
  `ALTER` on *every* `sync()`, even when the table already had the columns (it
  always does since 0.5). On a replicated engine (e.g. ClickHouse Cloud) an
  `ADD COLUMN IF NOT EXISTS` that changes nothing still bumps the table's
  metadata version, so this churned a cluster-wide counter and raced concurrent
  syncs into `517 CANNOT_ASSIGN_ALTER`, aborting otherwise-healthy runs
  (including no-op ones). `ensure_state_table` now probes `system.columns`
  first and issues the `ALTER` only when a column is genuinely absent — at most
  once per table, and never for a table created by 0.5+. No data or cursor
  impact; the abort happened before any write.
- BigQuery-source incremental sync against a numeric/boolean watermark failed
  with `INT64 > STRING` (etc.) on every run once a cursor was persisted: the
  upper bound (this run's snapshot max) was CAST-typed but the lower bound
  (the persisted cursor) was still emitted as a bare quoted STRING literal.
  Both bounds are now typed consistently.
- A nullable incremental `watermark` column silently excluded every row with
  a `NULL` value there, forever — `WHERE watermark > x` never matches NULL,
  but the transfer still reported success. A PostgreSQL/MySQL source now
  warns (with the row count) when this is detected.
- `mode="full"` against an *existing* ClickHouse destination silently
  replaced its engine/`ORDER BY`/`PARTITION BY` with whatever `engine`/
  `order_by`/`partition_by` happened to be passed (or their defaults, if
  omitted) — the swap adopts staging's DDL, and staging was always rebuilt
  from those arguments rather than the destination's actual structure.
  Full-refresh staging now clones the existing destination's DDL instead;
  `evolve_schema=True` is what now adds a genuinely new source column to it
  (previously added for free, an inconsistency with every other schema-drift
  path). Deliberately changing an existing table's DDL now requires dropping
  it first. The same "schema follows the destination" fix also applies to
  **incremental** mode's staging table (BigQuery only — the sole destination
  that stages for incremental): it previously rebuilt staging fresh from the
  resolved source schema on every run, which could drift from whatever
  `type_overrides`/`column_transform_types` the destination was actually
  created with on an earlier run and break the incremental `MERGE`.
- Nullability for DDL generated from scratch was always resolved from the
  source schema, with no way to force a column `NOT NULL` unless it was also
  a `key`/`order_by`/`primary_key` column — a column used only in
  `partition_by`'s expression (e.g. `toYYYYMM(create_date)`) could end up
  `Nullable(...)` (e.g. every BigQuery column not explicitly `REQUIRED`),
  which ClickHouse rejects as a partition key. New `not_null=[...]` forces it.
- `column_transforms` paired with `type_overrides` to change a column's type
  (as `column_transforms`' own doc suggested) didn't actually work:
  `type_overrides` only changes the declared *destination* type string, not
  the Arrow type this crate decodes the source's wire data as — so the
  column was still decoded (and could silently misdecode) as its original
  type. New `column_transform_types={col: "<Arrow type>"}` declares the
  transformed decode type explicitly.

### Added
- `validate=` on `sync()`: an optional **preventive data-quality gate**. The
  transfer loads its per-run staging table as usual, then — *before* promoting
  it (the atomic swap for a full refresh, or the `MERGE`/insert for an
  incremental) — runs a validation callback against the staging table; if it
  raises, the promotion is aborted, staging is dropped, and `sync()` fails, so
  rejected data never reaches the destination. Pass a new `quickhouse.Validation`
  (a [Great Expectations](https://greatexpectations.io/) suite run against the
  staging table via a GX SQL datasource you point at the destination) or any
  `callable(info) -> None` that raises to reject. Optional dependency:
  `pip install quickhouse[quality]`. Works in **full-refresh and incremental**
  mode, into **either destination** — a ClickHouse incremental sync (which
  normally inserts directly, with no staging) is transparently routed through a
  staging table when a gate is attached, then promoted via `INSERT … SELECT`
  (`ReplacingMergeTree` dedups the promoted rows as usual). Append mode and
  `chunk_rows` (keyset resumable reads) commit directly with no single staging
  table to gate, so they raise a clear config error rather than silently
  skipping the validation.
- `watermark_source_expr` (PostgreSQL/MySQL sources): a raw SQL expression
  used in place of `watermark` when building the incremental filter and the
  boundary-max probe, leaving the projected `watermark` output untouched.
  Fixes a full-scan-on-every-run case: when `source_query` computes
  `watermark` via a transform (a cast, a timezone shift, ...) rather than a
  bare pass-through of an indexed base-table column, the generated
  `WHERE watermark > $1` binds to that computed value, not the underlying
  column, so no index can serve it — confirmed on a 49.9M-row table (594x
  planner cost; 1/5 runs succeeding under hot-standby query cancellation vs.
  5/5 once filtered on the raw column instead).
- `numeric_as_decimal="Decimal(P, S)"` on `sync()`: decode **every**
  arbitrary-precision decimal source column (PostgreSQL `numeric`, MySQL
  `DECIMAL`, BigQuery `NUMERIC`) exactly, rather than through the default lossy
  `Float64` round-trip that reproduces a stored `32.9` as `32.89999999999999`.
  Exact decoding was already reachable per column via
  `type_overrides={col: "Decimal(P,S)"}` — the problem being that it has to be
  remembered for every affected column in every table, and forgetting one is
  silent (confirmed in production: 2,457 of 179,478 sampled rows of one Odoo
  `numeric` column already carry exactly this noise, and 7 of 734,047 rows of
  another). A per-column `type_overrides` entry still wins. **Not the default**,
  because it changes the destination column type — against a table already
  created with a `Float64`/`FLOAT64` column you'd be writing a decimal into a
  float. Choose `S` for the column's real range: a value that doesn't fit is
  coerced to NULL (counted and warned about, as an explicit override already
  was). `P > 38` needs `Decimal256`, still unsupported.
- `tinyint1_as_bool=False` on `sync()` (MySQL sources): read a `tinyint(1)`
  column as the integer it is (`Int8`, or `UInt8` when UNSIGNED) instead of a
  boolean. MySQL has no boolean type — `BOOL` is an alias for `tinyint(1)` — so
  display width is the only signal, and this crate followed that convention
  unconditionally. It doesn't hold universally: schemas that store genuine small
  integers in a `tinyint(1)` (Odoo, for one) had every non-zero value decoded to
  `true` and written as `1`, destroying the difference between `2` and `3`. This
  caused a real production incident across 9 columns in 8 tables, and
  `type_overrides` cannot repair it — the boolean decoder flattens the value
  before the declared destination type is relevant. Left at the default `True`,
  any value outside `{0, 1}` is now counted and warned about at the end of the
  read, instead of passing unnoticed.

## [0.12.1] - 2026-07-27

### Changed
- Internal refactor: the destination layer is now an object-safe **`Sink` trait**
  (`#[async_trait]`, dispatched as `Arc<dyn Sink>`) instead of a closed enum.
  Each built-in destination (ClickHouse, BigQuery) is a trait impl, and the
  engine-specific capabilities (staged-merge upsert, chunked-resume cursor) are
  overridable trait methods with safe defaults — so a new destination implements
  only what it supports. Exported from `quickhouse-core` (`Sink`, `build_sink`)
  as an extension seam for external Rust crates implementing custom engines.
  No change to the Python API or to any transfer's behavior (byte-identical;
  the full existing test suite is unchanged and green).

## [0.12.0] - 2026-07-27

### Added
- A generic **`HttpApi`** source for arbitrary REST/JSON or CSV endpoints (the
  config-driven complement to the purpose-built CleverTap/AppsFlyer sources):
  GET/POST with caller-supplied headers (auth), `{from}`/`{to}` date
  substitution in the URL/body, JSON (records array at a dotted `records_path`)
  or CSV bodies, and optional cursor pagination (`next_cursor_path` +
  `cursor_param`). Writes to BigQuery or ClickHouse; declared-schema columns and
  the incremental/append/lookback machinery are shared with the other API
  sources.

## [0.11.0] - 2026-07-27

### Added
- HTTP API sources (CleverTap, AppsFlyer) can now write to a **ClickHouse**
  destination, not just BigQuery — the transfer flows through the same `Sink`
  abstraction. (BigQuery-specific type-name seeding is skipped for ClickHouse,
  which takes its column types from the resolved Arrow/ClickHouse mapping.)

### Removed
- The API-source "BigQuery destination only" restriction.

### Added
- mTLS (client-certificate auth) for the PostgreSQL and MySQL sources: set
  `client_cert_file` + `client_key_file` together on `Postgres`/`MySQL`
  (Postgres via rustls `with_client_auth_cert`; MySQL via mysql_async
  `ClientIdentity`). Additive; omitting them keeps the prior no-client-auth
  behavior. Passing only one is a clear config error.

## [0.9.0] - 2026-07-27

### Added
- Richer authentication (all additive; existing calls unchanged):
  - `Postgres`/`MySQL` accept discrete `host`/`port`/`user`/`password`/`database`
    fields as an alternative to the DSN string (percent-encoded and assembled
    into a DSN; pass one or the other, not both).
  - `BigQuery` accepts inline `credentials_json` (service-account key contents,
    e.g. from a secrets manager) alongside `credentials_file`/ADC; it takes
    precedence when both are set.

## [0.8.0] - 2026-07-27

### Added
- Configurable internal names via new `sync()` arguments (defaults unchanged, so
  existing calls are byte-identical): `state_table_name` (default
  `_quickhouse_state`), `staging_suffix` (default `_quickhouse_tmp`), and
  `application_name` (default `quickhouse`, the PostgreSQL `application_name`).
- A command-line runner: `quickhouse run job.toml` (and `quickhouse --version`),
  installed as a console script. TOML job files have `[source]`/`[target]`/`[sync]`
  tables with `${ENV_VAR}` expansion. New `[cli]` extra pulls the TOML parser on
  Python < 3.11 (3.11+ uses stdlib `tomllib`).

## [0.7.2] - 2026-07-26

### Added
- `examples/` directory with runnable end-to-end scripts (Postgres → ClickHouse,
  incremental, MySQL → BigQuery, CleverTap append → BigQuery).
- Community health files: issue and pull-request templates, `CODE_OF_CONDUCT.md`.
- A documented stability & versioning policy, and *experimental* markers on the
  sharper-edged knobs (`chunk_rows`, `merge_prune_partition_by`,
  `delete_stale_in_window`, `storage_write`, `column_transforms`).

### Changed
- CI now runs the full test suite (including the MySQL and S3-archival suites)
  across Python 3.9 and 3.12, and enforces `cargo fmt` + `clippy` gates.
- Neutralized ERP-specific example naming in the docs and benchmark (generic
  order-line schema; `created_at`/`updated_at` in the pruning examples).

## [0.7.1] - 2026-07-26

### Added
- `CHANGELOG.md` and `SECURITY.md`.
- README: source ↔ destination compatibility matrix, a "when to use / when not
  to use" section, and a pre-1.0 stability note.

### Changed
- Corrected the prebuilt-wheel platform list in the README to match the release
  pipeline (Linux x86_64, macOS Apple Silicon, Windows x64; other platforms build
  from the sdist).
- Richer PyPI/crates metadata (per-minor Python + `Typing :: Typed` classifiers,
  `Documentation`/`Changelog` URLs, refreshed descriptions).

### Fixed
- Stale `.gitignore` rules that referenced the pre-rename `etlhouse` package path
  (locally built `python/quickhouse/` extension artifacts are now ignored).

## [0.7.0] - 2026-07-26

### Added
- HTTP API sources: `mode="append"` bronze-landing writes (insert without
  staging/merge/swap), a `lookback_days` rolling re-pull window, and a
  window-scoped `delete_stale_in_window` (`MERGE … WHEN NOT MATCHED BY SOURCE`,
  requires `merge_prune_partition_by`).

## [0.6.1] - 2026-07-26

### Fixed
- CleverTap top-level `ts` is a packed `yyyyMMddHHmmSS` integer (not epoch
  seconds); it no longer overflows to a silent `NULL` in declared
  TIMESTAMP/DATETIME/DATE columns.

### Added
- Warnings when a declared date/time column parses to `NULL` for every source
  value, and when a full-refresh would shrink an existing API destination.

## [0.6.0] - 2026-07-26

### Added
- CleverTap and AppsFlyer HTTP API sources → BigQuery, with a caller-declared
  output schema (`ApiColumn`).

## [0.5.0] - 2026-07-26

### Added
- Keyset resumable reads (`chunk_rows`), source retry/backoff
  (`retry_max_attempts`), declarative `column_transforms`, exact
  Decimal128 → BigQuery `NUMERIC`, and destination schema evolution
  (`evolve_schema`).

### Fixed
- MySQL `TEXT` columns now map to `STRING` (not `BYTES`); a null incremental
  watermark no longer crashes the Arrow schema check.

## [0.4.0] - 2026-07-25

### Added
- Incremental cursor control (`state_key`, `seed_watermark`/`skip_to_max`,
  `advance_watermark`) and cheaper MERGE pruning (`merge_prune_partition_by`).
- Golden decode-matrix tests for the Postgres and BigQuery type paths.

## [0.3.5] - 2026-07-25

### Fixed
- MySQL decoder now emits a UTC-aware timestamp array (regression from 0.3.4 that
  broke MySQL → BigQuery `TIMESTAMP`).

## [0.3.4] - 2026-07-25

### Added
- `read_max_rows_per_sec` source-read throttling to keep bulk exports gentle on a
  production database.

### Fixed
- MySQL `DATETIME`/`TIMESTAMP` now map to BigQuery `TIMESTAMP` (UTC-aware).

## [0.3.3] - 2026-07-24

### Fixed
- BigQuery staging tables now use a per-run-unique name, fixing streaming-insert
  failures on rapid re-runs/retries (and cleaning up staging on the error path).

## [0.3.2] - 2026-07-23

### Added
- Optional S3/Parquet data-lake archival of every synced batch (ClickHouse
  destinations).

## [0.3.1] - 2026-07-22

### Fixed
- BigQuery date-range and SQL-escaping bugs; exact decimal precision via
  `type_overrides`.

## [0.3.0] - 2026-07-22

### Added
- **BigQuery as a destination** (in addition to source), and an opt-in BigQuery
  Storage Write API path.

### Fixed
- Replaced the copy-job swap that could silently empty a BigQuery full-refresh
  destination.

## [0.2.4] - 2026-07-20

### Fixed
- Hardened date/time handling for legacy data; usage-focused documentation pass.

## [0.2.3] - 2026-07-17

### Fixed
- Release/version-metadata correction (no functional change).

## [0.2.2] - 2026-07-17

### Added
- Byte-budgeted memory pipeline, streaming zstd uploads, and insert retry/backoff.

## [0.2.1] - 2026-07-17

### Changed
- **Renamed the project `etlhouse` → `quickhouse`** (first release under the new
  name).

## [0.2.0] - 2026-07-17

### Added
- MySQL and BigQuery **sources**, a tqdm progress bar, and structured sync logging.

## [0.1.1] - 2026-07-16

### Added
- TLS support for PostgreSQL connections.

## [0.1.0] - 2026-07-16

### Added
- Initial release: parallel, bounded-memory PostgreSQL → ClickHouse transfer with
  automatic DDL, full-refresh and incremental modes, and type mapping.

[Unreleased]: https://github.com/mmirzafahmi/quickhouse/compare/v0.18.0...HEAD
[0.18.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.14.1...v0.15.0
[0.14.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.14.0...v0.14.1
[0.14.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.12.1...v0.13.0
[0.12.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.7.2...v0.8.0
[0.7.2]: https://github.com/mmirzafahmi/quickhouse/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.3.5...v0.4.0
[0.3.5]: https://github.com/mmirzafahmi/quickhouse/compare/v0.3.4...v0.3.5
[0.3.4]: https://github.com/mmirzafahmi/quickhouse/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/mmirzafahmi/quickhouse/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/mmirzafahmi/quickhouse/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.2.4...v0.3.0
[0.2.4]: https://github.com/mmirzafahmi/quickhouse/compare/v0.2.3...v0.2.4
[0.2.3]: https://github.com/mmirzafahmi/quickhouse/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/mmirzafahmi/quickhouse/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/mmirzafahmi/quickhouse/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/mmirzafahmi/quickhouse/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/mmirzafahmi/quickhouse/releases/tag/v0.1.0
