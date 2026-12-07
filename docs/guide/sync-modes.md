# Sync modes

`sync()` runs in one of three modes, chosen with `mode=`.

```{raw} html
<div class="qh-modes">
  <a class="qh-mode qh-mode--current" href="#full-refresh" aria-current="page">
    <div class="qh-mode__name">full</div>
    <div class="qh-mode__desc">Reload the whole table, swap it in atomically. Replaces what is there.</div>
  </a>
  <a class="qh-mode" href="#incremental">
    <div class="qh-mode__name">incremental</div>
    <div class="qh-mode__desc">Only rows past the watermark. Idempotent; dedup on <code>key</code>.</div>
  </a>
  <a class="qh-mode" href="#append-bronze-landing">
    <div class="qh-mode__name">append</div>
    <div class="qh-mode__desc">Bronze landing for HTTP sources, DataFrames and CSV — no merge, no dedup.</div>
  </a>
</div>
```

## Full refresh

`mode="full"` reloads the whole table into a staging table, then swaps it into
place atomically — a crash mid-run never leaves the destination partial. The
watermark is unused and ignored in this mode, and the returned `new_watermark`
is `None`.

```{warning}
**`mode` used to default to `"full"`. Since 0.15.0 it is required**, because a
full refresh *replaces* the destination and neither sink's swap is
partition-aware: a run covering one partition destroys every other partition,
atomically and with a success exit. Relatedly, a full refresh that would leave
the destination with **fewer** rows than it had is now refused — pass
`allow_full_refresh_shrink=True` if the source genuinely did lose rows, or use
`mode="incremental"` with `key=` / `mode="append"` to add rather than replace.
```

For a **BigQuery destination** the swap runs as a query (a billed scan of the
staged data), not a free copy job — BigQuery's copy jobs can silently skip rows
still sitting in a table's streaming buffer, so a real query is what keeps this
correct rather than just fast.

```{admonition} One accepted tradeoff on the ClickHouse path
:class: note
An insert retried after a *lost acknowledgment* (not after a crash — the
transfer is still running) can duplicate one batch's rows in the staging table,
since `mode="full"` has no engine-level dedup like `ReplacingMergeTree`. Rare,
and harmless for `key`-based incremental syncs, but worth knowing if you see an
unexpected small over-count on a full refresh right after a transient network
blip.
```

## Incremental

`mode="incremental"` tracks a high-water mark (the `watermark` column) in a
small state table in the destination and copies only newer rows. Re-running with
no new data does nothing.

```python
qh.sync(
    src, dst,
    dest_table="orders", source_table="orders",
    mode="incremental",
    watermark="updated_at",   # required
    key=["id"],
)
```

Updated rows (same `key`, newer `watermark`) are **deduplicated on `key`**, and
this is where the destinations differ:

- **ClickHouse** dedupes lazily via `ReplacingMergeTree` at merge time, the
  engine an incremental run creates. An existing table whose engine keeps
  every row instead (a plain `MergeTree`, such as `mode="full"` creates) keeps
  every copy, and the run raises `non_replacing_incremental_target`.
- **BigQuery** has no engine-level equivalent, so writes are staged and then
  upserted via a `MERGE` statement matched on `key` — which is therefore
  **required** for BigQuery incremental syncs (unlike everywhere else, where it
  is optional). The MERGE bills for bytes scanned but is naturally idempotent.

A row whose `key` is `NULL` can't be deduplicated on either: ClickHouse doesn't
allow `NULL` in a sorting key, and a `NULL` never matches in a `MERGE`. Every
mode and source leaves such a row out and counts it in a `null_key` warning
(before 0.20.12, a database source failed the write and an API source stored
`''` or `0` there). Likewise, a row whose watermark is `NULL` is left out of a
`ReplacingMergeTree`, whose version column can't be `NULL`, and counted in
`null_watermark`. A `NULL` in another column that can't be `NULL` (one in
`order_by`, `primary_key` or `not_null`, or a collapsing sign) doesn't make the
row meaningless, so the row is written with the column type's default there
(`''`, `0`, `1970-01-01`, an `Enum`'s lowest value) and counted in
`null_defaulted` (before 0.20.13, a database source failed the write and an API
source stored the default without a word).

### Recreating the destination

`engine`, `order_by`, `partition_by` and `type_overrides` only apply when a
table is created, so dropping the destination and letting the next run create
it is how you change them (a `type_overrides` entry that an existing column's
type disagrees with raises `ignored_type_override`). The cursor lives in `_quickhouse_state`, not in the
table. A run that creates the destination while its state key still holds a
cursor (or a `chunk_rows` resume marker) starts over, as a first run does, so
the new table gets every row; it clears the old cursor and raises
`recreated_destination`, whose `sample` is that cursor. To start the new table
past it on purpose, pass it as `seed_watermark`.

### Catching late-arriving rows

For daily syncs that need to catch late-arriving or edited rows, set
`lookback_seconds` to re-scan a trailing window of the watermark (e.g.
`3 * 86400` for the last three days). The dedup above keeps that overlap from
creating duplicates. Requires `key` or `order_by`, and a date/timestamp
watermark. `0` (default) disables lookback. For an integer watermark, set
`lookback_ids` instead (below).

### Out-of-order commits

*New in 0.23.0.*

A polling cursor assumes rows become visible in watermark order. They don't
quite: an auto-increment id, a sequence value or an `updated_at` default is
assigned when the row is *inserted*, but the row is visible to other sessions
only when its transaction *commits*. A transaction that takes id 1001 and
commits after another transaction's id 1002 leaves a moment where 1002 is
visible and 1001 isn't. An incremental run in that moment reads up to 1002,
saves 1002 as its cursor, and the next run starts at `id > 1002`: row 1001 is
never read.

The fix is to re-read a margin below the cursor on every run:

- `lookback_ids=N` for an integer watermark: the lower bound becomes
  `cursor - N`, so the ids handed out up to `N` below the cursor are read
  again. It saturates at the column type's minimum (an unsigned id never goes
  below 0).
- `lookback_seconds=N` for a date or timestamp watermark, as above.

```python
qh.sync(
    src, dst, "orders",
    source_table="orders",
    mode="incremental",
    watermark="id",
    key=["id"],
    lookback_ids=10_000,   # >= ids handed out during the longest write transaction
)
```

Size `N` to at least the ids your writers hand out while the longest write
transaction is open: a row is caught as long as no more than `N` ids were taken
after its own before it committed. The overlap costs re-reading up to `N` rows
on every run, which an index on the watermark keeps a range scan. The re-read
rows are deduplicated by the key merge (a ClickHouse `ReplacingMergeTree`, a
BigQuery `MERGE`), so `lookback_ids`, like `lookback_seconds`, requires `key`
or `order_by` and incremental mode. An append, and so a CSV destination, can't
deduplicate and refuses both. `lookback_ids` on a date or timestamp watermark,
`lookback_seconds` on an integer one, and both at once are refused.

### When the cursor can't advance

A cursor the source can't compare shows up as a run that succeeds with 0 rows,
and every run after it does the same. quickhouse checks for this on every
incremental run that has a cursor:

- **Before reading,** it evaluates the lower bound on the source
  (`SELECT (<bound>) IS NULL`, one round trip that touches no table). If the
  bound is `NULL`, the run fails with an error naming the `state_key` and the
  cursor, since `watermark > NULL` matches nothing. BigQuery sources skip this:
  their typed literals fail the query outright instead.
- **From the `MAX(watermark)` probe,** at no extra cost, it raises
  `watermark_ahead_of_source` when the cursor is past the source's MAX, and
  `watermark_not_advanced` when the MAX is past the lower bound but the read
  returned nothing. Neither applies when no MAX was read: a resumed
  `chunk_rows` read, or a timestamp watermark whose MAX `probe_max_cost`
  priced out with `lookback_seconds` (or `lookback_ids`) set, whose cursor comes from the rows it
  reads. The cursor then goes back to the MAX.
- **For an integer watermark whose cursor is past the MAX,** it asks the
  source's id generator why first: MySQL's `AUTO_INCREMENT`, or the
  PostgreSQL sequence behind a `serial` or identity column. Still past the
  cursor, the newest rows were deleted, and moving the cursor back costs a
  re-read. At or below it, the table was recreated (or its ids reset), and
  every id from its first one up to the MAX is a new row: the run fails with
  `source_key_reset` before reading anything, the cursor left as it was,
  whatever `fail_on_warnings` says. Reload the destination then (drop it, or
  run `mode="full"`). When the generator can't be read, the cursor goes back
  with a `watermark_ahead_of_source` that says so.

### Cursor control

A few knobs make the incremental cursor robust in the real world (all
incremental-mode only):

```{raw} html
<div class="qh-params">
  <div>
    <div>
      <div class="qh-params__name">state_key</div>
      <div class="qh-params__type">Optional[str] = None</div>
    </div>
    <p class="qh-params__desc">Pins the cursor's identity in the internal <code>_quickhouse_state</code> table. By default it's keyed by the source table (or <code>source_query</code> text) + destination &mdash; so editing a <code>source_query</code>'s <code>WHERE</code> would silently start a fresh full pull, and two syncs into one destination tracking different <code>watermark</code> columns would clobber each other's cursor. Set <code>state_key="orders:updated_at"</code> to give each a stable, distinct identity.</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">seed_watermark</div>
      <div class="qh-params__type">Optional[str] = None</div>
    </div>
    <p class="qh-params__desc">Seeds the cursor on the <strong>first</strong> run only, then self-retires, to an explicit floor value. Mutually exclusive with <code>skip_to_max</code>; safe to leave set.</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">skip_to_max</div>
      <div class="qh-params__type">bool = False</div>
    </div>
    <p class="qh-params__desc">Seeds the cursor on the <strong>first</strong> run only, then self-retires, to the source's current <code>MAX(watermark)</code>, reading almost nothing &mdash; for when the destination already holds complete data from a prior pipeline and a full first pull would be a waste. Mutually exclusive with <code>seed_watermark</code>; safe to leave set.</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">advance_watermark</div>
      <div class="qh-params__type">bool = True</div>
    </div>
    <p class="qh-params__desc">Set to <code>False</code> to read and merge a window <em>without</em> moving the cursor &mdash; for loading a historical backfill without rewinding your regular schedule. The computed watermark is still returned in <code>TransferResult.new_watermark</code>. To read a long backfill from a hot standby, sweep it in key windows with <code>window_bounds</code> (see <em>Performance &amp; safety</em>).</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">chunk_rows</div>
      <div class="qh-params__type">Optional[int] = None &mdash; experimental</div>
    </div>
    <p class="qh-params__desc">Reads the source in keyset-ordered chunks of <code>N</code> rows, committing the cursor per chunk so a mid-read failure resumes instead of restarting. <strong>Incremental only</strong>, and the keyset column (<code>partition_column</code>, else the first <code>key</code>) must be a <strong>unique, NOT NULL integer</strong>. Single-stream (<code>parallelism</code> is ignored). <code>None</code> (default) = one read. On BigQuery each chunk is staged and <code>MERGE</code>d on its own, so a destination clustered by <code>key</code> keeps each merge to its own key range, while an unclustered one is scanned in full once per chunk. With <code>source_query</code>, the keyset is accepted when quickhouse can prove it NOT NULL: on PostgreSQL, a plain NOT NULL table column in a query with no outer join or grouping sets; on MySQL, the query's own result metadata. A resume marker belongs to the read that wrote it: under a shared <code>state_key</code> (or a shared <code>source_table</code>, the default key), a different query doesn't resume it, reads from the saved cursor instead, and raises <code>abandoned_resume_marker</code>. Give each backfill range its own <code>state_key</code>, or a failed range's marker is replaced by the next range's.</p>
  </div>
  <div>
    <div>
      <div class="qh-params__name">keyset_not_null</div>
      <div class="qh-params__type">bool = False</div>
    </div>
    <p class="qh-params__desc">With <code>chunk_rows</code> and <code>source_query</code>: assert that the keyset column never holds <code>NULL</code> where quickhouse can't prove it (a view, a keyset from the nullable side of a join). A <code>NULL</code> key is silently skipped by the cursor, so a wrong assertion loses those rows.</p>
  </div>
</div>
```

### MERGE cost on large BigQuery tables

By default an incremental `MERGE` scans the whole destination table (it joins on
`key` only), so upserting a few delta rows into a huge partitioned table bills
the whole table each run.

```python
qh.sync(..., mode="incremental", key=["id"],
        merge_prune_partition_by="created_at")   # bound the scan
```

`merge_prune_partition_by="<col>"` bounds the scan to the staging batch's range
and lets BigQuery prune partitions.

```{admonition} Only for an immutable column
:class: danger
Point it **only** at a column whose value never changes for a given `key` — a
`created_at`/inserted-at column that is also the partition column. Do **not**
point it at an `updated_at` column: an updated row's new value lands in a
different partition than the existing row, so pruning would miss it and *insert a
duplicate key* instead of updating. quickhouse can't detect mutability, so this
is a deliberate opt-in; the default full scan is always correct.
```

`merge_prune_key_range=True` (the default since 0.14.0) additionally bounds the
scan to the batch's `[MIN, MAX]` on the merge `key` itself. That one needs no
immutability contract — it's a tautology, since a destination row can only match
by holding a key the batch contains.

But a range only prunes as well as the changed keys cluster. On an append-only
table the delta sits at the top of the key space and the range is narrow; on a
table whose rows are *updated after insert* — a user profile, an order status, a
voucher redemption — the changed keys are scattered across the whole key space,
`[MIN, MAX]` covers nearly everything, and the bound is correct and useless at
the same time. Measured on one such table, correctly clustered on its merge key:
still ~half the table scanned per run.

`merge_prune_key_list_max=N` (new in 0.15.0, default `0` = off) is the tighter
form. When the batch holds at most `N` distinct key values, the bound becomes
that exact list — `T.k IN (v1, v2, …)` — which BigQuery prunes just as well on a
clustered table and which does *not* degrade when the keys are scattered.

```python
qh.sync(..., mode="incremental", key=["id"],
        merge_prune_key_list_max=5_000)
```

Same tautology, no new contract. It costs one small extra query per merge, and
if the batch turns out to hold more distinct keys than `N` the list is abandoned
and the range bound is used — so `N` really is a ceiling on statement size.
Single-column `key` only.

```{admonition} A bound only helps if the table is clustered by the key
:class: warning
None of this prunes anything on a destination that isn't clustered by the merge
key — the statement scans the whole table, every run, silently. quickhouse's own
generated DDL clusters by `key`, so this bites tables created some other way; a
measured 11.3 GiB unclustered table scanned ~10.4 GiB per run, 42 times in a
week. Since 0.15.0 quickhouse **warns** in that case, as a `TransferWarning` with
kind `"unclustered_merge_target"`.
```

(delete-stale-in-window)=
### Converging with a source that deletes rows

An incremental sync is insert-and-update only. It finds rows whose watermark
moved; a row the source **deleted** has no watermark to move, so nothing about it
ever reaches the destination again and it stays there forever. Against any source
that hard-deletes as a matter of routine — an ERP cancelling reservations, a
queue draining, a "soft delete" that is really a `DELETE` — the destination
drifts one-directionally and without bound.

It also hides well, because the distortion is lopsided. A measured production
table carried **+1.30% phantom rows against +0.0168% on a quantity sum**: every
COUNT-based model over-reported materially while every SUM-based one looked fine.
Row counts alone will not tell you your exposure.

There are two halves to fixing it.

**Inside a sync — `delete_stale_in_window=True`.** Additionally deletes
destination rows inside the merged window that the source pull no longer has
("replace this window"). It **requires** `merge_prune_partition_by` — the delete
is scoped to that immutable column's staging range so it never touches history
outside the batch (a hard error otherwise).

It also **requires `watermark` to be that same column** (a config error
otherwise). The delete takes every destination row in the window that the batch
doesn't hold, so the batch must hold every source row in the window. A read on
the window column does: it returns every row past `cursor - lookback_seconds`
there. A read on an update watermark such as `write_date` holds only the rows
that changed, and the delete would take the unchanged rows between them, which
the source still has: two changed rows, ids 5 and 995 of 1,000, once deleted
the 989 rows between them.
`watermark_source_expr` is refused with it for the same reason, since quickhouse
can't tell which column an expression reads.

```python
qh.sync(..., mode="incremental", key=["id"],
        watermark="create_date",
        lookback_seconds=7 * 86400,          # how long a row can still change
        state_key="stock_move_line:window",  # a cursor of its own
        merge_prune_partition_by="create_date",
        delete_stale_in_window=True)
```

Set `lookback_seconds` to cover how long a row can still change or be deleted
after its `create_date`: each run re-reads that span and replaces it, and a row
deleted before it is never seen. Give the sync a `state_key` of its own, since
its cursor is on `create_date`; it can run next to a regular `write_date` sync
of the same table, which keeps its own. A DataFrame source is exempt, since
nothing filters its read: the frame must hold the whole window itself.

- **BigQuery** expresses it as a `WHEN NOT MATCHED BY SOURCE` clause inside the
  same `MERGE`, so it is atomic with the upsert. BigQuery reports one combined
  affected-row count for the statement, so `rows_deleted` stays `0` there.
- **ClickHouse** (new in 0.15.0) runs a lightweight `DELETE FROM dest WHERE
  <window> AND key NOT IN (SELECT key FROM staging)` just before the staged rows
  are promoted. That forces the run to stage, is *not* atomic with the insert,
  and reports the exact count on `TransferResult.rows_deleted`.

**Outside a sync — `reconcile_keys()`.** The flag above only converges the window
a sync happened to touch. To answer "how far apart are these two right now?" for
an arbitrary window, on its own schedule, diff the keysets:

```python
r = qh.reconcile_keys(
    src, dst, dest_table="stock_move_line",
    source_table="stock_move_line",
    key="id",
    window="create_date >= '2026-07-01' AND create_date < '2026-08-01'",
)
print(r.orphan_keys, r.missing_keys)   # measures; deletes nothing
```

`orphan_keys` are in the destination and gone from the source — the drift.
`missing_keys` are in the source and absent from the destination — ordinary sync
lag if small, an incomplete load if not. Pass `delete=True` to remove the
orphans and get `rows_deleted` back.

Measuring is the default because it's the part worth running continuously;
deleting is the part worth approving. A reconcile is only as good as its window,
so three guards apply: `delete=True` requires a window, `max_delete_keys` refuses
to act above a ceiling you set, and a diff that finds *no keys in common at all*
is refused outright — genuine drift is one-directional, so total disagreement
means the two sides rendered the key differently or the window predicates
disagreed, not that everything is deletable.

`reconcile_keys()` sees keys, not values: a row whose key is on both sides but
whose columns differ looks converged to it. For that, see
[`reconcile_values()`](data-quality.md#checking-values-after-the-fact).

(append-bronze-landing)=
## Append (bronze landing)

`mode="append"` (HTTP API and DataFrame sources into any destination, and any
source into a [CSV destination](destinations/csv.md)) inserts each window's rows
straight into the destination with **no** staging/merge/swap and no dedup — a
bronze-landing write for when you run your own consolidation MERGE downstream.
`watermark` drives the resume window; `key` isn't required. It avoids per-run
table-metadata churn (BigQuery's ~5-ops/10s/table limit) since there's no
staging create/swap.

A CSV destination is the exception to "no staging": it writes an append's parts
into a staging folder and moves them into the table's folder once every row is
read, so a failed run leaves nothing behind. CSV can't upsert, so it refuses
`mode="incremental"`; there, `mode="append"` with `watermark=` is how a
database source reads only the rows past its cursor (new in 0.21.0).

```python
qh.sync(
    qh.CleverTap(...),
    qh.BigQuery("my-project", dataset_id="bronze"),
    dest_table="clevertap_events_raw",
    mode="append", watermark="ts",
)
```

## Staging tables

Both full and incremental modes stage through a per-run-unique table
(`{dest}_quickhouse_tmp_<id>`) that's dropped when the run finishes, including on
failure. The unique name is what makes rapid re-runs and whole-call retries safe
on BigQuery, whose streaming ingestion rejects writes into a table recently
recreated under the same name. You can override the suffix with
`staging_suffix=` and the state table name with `state_table_name=` if your
table-naming policy requires it.
