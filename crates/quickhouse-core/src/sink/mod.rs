//! Destination sinks (ClickHouse, BigQuery, CSV files since 0.21.0, and
//! memory since 0.23.0). The
//! [`Sink`] trait is the destination-agnostic seam:
//! `sync.rs` builds one from a [`crate::config::DestinationConfig`] via
//! [`build_sink`] and drives it (DDL, inserts, the full-refresh atomic swap,
//! incremental watermark state) without knowing the concrete engine. Required
//! methods every destination must implement; the *capability* methods
//! (staging-merge, chunk-resume) have safe defaults, so a new destination
//! implements only what it supports.

pub mod bigquery;
mod bigquery_proto;
pub mod clickhouse;
pub mod csv;
mod csv_writer;
pub mod memory;

pub use bigquery::BigQuerySink;
pub use clickhouse::ClickHouseSink;
pub use csv::CsvSink;
pub use memory::{MemorySink, MemoryStore, MemoryTable};

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;

use crate::config::{DestinationConfig, TransferConfig};
use crate::error::{EtlError, Result};
use crate::types::ColumnType;

/// Max total attempts for one insert (1 initial + retries). Shared by every
/// sink so both destinations retry transient failures identically.
pub(crate) const MAX_INSERT_ATTEMPTS: u32 = 4;
/// Base backoff; attempt N waits `BASE * 2^(N-1)` (0.25s, 0.5s, 1s, ...).
pub(crate) const BACKOFF_BASE_MS: u64 = 250;

/// Exponential backoff for retry attempt `attempt` (1-based).
pub(crate) fn backoff_delay(attempt: u32) -> std::time::Duration {
    let mult = 1u64 << (attempt.saturating_sub(1)).min(6); // cap the shift
    std::time::Duration::from_millis(BACKOFF_BASE_MS.saturating_mul(mult))
}

/// `name` as two column names are compared: lowercased when
/// `case_insensitive` (BigQuery treats column names case-insensitively;
/// ClickHouse is case-sensitive).
fn column_key(name: &str, case_insensitive: bool) -> String {
    if case_insensitive {
        name.to_ascii_lowercase()
    } else {
        name.to_string()
    }
}

/// The columns in `desired` whose names aren't already present in `existing`
/// — the set schema-evolution must `ADD COLUMN`. `case_insensitive` as in
/// [`column_key`]. Preserves `desired` order.
pub(crate) fn missing_columns<'a>(
    existing: &[String],
    desired: &'a [ColumnType],
    case_insensitive: bool,
) -> Vec<&'a ColumnType> {
    let have: std::collections::HashSet<String> = existing
        .iter()
        .map(|s| column_key(s, case_insensitive))
        .collect();
    desired
        .iter()
        .filter(|c| !have.contains(&column_key(&c.name, case_insensitive)))
        .collect()
}

/// The names of the columns of `written` that the existing table, whose
/// columns are `existing`, lacks: what a write that doesn't add them leaves
/// out. Empty for an empty `existing`, which is no table at all (a table has
/// at least one column). `case_insensitive` as in [`column_key`]. Preserves
/// `written` order.
pub(crate) fn dropped_columns(
    existing: &[String],
    written: &[ColumnType],
    case_insensitive: bool,
) -> Vec<String> {
    if existing.is_empty() {
        return Vec::new();
    }
    missing_columns(existing, written, case_insensitive)
        .into_iter()
        .map(|c| c.name.clone())
        .collect()
}

/// The names in `existing` that no column of `written` feeds — the other
/// direction from [`missing_columns`]: destination columns a write leaves
/// without a value. `case_insensitive` as in [`column_key`]. Preserves
/// `existing` order.
pub(crate) fn unsourced_columns(
    existing: Vec<String>,
    written: &[ColumnType],
    case_insensitive: bool,
) -> Vec<String> {
    let fed: std::collections::HashSet<String> = written
        .iter()
        .map(|c| column_key(&c.name, case_insensitive))
        .collect();
    existing
        .into_iter()
        .filter(|name| !fed.contains(&column_key(name, case_insensitive)))
        .collect()
}

/// An in-progress chunk-resume marker, as [`Sink::read_chunk_state`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkMarker {
    /// The keyset cursor the interrupted run had durably read past.
    pub cursor: String,
    /// The bound it froze (see `sync::MarkerBound`); empty for none.
    pub upper: String,
    /// The [`TransferConfig::chunk_read_id`] of the read that wrote it; empty
    /// for a marker written before 0.20.9, which can't say.
    pub read: String,
}

/// One `(state_key, dest_table)` cursor in a state table, as
/// [`Sink::state_keys`] lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateKey {
    /// The state key: `state_key=`, or else the `source_table` (or
    /// `source_query` text) it defaults to. Stored as `source_table`.
    pub state_key: String,
    pub dest_table: String,
    /// The cursor a run would read: the newest row's.
    pub last_watermark: String,
    /// When the newest row was written, as the destination renders it (UTC).
    pub last_run: String,
    /// How many rows the key holds. Compaction leaves one.
    pub state_rows: u64,
}

/// Outcome of a single send attempt, telling the caller whether to retry.
/// Shared classification: transport failures and 5xx/429 are transient
/// (worth retrying with backoff); deterministic errors (4xx: bad request,
/// auth, schema mismatch) are permanent and returned immediately.
pub(crate) enum SendError {
    Transient(EtlError),
    Permanent(EtlError),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SendError::Transient(e) | SendError::Permanent(e) => write!(f, "{e}"),
        }
    }
}

/// A write destination, driven by `sync.rs` without knowing the concrete
/// engine. Build one with [`build_sink`]. The methods above the capability
/// section are required; the capability methods below have safe defaults so a
/// destination implements only what it supports (e.g. ClickHouse keeps the
/// default `merge_into`, since it dedups via `ReplacingMergeTree` rather than a
/// staged MERGE). Object-safe (`Arc<dyn Sink>`) via `#[async_trait]`.
#[async_trait]
pub trait Sink: Send + Sync {
    async fn table_exists(&self, table: &str) -> Result<bool>;

    /// An existing `table`'s columns: name -> type, as this destination spells
    /// it. `None` when the sink can't tell, which the planner treats as "don't
    /// change any column's type" (see `transform::ExistingColumns`).
    async fn column_types(
        &self,
        _table: &str,
    ) -> Result<Option<std::collections::HashMap<String, String>>> {
        Ok(None)
    }

    /// Create `table` (auto-generated DDL/schema from `columns` + `cfg`'s
    /// key/order_by/partition_by/engine — interpreted per destination).
    async fn create_table(
        &self,
        table: &str,
        columns: &[ColumnType],
        cfg: &TransferConfig,
    ) -> Result<()>;

    /// `CREATE TABLE new_table AS/LIKE like_table` — a structure-only clone
    /// (engine/ORDER BY/PARTITION BY/nullability, not data). Used for staging
    /// against an *already-existing* destination — both full-refresh and
    /// incremental (when the destination requires staging for its MERGE) —
    /// since staging must match what's actually there, not a fresh
    /// `create_table` rebuilt from `cfg`/the resolved source schema. For
    /// full-refresh this matters because a destination whose swap adopts
    /// staging's own DDL (ClickHouse's `EXCHANGE TABLES`) would otherwise
    /// silently replace the destination's engine/sort/partition key with
    /// whatever `cfg` says (or its defaults, if `cfg` leaves them unset). For
    /// incremental it matters because staging feeds a column-to-column MERGE:
    /// if the destination's actual column types (e.g. from a `type_overrides`/
    /// `column_transform_types` set on whatever run originally created it,
    /// and not necessarily repeated on this one) differ from a fresh
    /// `create_table`'s source-derived types, the MERGE's assignments can
    /// mismatch. See `sync::prepare_target`.
    async fn clone_table_structure(&self, new_table: &str, like_table: &str) -> Result<()>;

    /// Insert a group of Arrow batches into `table`. Returns an approximate
    /// wire-bytes-sent count (an accounting detail, not exact for either sink).
    async fn insert_batches(
        &self,
        table: &str,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<u64>;

    /// [`Self::insert_batches`], from one stream of the read: a parallel
    /// partition's label, or `"all"` for a read with one stream. Default: the
    /// stream doesn't matter. CSV writes each stream's rows into parts of
    /// its own, so a parallel read writes at least one part per partition.
    async fn insert_stream_batches(
        &self,
        table: &str,
        _stream: &str,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<u64> {
        self.insert_batches(table, schema, batches).await
    }

    /// Atomically replace `dest`'s contents with `staging`'s (both must exist).
    async fn atomic_swap(&self, dest: &str, staging: &str, columns: &[ColumnType]) -> Result<()>;

    /// Current committed row count of `table`, or `None` if it doesn't exist.
    /// Best-effort/diagnostic — callers use it for warnings, not correctness.
    async fn current_row_count(&self, table: &str) -> Result<Option<u64>>;

    /// The rows `table` holds once its engine has merged every row it will,
    /// or `None` when that is [`Self::current_row_count`]: the engine keeps
    /// every row, or the table doesn't exist. A ClickHouse
    /// `ReplacingMergeTree` holds an updated row's old versions until a
    /// background merge removes them, so its plain count can sit above the
    /// rows it will hold. This one reads the table (`FINAL`), where the plain
    /// count reads metadata, so callers ask only when the difference matters.
    /// Default: `None`, for a destination with no such engine.
    async fn merged_row_count(&self, _table: &str) -> Result<Option<u64>> {
        Ok(None)
    }

    async fn drop_table(&self, table: &str) -> Result<()>;

    /// Create the internal watermark-tracking table (named `state_table`).
    async fn ensure_state_table(&self, state_table: &str) -> Result<()>;

    /// Read the last persisted watermark for this `(source, dest_table)` pair;
    /// `None` if this is the first incremental run.
    async fn read_last_watermark(&self, cfg: &TransferConfig) -> Result<Option<String>>;

    /// Persist a new watermark after a successful incremental run.
    async fn persist_watermark(
        &self,
        cfg: &TransferConfig,
        watermark: &str,
        rows: u64,
    ) -> Result<()>;

    /// `ALTER TABLE ADD COLUMN` (as Nullable) for every `columns` entry the
    /// existing destination table lacks; returns the names added. ADD-only.
    async fn add_missing_columns(
        &self,
        table: &str,
        columns: &[ColumnType],
        cfg: &TransferConfig,
    ) -> Result<Vec<String>>;

    /// The other direction from [`Self::add_missing_columns`]: the columns of
    /// the existing `table` that no entry of `columns` feeds and that the
    /// destination doesn't fill itself (a `DEFAULT`, or on ClickHouse a
    /// `MATERIALIZED`, `ALIAS` or `EPHEMERAL` expression), so a row written
    /// with `columns` leaves them without a value. Empty when the table
    /// doesn't exist. See
    /// [`crate::config::WarningKind::UnsourcedDestinationColumn`]. Default:
    /// none, for a destination that can't list its columns.
    async fn unsourced_columns(
        &self,
        _table: &str,
        _columns: &[ColumnType],
    ) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// The same direction as [`Self::add_missing_columns`], when nothing adds
    /// them: the names of the `columns` the existing `table` lacks, which a
    /// write into it leaves out without complaint. Empty when the table
    /// doesn't exist. See
    /// [`crate::config::WarningKind::DroppedSourceColumn`]. Default: none, for
    /// a destination that refuses such a write (BigQuery: `insertAll` and the
    /// Storage Write API reject a field the table lacks, and the `MERGE` or
    /// swap names every column).
    async fn dropped_columns(&self, _table: &str, _columns: &[ColumnType]) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// The engine of the existing `table` when an incremental run with a
    /// `key` would add a second copy of each row it writes again rather than
    /// replace the stored one, and `cfg`'s `engine=` doesn't name such an
    /// engine (which says the copies are wanted). `None` when the table
    /// doesn't exist. See
    /// [`crate::config::WarningKind::NonReplacingIncrementalTarget`]. Default:
    /// `None`, for a destination whose incremental write is a keyed `MERGE`.
    async fn non_replacing_engine(
        &self,
        _table: &str,
        _cfg: &TransferConfig,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    /// `ty`, a column type as a caller writes it, in the spelling
    /// [`Self::column_types`] reports an existing column's type in, with
    /// aliases resolved (ClickHouse: `numeric(12, 2)` is `Decimal(12, 2)`).
    /// `None` when the destination can't say: a type it doesn't know, or no
    /// way to ask. Tells an override that only spells an existing column's
    /// type differently from one that names another type (see
    /// [`crate::config::WarningKind::IgnoredTypeOverride`]). Default: `None`.
    async fn canonical_type(&self, _ty: &str) -> Option<String> {
        None
    }

    /// Which destination engine this writes to — threaded into `transform::plan`
    /// for destination-aware type promotion. Pure/no I/O.
    fn dest_kind(&self) -> crate::config::DestKind;

    /// The namespace tables live in: the ClickHouse `database` or the BigQuery
    /// `dataset`. Reported to a staged-validation callback so it can address the
    /// per-run staging table. Pure/no I/O.
    fn namespace(&self) -> &str;

    // ---- capability methods (safe defaults; override where supported) ----

    /// Whether each stream's inserts are made one at a time, in the order the
    /// stream read its rows, rather than as overlapping background tasks.
    /// Default `false`: an insert is a network round-trip that decoding
    /// overlaps. The memory sink (0.23.0) says `true`: its insert only keeps
    /// the batches, and a single-stream read then returns its rows in the
    /// source's order. Pure/no I/O.
    fn ordered_inserts(&self) -> bool {
        false
    }

    /// Whether incremental writes must be *staged then merged* rather than
    /// inserted directly. Default `false`: direct inserts (e.g. ClickHouse
    /// dedups lazily via `ReplacingMergeTree`). A destination with no
    /// engine-level dedup overrides this to `true` and implements
    /// [`Self::merge_into`]. Pure/no I/O.
    fn requires_staging_for_incremental(&self) -> bool {
        false
    }

    /// Whether a *full-refresh* swap references the destination's columns by
    /// name (so a schema drift must be evolved before the swap). Default
    /// `false` (e.g. ClickHouse's `EXCHANGE TABLES` absorbs drift). Pure.
    fn full_refresh_references_dest_columns(&self) -> bool {
        false
    }

    /// Whether a write that would otherwise go straight into the destination
    /// (an incremental run that doesn't `MERGE`, or an append) goes into a
    /// staging table instead, moved in with [`Self::insert_select`] once every
    /// row is read, so a run that fails leaves nothing in the destination.
    /// Default `false`. CSV says `true`: a part being written would be
    /// readable half done, and a failed run's parts would stay. Pure.
    fn stages_direct_writes(&self) -> bool {
        false
    }

    /// Whether a staging table against an existing destination is cloned from
    /// it ([`Self::clone_table_structure`]) rather than created from this
    /// run's columns ([`Self::create_table`]). Default `true`: staging must
    /// match the destination's engine, sort key and column types. CSV says
    /// `false`: a folder has no structure to keep, and its parts hold what
    /// each run writes. Pure.
    fn stages_from_destination(&self) -> bool {
        true
    }

    /// Refuse, before anything is read or written, a write of `columns` under
    /// `cfg` that this destination can't take into the existing `table`. CSV
    /// refuses a folder it didn't write and an append whose columns or format
    /// differ from the folder's. Default: every write is taken.
    async fn check_write(
        &self,
        _table: &str,
        _columns: &[ColumnType],
        _cfg: &TransferConfig,
    ) -> Result<()> {
        Ok(())
    }

    /// In-progress chunk-resume marker, or `None`. Default `None` — a
    /// destination without chunked-read support has nothing to resume.
    async fn read_chunk_state(&self, _cfg: &TransferConfig) -> Result<Option<ChunkMarker>> {
        Ok(None)
    }

    /// Persist a per-chunk resume marker, recording `cfg`'s
    /// [`TransferConfig::chunk_read_id`] with it. Default: unsupported — only a
    /// destination that actually supports chunked resumable reads is ever asked.
    async fn persist_chunk_cursor(
        &self,
        _cfg: &TransferConfig,
        _committed: Option<&str>,
        _cursor: &str,
        _upper: &str,
        _rows: u64,
    ) -> Result<()> {
        Err(EtlError::internal(
            "persist_chunk_cursor: this destination does not support chunked resumable reads",
        ))
    }

    /// Upsert `staging`'s rows into `dest`, matched on `key`. Default:
    /// unsupported — only a destination reporting
    /// [`Self::requires_staging_for_incremental`] performs a staged MERGE.
    /// `dedup_order` names the column that breaks ties when `staging` holds
    /// more than one row for a key — the watermark, so the newest row wins.
    /// Deduplication itself is not optional; see `build_merge_sql`.
    /// `prune_key_list_max` is the ceiling on an exact key-list bound (0 =
    /// off); see `TransferConfig::merge_prune_key_list_max`.
    #[allow(clippy::too_many_arguments)]
    async fn merge_into(
        &self,
        _dest: &str,
        _staging: &str,
        _key: &[String],
        _columns: &[ColumnType],
        _prune_partition: Option<&str>,
        _prune_key_range: bool,
        _prune_key_list_max: usize,
        _delete_stale: bool,
        _dedup_order: Option<&str>,
    ) -> Result<()> {
        Err(EtlError::internal(
            "merge_into: this destination does not use staged-merge incremental writes",
        ))
    }

    /// Warnings the writes themselves raised since the last call, taken off
    /// the sink: see [`crate::config::WarningKind::StorageWriteCountMismatch`].
    /// Default: none.
    fn take_write_warnings(&self) -> Vec<crate::config::TransferWarning> {
        Vec::new()
    }

    // ---- state-table maintenance (0.20.7) ----

    /// Delete every state row that isn't the newest for its `(source_table,
    /// dest_table)` key, so each cursor read stays one row's work. A cursor
    /// read takes the newest row, so it returns the same values afterwards,
    /// and a write racing the delete only adds a newer row, so it is safe to
    /// run between syncs. Returns the rows deleted.
    async fn compact_state(&self, _state_table: &str) -> Result<u64> {
        Err(EtlError::config(
            "compact_state is not supported for this destination",
        ))
    }

    /// Every key in the state table with its newest cursor and when it was
    /// written, oldest first; with `idle_days`, only keys with no write in
    /// that many days, which no sync uses any more if their pipelines are all
    /// running. A cleanup aid: renamed state keys leave their old rows behind.
    async fn state_keys(
        &self,
        _state_table: &str,
        _idle_days: Option<u32>,
    ) -> Result<Vec<StateKey>> {
        Err(EtlError::config(
            "state_keys is not supported for this destination",
        ))
    }

    /// Whether an incremental run with `retry_max_attempts > 1` should stage
    /// each attempt rather than insert into `table` directly: true for a
    /// destination that keeps a duplicate row, where a retry would duplicate
    /// what a failed attempt wrote. Only consulted for a destination that
    /// doesn't stage incremental loads anyway; such a one needs
    /// [`Self::insert_select`]. Default `false`.
    async fn stage_for_retries(&self, _table: &str, _cfg: &TransferConfig) -> Result<bool> {
        Ok(false)
    }

    /// Append all of `staging`'s rows into `dest` by column name
    /// (`INSERT INTO dest (cols) SELECT cols FROM staging`). Used to promote a
    /// staged incremental load when the run stages *only* to interpose a
    /// data-quality gate on a destination that would otherwise insert directly
    /// (ClickHouse — its `ReplacingMergeTree` still dedups the appended rows
    /// lazily, exactly as a direct insert would). Default: unsupported — a
    /// destination that stages for a real `MERGE` uses [`Self::merge_into`]
    /// instead, and one that never stages incremental writes never calls this.
    async fn insert_select(
        &self,
        _dest: &str,
        _staging: &str,
        _columns: &[ColumnType],
    ) -> Result<()> {
        Err(EtlError::internal(
            "insert_select: this destination does not support staged insert-select promotion",
        ))
    }

    // ---- row-delete capability (0.15) ----

    /// Whether this destination can delete individual rows — what backs the
    /// window-scoped delete of `TransferConfig::delete_stale_in_window` and
    /// `reconcile::reconcile_keys`' repair step. Default `false`: a destination
    /// that cannot delete says so, and the caller reports a config error naming
    /// it rather than silently skipping the delete. Pure/no I/O.
    fn supports_row_delete(&self) -> bool {
        false
    }

    /// Whether `delete_stale_in_window` is expressed *inside* this
    /// destination's `merge_into` (BigQuery's `WHEN NOT MATCHED BY SOURCE`
    /// clause) rather than as a separate statement. `true` means the sync path
    /// must not also call [`Self::delete_stale_against_staging`] — the merge
    /// already did it, atomically. Pure/no I/O.
    fn deletes_stale_within_merge(&self) -> bool {
        false
    }

    /// The destination's clustering (BigQuery) or primary-key (ClickHouse)
    /// columns for `table`, in order — what a merge can actually prune on.
    /// `None` when the destination does not report them or the table is
    /// missing. Diagnostic only; a failure here must never fail a transfer.
    async fn clustering_columns(&self, _table: &str) -> Result<Option<Vec<String>>> {
        Ok(None)
    }

    /// Delete rows of `dest` that lie inside the staging batch's `[MIN, MAX]`
    /// range on `window_column` but whose `key` is absent from `staging` —
    /// "replace this window" for a destination whose merge cannot express it
    /// inline. Returns the number of rows deleted.
    ///
    /// The window bound is what keeps this from deleting the destination's
    /// entire history; an implementation that cannot resolve a bound must
    /// delete nothing rather than fall back to an unscoped statement. An empty
    /// staging table means there is no window to replace, so it deletes nothing
    /// and returns `0`.
    ///
    /// Default: unsupported — only a destination reporting
    /// [`Self::supports_row_delete`] is ever asked.
    async fn delete_stale_against_staging(
        &self,
        _dest: &str,
        _staging: &str,
        _key: &[String],
        _window_column: &str,
    ) -> Result<u64> {
        Err(EtlError::internal(
            "delete_stale_against_staging: this destination does not support row deletes",
        ))
    }

    /// Every distinct value of `key_column` in `table` matching `window` (a raw
    /// SQL predicate in the destination's own dialect, or `None` for the whole
    /// table), rendered as text. NULL keys are excluded — they identify no row
    /// and cannot be reconciled against a source key.
    ///
    /// The text rendering is the interchange format `reconcile_keys` diffs on,
    /// and it is the destination's job to make it comparable with what the
    /// source produced for the same logical value (integers bare, timestamps
    /// ISO-8601, and so on).
    /// Run `sql` and return its first column as text, one value per row.
    /// Backs `HttpApi`'s `FanOut(ids_query=...)`, which reads its ids from
    /// the destination.
    async fn query_ids(&self, _sql: &str) -> Result<Vec<String>> {
        Err(EtlError::config(
            "FanOut(ids_query=...) needs a ClickHouse or BigQuery destination; pass ids= instead",
        ))
    }

    async fn distinct_keys(
        &self,
        _table: &str,
        _key_column: &str,
        _window: Option<&str>,
    ) -> Result<Vec<String>> {
        Err(EtlError::internal(
            "distinct_keys: this destination does not support keyset reads",
        ))
    }

    /// Delete rows of `table` matching `window` whose `key_column` holds one of
    /// `keys` — the text values [`Self::distinct_keys`] returned. Returns the
    /// number of rows deleted (which can exceed `keys.len()` where the
    /// destination holds more than one row per key). The implementation
    /// re-renders each key as a literal of the column's real destination type,
    /// so no caller has to guess how to quote one.
    async fn delete_keys(
        &self,
        _table: &str,
        _key_column: &str,
        _keys: &[String],
        _window: Option<&str>,
    ) -> Result<u64> {
        Err(EtlError::internal(
            "delete_keys: this destination does not support row deletes",
        ))
    }
}

/// How many keys one generated `DELETE ... IN (...)` statement carries. A
/// reconcile can find tens of thousands of orphans; chunking keeps each
/// statement a sane size for the destination's parser and query log, at the
/// cost of running a few of them.
pub(crate) const DELETE_KEY_CHUNK: usize = 10_000;

/// Build the concrete sink for `dest`, boxed behind the [`Sink`] trait.
pub async fn build_sink(dest: DestinationConfig) -> Result<Arc<dyn Sink>> {
    Ok(match dest {
        DestinationConfig::ClickHouse(cfg) => Arc::new(ClickHouseSink::new(cfg)?),
        DestinationConfig::BigQuery(cfg) => Arc::new(BigQuerySink::new(cfg).await?),
        DestinationConfig::Csv(cfg) => Arc::new(CsvSink::new(cfg)?),
        DestinationConfig::Memory(cfg) => Arc::new(MemorySink::new(cfg.store)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;

    fn col(name: &str) -> ColumnType {
        ColumnType {
            name: name.into(),
            type_id: 0,
            nullable: true,
            arrow: DataType::Int64,
            clickhouse_inner: "Int64".into(),
            arbitrary_precision_decimal: false,
            declared_decimal: None,
        }
    }

    #[test]
    fn missing_columns_honors_case_sensitivity_and_order() {
        let existing = vec!["id".to_string(), "Name".to_string()];
        let desired = vec![col("id"), col("name"), col("amount")];
        // Case-sensitive (ClickHouse): "name" != "Name", so both are missing,
        // in `desired` order.
        let cs: Vec<&str> = missing_columns(&existing, &desired, false)
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(cs, vec!["name", "amount"]);
        // Case-insensitive (BigQuery): "name" matches "Name", only amount left.
        let ci: Vec<&str> = missing_columns(&existing, &desired, true)
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(ci, vec!["amount"]);
    }

    #[test]
    fn unsourced_columns_are_the_destination_columns_nothing_writes() {
        let existing = || vec!["id".to_string(), "Name".to_string(), "legacy".to_string()];
        let written = vec![col("id"), col("name")];
        // Case-sensitive (ClickHouse): "name" doesn't feed "Name", in
        // `existing` order.
        assert_eq!(
            unsourced_columns(existing(), &written, false),
            vec!["Name", "legacy"]
        );
        // Case-insensitive (BigQuery): it does.
        assert_eq!(
            unsourced_columns(existing(), &written, true),
            vec!["legacy"]
        );
        assert!(unsourced_columns(Vec::new(), &written, false).is_empty());
    }

    #[test]
    fn dropped_columns_are_the_written_columns_the_destination_lacks() {
        let existing = vec!["id".to_string(), "Name".to_string()];
        let written = vec![col("id"), col("name"), col("channel")];
        // Case-sensitive (ClickHouse): "name" isn't "Name", in `written` order.
        assert_eq!(
            dropped_columns(&existing, &written, false),
            vec!["name", "channel"]
        );
        assert_eq!(dropped_columns(&existing, &written, true), vec!["channel"]);
        // No columns at all is no table, which drops nothing: it is created.
        assert!(dropped_columns(&[], &written, false).is_empty());
    }

    #[test]
    fn backoff_delay_doubles_and_caps() {
        assert_eq!(backoff_delay(1), std::time::Duration::from_millis(250));
        assert_eq!(backoff_delay(2), std::time::Duration::from_millis(500));
        assert_eq!(backoff_delay(3), std::time::Duration::from_millis(1000));
        // Shift is capped, so very high attempts don't overflow/explode.
        assert_eq!(backoff_delay(100), backoff_delay(7));
    }
}
