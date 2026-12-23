//! ClickHouse sink over the HTTP interface.
//!
//! Inserts stream Arrow batches serialized as an Arrow IPC stream, ingested by
//! ClickHouse's native `FORMAT ArrowStream`. DDL, reads, and table swaps go
//! through the same HTTP endpoint as plain SQL.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use reqwest::Client;

use crate::config::{ClickHouseConfig, Compression, TransferConfig};
use crate::error::{EtlError, Result};
use crate::sink::{backoff_delay, SendError, Sink, MAX_INSERT_ATTEMPTS};
use crate::types::ColumnType;

/// The ClickHouse setting name this sink generates a value for when
/// `insert_dedup_token` is on — and the one an explicit caller setting can
/// override.
const DEDUP_TOKEN_SETTING: &str = "insert_deduplication_token";

#[derive(Clone)]
pub struct ClickHouseSink {
    client: Client,
    cfg: Arc<ClickHouseConfig>,
    /// Per-sink token making this run's dedup tokens distinct from any other
    /// process/run inserting into the same table (a nanosecond timestamp, the
    /// same approach the BigQuery sink takes for `insertId`).
    run_token: String,
    /// Hands each insert its own dedup token. Only ever incremented — a retry
    /// reuses the value it already took, which is what makes the retry
    /// idempotent rather than merely distinct.
    insert_epoch: Arc<std::sync::atomic::AtomicU64>,
    /// Numbers this run's state-table writes; see [`Self::state_dedup_token`].
    state_epoch: Arc<std::sync::atomic::AtomicU64>,
}

impl ClickHouseSink {
    pub fn new(cfg: ClickHouseConfig) -> Result<Self> {
        if cfg.compression == Compression::Gzip {
            tracing::warn!(
                "compression=\"gzip\" compresses at roughly 20 MB/s per core, which caps every \
                 insert near that rate; \"zstd\" (the default) compresses about as well at over \
                 10x the speed, and \"lz4\" or \"none\" suit a fast network"
            );
        }
        let client = Client::builder()
            .redirect(crate::redirect::policy())
            .build()
            .map_err(EtlError::from)?;
        Ok(Self {
            client,
            cfg: Arc::new(cfg),
            run_token: time::OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .to_string(),
            insert_epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            state_epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        })
    }

    /// A dedup token for one logical insert, or `None` when the feature is off
    /// or the caller set the setting themselves. Called once per
    /// `insert_batches` — outside the retry loop, so every attempt at the same
    /// insert presents the same token.
    fn next_dedup_token(&self) -> Option<String> {
        if !self.cfg.insert_dedup_token || self.cfg.settings.contains_key(DEDUP_TOKEN_SETTING) {
            return None;
        }
        let epoch = self
            .insert_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(format!("{}-{epoch}", self.run_token))
    }

    /// A dedup token no other state-table write has used: this run's token
    /// and a counter. Unlike [`Self::next_dedup_token`] it is always on and a
    /// caller's setting never replaces it; see [`state_row_insert_sql`].
    fn state_dedup_token(&self) -> String {
        let n = self
            .state_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        format!("quickhouse-state-{}-{n}", self.run_token)
    }

    /// Append one row to the state table, creating the table again if it was
    /// dropped since this process last saw it.
    async fn insert_state_row(&self, cfg: &TransferConfig, row: StateRow<'_>) -> Result<()> {
        let sql = state_row_insert_sql(
            &self.cfg.database,
            &cfg.state_table_name,
            &self.state_dedup_token(),
            &row,
        );
        match self.execute(&sql).await {
            Err(e) if is_unknown_table(&e) => {
                self.forget_state_table(&cfg.state_table_name);
                self.ensure_state_table(&cfg.state_table_name).await?;
                self.execute(&sql).await
            }
            other => other,
        }
    }

    pub fn database(&self) -> &str {
        &self.cfg.database
    }

    fn base_request(&self) -> reqwest::RequestBuilder {
        let req = self
            .client
            .post(&self.cfg.url)
            .header("X-ClickHouse-User", &self.cfg.user)
            .header("X-ClickHouse-Key", &self.cfg.password)
            .query(&[("database", &self.cfg.database)]);
        // Caller-supplied ClickHouse settings ride along as query parameters on
        // every request — see `ClickHouseConfig::settings`. Applied here rather
        // than per-call site so DDL, inserts, reads and swaps all get them.
        if self.cfg.settings.is_empty() {
            req
        } else {
            req.query(&self.cfg.settings.iter().collect::<Vec<_>>())
        }
    }

    /// Execute a statement that returns no rows (DDL, TRUNCATE, EXCHANGE, ...).
    pub async fn execute(&self, sql: &str) -> Result<()> {
        let resp = self.base_request().body(sql.to_string()).send().await?;
        Self::check(resp).await.map(|_| ())
    }

    /// Run a query expected to return a single scalar; `None` if it returns no rows.
    pub async fn query_scalar(&self, sql: &str) -> Result<Option<String>> {
        let resp = self.base_request().body(sql.to_string()).send().await?;
        let body = Self::check(resp).await?;
        let trimmed = body.trim();
        if trimmed.is_empty() {
            Ok(None)
        } else {
            Ok(Some(trimmed.to_string()))
        }
    }

    pub async fn table_exists(&self, table: &str) -> Result<bool> {
        let sql = format!(
            "EXISTS TABLE {}.{}",
            ident(&self.cfg.database),
            ident(table)
        );
        Ok(self.query_scalar(&sql).await?.as_deref() == Some("1"))
    }

    /// `table`'s columns and their types (`Nullable(Decimal(15, 2))`, ...),
    /// from `system.columns`. Empty when the table doesn't exist. Unescaped
    /// from TabSeparated, which writes `DateTime64(6, 'UTC')` with its quotes
    /// backslashed.
    pub async fn column_types(
        &self,
        table: &str,
    ) -> Result<std::collections::HashMap<String, String>> {
        let sql = format!(
            "SELECT name, type FROM system.columns WHERE database = '{}' AND table = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        Ok(self
            .query_column(&sql)
            .await?
            .into_iter()
            .filter_map(|line| {
                let (name, ty) = line.split_once('\t')?;
                Some((
                    crate::source::clickhouse::tsv_field(name)?,
                    crate::source::clickhouse::tsv_field(ty)?,
                ))
            })
            .collect())
    }

    /// See [`Sink::canonical_type`]: the type ClickHouse itself names for
    /// `ty`, which resolves its aliases and spacing as `system.columns`
    /// reports them. `None` for a type it rejects, or any other error.
    pub async fn canonical_type(&self, ty: &str) -> Option<String> {
        let sql = format!(
            "SELECT toTypeName(defaultValueOfTypeName('{}')) FORMAT TabSeparated",
            escape_sql_string(ty),
        );
        let raw = self.query_scalar(&sql).await.ok()??;
        crate::source::clickhouse::tsv_field(&raw)
    }

    /// Whether an incremental run with retries should stage each attempt:
    /// see [`Sink::stage_for_retries`]. True for a `MergeTree`-family engine
    /// other than a `ReplacingMergeTree`: a plain `MergeTree` keeps every copy
    /// a retry inserts, and a `SummingMergeTree` adds them up. The engine is
    /// the existing table's, or the one this run would create. Other engines
    /// (`Distributed`, `Null`, `Buffer`, ...) aren't staged: `CREATE TABLE ...
    /// AS` a `Distributed` table points at the same shards, so it would be no
    /// staging at all.
    pub async fn stage_for_retries(&self, table: &str, cfg: &TransferConfig) -> Result<bool> {
        let engine = match self.table_engine(table).await? {
            Some(engine) => engine,
            None => cfg.effective_engine(),
        };
        Ok(stages_for_retries(&engine))
    }

    /// See [`Sink::non_replacing_engine`] and [`non_replacing`].
    pub async fn non_replacing_engine(
        &self,
        table: &str,
        cfg: &TransferConfig,
    ) -> Result<Option<String>> {
        // Nothing to report whatever the table is, so no need to look.
        if cfg.engine.as_deref().is_some_and(engine_keeps_duplicates) {
            return Ok(None);
        }
        Ok(non_replacing(
            self.table_engine(table).await?,
            cfg.engine.as_deref(),
        ))
    }

    /// The engine `system.tables` names for `table` (`MergeTree`,
    /// `ReplacingMergeTree`, ...), or `None` when the table doesn't exist.
    async fn table_engine(&self, table: &str) -> Result<Option<String>> {
        let sql = format!(
            "SELECT engine FROM system.tables WHERE database = '{}' AND name = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        self.query_scalar(&sql).await
    }

    /// See [`Sink::compact_state`]. The state table is a `ReplacingMergeTree`
    /// keyed by `(source_table, dest_table)` with `run_ts` as its version, so a
    /// final merge keeps exactly the newest row per key; until one runs, the
    /// cursor reads' `FINAL` does that work on every read.
    pub async fn compact_state(&self, state_table: &str) -> Result<u64> {
        let before = match self.current_row_count(state_table).await? {
            Some(n) => n,
            None => return Ok(0),
        };
        self.execute(&format!(
            "OPTIMIZE TABLE {}.{} FINAL",
            ident(&self.cfg.database),
            ident(state_table)
        ))
        .await?;
        let after = self.current_row_count(state_table).await?.unwrap_or(0);
        Ok(before.saturating_sub(after))
    }

    /// See [`Sink::state_keys`].
    pub async fn state_keys(
        &self,
        state_table: &str,
        idle_days: Option<u32>,
    ) -> Result<Vec<crate::sink::StateKey>> {
        if !self.table_exists(state_table).await? {
            return Ok(Vec::new());
        }
        let idle = idle_days
            .map(|d| format!(" HAVING max(run_ts) < now64(3) - INTERVAL {d} DAY"))
            .unwrap_or_default();
        let sql = format!(
            "SELECT source_table, dest_table, argMax(last_watermark, run_ts), \
             toString(max(run_ts), 'UTC'), count() FROM {}.{} \
             GROUP BY source_table, dest_table{idle} \
             ORDER BY max(run_ts), source_table, dest_table \
             FORMAT TabSeparated",
            ident(&self.cfg.database),
            ident(state_table)
        );
        self.query_column(&sql)
            .await?
            .iter()
            .map(|line| {
                let f: Vec<String> = line
                    .split('\t')
                    .map(|v| crate::source::clickhouse::tsv_field(v).unwrap_or_default())
                    .collect();
                match f.as_slice() {
                    [key, dest, wm, run, n] => Ok(crate::sink::StateKey {
                        state_key: key.clone(),
                        dest_table: dest.clone(),
                        last_watermark: wm.clone(),
                        last_run: run.clone(),
                        state_rows: n.parse().unwrap_or(0),
                    }),
                    _ => Err(EtlError::clickhouse(format!(
                        "unexpected state_keys row: {line:?}"
                    ))),
                }
            })
            .collect()
    }

    /// Current row count of `table`, or `None` if it doesn't exist. Diagnostic.
    pub async fn current_row_count(&self, table: &str) -> Result<Option<u64>> {
        if !self.table_exists(table).await? {
            return Ok(None);
        }
        let sql = format!(
            "SELECT count() FROM {}.{}",
            ident(&self.cfg.database),
            ident(table)
        );
        Ok(self
            .query_scalar(&sql)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok()))
    }

    /// See [`Sink::merged_row_count`]: `count()` with `FINAL` when `table`'s
    /// engine merges rows sharing a sorting key, else `None`.
    pub async fn merged_row_count(&self, table: &str) -> Result<Option<u64>> {
        let sql = format!(
            "SELECT engine FROM system.tables WHERE database = '{}' AND name = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        match self.query_scalar(&sql).await? {
            Some(engine) if engine_merges_rows(&engine) => {}
            _ => return Ok(None),
        }
        let sql = format!(
            "SELECT count() FROM {}.{} FINAL",
            ident(&self.cfg.database),
            ident(table)
        );
        Ok(self
            .query_scalar(&sql)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok()))
    }

    /// Run a query returning a single string column, one value per line (the
    /// HTTP interface's default TabSeparated). Blank lines are dropped.
    pub async fn query_column(&self, sql: &str) -> Result<Vec<String>> {
        let resp = self.base_request().body(sql.to_string()).send().await?;
        let body = Self::check(resp).await?;
        Ok(body
            .lines()
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// `ALTER TABLE ADD COLUMN` (Nullable) for each column missing from the
    /// existing table. Case-sensitive (ClickHouse column names are). Returns
    /// the names added. See [`crate::sink::Sink::add_missing_columns`].
    pub async fn add_missing_columns(
        &self,
        table: &str,
        columns: &[ColumnType],
        _cfg: &TransferConfig,
    ) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT name FROM system.columns WHERE database = '{}' AND table = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        let existing = self.query_column(&sql).await?;
        let mut added = Vec::new();
        for c in crate::sink::missing_columns(&existing, columns, false) {
            self.execute(&crate::ddl::add_column(&self.cfg.database, table, c))
                .await?;
            added.push(c.name.clone());
        }
        Ok(added)
    }

    /// See [`crate::sink::Sink::unsourced_columns`]. A column with a
    /// `default_kind` (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`) is the
    /// table's own to fill, so it is never one. Case-sensitive, as
    /// ClickHouse column names are.
    pub async fn unsourced_columns(
        &self,
        table: &str,
        columns: &[ColumnType],
    ) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT name FROM system.columns WHERE database = '{}' AND table = '{}' \
             AND default_kind = '' ORDER BY position",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        let existing = self
            .query_column(&sql)
            .await?
            .iter()
            .filter_map(|name| crate::source::clickhouse::tsv_field(name))
            .collect();
        Ok(crate::sink::unsourced_columns(existing, columns, false))
    }

    /// See [`crate::sink::Sink::dropped_columns`]. The insert names no columns
    /// (`INSERT ... FORMAT ArrowStream`), and ClickHouse skips an Arrow column
    /// the table doesn't have. Case-sensitive, as ClickHouse column names are.
    pub async fn dropped_columns(
        &self,
        table: &str,
        columns: &[ColumnType],
    ) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT name FROM system.columns WHERE database = '{}' AND table = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        let existing: Vec<String> = self
            .query_column(&sql)
            .await?
            .iter()
            .filter_map(|name| crate::source::clickhouse::tsv_field(name))
            .collect();
        Ok(crate::sink::dropped_columns(&existing, columns, false))
    }

    /// Generate and run this destination's own `CREATE TABLE` DDL for `table`.
    pub async fn create_table(
        &self,
        table: &str,
        columns: &[ColumnType],
        cfg: &TransferConfig,
    ) -> Result<()> {
        let sql = crate::ddl::create_table(&self.cfg.database, table, columns, cfg)?;
        tracing::debug!("DDL: {sql}");
        self.execute(&sql).await
    }

    /// `CREATE TABLE new_table AS like_table` — a structure-only clone (engine,
    /// ORDER BY, PARTITION BY, PRIMARY KEY, per-column nullability, all copied
    /// verbatim; no data). Used for staging against an *existing* destination
    /// in both full-refresh (bug report B4: staging must match what's already
    /// there, not a fresh `CREATE TABLE` regenerated from `cfg`, or a swap
    /// silently replaces the destination's engine/sort/partition key with
    /// whatever `cfg` happens to say) and incremental mode ("schema follows
    /// the destination" applies the same way there — though ClickHouse never
    /// actually reaches this path for incremental, since it inserts directly
    /// into the destination rather than staging).
    pub async fn clone_table_structure(&self, new_table: &str, like_table: &str) -> Result<()> {
        let db = ident(&self.cfg.database);
        let sql = format!(
            "CREATE TABLE {db}.{} AS {db}.{}",
            ident(new_table),
            ident(like_table),
        );
        tracing::debug!("DDL: {sql}");
        self.execute(&sql).await
    }

    /// Create the internal `_quickhouse_state` watermark-tracking table if it
    /// doesn't exist yet (`CREATE TABLE IF NOT EXISTS`, so no prior existence
    /// check is needed here, unlike BigQuery's sink), then migrate a pre-0.5
    /// table to the chunk-resume columns *only if it's actually missing them*.
    ///
    /// The migration `ALTER` used to run unconditionally on every call. That is
    /// a no-op for schema but not for cost: `ADD COLUMN IF NOT EXISTS` on an
    /// already-present column still bumps a replicated table's metadata version
    /// each time, so every `sync()` churned a cluster-wide counter and racing
    /// concurrent syncs aborted with `517 CANNOT_ASSIGN_ALTER`. Probing
    /// `system.columns` first (the same source the destination-column check
    /// uses) means the `ALTER` fires at most once per table, and never for a
    /// 0.5+ table — `create_state_table` already declares both columns.
    pub async fn ensure_state_table(&self, state_table: &str) -> Result<()> {
        let key = self.state_table_key(state_table);
        if ready_state_tables().lock().unwrap().contains(&key) {
            return Ok(());
        }
        self.execute(&crate::ddl::create_state_table(
            &self.cfg.database,
            state_table,
        ))
        .await?;
        let sql = format!(
            "SELECT name FROM system.columns WHERE database = '{}' AND table = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(state_table),
        );
        let existing = self.query_column(&sql).await?;
        if crate::ddl::state_table_needs_migration(&existing) {
            self.execute(&crate::ddl::migrate_state_table(
                &self.cfg.database,
                state_table,
            ))
            .await?;
        }
        ready_state_tables().lock().unwrap().insert(key);
        Ok(())
    }

    /// Identifies a state table in [`ready_state_tables`].
    fn state_table_key(&self, state_table: &str) -> String {
        format!("{}\n{}\n{state_table}", self.cfg.url, self.cfg.database)
    }

    /// Whether this process already created or checked `state_table`.
    fn state_table_ready(&self, state_table: &str) -> bool {
        ready_state_tables()
            .lock()
            .unwrap()
            .contains(&self.state_table_key(state_table))
    }

    /// Forget `state_table` after a statement found it missing (dropped by
    /// hand), so the next write creates it again.
    fn forget_state_table(&self, state_table: &str) {
        ready_state_tables()
            .lock()
            .unwrap()
            .remove(&self.state_table_key(state_table));
    }

    /// Read the last persisted watermark for this `(state_key, dest_table)` pair.
    pub async fn read_last_watermark(&self, cfg: &TransferConfig) -> Result<Option<String>> {
        // The state table may not exist yet on the very first incremental run.
        // One this process has seen needs no round trip to say so.
        if !self.state_table_ready(&cfg.state_table_name)
            && !self.table_exists(&cfg.state_table_name).await?
        {
            return Ok(None);
        }
        let source_id = cfg.effective_state_key();
        let sql = format!(
            "SELECT last_watermark FROM {}.{} FINAL \
             WHERE source_table = '{}' AND dest_table = '{}' \
             ORDER BY run_ts DESC LIMIT 1",
            crate::ddl::quote_ident(&self.cfg.database),
            crate::ddl::quote_ident(&cfg.state_table_name),
            escape_sql_string(&source_id),
            escape_sql_string(&cfg.dest_table),
        );
        match self.query_scalar(&sql).await {
            Err(e) if is_unknown_table(&e) => {
                self.forget_state_table(&cfg.state_table_name);
                Ok(None)
            }
            other => other,
        }
    }

    /// Persist a new watermark after a successful incremental run. Writes empty
    /// `chunk_cursor`/`chunk_upper`, which clears any in-progress chunk-resume
    /// marker — a clean finish (chunked or not) leaves nothing to resume.
    pub async fn persist_watermark(
        &self,
        cfg: &TransferConfig,
        watermark: &str,
        rows: u64,
    ) -> Result<()> {
        let source_id = cfg.effective_state_key();
        self.insert_state_row(
            cfg,
            StateRow {
                source_id: &source_id,
                dest_table: &cfg.dest_table,
                watermark,
                rows,
                chunk_cursor: "",
                chunk_upper: "",
                chunk_read: "",
            },
        )
        .await
    }

    /// Read an in-progress chunk-resume marker for this `(state_key,
    /// dest_table)`, or `None` if there's nothing to resume (no state row, or
    /// `chunk_cursor` empty — the marker a clean run clears). Its `upper` is
    /// the frozen snapshot-max the interrupted run was reading up to, so
    /// resumption reads the same window rather than re-snapshotting.
    pub async fn read_chunk_state(
        &self,
        cfg: &TransferConfig,
    ) -> Result<Option<crate::sink::ChunkMarker>> {
        if !self.state_table_ready(&cfg.state_table_name) {
            if !self.table_exists(&cfg.state_table_name).await? {
                return Ok(None);
            }
            // Migrated before it is read: a table from before 0.20.9 has no
            // `chunk_read` to select. A no-op once this process has checked it.
            self.ensure_state_table(&cfg.state_table_name).await?;
        }
        let source_id = cfg.effective_state_key();
        let sql = format!(
            "SELECT chunk_cursor, chunk_upper, chunk_read FROM {}.{} FINAL \
             WHERE source_table = '{}' AND dest_table = '{}' \
             ORDER BY run_ts DESC LIMIT 1 FORMAT TabSeparated",
            crate::ddl::quote_ident(&self.cfg.database),
            crate::ddl::quote_ident(&cfg.state_table_name),
            escape_sql_string(&source_id),
            escape_sql_string(&cfg.dest_table),
        );
        let rows = match self.query_column(&sql).await {
            Err(e) if is_unknown_table(&e) => {
                self.forget_state_table(&cfg.state_table_name);
                return Ok(None);
            }
            other => other?,
        };
        // One TSV line: "<cursor>\t<upper>\t<read>". Empty cursor = no
        // resume marker.
        match rows.first() {
            Some(line) => {
                let mut it = line.splitn(3, '\t');
                let mut next = || it.next().unwrap_or("").to_string();
                let (cursor, upper, read) = (next(), next(), next());
                if cursor.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(crate::sink::ChunkMarker {
                        cursor,
                        upper,
                        read,
                    }))
                }
            }
            None => Ok(None),
        }
    }

    /// Persist a per-chunk resume marker: the committed watermark stays put
    /// (`committed`, unchanged until the whole run finishes), while
    /// `chunk_cursor`/`chunk_upper` record how far this run has durably read so
    /// a crash resumes from here. `read_last_watermark` still returns
    /// `committed` throughout (empty reads back as `None`).
    pub async fn persist_chunk_cursor(
        &self,
        cfg: &TransferConfig,
        committed: Option<&str>,
        cursor: &str,
        upper: &str,
        rows: u64,
    ) -> Result<()> {
        let source_id = cfg.effective_state_key();
        let read = cfg.chunk_read_id();
        self.insert_state_row(
            cfg,
            StateRow {
                source_id: &source_id,
                dest_table: &cfg.dest_table,
                watermark: committed.unwrap_or(""),
                rows,
                chunk_cursor: cursor,
                chunk_upper: upper,
                chunk_read: &read,
            },
        )
        .await
    }

    /// Insert a group of Arrow batches into `table` via `FORMAT ArrowStream`.
    /// Returns the number of bytes sent on the wire (post-compression).
    ///
    /// The Arrow IPC bytes are serialized once into a `Vec`, then compressed
    /// and uploaded as a *stream*: the compressed body is produced and sent
    /// incrementally (chunked transfer encoding) rather than materializing a
    /// second full compressed buffer in memory. Net effect vs. the old path:
    /// the transient per-insert footprint drops from ~3 full copies (IPC Vec +
    /// gzip Vec + reqwest body) to ~1 (the IPC Vec plus a small streaming
    /// window), which keeps `MemoryBudget`'s accounting honest.
    pub async fn insert_batches(
        &self,
        table: &str,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<u64> {
        if batches.iter().all(|b| b.num_rows() == 0) {
            return Ok(0);
        }
        // Shared, not copied: each retry attempt re-encodes from these same
        // batches (an Arc clone per array) rather than holding a serialized
        // payload alive between attempts. See `ipc_stream`.
        let batches = Arc::new(batches.to_vec());

        let query = format!(
            "INSERT INTO {}.{} FORMAT ArrowStream",
            ident(&self.cfg.database),
            ident(table)
        );

        // Retry transient failures (dropped/reset connections, timeouts, 5xx/429
        // from ClickHouse Cloud's LB) with exponential backoff — a single blip
        // over a long WAN transfer must not abort the whole run. Deterministic
        // errors (4xx, e.g. bad SQL) are returned immediately, never retried.
        //
        // Delivery is at-least-once: if a batch is fully received and committed
        // but its HTTP ack is lost, the retry re-sends it, duplicating that one
        // batch. Harmless for incremental mode (ReplacingMergeTree collapses by
        // key); for full-refresh into a plain MergeTree it can leave duplicate
        // rows from the single re-sent batch. Preferred over aborting the whole
        // transfer; dedupe downstream if exactness matters.
        // Taken once, before the retry loop: the point of the token is that all
        // attempts at this one insert present the *same* value.
        let dedup_token = self.next_dedup_token();

        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let mut req = self.base_request().query(&[("query", query.as_str())]);
            if let Some(token) = &dedup_token {
                req = req.query(&[(DEDUP_TOKEN_SETTING, token.as_str())]);
            }
            let ipc = ipc_stream(schema.clone(), batches.clone());
            let body = match self.cfg.compression {
                Compression::None => counting_body(ipc, sent.clone()),
                Compression::Gzip => {
                    req = req.header("Content-Encoding", "gzip");
                    gzip_body(ipc, sent.clone())
                }
                Compression::Lz4 => {
                    req = req.header("Content-Encoding", "lz4");
                    lz4_body(ipc, sent.clone())
                }
                Compression::Zstd => {
                    req = req.header("Content-Encoding", "zstd");
                    zstd_body(ipc, sent.clone())
                }
            };

            match self.send_insert(req, body).await {
                Ok(()) => return Ok(sent.load(std::sync::atomic::Ordering::Relaxed)),
                Err(SendError::Permanent(e)) => return Err(e),
                Err(SendError::Transient(e)) => {
                    if attempt >= MAX_INSERT_ATTEMPTS {
                        return Err(EtlError::clickhouse(format!(
                            "insert failed after {attempt} attempts: {e}"
                        )));
                    }
                    let delay = backoff_delay(attempt);
                    tracing::warn!(
                        "insert into {}.{} attempt {attempt} failed ({e}); retrying in {:?}",
                        self.cfg.database,
                        table,
                        delay
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// One insert attempt: send the request and classify the outcome so the
    /// caller can decide whether to retry.
    async fn send_insert(
        &self,
        req: reqwest::RequestBuilder,
        body: reqwest::Body,
    ) -> std::result::Result<(), SendError> {
        // A transport-level failure means no response was received at all
        // (connection reset, timeout, DNS, TLS) — always worth retrying.
        let resp = req
            .body(body)
            .send()
            .await
            .map_err(|e| SendError::Transient(EtlError::from(e)))?;

        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        if let Some(why) = crate::redirect::refused(&resp) {
            return Err(SendError::Permanent(EtlError::clickhouse(format!(
                "HTTP {status}: {why}"
            ))));
        }
        let text = resp.text().await.unwrap_or_default();
        let err = EtlError::clickhouse(format!("HTTP {status}: {text}"));
        // 5xx (server/LB) and 429 (too many requests) are transient; other
        // 4xx are deterministic (bad SQL, auth) and must not be retried.
        if status.is_server_error() || status.as_u16() == 429 {
            Err(SendError::Transient(err))
        } else {
            Err(SendError::Permanent(err))
        }
    }

    /// Atomically replace `dest` with `staging` (both must exist).
    pub async fn exchange_tables(&self, dest: &str, staging: &str) -> Result<()> {
        let sql = format!(
            "EXCHANGE TABLES {}.{} AND {}.{}",
            ident(&self.cfg.database),
            ident(dest),
            ident(&self.cfg.database),
            ident(staging)
        );
        self.execute(&sql).await
    }

    pub async fn drop_table(&self, table: &str) -> Result<()> {
        let sql = format!(
            "DROP TABLE IF EXISTS {}.{}",
            ident(&self.cfg.database),
            ident(table)
        );
        self.execute(&sql).await
    }

    /// Append every row of `staging` into `dest`, column-for-column by name
    /// (`INSERT INTO dest (cols) SELECT cols FROM staging`). Both tables live in
    /// the configured database. Named columns (not `SELECT *`) so the copy is
    /// order-independent. `dest`'s `ReplacingMergeTree` dedups the appended rows
    /// lazily, exactly as a direct insert of the same rows would.
    pub async fn insert_select(
        &self,
        dest: &str,
        staging: &str,
        columns: &[ColumnType],
    ) -> Result<()> {
        let cols = columns
            .iter()
            .map(|c| ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let db = ident(&self.cfg.database);
        let sql = format!(
            "INSERT INTO {db}.{} ({cols}) SELECT {cols} FROM {db}.{}",
            ident(dest),
            ident(staging)
        );
        self.execute(&sql).await
    }

    /// The table's primary-key expression, split into columns — what a
    /// ClickHouse read can actually skip granules on. Diagnostic; `None` when
    /// the table is unknown to `system.tables`.
    pub async fn primary_key_columns(&self, table: &str) -> Result<Option<Vec<String>>> {
        let sql = format!(
            "SELECT primary_key FROM system.tables WHERE database = '{}' AND name = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
        );
        Ok(self.query_scalar(&sql).await?.map(|pk| {
            pk.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        }))
    }

    /// The declared ClickHouse type of one column, with `Nullable(...)` and
    /// `LowCardinality(...)` wrappers peeled off — enough to decide how a value
    /// of it has to be written as a literal.
    async fn bare_column_type(&self, table: &str, column: &str) -> Result<String> {
        let sql = format!(
            "SELECT type FROM system.columns WHERE database = '{}' AND table = '{}' AND name = '{}'",
            escape_sql_string(&self.cfg.database),
            escape_sql_string(table),
            escape_sql_string(column),
        );
        let ty = self.query_scalar(&sql).await?.ok_or_else(|| {
            EtlError::config(format!(
                "column '{column}' not found on {}.{table}",
                self.cfg.database
            ))
        })?;
        let mut t = ty.trim().to_string();
        // Peel one layer at a time: `LowCardinality(Nullable(String))` is a
        // real declared type, so a single strip would leave `Nullable(String`.
        loop {
            let peeled = t
                .strip_prefix("Nullable(")
                .or_else(|| t.strip_prefix("LowCardinality("))
                .and_then(|rest| rest.strip_suffix(')'));
            match peeled {
                Some(inner) => t = inner.trim().to_string(),
                None => break,
            }
        }
        Ok(t)
    }

    /// Render `values` (the text form [`Self::distinct_keys`] produces) as
    /// literals of `bare_type`. A numeric column takes the value bare, but only
    /// after it parses as a number here — a key that arrived from anywhere else
    /// can otherwise carry arbitrary SQL into the statement. Everything else
    /// (String, Date, DateTime, UUID, Enum, ...) takes a quoted literal, which
    /// ClickHouse coerces to the column's type on comparison.
    fn key_literals(bare_type: &str, column: &str, values: &[String]) -> Result<Vec<String>> {
        let numeric = bare_type.starts_with("Int")
            || bare_type.starts_with("UInt")
            || bare_type.starts_with("Float")
            || bare_type.starts_with("Decimal");
        values
            .iter()
            .map(|v| {
                if !numeric {
                    return Ok(format!("'{}'", escape_sql_string(v)));
                }
                // Accepts integers, decimals and exponent forms; rejects
                // anything else outright rather than pasting it in.
                if v.parse::<f64>().is_ok() && !v.contains(char::is_whitespace) {
                    Ok(v.clone())
                } else {
                    Err(EtlError::config(format!(
                        "key value {v:?} is not a valid literal for the numeric column \
                         '{column}' ({bare_type})"
                    )))
                }
            })
            .collect()
    }

    /// `WHERE` body combining an optional caller predicate with an optional
    /// generated one. Both are already valid SQL; this only parenthesises them.
    fn and_where(parts: &[Option<String>]) -> String {
        let live: Vec<String> = parts.iter().flatten().map(|p| format!("({p})")).collect();
        if live.is_empty() {
            "1".to_string()
        } else {
            live.join(" AND ")
        }
    }

    /// Rows of `table` matching `where_sql`.
    async fn count_where(&self, table: &str, where_sql: &str) -> Result<u64> {
        let sql = format!(
            "SELECT count() FROM {}.{} WHERE {where_sql}",
            ident(&self.cfg.database),
            ident(table),
        );
        Ok(self
            .query_scalar(&sql)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0))
    }

    /// Distinct non-NULL values of `key_column`, as text.
    ///
    /// `toString` gives the same rendering the source side produces for the
    /// same logical value (integers bare, dates/timestamps ISO-8601), which is
    /// what makes the two keysets comparable as strings. Values are read over
    /// the HTTP interface's TabSeparated output, so a key containing a tab or
    /// newline would not survive the round trip — a key column of that shape is
    /// rejected up front by `reconcile_keys` rather than silently mis-split.
    pub async fn distinct_keys(
        &self,
        table: &str,
        key_column: &str,
        window: Option<&str>,
    ) -> Result<Vec<String>> {
        let k = ident(key_column);
        let where_sql =
            Self::and_where(&[window.map(str::to_string), Some(format!("{k} IS NOT NULL"))]);
        let sql = format!(
            "SELECT DISTINCT toString({k}) FROM {}.{} WHERE {where_sql}",
            ident(&self.cfg.database),
            ident(table),
        );
        self.query_column(&sql).await
    }

    /// Delete rows whose `key_column` is one of `keys`, inside `window`.
    ///
    /// Issued as lightweight `DELETE FROM` statements, chunked at
    /// [`crate::sink::DELETE_KEY_CHUNK`] keys each. Row counts are read before
    /// each chunk's delete, so the returned total is exact regardless of when
    /// ClickHouse applies the delete mask (governed by its own
    /// `lightweight_deletes_sync` setting — pass one through
    /// `ClickHouse(settings=...)` to wait on replicas).
    pub async fn delete_keys(
        &self,
        table: &str,
        key_column: &str,
        keys: &[String],
        window: Option<&str>,
    ) -> Result<u64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let bare = self.bare_column_type(table, key_column).await?;
        let k = ident(key_column);
        let mut deleted = 0u64;
        for chunk in keys.chunks(crate::sink::DELETE_KEY_CHUNK) {
            let lits = Self::key_literals(&bare, key_column, chunk)?.join(", ");
            let where_sql =
                Self::and_where(&[window.map(str::to_string), Some(format!("{k} IN ({lits})"))]);
            deleted += self.count_where(table, &where_sql).await?;
            let sql = format!(
                "DELETE FROM {}.{} WHERE {where_sql}",
                ident(&self.cfg.database),
                ident(table),
            );
            self.execute(&sql).await?;
        }
        Ok(deleted)
    }

    /// Delete destination rows inside the staging batch's window whose key the
    /// batch does not contain — ClickHouse's half of `delete_stale_in_window`.
    /// Returns the rows deleted.
    ///
    /// The window is expressed as scalar subqueries over staging
    /// (`w BETWEEN (SELECT min(w) FROM staging) AND (SELECT max(w) FROM
    /// staging)`) rather than as literals, so no value has to be re-rendered by
    /// hand and the bound is computed by ClickHouse over the same table the
    /// promotion is subtracting from. That is only sound while staging is
    /// non-empty: `min()` over an empty ClickHouse column returns the type's
    /// *default* (epoch, `0`) rather than NULL, which would silently bound the
    /// delete to a window nobody asked for. Hence the row-count guard first —
    /// an empty batch means there is no window to replace, so nothing is
    /// deleted.
    ///
    /// A destination row whose key is NULL is deleted when it falls inside the
    /// window: it can never be matched from the source, so "replace this
    /// window" makes it stale — the same outcome BigQuery's
    /// `WHEN NOT MATCHED BY SOURCE` produces for it.
    pub async fn delete_stale_against_staging(
        &self,
        dest: &str,
        staging: &str,
        key: &[String],
        window_column: &str,
    ) -> Result<u64> {
        if key.is_empty() {
            return Err(EtlError::internal(
                "delete_stale_against_staging called with an empty key (should have been \
                 validated before staging began)",
            ));
        }
        let db = ident(&self.cfg.database);
        let staged = self.count_where(staging, "1").await?;
        if staged == 0 {
            tracing::info!(
                "delete_stale_in_window: staging '{staging}' is empty, so there is no window \
                 to replace; deleting nothing"
            );
            return Ok(0);
        }
        let w = ident(window_column);
        let key_tuple = key.iter().map(|k| ident(k)).collect::<Vec<_>>().join(", ");
        let staging_ref = format!("{db}.{}", ident(staging));
        let where_sql = Self::and_where(&[
            Some(format!(
                "{w} >= (SELECT min({w}) FROM {staging_ref}) AND \
                 {w} <= (SELECT max({w}) FROM {staging_ref})"
            )),
            Some(format!(
                "({key_tuple}) NOT IN (SELECT {key_tuple} FROM {staging_ref})"
            )),
        ]);
        let deleted = self.count_where(dest, &where_sql).await?;
        if deleted == 0 {
            tracing::info!(
                "delete_stale_in_window: no rows of '{dest}' inside the staged window are \
                 missing from the batch"
            );
            return Ok(0);
        }
        let sql = format!("DELETE FROM {db}.{} WHERE {where_sql}", ident(dest));
        self.execute(&sql).await?;
        tracing::info!(
            "delete_stale_in_window: deleted {deleted} row(s) from '{dest}' that the source \
             pull no longer has"
        );
        Ok(deleted)
    }

    async fn check(resp: reqwest::Response) -> Result<String> {
        let status = resp.status();
        if let Some(why) = crate::redirect::refused(&resp) {
            return Err(EtlError::clickhouse(format!("HTTP {status}: {why}")));
        }
        let text = resp.text().await.unwrap_or_default();
        if status.is_success() {
            Ok(text)
        } else {
            Err(EtlError::clickhouse(format!("HTTP {status}: {text}")))
        }
    }
}

/// State tables this process has created or checked, keyed by URL, database
/// and name, so [`ClickHouseSink::ensure_state_table`]'s `CREATE TABLE IF NOT
/// EXISTS` and column probe run once per process rather than on every sync,
/// and the cursor read skips its existence check. A statement that finds the
/// table gone forgets it, so a table dropped by hand is created again.
fn ready_state_tables() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static READY: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    READY.get_or_init(Default::default)
}

/// Whether a ClickHouse engine (as `system.tables` names it, or as an
/// `engine=` clause spells it) is a `MergeTree` that keeps a re-inserted row
/// as a second copy (a `SummingMergeTree` adds them up) rather than replacing
/// the stored one. See [`ClickHouseSink::non_replacing_engine`].
fn engine_keeps_duplicates(engine: &str) -> bool {
    let name = engine_name(engine);
    name.ends_with("MergeTree") && !name.contains("Replacing")
}

/// Whether an incremental run with retries stages into a table with
/// `engine`: see [`ClickHouseSink::stage_for_retries`]. One that keeps
/// duplicates, except a `Replicated*` engine: `CREATE TABLE ... AS` copies
/// its engine arguments, and with an explicit ZooKeeper path the staging
/// table would register as a replica of the destination and fail.
fn stages_for_retries(engine: &str) -> bool {
    engine_keeps_duplicates(engine) && !engine_name(engine).starts_with("Replicated")
}

/// The engine of an existing table (`existing`, `None` for no table) worth
/// reporting to an incremental run with a key: one that keeps every copy of a
/// row, unless `engine=` (`requested`) names such an engine itself, which says
/// the copies are wanted.
fn non_replacing(existing: Option<String>, requested: Option<&str>) -> Option<String> {
    if requested.is_some_and(engine_keeps_duplicates) {
        return None;
    }
    existing.filter(|engine| engine_keeps_duplicates(engine))
}

/// An engine's name without its arguments: `MergeTree` for `MergeTree()`.
fn engine_name(engine: &str) -> &str {
    engine.split('(').next().unwrap_or(engine).trim()
}

/// Whether a ClickHouse engine, as `system.tables` names it, merges rows
/// sharing a sorting key, so only a `FINAL` read counts what it holds. See
/// [`ClickHouseSink::merged_row_count`].
fn engine_merges_rows(engine: &str) -> bool {
    // ClickHouse Cloud spells its engines `Shared*`.
    let engine = engine.strip_prefix("Shared").unwrap_or(engine);
    crate::ddl::is_row_merging_engine(engine)
}

/// ClickHouse's `UNKNOWN_TABLE` (code 60).
fn is_unknown_table(e: &EtlError) -> bool {
    let msg = e.to_string();
    msg.contains("UNKNOWN_TABLE") || msg.contains("Code: 60.")
}

/// Thin delegation to the inherent methods above. ClickHouse keeps the default
/// `merge_into` (unsupported) — it dedups via `ReplacingMergeTree` rather than a
/// staged MERGE, so `requires_staging_for_incremental` stays `false`. It does
/// override `insert_select`, used to promote a staging table when an incremental
/// run stages only to interpose a data-quality gate (see `sync.rs`).
#[async_trait]
impl Sink for ClickHouseSink {
    async fn table_exists(&self, table: &str) -> Result<bool> {
        ClickHouseSink::table_exists(self, table).await
    }
    async fn stage_for_retries(&self, table: &str, cfg: &TransferConfig) -> Result<bool> {
        ClickHouseSink::stage_for_retries(self, table, cfg).await
    }
    async fn compact_state(&self, state_table: &str) -> Result<u64> {
        ClickHouseSink::compact_state(self, state_table).await
    }
    async fn state_keys(
        &self,
        state_table: &str,
        idle_days: Option<u32>,
    ) -> Result<Vec<crate::sink::StateKey>> {
        ClickHouseSink::state_keys(self, state_table, idle_days).await
    }
    async fn column_types(
        &self,
        table: &str,
    ) -> Result<Option<std::collections::HashMap<String, String>>> {
        ClickHouseSink::column_types(self, table).await.map(Some)
    }
    async fn create_table(
        &self,
        table: &str,
        columns: &[ColumnType],
        cfg: &TransferConfig,
    ) -> Result<()> {
        ClickHouseSink::create_table(self, table, columns, cfg).await
    }
    async fn clone_table_structure(&self, new_table: &str, like_table: &str) -> Result<()> {
        ClickHouseSink::clone_table_structure(self, new_table, like_table).await
    }
    async fn insert_batches(
        &self,
        table: &str,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<u64> {
        ClickHouseSink::insert_batches(self, table, schema, batches).await
    }
    async fn atomic_swap(&self, dest: &str, staging: &str, _columns: &[ColumnType]) -> Result<()> {
        self.exchange_tables(dest, staging).await
    }
    async fn current_row_count(&self, table: &str) -> Result<Option<u64>> {
        ClickHouseSink::current_row_count(self, table).await
    }
    async fn merged_row_count(&self, table: &str) -> Result<Option<u64>> {
        ClickHouseSink::merged_row_count(self, table).await
    }
    async fn drop_table(&self, table: &str) -> Result<()> {
        ClickHouseSink::drop_table(self, table).await
    }
    async fn insert_select(&self, dest: &str, staging: &str, columns: &[ColumnType]) -> Result<()> {
        ClickHouseSink::insert_select(self, dest, staging, columns).await
    }
    async fn ensure_state_table(&self, state_table: &str) -> Result<()> {
        ClickHouseSink::ensure_state_table(self, state_table).await
    }
    async fn read_last_watermark(&self, cfg: &TransferConfig) -> Result<Option<String>> {
        ClickHouseSink::read_last_watermark(self, cfg).await
    }
    async fn persist_watermark(
        &self,
        cfg: &TransferConfig,
        watermark: &str,
        rows: u64,
    ) -> Result<()> {
        ClickHouseSink::persist_watermark(self, cfg, watermark, rows).await
    }
    async fn add_missing_columns(
        &self,
        table: &str,
        columns: &[ColumnType],
        cfg: &TransferConfig,
    ) -> Result<Vec<String>> {
        ClickHouseSink::add_missing_columns(self, table, columns, cfg).await
    }
    async fn unsourced_columns(&self, table: &str, columns: &[ColumnType]) -> Result<Vec<String>> {
        ClickHouseSink::unsourced_columns(self, table, columns).await
    }
    async fn dropped_columns(&self, table: &str, columns: &[ColumnType]) -> Result<Vec<String>> {
        ClickHouseSink::dropped_columns(self, table, columns).await
    }
    async fn non_replacing_engine(
        &self,
        table: &str,
        cfg: &TransferConfig,
    ) -> Result<Option<String>> {
        ClickHouseSink::non_replacing_engine(self, table, cfg).await
    }
    async fn canonical_type(&self, ty: &str) -> Option<String> {
        ClickHouseSink::canonical_type(self, ty).await
    }
    fn dest_kind(&self) -> crate::config::DestKind {
        crate::config::DestKind::ClickHouse
    }
    fn namespace(&self) -> &str {
        self.database()
    }
    async fn read_chunk_state(
        &self,
        cfg: &TransferConfig,
    ) -> Result<Option<crate::sink::ChunkMarker>> {
        ClickHouseSink::read_chunk_state(self, cfg).await
    }
    async fn persist_chunk_cursor(
        &self,
        cfg: &TransferConfig,
        committed: Option<&str>,
        cursor: &str,
        upper: &str,
        rows: u64,
    ) -> Result<()> {
        ClickHouseSink::persist_chunk_cursor(self, cfg, committed, cursor, upper, rows).await
    }
    fn supports_row_delete(&self) -> bool {
        true
    }
    async fn clustering_columns(&self, table: &str) -> Result<Option<Vec<String>>> {
        ClickHouseSink::primary_key_columns(self, table).await
    }
    async fn delete_stale_against_staging(
        &self,
        dest: &str,
        staging: &str,
        key: &[String],
        window_column: &str,
    ) -> Result<u64> {
        ClickHouseSink::delete_stale_against_staging(self, dest, staging, key, window_column).await
    }
    async fn distinct_keys(
        &self,
        table: &str,
        key_column: &str,
        window: Option<&str>,
    ) -> Result<Vec<String>> {
        ClickHouseSink::distinct_keys(self, table, key_column, window).await
    }
    async fn query_ids(&self, sql: &str) -> Result<Vec<String>> {
        // TabSeparated: the first column is the text before the first tab.
        Ok(self
            .query_column(sql)
            .await?
            .into_iter()
            .map(|line| line.split('\t').next().unwrap_or("").to_string())
            .collect())
    }
    async fn delete_keys(
        &self,
        table: &str,
        key_column: &str,
        keys: &[String],
        window: Option<&str>,
    ) -> Result<u64> {
        ClickHouseSink::delete_keys(self, table, key_column, keys, window).await
    }
}

fn ident(name: &str) -> String {
    crate::ddl::quote_ident(name)
}

/// Escape a value for a single-quoted ClickHouse string literal. Backslash
/// must be escaped *first* — otherwise a value ending in a backslash (e.g. a
/// table/query name or watermark value with a trailing `\`) escapes the
/// literal's closing quote instead of terminating the string, breaking every
/// query built from it (independently verified against a real ClickHouse
/// server: `SELECT 'ends_with_backslash\'` fails with "Code: 62. Single
/// quoted string is not closed").
pub(crate) fn escape_sql_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "''")
}

use std::sync::atomic::{AtomicU64, Ordering};

use async_compression::tokio::bufread::{GzipEncoder, Lz4Encoder, ZstdEncoder};
use bytes::Bytes;
use futures::TryStreamExt;
use tokio::io::BufReader;
use tokio_util::io::{ReaderStream, StreamReader};

/// Wrap a byte stream so every chunk that flows through is tallied into
/// `counter` — used to report the actual wire size of a streamed body.
fn count_stream<S>(
    stream: S,
    counter: Arc<AtomicU64>,
) -> impl futures::Stream<Item = std::io::Result<Bytes>>
where
    S: futures::Stream<Item = std::io::Result<Bytes>>,
{
    stream.inspect_ok(move |chunk| {
        counter.fetch_add(chunk.len() as u64, Ordering::Relaxed);
    })
}

/// Uncompressed streamed body.
fn counting_body<S>(source: S, counter: Arc<AtomicU64>) -> reqwest::Body
where
    S: futures::Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static,
{
    reqwest::Body::wrap_stream(count_stream(source, counter))
}

/// gzip-compressed streamed body (compression happens incrementally).
fn gzip_body<S>(source: S, counter: Arc<AtomicU64>) -> reqwest::Body
where
    S: futures::Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static,
{
    let enc = GzipEncoder::new(BufReader::new(StreamReader::new(source)));
    let stream = ReaderStream::new(enc);
    reqwest::Body::wrap_stream(count_stream(stream, counter))
}

/// lz4-compressed streamed body, in the LZ4 frame format ClickHouse expects for
/// `Content-Encoding: lz4` (compression happens incrementally).
fn lz4_body<S>(source: S, counter: Arc<AtomicU64>) -> reqwest::Body
where
    S: futures::Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static,
{
    let enc = Lz4Encoder::new(BufReader::new(StreamReader::new(source)));
    let stream = ReaderStream::new(enc);
    reqwest::Body::wrap_stream(count_stream(stream, counter))
}

/// zstd-compressed streamed body (compression happens incrementally).
fn zstd_body<S>(source: S, counter: Arc<AtomicU64>) -> reqwest::Body
where
    S: futures::Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static,
{
    let enc = ZstdEncoder::new(BufReader::new(StreamReader::new(source)));
    let stream = ReaderStream::new(enc);
    reqwest::Body::wrap_stream(count_stream(stream, counter))
}

/// How many IPC bytes accumulate before a chunk is handed to the HTTP body.
/// Small enough that peak per-insert overhead stays flat as insert size grows,
/// large enough that neither the channel nor the compressor sees tiny writes.
const IPC_CHUNK_BYTES: usize = 256 * 1024;

/// IPC chunks allowed in flight between the serializer and the socket. This,
/// times `IPC_CHUNK_BYTES`, is the whole steady-state serialization footprint
/// of an insert — independent of how many batches it carries.
const IPC_CHUNK_QUEUE: usize = 4;

/// Serialize `batches` as an Arrow IPC stream *incrementally*, as a stream of
/// byte chunks.
///
/// This is what lets insert size grow without RSS following it. Building the
/// whole IPC payload into a `Vec<u8>` first was harmless at 4 MiB batches, but
/// coalescing inserts to tens of MiB would have made that buffer the dominant
/// allocation of the entire pipeline — and `parallelism` multiplies it. Here
/// peak serialization memory is `IPC_CHUNK_BYTES * IPC_CHUNK_QUEUE` per
/// in-flight insert whatever the payload size, so `MemoryBudget`'s accounting
/// over the Arrow batches themselves stays the honest number it claims to be.
///
/// `StreamWriter` is synchronous, so it's driven on the blocking pool and hands
/// finished chunks over a bounded channel — which also keeps the serialization
/// CPU off the async reactor. A dropped receiver (abandoned attempt, aborted
/// request) makes the next send fail, which ends the task rather than leaking
/// it. Serialization restarts per retry attempt; the batches are `Arc`-shared,
/// so that costs nothing but the re-encode.
fn ipc_stream(
    schema: SchemaRef,
    batches: Arc<Vec<RecordBatch>>,
) -> impl futures::Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static {
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Bytes>>(IPC_CHUNK_QUEUE);
    tokio::task::spawn_blocking(move || {
        let sink = ChunkWriter {
            tx: tx.clone(),
            buf: Vec::with_capacity(IPC_CHUNK_BYTES),
        };
        let write_all = || -> std::io::Result<()> {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(sink, &schema)
                .map_err(std::io::Error::other)?;
            for b in batches.iter() {
                writer.write(b).map_err(std::io::Error::other)?;
            }
            writer.finish().map_err(std::io::Error::other)?;
            let mut done = writer.into_inner().map_err(std::io::Error::other)?;
            done.send_buffered()
        };
        if let Err(e) = write_all() {
            // The receiver going away is the normal "nobody wants this
            // any more" path, not an error worth reporting anywhere.
            let _ = tx.blocking_send(Err(e));
        }
    });
    futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    })
}

/// `std::io::Write` adapter that forwards to an async channel in
/// `IPC_CHUNK_BYTES`-sized pieces. Used only from inside `spawn_blocking`,
/// which is what makes `blocking_send` the right call here.
struct ChunkWriter {
    tx: tokio::sync::mpsc::Sender<std::io::Result<Bytes>>,
    buf: Vec<u8>,
}

impl ChunkWriter {
    /// Hand whatever is buffered to the consumer. A closed channel surfaces as
    /// a broken pipe, which aborts serialization instead of spinning.
    fn send_buffered(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = Bytes::from(std::mem::replace(
            &mut self.buf,
            Vec::with_capacity(IPC_CHUNK_BYTES),
        ));
        self.tx.blocking_send(Ok(chunk)).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "clickhouse insert body was dropped before serialization finished",
            )
        })
    }
}

impl std::io::Write for ChunkWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(data);
        if self.buf.len() >= IPC_CHUNK_BYTES {
            self.send_buffered()?;
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.send_buffered()
    }
}

/// One state-table row: the committed watermark, and the chunk-resume marker
/// (empty once a run finishes).
struct StateRow<'a> {
    source_id: &'a str,
    dest_table: &'a str,
    watermark: &'a str,
    rows: u64,
    chunk_cursor: &'a str,
    chunk_upper: &'a str,
    /// The read the marker belongs to: see `TransferConfig::chunk_read_id`.
    chunk_read: &'a str,
}

/// The `INSERT` for one state row, carrying a dedup token of its own.
///
/// A replicated table drops an insert whose block it has seen before, and a
/// state row can repeat an earlier one byte for byte: a chunk's marker when the
/// same window is read again, or the cleared marker a run ends on. Dropped, it
/// leaves an older row as the latest, so a resume restarts from scratch, or a
/// marker the run believes it cleared is still there. `run_ts` doesn't tell
/// two writes apart: it is a column default, which ClickHouse Cloud (26.6)
/// leaves out of the hash. Nor does `insert_deduplicate = 0`: on 26.6 the
/// newer `deduplicate_insert` overrides it, and a server that predates that
/// setting rejects its name. A unique `insert_deduplication_token` is the one
/// switch every version honours. It goes in the statement's own `SETTINGS`,
/// which outranks a caller's `settings=` (sent as URL parameters): a fixed
/// token there would otherwise make every state write after the first a
/// duplicate.
fn state_row_insert_sql(database: &str, state_table: &str, token: &str, row: &StateRow) -> String {
    format!(
        "INSERT INTO {}.{} \
         (source_table, dest_table, last_watermark, rows, chunk_cursor, chunk_upper, \
         chunk_read) \
         SETTINGS {DEDUP_TOKEN_SETTING} = '{}' \
         VALUES ('{}', '{}', '{}', {}, '{}', '{}', '{}')",
        crate::ddl::quote_ident(database),
        crate::ddl::quote_ident(state_table),
        escape_sql_string(token),
        escape_sql_string(row.source_id),
        escape_sql_string(row.dest_table),
        escape_sql_string(row.watermark),
        row.rows,
        escape_sql_string(row.chunk_cursor),
        escape_sql_string(row.chunk_upper),
        escape_sql_string(row.chunk_read),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_mergetree_that_keeps_copies_is_staged_for_retries() {
        for keeps in [
            "MergeTree",
            "SharedMergeTree",
            "SummingMergeTree",
            "AggregatingMergeTree",
            "MergeTree()",
        ] {
            assert!(stages_for_retries(keeps), "{keeps}");
        }
        for collapses in [
            // Not staged: a staging clone could collide on its ZooKeeper path.
            "ReplicatedMergeTree",
            "ReplacingMergeTree",
            "ReplicatedReplacingMergeTree",
            "SharedReplacingMergeTree",
            "ReplacingMergeTree(version)",
            "Distributed",
            "Null",
            "Buffer",
        ] {
            assert!(!stages_for_retries(collapses), "{collapses}");
        }
    }

    #[test]
    fn a_mergetree_that_keeps_copies_is_one_whether_or_not_it_is_replicated() {
        for keeps in [
            "MergeTree",
            "MergeTree()",
            "SharedMergeTree",
            "SummingMergeTree",
            // Left out of retry staging (above), but it keeps copies all the
            // same: an incremental run into it duplicates rows.
            "ReplicatedMergeTree",
            "ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}')",
        ] {
            assert!(engine_keeps_duplicates(keeps), "{keeps}");
        }
        for replaces in [
            "ReplacingMergeTree",
            "ReplacingMergeTree(version)",
            "ReplicatedReplacingMergeTree",
            "SharedReplacingMergeTree",
            "Distributed",
            "Null",
            "Buffer",
        ] {
            assert!(!engine_keeps_duplicates(replaces), "{replaces}");
        }
    }

    #[test]
    fn only_an_engine_that_merges_rows_is_counted_with_final() {
        for merges in [
            "ReplacingMergeTree",
            "ReplicatedReplacingMergeTree",
            "SharedReplacingMergeTree",
            "CollapsingMergeTree",
            "VersionedCollapsingMergeTree",
            "SummingMergeTree",
            "AggregatingMergeTree",
        ] {
            assert!(engine_merges_rows(merges), "{merges}");
        }
        // A plain MergeTree rejects FINAL (`ILLEGAL_FINAL`), and keeps every
        // row, so its plain count is already what it holds.
        for keeps in [
            "MergeTree",
            "SharedMergeTree",
            "ReplicatedMergeTree",
            "Log",
            "",
        ] {
            assert!(!engine_merges_rows(keeps), "{keeps}");
        }
    }

    #[test]
    fn a_table_that_keeps_copies_is_reported_unless_engine_asks_for_one() {
        let some = |e: &str| Some(e.to_string());
        // The issue's case: a MergeTree made by mode="full", and no engine=.
        assert_eq!(non_replacing(some("MergeTree"), None), some("MergeTree"));
        assert_eq!(
            non_replacing(some("SummingMergeTree"), Some("ReplacingMergeTree")),
            some("SummingMergeTree")
        );
        // engine= naming an engine that keeps copies says they're wanted.
        assert_eq!(non_replacing(some("MergeTree"), Some("MergeTree()")), None);
        assert_eq!(non_replacing(some("ReplacingMergeTree"), None), None);
        // No table: this run creates it, with whatever engine= says.
        assert_eq!(non_replacing(None, None), None);
    }

    #[test]
    fn bare_type_peels_every_wrapper_layer() {
        // `LowCardinality(Nullable(String))` is a real declared type, so a
        // single strip would leave the malformed `Nullable(String`.
        let peel = |t: &str| {
            let mut t = t.to_string();
            loop {
                let peeled = t
                    .strip_prefix("Nullable(")
                    .or_else(|| t.strip_prefix("LowCardinality("))
                    .and_then(|rest| rest.strip_suffix(')'));
                match peeled {
                    Some(inner) => t = inner.trim().to_string(),
                    None => break,
                }
            }
            t
        };
        assert_eq!(peel("Int64"), "Int64");
        assert_eq!(peel("Nullable(Int64)"), "Int64");
        assert_eq!(peel("LowCardinality(Nullable(String))"), "String");
    }

    #[test]
    fn key_literals_render_per_column_type() {
        let n = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            ClickHouseSink::key_literals("Int64", "id", &n(&["1", "-42"])).unwrap(),
            n(&["1", "-42"])
        );
        assert_eq!(
            ClickHouseSink::key_literals("UInt32", "id", &n(&["7"])).unwrap(),
            n(&["7"])
        );
        // Anything non-numeric takes a quoted literal, which ClickHouse coerces
        // to the column's own type on comparison — a Date included.
        assert_eq!(
            ClickHouseSink::key_literals("String", "code", &n(&["a-1"])).unwrap(),
            vec!["'a-1'".to_string()]
        );
        assert_eq!(
            ClickHouseSink::key_literals("Date", "d", &n(&["2026-08-30"])).unwrap(),
            vec!["'2026-08-30'".to_string()]
        );
        // ...and it is escaped ClickHouse's way (a doubled quote), so a quote
        // in a key cannot close the literal.
        assert_eq!(
            ClickHouseSink::key_literals("String", "code", &n(&["it's"])).unwrap(),
            vec!["'it''s'".to_string()]
        );
    }

    #[test]
    fn key_literals_refuse_to_paste_a_non_number_into_a_numeric_column() {
        // A reconcile's keys come back from a destination read and go straight
        // into a generated `IN (...)`, so this is the boundary that has to hold.
        let bad = vec!["1 OR 1=1".to_string()];
        let err = ClickHouseSink::key_literals("Int64", "id", &bad)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a valid literal"), "{err}");
    }

    #[test]
    fn and_where_combines_only_the_predicates_present() {
        assert_eq!(ClickHouseSink::and_where(&[None, None]), "1");
        assert_eq!(
            ClickHouseSink::and_where(&[Some("a = 1".into()), None]),
            "(a = 1)"
        );
        // Each half is parenthesised, so an `OR` inside one cannot swallow the
        // other — which for a DELETE predicate is the difference between a
        // window and the whole table.
        assert_eq!(
            ClickHouseSink::and_where(&[Some("a = 1 OR b = 2".into()), Some("c = 3".into())]),
            "(a = 1 OR b = 2) AND (c = 3)"
        );
    }

    #[test]
    fn escape_sql_string_doubles_quotes() {
        assert_eq!(escape_sql_string("o'brien"), "o''brien");
    }

    fn sink_with_settings(settings: &[(&str, &str)]) -> ClickHouseSink {
        ClickHouseSink::new(ClickHouseConfig {
            url: "http://ch:8123".into(),
            database: "analytics".into(),
            user: "default".into(),
            password: String::new(),
            compression: Compression::None,
            insert_dedup_token: false,
            settings: settings
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            archive: None,
        })
        .unwrap()
    }

    /// The URL every request is built from, so this covers DDL, inserts, reads
    /// and swaps at once — they all go through `base_request`.
    fn base_url(sink: &ClickHouseSink) -> String {
        sink.base_request().build().unwrap().url().to_string()
    }

    #[tokio::test]
    async fn the_password_does_not_follow_a_redirect_to_another_origin() {
        use arrow_array::Int64Array;
        use arrow_schema::{DataType, Field, Schema};
        crate::install_crypto_provider();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
            .unwrap();
        for status in [302, 307] {
            let (url, reached) = crate::redirect::testing::redirector(status).await;
            let mut sink = sink_with_settings(&[]);
            Arc::make_mut(&mut sink.cfg).url = url;
            let err = sink.execute("SELECT 1").await.unwrap_err();
            crate::redirect::testing::assert_refused(&err.to_string(), &reached);
            // An insert streams its body, and must not be retried either.
            let err = sink
                .insert_batches("t", schema.clone(), std::slice::from_ref(&batch))
                .await
                .unwrap_err();
            assert!(!err.to_string().contains("attempts"), "{err}");
            crate::redirect::testing::assert_refused(&err.to_string(), &reached);
        }
    }

    #[test]
    fn settings_ride_along_as_query_parameters() {
        let url = base_url(&sink_with_settings(&[
            ("select_sequential_consistency", "1"),
            ("async_insert", "1"),
        ]));
        assert!(url.contains("database=analytics"), "{url}");
        assert!(url.contains("select_sequential_consistency=1"), "{url}");
        assert!(url.contains("async_insert=1"), "{url}");
    }

    #[test]
    fn settings_are_emitted_in_a_stable_order() {
        // BTreeMap, not HashMap: the same config must produce the same URL every
        // run so request logs are reproducible.
        let s = &[("z_last", "1"), ("a_first", "2"), ("m_middle", "3")];
        assert_eq!(
            base_url(&sink_with_settings(s)),
            base_url(&sink_with_settings(s))
        );
        let url = base_url(&sink_with_settings(s));
        let a = url.find("a_first").unwrap();
        let m = url.find("m_middle").unwrap();
        let z = url.find("z_last").unwrap();
        assert!(a < m && m < z, "settings not sorted: {url}");
    }

    #[test]
    fn no_settings_leaves_the_request_url_untouched() {
        let url = base_url(&sink_with_settings(&[]));
        assert!(url.ends_with("database=analytics"), "{url}");
    }

    fn sink_with_dedup(enabled: bool, settings: &[(&str, &str)]) -> ClickHouseSink {
        ClickHouseSink::new(ClickHouseConfig {
            url: "http://ch:8123".into(),
            database: "analytics".into(),
            user: "default".into(),
            password: String::new(),
            compression: Compression::None,
            insert_dedup_token: enabled,
            settings: settings
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            archive: None,
        })
        .unwrap()
    }

    #[test]
    fn dedup_token_is_absent_unless_enabled() {
        assert!(sink_with_dedup(false, &[]).next_dedup_token().is_none());
    }

    #[test]
    fn each_insert_gets_its_own_dedup_token() {
        // Distinctness is what keeps legitimate inserts from deduplicating each
        // other; a shared constant token would discard everything after the first.
        let sink = sink_with_dedup(true, &[]);
        let a = sink.next_dedup_token().expect("enabled");
        let b = sink.next_dedup_token().expect("enabled");
        assert_ne!(a, b);
        // Retries reuse the token their attempt already took, which is why the
        // value is minted once per insert rather than once per request — see
        // `insert_batches`. Both share the run token.
        let run = a.rsplit_once('-').unwrap().0;
        assert_eq!(run, b.rsplit_once('-').unwrap().0);
    }

    #[test]
    fn an_explicit_caller_setting_wins_over_the_generated_token() {
        let sink = sink_with_dedup(true, &[(DEDUP_TOKEN_SETTING, "mine")]);
        assert!(sink.next_dedup_token().is_none());
        // ...and the caller's value is what actually goes on the wire.
        assert!(base_url(&sink).contains("insert_deduplication_token=mine"));
    }

    fn ipc_test_batch(schema: &SchemaRef, from: i64, rows: i64) -> RecordBatch {
        let ids: Vec<i64> = (from..from + rows).collect();
        let names: Vec<String> = ids.iter().map(|i| format!("name-{i}")).collect();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(ids)),
                Arc::new(arrow_array::StringArray::from(names)),
            ],
        )
        .unwrap()
    }

    fn ipc_test_schema() -> SchemaRef {
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
        ]))
    }

    /// The chunked, incrementally-serialized body must still be a byte-exact
    /// Arrow IPC stream — this is what ClickHouse's `FORMAT ArrowStream`
    /// parses, so a framing mistake here would corrupt every insert.
    #[tokio::test]
    async fn streamed_ipc_round_trips_through_an_arrow_reader() {
        use futures::StreamExt;

        let schema = ipc_test_schema();
        // Deliberately larger than IPC_CHUNK_BYTES so the writer really does
        // hand over multiple chunks rather than one buffered payload.
        let batches = vec![
            ipc_test_batch(&schema, 0, 20_000),
            ipc_test_batch(&schema, 20_000, 20_000),
        ];
        let expected_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        let mut stream = Box::pin(ipc_stream(schema.clone(), Arc::new(batches)));
        let mut payload: Vec<u8> = Vec::new();
        let mut chunks = 0;
        while let Some(chunk) = stream.next().await {
            payload.extend_from_slice(&chunk.expect("no serialization error"));
            chunks += 1;
        }
        assert!(
            chunks > 1,
            "expected the payload to arrive in multiple chunks, got {chunks}"
        );

        let reader =
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(payload), None).unwrap();
        assert_eq!(reader.schema(), schema);
        let decoded: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
        let decoded_rows: usize = decoded.iter().map(|b| b.num_rows()).sum();
        assert_eq!(decoded_rows, expected_rows);
    }

    /// Every retry attempt re-encodes from the shared batches, so the same
    /// input must serialize identically each time.
    #[tokio::test]
    async fn streamed_ipc_is_reproducible_across_attempts() {
        use futures::StreamExt;

        let schema = ipc_test_schema();
        let batches = Arc::new(vec![ipc_test_batch(&schema, 0, 500)]);
        let collect = || {
            let schema = schema.clone();
            let batches = batches.clone();
            async move {
                let mut s = Box::pin(ipc_stream(schema, batches));
                let mut out: Vec<u8> = Vec::new();
                while let Some(c) = s.next().await {
                    out.extend_from_slice(&c.unwrap());
                }
                out
            }
        };
        assert_eq!(collect().await, collect().await);
    }

    #[test]
    fn escape_sql_string_escapes_backslash_before_quote() {
        // Regression test: a trailing backslash used to escape the literal's
        // closing quote instead of terminating the string (verified against
        // a real ClickHouse server: `SELECT 'ends_with_backslash\'` fails
        // with "Code: 62. Single quoted string is not closed").
        assert_eq!(escape_sql_string(r"a\b"), r"a\\b");
        assert_eq!(
            escape_sql_string(r"ends_with_backslash\"),
            r"ends_with_backslash\\"
        );
    }

    #[test]
    fn a_state_row_carries_its_own_dedup_token() {
        let sql = state_row_insert_sql(
            "analytics",
            "_quickhouse_state",
            "quickhouse-state-1-0",
            &StateRow {
                source_id: "o'k",
                dest_table: "orders",
                watermark: "",
                rows: 5,
                chunk_cursor: "42",
                chunk_upper: "99",
                chunk_read: "72e7c1b8e7a66aec",
            },
        );
        assert!(
            sql.contains(" SETTINGS insert_deduplication_token = 'quickhouse-state-1-0' VALUES ("),
            "{sql}"
        );
        assert!(
            sql.ends_with("VALUES ('o''k', 'orders', '', 5, '42', '99', '72e7c1b8e7a66aec')"),
            "{sql}"
        );
    }

    // Regression: a state row identical to an earlier one was dropped as a
    // duplicate on ClickHouse Cloud, so the chunk markers of a window read a
    // second time never landed and the resume after a failure started over
    // from the first chunk.
    #[test]
    fn state_rows_never_share_a_dedup_token() {
        let sink = sink_with_settings(&[]);
        let a = sink.state_dedup_token();
        let b = sink.state_dedup_token();
        assert_ne!(a, b);
        // A later run's sink starts its counter over; its run token keeps the
        // two apart.
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert_ne!(sink_with_settings(&[]).state_dedup_token(), a);
    }
}
