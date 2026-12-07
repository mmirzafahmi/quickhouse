//! quickhouse-core — the Rust engine behind the `quickhouse` Python package.
//!
//! Streams large PostgreSQL, MySQL, BigQuery or ClickHouse tables into
//! ClickHouse, BigQuery or CSV files: native wire protocol (or, for BigQuery,
//! the Storage Read API; for ClickHouse, `FORMAT ArrowStream` over HTTP) ->
//! Apache Arrow -> the destination's native ingestion path (ClickHouse
//! `FORMAT ArrowStream`, BigQuery's `insertAll` streaming insert, or CSV part
//! files on a local path), with
//! parallel range partitioning, bounded memory, auto DDL, and full-refresh /
//! incremental sync modes.
//!
//! The public entry point is [`sync::run_transfer`] (async) or
//! [`run_transfer_blocking`] for callers without an async runtime.

mod archive;
pub mod config;
pub mod ddl;
mod decimal;
pub mod decode;
pub mod decode_api;
pub mod decode_bigquery;
pub mod decode_clickhouse;
pub mod decode_mysql;
pub mod error;
pub mod host;
pub mod memory;
mod null_guard;
pub mod reconcile;
pub mod reconcile_values;
pub mod sink;
pub mod source;
pub mod state;
pub mod sync;
pub mod transform;
pub mod types;

/// Select ring as rustls' process-wide crypto provider. Idempotent: an error
/// only means a provider is already installed. Every entry point calls this
/// before any connection code runs, because with both "ring" (this crate's
/// feature) and "aws-lc-rs" (pulled in transitively) linked, rustls refuses
/// to guess and panics on first use.
///
/// rustls 0.23.48 deprecates ring's provider (it has no post-quantum key
/// exchange). quickhouse keeps ring for now so every wheel target builds
/// without aws-lc-sys's C toolchain; the allow is confined to this one call.
#[allow(deprecated)]
pub(crate) fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub use config::{
    ApiColumn, AppsFlyerConfig, ArchiveConfig, ArrowFrameConfig, BigQueryConfig,
    BigQueryDestConfig, BigQueryWriteMethod, CleverTapConfig, ClickHouseConfig,
    ClickHouseSourceConfig, Compression, CsvCompression, CsvDestConfig, DestinationConfig,
    GcsArchiveConfig, HttpApiConfig, HttpFormat, MySqlConfig, ParquetCompression, PostgresConfig,
    S3ArchiveConfig, SourceConfig, SourceShape, SyncMode, TransferConfig, TransferResult,
    TransferWarning, WarningKind, WatermarkSeed,
};
pub use error::{EtlError, Result};
pub use reconcile::{reconcile_keys, ReconcileConfig, ReconcileResult};
pub use reconcile_values::{
    reconcile_values, ColumnDrift, ValueReconcileConfig, ValueReconcileResult,
};
pub use sink::{build_sink, BigQuerySink, ClickHouseSink, CsvSink, Sink, StateKey};
pub use state::{compact_state, state_keys};
pub use sync::{run_transfer, Progress, ProgressCb, StagedInfo, StagedValidationCb};

/// Run a transfer to completion on a dedicated multi-threaded Tokio runtime.
///
/// Convenient for synchronous callers such as the Python binding.
pub fn run_transfer_blocking(
    source_cfg: SourceConfig,
    dest: DestinationConfig,
    cfg: TransferConfig,
    progress: Option<ProgressCb>,
    on_staged: Option<StagedValidationCb>,
) -> Result<TransferResult> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(EtlError::from)?;
    runtime.block_on(run_transfer(source_cfg, dest, cfg, progress, on_staged))
}

/// [`compact_state`] on a dedicated Tokio runtime, for synchronous callers.
pub fn compact_state_blocking(dest: DestinationConfig, state_table: &str) -> Result<u64> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(EtlError::from)?;
    runtime.block_on(compact_state(dest, state_table))
}

/// [`state_keys`] on a dedicated Tokio runtime, for synchronous callers.
pub fn state_keys_blocking(
    dest: DestinationConfig,
    state_table: &str,
    idle_days: Option<u32>,
) -> Result<Vec<StateKey>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(EtlError::from)?;
    runtime.block_on(state_keys(dest, state_table, idle_days))
}

/// Run a keyset reconciliation to completion on a dedicated Tokio runtime.
///
/// The [`reconcile_keys`] counterpart to [`run_transfer_blocking`], for
/// synchronous callers such as the Python binding.
pub fn reconcile_keys_blocking(
    source_cfg: SourceConfig,
    dest: DestinationConfig,
    cfg: ReconcileConfig,
) -> Result<ReconcileResult> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(EtlError::from)?;
    runtime.block_on(reconcile_keys(source_cfg, dest, cfg))
}

/// [`reconcile_values`] on a dedicated Tokio runtime, for synchronous callers
/// such as the Python binding.
pub fn reconcile_values_blocking(
    source_cfg: SourceConfig,
    dest: DestinationConfig,
    cfg: ValueReconcileConfig,
) -> Result<ValueReconcileResult> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(EtlError::from)?;
    runtime.block_on(reconcile_values(source_cfg, dest, cfg))
}
