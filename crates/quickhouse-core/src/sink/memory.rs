//! The in-memory destination (new in 0.23.0): every table a list of Arrow
//! record batches held in a [`MemoryStore`]. Backs [`crate::read_blocking`]
//! (`quickhouse.read`), which drives an ordinary full-refresh transfer into it
//! and hands the final table's batches back to the caller.
//!
//! It is a full-refresh-only destination with no persistent state: a transfer
//! creates the table empty, stages its rows in a staging table of a name no
//! run used before, and swaps the staging table in once every row is read, as
//! it does on any destination. A run that fails therefore leaves the table
//! empty (or, on a retry, as the previous attempt left it), never half read.
//! What it can't do (incremental, append, the options that shape a database
//! table, a `validate=` gate) is refused up front by
//! [`refuse_unsupported_options`].
//!
//! The batches are held outside `max_memory_bytes`' budget: the budget bounds
//! what is in flight between the source and the sink, and everything this sink
//! receives stays until the caller takes it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use async_trait::async_trait;

use crate::config::{DestKind, SyncMode, TransferConfig};
use crate::error::{EtlError, Result};
use crate::types::ColumnType;

use super::Sink;

/// One table held in memory: its schema and the batches inserted into it, in
/// the order the inserts arrived (a parallel read interleaves its partitions).
#[derive(Clone)]
pub struct MemoryTable {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

impl MemoryTable {
    /// An empty table of `columns`.
    fn of(columns: &[ColumnType]) -> Self {
        let fields: Vec<Field> = columns
            .iter()
            .map(|c| Field::new(&c.name, c.arrow.clone(), c.nullable))
            .collect();
        MemoryTable {
            schema: Arc::new(Schema::new(fields)),
            batches: Vec::new(),
        }
    }

    pub fn num_rows(&self) -> u64 {
        self.batches.iter().map(|b| b.num_rows() as u64).sum()
    }

    /// The table as one Arrow IPC **stream** (schema message, the batches,
    /// end-of-stream marker), consuming it: each batch is dropped once it is
    /// encoded, so the batches and their encoding are never both held whole.
    /// A table with no rows is a stream holding only the schema.
    pub fn into_ipc_stream(self) -> Result<Vec<u8>> {
        let MemoryTable { schema, batches } = self;
        let mut writer =
            arrow::ipc::writer::StreamWriter::try_new(Vec::new(), &schema).map_err(ipc_error)?;
        for batch in batches {
            writer.write(&batch).map_err(ipc_error)?;
        }
        writer.finish().map_err(ipc_error)?;
        writer.into_inner().map_err(ipc_error)
    }
}

/// `batches` (each of `schema`) as one self-contained Arrow IPC stream: what
/// [`MemoryTable::into_ipc_stream`] writes, for a part of a table.
pub fn ipc_stream(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new(Vec::new(), schema).map_err(ipc_error)?;
    for batch in batches {
        writer.write(batch).map_err(ipc_error)?;
    }
    writer.finish().map_err(ipc_error)?;
    writer.into_inner().map_err(ipc_error)
}

fn ipc_error(e: arrow_schema::ArrowError) -> EtlError {
    EtlError::internal(format!("memory destination: encoding Arrow IPC: {e}"))
}

impl std::fmt::Debug for MemoryTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryTable")
            .field("columns", &self.schema.fields().len())
            .field("batches", &self.batches.len())
            .field("rows", &self.num_rows())
            .finish()
    }
}

/// Where a [`MemorySink`] keeps its tables. Shared (`Arc`) between the
/// [`crate::config::MemoryDestConfig`] the caller keeps and every sink a
/// transfer builds from it (one per retry attempt), so the caller can take
/// the final table out once the transfer returns.
#[derive(Default)]
pub struct MemoryStore {
    tables: Mutex<HashMap<String, MemoryTable>>,
}

impl MemoryStore {
    fn tables(&self) -> std::sync::MutexGuard<'_, HashMap<String, MemoryTable>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take `table` out of the store, or `None` when it holds no such table.
    pub fn take(&self, table: &str) -> Option<MemoryTable> {
        self.tables().remove(table)
    }

    /// The names of the tables the store holds, sorted.
    pub fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.tables().keys().cloned().collect();
        names.sort();
        names
    }
}

/// Hand-written: a derived impl would format every batch.
impl std::fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStore")
            .field("tables", &self.table_names())
            .finish()
    }
}

/// The [`Sink`] over a [`MemoryStore`].
pub struct MemorySink {
    store: Arc<MemoryStore>,
}

impl MemorySink {
    pub fn new(store: Arc<MemoryStore>) -> Self {
        MemorySink { store }
    }
}

/// Refuse, before anything runs, what an in-memory destination can't do:
/// any mode but a full read, the options that only shape a database table or
/// its `MERGE`, a `type_overrides` entry that wouldn't change the Arrow type,
/// and a `validate=` gate. `validate` says the transfer has one. Everything
/// is named at once.
pub fn refuse_unsupported_options(cfg: &TransferConfig, validate: bool) -> Result<()> {
    if cfg.mode != SyncMode::Full {
        return Err(EtlError::config(
            "an in-memory read (quickhouse.read) reads the whole source every time: it keeps no \
             cursor, so there is no incremental or append mode. Filter the rows in source_query \
             instead.",
        ));
    }
    let mut refused: Vec<String> = Vec::new();
    let mut refuse = |set: bool, option: &str, why: &str| {
        if set {
            refused.push(format!("{option} ({why})"));
        }
    };
    refuse(
        !cfg.key.is_empty(),
        "key=",
        "an upsert key; nothing is upserted",
    );
    refuse(cfg.engine.is_some(), "engine=", "a ClickHouse table engine");
    refuse(
        !cfg.order_by.is_empty(),
        "order_by=",
        "a ClickHouse sorting key; to sort the rows, ORDER BY in source_query or sort the result",
    );
    refuse(
        cfg.partition_by.is_some(),
        "partition_by=",
        "a database table's partitioning",
    );
    refuse(
        !cfg.primary_key.is_empty(),
        "primary_key=",
        "a ClickHouse primary key",
    );
    refuse(
        !cfg.not_null.is_empty(),
        "not_null=",
        "makes a destination column NOT NULL; the result follows the source's nullability",
    );
    let merge_tuned = cfg.merge_prune_partition_by.is_some()
        || !cfg.merge_prune_key_range
        || cfg.merge_prune_key_list_max > 0;
    refuse(
        merge_tuned,
        "merge_prune_partition_by=/merge_prune_key_range=/merge_prune_key_list_max=",
        "tune the MERGE of an incremental run",
    );
    refuse(
        cfg.delete_stale_in_window,
        "delete_stale_in_window=",
        "deletes destination rows",
    );
    refuse(
        cfg.evolve_schema,
        "evolve_schema=",
        "adds columns to an existing table, and a read creates its table every time",
    );
    refuse(
        !cfg.create_if_missing,
        "create_if_missing=False",
        "a read creates its table every time",
    );
    refuse(
        validate,
        "validate=",
        "runs a check against a staging table in the destination database; validate the \
         returned table instead",
    );
    let mut ignored: Vec<String> = cfg
        .type_overrides
        .iter()
        .filter(|(_, ty)| {
            crate::decimal::parse_decimal_override(ty).is_none()
                && crate::transform::datetime_override_tz(ty).is_none()
        })
        .map(|(col, ty)| format!("{col}={ty:?}"))
        .collect();
    ignored.sort();
    refuse(
        !ignored.is_empty(),
        &format!("type_overrides {}", ignored.join(", ")),
        "on a read, an override only changes a decimal column's precision and scale \
         (\"Decimal(P, S)\") or a timestamp's time zone (\"DateTime64(6, 'UTC')\", \
         \"TIMESTAMP\", \"DATETIME\"); to change another type, CAST in source_query or \
         column_transforms, or cast the returned table",
    );
    if !refused.is_empty() {
        return Err(EtlError::config(format!(
            "not supported for an in-memory read (quickhouse.read), so refused rather than \
             ignored: {}",
            refused.join("; ")
        )));
    }
    Ok(())
}

#[async_trait]
impl Sink for MemorySink {
    async fn table_exists(&self, table: &str) -> Result<bool> {
        Ok(self.store.tables().contains_key(table))
    }

    async fn create_table(
        &self,
        table: &str,
        columns: &[ColumnType],
        _cfg: &TransferConfig,
    ) -> Result<()> {
        let mut tables = self.store.tables();
        if tables.contains_key(table) {
            return Err(EtlError::internal(format!(
                "memory destination: table '{table}' already exists"
            )));
        }
        tables.insert(table.to_string(), MemoryTable::of(columns));
        Ok(())
    }

    /// Not used by a transfer, which creates staging from its own columns
    /// (see [`Sink::stages_from_destination`]).
    async fn clone_table_structure(&self, new_table: &str, like_table: &str) -> Result<()> {
        let mut tables = self.store.tables();
        let schema = tables
            .get(like_table)
            .ok_or_else(|| {
                EtlError::internal(format!(
                    "memory destination: no table '{like_table}' to copy columns from"
                ))
            })?
            .schema
            .clone();
        tables.insert(
            new_table.to_string(),
            MemoryTable {
                schema,
                batches: Vec::new(),
            },
        );
        Ok(())
    }

    /// Keep `batches` in `table`, under the table's own schema. A batch whose
    /// schema differs only in nullability or metadata is re-labelled; one
    /// whose column names or types differ, or that holds a NULL in a column
    /// the table declares NOT NULL, is refused. Returns the batches' Arrow
    /// memory size.
    async fn insert_batches(
        &self,
        table: &str,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<u64> {
        let mut tables = self.store.tables();
        let target = tables.get_mut(table).ok_or_else(|| {
            EtlError::internal(format!(
                "memory destination: an insert into '{table}', which this run didn't create"
            ))
        })?;
        let mut bytes = 0u64;
        let mut kept = Vec::with_capacity(batches.len());
        for batch in batches {
            let batch = if batch.schema() == target.schema && schema == target.schema {
                batch.clone()
            } else {
                RecordBatch::try_new(target.schema.clone(), batch.columns().to_vec()).map_err(
                    |e| {
                        EtlError::internal(format!(
                            "memory destination: an insert into '{table}' doesn't match its \
                             columns: {e}"
                        ))
                    },
                )?
            };
            bytes += batch.get_array_memory_size() as u64;
            kept.push(batch);
        }
        target.batches.extend(kept);
        Ok(bytes)
    }

    /// Swap the two tables' contents: `dest` takes `staging`'s rows, and
    /// `staging` is left holding the old ones, which the transfer then drops.
    async fn atomic_swap(&self, dest: &str, staging: &str, _columns: &[ColumnType]) -> Result<()> {
        let mut tables = self.store.tables();
        let missing = |name: &str| {
            EtlError::internal(format!(
                "memory destination: a swap of '{dest}' and '{staging}', and '{name}' doesn't \
                 exist"
            ))
        };
        let new = tables.remove(staging).ok_or_else(|| missing(staging))?;
        let Some(old) = tables.remove(dest) else {
            tables.insert(staging.to_string(), new);
            return Err(missing(dest));
        };
        tables.insert(dest.to_string(), new);
        tables.insert(staging.to_string(), old);
        Ok(())
    }

    async fn current_row_count(&self, table: &str) -> Result<Option<u64>> {
        Ok(self.store.tables().get(table).map(MemoryTable::num_rows))
    }

    async fn drop_table(&self, table: &str) -> Result<()> {
        // Dropped outside the lock: freeing a large table's buffers can take
        // a while.
        let dropped = self.store.tables().remove(table);
        drop(dropped);
        Ok(())
    }

    /// No state: a read keeps no cursor (incremental and append are refused).
    async fn ensure_state_table(&self, _state_table: &str) -> Result<()> {
        Ok(())
    }

    async fn read_last_watermark(&self, _cfg: &TransferConfig) -> Result<Option<String>> {
        Ok(None)
    }

    async fn persist_watermark(
        &self,
        _cfg: &TransferConfig,
        _watermark: &str,
        _rows: u64,
    ) -> Result<()> {
        Ok(())
    }

    /// Never asked: `evolve_schema` is refused, and a read's table is created
    /// fresh every time.
    async fn add_missing_columns(
        &self,
        _table: &str,
        _columns: &[ColumnType],
        _cfg: &TransferConfig,
    ) -> Result<Vec<String>> {
        Err(EtlError::internal(
            "memory destination: add_missing_columns is not supported (evolve_schema is refused)",
        ))
    }

    fn dest_kind(&self) -> DestKind {
        DestKind::Memory
    }

    fn namespace(&self) -> &str {
        "memory"
    }

    /// Staging is created from this run's columns, so a retry after a failed
    /// attempt (which created the table) plans and stages exactly as the
    /// first attempt did.
    fn stages_from_destination(&self) -> bool {
        false
    }

    /// An insert only keeps the batches, so nothing is lost by making them
    /// in order, and a single-stream read returns its rows as the source sent
    /// them (an `ORDER BY` in `source_query` holds).
    fn ordered_inserts(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_schema::DataType;

    fn cols() -> Vec<ColumnType> {
        let col = |name: &str, arrow: DataType, nullable: bool| ColumnType {
            name: name.into(),
            type_id: 0,
            nullable,
            arrow,
            clickhouse_inner: String::new(),
            arbitrary_precision_decimal: false,
            declared_decimal: None,
        };
        vec![
            col("id", DataType::Int64, false),
            col("name", DataType::Utf8, true),
        ]
    }

    fn batch(ids: std::ops::Range<i64>, nullable_id: bool) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, nullable_id),
            Field::new("name", DataType::Utf8, true),
        ]));
        let names: Vec<Option<String>> = ids.clone().map(|i| Some(format!("n{i}"))).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap()
    }

    fn sink() -> (Arc<MemoryStore>, MemorySink) {
        let store = Arc::new(MemoryStore::default());
        (store.clone(), MemorySink::new(store))
    }

    fn cfg() -> TransferConfig {
        crate::config::default_test_config()
    }

    fn read_ipc(bytes: &[u8]) -> (SchemaRef, Vec<RecordBatch>) {
        let reader =
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
        let schema = reader.schema();
        let batches = reader.collect::<std::result::Result<Vec<_>, _>>().unwrap();
        (schema, batches)
    }

    #[tokio::test]
    async fn a_full_refresh_swaps_the_staged_rows_in() {
        let (store, sink) = sink();
        let c = cfg();
        sink.create_table("t", &cols(), &c).await.unwrap();
        sink.create_table("t_tmp", &cols(), &c).await.unwrap();
        let b = batch(0..3, false);
        sink.insert_batches("t_tmp", b.schema(), std::slice::from_ref(&b))
            .await
            .unwrap();
        sink.insert_stream_batches("t_tmp", "p1", b.schema(), &[batch(3..5, false)])
            .await
            .unwrap();
        assert_eq!(sink.current_row_count("t").await.unwrap(), Some(0));
        assert_eq!(sink.current_row_count("t_tmp").await.unwrap(), Some(5));
        sink.atomic_swap("t", "t_tmp", &cols()).await.unwrap();
        assert_eq!(sink.current_row_count("t").await.unwrap(), Some(5));
        // The old (empty) table is left at staging, which the transfer drops.
        assert_eq!(sink.current_row_count("t_tmp").await.unwrap(), Some(0));
        sink.drop_table("t_tmp").await.unwrap();
        assert!(!sink.table_exists("t_tmp").await.unwrap());
        assert_eq!(sink.current_row_count("missing").await.unwrap(), None);
        let t = store.take("t").unwrap();
        assert_eq!(t.num_rows(), 5);
        assert!(store.take("t").is_none());
    }

    #[tokio::test]
    async fn a_swap_with_a_missing_table_changes_nothing() {
        let (_, sink) = sink();
        sink.create_table("t_tmp", &cols(), &cfg()).await.unwrap();
        let err = sink.atomic_swap("t", "t_tmp", &cols()).await.unwrap_err();
        assert!(err.to_string().contains("'t' doesn't exist"), "{err}");
        assert!(sink.table_exists("t_tmp").await.unwrap());
        assert!(sink.atomic_swap("t", "nope", &cols()).await.is_err());
    }

    #[tokio::test]
    async fn an_insert_takes_the_tables_schema_or_is_refused() {
        let (store, sink) = sink();
        sink.create_table("t", &cols(), &cfg()).await.unwrap();
        // Same names and types, nullability relabelled to the table's.
        let b = batch(0..2, true);
        sink.insert_batches("t", b.schema(), &[b]).await.unwrap();
        let t = store.take("t").unwrap();
        assert!(!t.batches[0].schema().field(0).is_nullable());

        sink.create_table("t", &cols(), &cfg()).await.unwrap();
        let other = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("name", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(StringArray::from(vec!["b"])),
            ],
        )
        .unwrap();
        let err = sink
            .insert_batches("t", other.schema(), &[other])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("doesn't match"), "{err}");
        let b = batch(0..1, false);
        assert!(sink.insert_batches("nope", b.schema(), &[b]).await.is_err());
    }

    #[tokio::test]
    async fn the_table_roundtrips_through_an_ipc_stream() {
        let (store, sink) = sink();
        sink.create_table("t", &cols(), &cfg()).await.unwrap();
        let b = batch(0..3, false);
        sink.insert_batches("t", b.schema(), &[b, batch(3..4, false)])
            .await
            .unwrap();
        let t = store.take("t").unwrap();
        let schema = t.schema.clone();
        let (got_schema, got) = read_ipc(&t.into_ipc_stream().unwrap());
        assert_eq!(got_schema, schema);
        assert_eq!(got.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
        let ids = got[1]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 3);
        // A part of it, as its own stream.
        let (s, part) = read_ipc(&ipc_stream(&schema, &got[..1]).unwrap());
        assert_eq!(s, schema);
        assert_eq!(part.len(), 1);
        assert_eq!(part[0].column(1).len(), 3);
    }

    #[tokio::test]
    async fn an_empty_table_is_a_stream_of_its_schema_alone() {
        let (store, sink) = sink();
        sink.create_table("t", &cols(), &cfg()).await.unwrap();
        let t = store.take("t").unwrap();
        let schema = t.schema.clone();
        let (got_schema, got) = read_ipc(&t.into_ipc_stream().unwrap());
        assert_eq!(got_schema, schema);
        assert_eq!(got_schema.field(1).data_type(), &DataType::Utf8);
        assert!(got.is_empty());
    }

    #[test]
    fn options_a_read_cannot_apply_are_refused_together() {
        let mut c = cfg();
        assert!(refuse_unsupported_options(&c, false).is_ok());
        c.type_overrides
            .insert("amount".into(), "Decimal(12, 2)".into());
        c.type_overrides
            .insert("ts".into(), "DateTime64(6, 'UTC')".into());
        c.type_overrides.insert("naive".into(), "DATETIME".into());
        assert!(refuse_unsupported_options(&c, false).is_ok());

        c.key = vec!["id".into()];
        c.engine = Some("MergeTree".into());
        c.evolve_schema = true;
        c.type_overrides.insert("id".into(), "String".into());
        let err = refuse_unsupported_options(&c, true)
            .unwrap_err()
            .to_string();
        for want in [
            "key=",
            "engine=",
            "evolve_schema=",
            "validate=",
            "type_overrides id=\"String\"",
        ] {
            assert!(err.contains(want), "{want} missing from: {err}");
        }
        assert!(!err.contains("amount"), "{err}");

        let mut c = cfg();
        c.mode = SyncMode::Incremental;
        let err = refuse_unsupported_options(&c, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no incremental or append mode"), "{err}");
    }

    /// The whole path: `read_blocking` drives a full refresh from a frame
    /// source into memory and hands back the swapped-in table, with the
    /// frame's rows, and an empty frame keeps its schema.
    #[test]
    fn read_blocking_returns_what_a_frame_source_holds() {
        let frame = |batches: &[RecordBatch]| {
            let schema = batch(0..1, false).schema();
            crate::config::ArrowFrameConfig {
                ipc: ipc_stream(&schema, batches).unwrap().into(),
                label: None,
            }
        };
        let mut c = cfg();
        c.source_table = None;
        c.dest_table = "pyarrow.Table".into();
        let (result, table) = crate::read_blocking(
            crate::config::SourceConfig::Arrow(frame(&[batch(0..3, false), batch(3..10, false)])),
            c.clone(),
            None,
        )
        .unwrap();
        assert_eq!(result.rows_read, 10);
        assert_eq!(table.num_rows(), 10);
        assert_eq!(table.schema.field(0).name(), "id");
        let (_, got) = read_ipc(&table.into_ipc_stream().unwrap());
        let ids: Vec<i64> = got
            .iter()
            .flat_map(|b| {
                let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                a.values().to_vec()
            })
            .collect();
        assert_eq!(ids, (0..10).collect::<Vec<_>>());

        let (result, table) =
            crate::read_blocking(crate::config::SourceConfig::Arrow(frame(&[])), c, None).unwrap();
        assert_eq!(result.rows_read, 0);
        assert_eq!(table.num_rows(), 0);
        assert_eq!(table.schema.fields().len(), 2);
    }

    #[test]
    fn read_blocking_refuses_another_mode() {
        let mut c = cfg();
        c.source_table = None;
        c.mode = SyncMode::Append;
        let frame = crate::config::ArrowFrameConfig {
            ipc: ipc_stream(&batch(0..1, false).schema(), &[])
                .unwrap()
                .into(),
            label: None,
        };
        let err = crate::read_blocking(crate::config::SourceConfig::Arrow(frame), c, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no incremental or append mode"), "{err}");
    }

    #[test]
    fn the_store_debug_names_tables_not_rows() {
        let store = MemoryStore::default();
        store.tables().insert("t".into(), MemoryTable::of(&cols()));
        assert_eq!(format!("{store:?}"), "MemoryStore { tables: [\"t\"] }");
    }
}
