//! MySQL source: schema resolution, parallel range partitioning, and
//! streaming row queries.
//!
//! Unlike PostgreSQL, `mysql_async` already exposes column nullability
//! directly via `ColumnFlags::NOT_NULL_FLAG` on the result-set metadata
//! (available even for arbitrary `source_query` values, not just base
//! tables), so there's no separate catalog lookup needed the way there is
//! for `PgSource::not_null_columns`.
//!
//! TLS uses `mysql_async`'s built-in rustls-backed `SslOpts`, trusting the
//! public CA store by default; pass `ca_cert_file` to additionally trust a
//! private CA (e.g. AWS RDS's regional bundle).

use mysql_async::consts::{ColumnFlags, ColumnType as MyType};
use mysql_async::prelude::*;
use mysql_async::{ClientIdentity, Conn, Opts, OptsBuilder, SslOpts, Value};

use crate::error::{EtlError, Result};
use crate::source::{KeyGenerator, Keyset, KeysetBound, ProbeCost};
use crate::types::{mysql::map_mysql_type, ColumnType};

use super::Partition;

/// Well-known MySQL wire-protocol column type codes (stable, part of the
/// client/server protocol spec) used only to classify a resolved column as
/// an integer type for range partitioning, without round-tripping back
/// through `mysql_async::consts::ColumnType`.
mod type_code {
    pub const TINY: u32 = 1;
    pub const SHORT: u32 = 2;
    pub const LONG: u32 = 3;
    pub const LONGLONG: u32 = 8;
    pub const INT24: u32 = 9;
    pub const TIMESTAMP: u32 = 7;
}

/// Whether a resolved column is a MySQL `TIMESTAMP`, the one datetime type
/// MySQL converts to the session's time zone when it renders a value.
pub(crate) fn is_timestamp(col: &ColumnType) -> bool {
    col.type_id == type_code::TIMESTAMP
}

fn build_opts(
    dsn: &str,
    ca_cert_file: Option<&str>,
    require_tls: bool,
    client_cert_file: Option<&str>,
    client_key_file: Option<&str>,
) -> Result<Opts> {
    let has_client_auth = match (client_cert_file, client_key_file) {
        (Some(_), Some(_)) => true,
        (None, None) => false,
        _ => {
            return Err(EtlError::config(
                "client_cert_file and client_key_file must be provided together for mTLS",
            ))
        }
    };
    let base =
        Opts::from_url(dsn).map_err(|e| EtlError::config(format!("invalid MySQL DSN: {e}")))?;
    let mut builder = OptsBuilder::from_opts(base);
    if require_tls || ca_cert_file.is_some() || has_client_auth {
        let mut ssl_opts = SslOpts::default();
        if let Some(path) = ca_cert_file {
            ssl_opts = ssl_opts.with_root_certs(vec![std::path::PathBuf::from(path).into()]);
        }
        if let (Some(cert), Some(key)) = (client_cert_file, client_key_file) {
            ssl_opts = ssl_opts.with_client_identity(Some(ClientIdentity::new(
                std::path::PathBuf::from(cert).into(),
                std::path::PathBuf::from(key).into(),
            )));
        }
        builder = builder.ssl_opts(Some(ssl_opts));
    }
    Ok(builder.into())
}

/// The `SET` a new connection runs, if any: the statement timeout, with
/// `utc_session` a UTC session time zone, and with `read_only` a read-only
/// session. One statement, so setup costs one round trip however many are
/// set, and a server that refuses any of them fails the connection.
fn session_setup_sql(
    statement_timeout_secs: u64,
    utc_session: bool,
    read_only: bool,
) -> Option<String> {
    let mut vars = Vec::new();
    if statement_timeout_secs > 0 {
        vars.push(format!(
            "MAX_EXECUTION_TIME = {}",
            statement_timeout_secs * 1000
        ));
    }
    if utc_session {
        vars.push("time_zone = '+00:00'".to_string());
    }
    // `transaction_read_only`, not `tx_read_only`: MySQL 8.0 removed the old
    // name, and 5.7.20 added this one.
    if read_only {
        vars.push("transaction_read_only = ON".to_string());
    }
    (!vars.is_empty()).then(|| format!("SET SESSION {}", vars.join(", ")))
}

pub struct MySqlSource {
    dsn: String,
    statement_timeout_secs: u64,
    ca_cert_file: Option<String>,
    require_tls: bool,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
    utc_session: bool,
    read_only: bool,
}

/// Decode a MySQL wire `Value` as an `i128`, whichever protocol produced it.
/// The binary protocol (prepared statements) returns `Value::Int`/`Value::UInt`
/// directly; the *text* protocol — `query`/`query_first`, what every MIN/MAX
/// probe in this module uses — returns every non-NULL value, integer columns
/// included, as `Value::Bytes`: its plain ASCII text rendering. So parsing
/// `Bytes` as text is not a fallback for some other kind of value, it is the
/// only representation these probes ever actually see. Matching only
/// `Int`/`UInt` (as this used to) made every text-protocol MIN/MAX probe
/// return `None` unconditionally, silently disabling range partitioning and
/// the windowed sweep for every MySQL source.
fn mysql_value_to_i128(v: Value) -> Option<i128> {
    match v {
        Value::Int(i) => Some(i as i128),
        Value::UInt(u) => Some(u as i128),
        Value::Bytes(b) => std::str::from_utf8(&b).ok()?.trim().parse().ok(),
        _ => None,
    }
}

impl MySqlSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dsn: impl Into<String>,
        statement_timeout_secs: u64,
        ca_cert_file: Option<String>,
        require_tls: bool,
        client_cert_file: Option<String>,
        client_key_file: Option<String>,
        utc_session: bool,
        read_only: bool,
    ) -> Self {
        Self {
            dsn: dsn.into(),
            statement_timeout_secs,
            ca_cert_file,
            require_tls,
            client_cert_file,
            client_key_file,
            utc_session,
            read_only,
        }
    }

    /// Whether every connection runs in UTC — see
    /// [`crate::config::MySqlConfig::utc_session`].
    pub fn utc_session(&self) -> bool {
        self.utc_session
    }

    /// Open a fresh connection. Each parallel query stream should use its own.
    ///
    /// This is the only place quickhouse opens a MySQL connection: the setup
    /// one, each partition's, a chunked or windowed read's, a retried
    /// attempt's and `reconcile_keys`' all come through here, so the session
    /// setup below holds on every one of them.
    pub async fn connect(&self) -> Result<Conn> {
        let opts = build_opts(
            &self.dsn,
            self.ca_cert_file.as_deref(),
            self.require_tls,
            self.client_cert_file.as_deref(),
            self.client_key_file.as_deref(),
        )?;
        let mut conn = Conn::new(opts)
            .await
            .map_err(|e| EtlError::from(e).context("connecting to mysql"))?;
        if let Some(sql) = session_setup_sql(
            self.statement_timeout_secs,
            self.utc_session,
            self.read_only,
        ) {
            conn.query_drop(sql)
                .await
                .map_err(|e| EtlError::from(e).context("setting mysql session variables"))?;
        }
        Ok(conn)
    }

    /// The session's offset from UTC in seconds, at the start of January and
    /// of July 2025. Two instants, so that a zone on UTC for only half the
    /// year (`Europe/London`) still shows its daylight offset. `[0, 0]` means
    /// the session renders `TIMESTAMP` values as UTC, or that the server gave
    /// no answer.
    pub async fn session_utc_offsets(&self, conn: &mut Conn) -> Result<[i64; 2]> {
        // UNIX_TIMESTAMP() reads a datetime literal in the session time zone.
        let offsets: Option<(Option<i64>, Option<i64>)> = conn
            .query_first(
                "SELECT 1735689600 - UNIX_TIMESTAMP('2025-01-01 00:00:00'), \
                 1751328000 - UNIX_TIMESTAMP('2025-07-01 00:00:00')",
            )
            .await
            .map_err(|e| EtlError::from(e).context("reading the mysql session time zone"))?;
        Ok(match offsets {
            Some((Some(jan), Some(jul))) => [jan, jul],
            _ => [0, 0],
        })
    }

    /// Resolve all output columns of `select_sql` (name, type, nullability).
    /// `tinyint1_as_bool` controls whether a `tinyint(1)` column maps to Boolean
    /// (MySQL's `BOOL` is an alias for it, so display width 1 is the only hint
    /// available) or to its real integer type. See
    /// [`crate::config::TransferConfig::tinyint1_as_bool`] — the convention
    /// doesn't hold for every schema, and when it doesn't, genuine integers get
    /// flattened to 0/1.
    pub async fn resolve_columns(
        &self,
        conn: &mut Conn,
        select_sql: &str,
        tinyint1_as_bool: bool,
    ) -> Result<Vec<ColumnType>> {
        let stmt = conn
            .prep(select_sql)
            .await
            .map_err(|e| EtlError::from(e).context("resolving mysql columns"))?;

        let mut cols = Vec::with_capacity(stmt.columns().len());
        for c in stmt.columns() {
            let col_type = c.column_type();
            let is_unsigned = c.flags().contains(ColumnFlags::UNSIGNED_FLAG);
            let is_tinyint1 =
                tinyint1_as_bool && col_type == MyType::MYSQL_TYPE_TINY && c.column_length() == 1;
            // Collation id 63 is `binary` — the only way to tell a real BLOB
            // from a TEXT column, which share the same wire type code. Without
            // this, TEXT columns map to BYTES and fail a MERGE into a BigQuery
            // STRING column.
            let is_binary = c.character_set() == 63;
            let (arrow, ch_inner) = map_mysql_type(col_type, is_unsigned, is_tinyint1, is_binary)
                .ok_or_else(|| EtlError::UnsupportedType {
                engine: "MySQL",
                column: c.name_str().to_string(),
                // ColumnType's Debug repr is its wire-protocol constant
                // name (e.g. "MYSQL_TYPE_GEOMETRY") — human-readable,
                // unlike the raw numeric code used previously.
                type_name: format!("{col_type:?}"),
            })?;
            let nullable = !c.flags().contains(ColumnFlags::NOT_NULL_FLAG);
            let declared_decimal = if col_type == MyType::MYSQL_TYPE_NEWDECIMAL {
                declared_decimal(c.column_length(), c.decimals(), is_unsigned)
            } else {
                None
            };
            cols.push(ColumnType {
                name: c.name_str().to_string(),
                type_id: col_type as u8 as u32,
                nullable,
                arrow,
                clickhouse_inner: ch_inner,
                arbitrary_precision_decimal: matches!(
                    col_type,
                    MyType::MYSQL_TYPE_DECIMAL | MyType::MYSQL_TYPE_NEWDECIMAL
                ),
                declared_decimal,
            });
        }
        Ok(cols)
    }

    /// Ask the optimizer what `sql` would cost, without running it. See
    /// [`crate::source::PgSource::explain_cost`] for the rationale.
    ///
    /// MySQL omits `cost_info` in two cases. A query its optimizer answers
    /// without reading the table — `MAX()` over an indexed column — carries
    /// only a `message`, and reads as [`ProbeCost::Resolved`]. Some
    /// derived-table queries carry an access path but no cost, and
    /// [`ProbeCost::AccessPath`] records whether any step is a full scan
    /// (`access_type: ALL`) instead. Cost is preferred where available
    /// because access type alone is not sufficient: a measured probe on a real
    /// table reported `access_type: ref` at a cost of 3,951,736.
    pub async fn explain_cost(&self, conn: &mut Conn, sql: &str) -> ProbeCost {
        let explain = super::explain::mysql_explain_sql(sql);
        match conn.query_first::<String, _>(explain).await {
            Ok(Some(json)) => super::explain::parse_mysql_cost(&json),
            Ok(None) => ProbeCost::Unknown,
            Err(e) => {
                tracing::debug!("EXPLAIN failed, treating the probe as too costly: {e}");
                ProbeCost::Unknown
            }
        }
    }

    /// `(min, max)` of the windowing key — see
    /// [`crate::source::PgSource::key_bounds`]. Decoded via the raw wire
    /// `Value` for the same reason `range_partitions` does: a `BIGINT UNSIGNED`
    /// can exceed `i64::MAX` and arrives as `Value::UInt`.
    pub async fn key_bounds(
        &self,
        conn: &mut Conn,
        from_table: Option<&str>,
        base_query: Option<&str>,
        column: &str,
        source_expr: Option<&str>,
    ) -> Result<Option<(i64, i64)>> {
        let key = source_expr
            .map(str::to_string)
            .unwrap_or_else(|| quote_my(column));
        // MIN()/MAX(), not `ORDER BY key LIMIT 1` — see
        // [`crate::source::PgSource::key_bounds`] for the measurement.
        // Prefer the base table when both are given — see
        // [`crate::source::PgSource::key_bounds`] for why.
        let sql = match (from_table, base_query) {
            (Some(t), _) => format!(
                "SELECT MIN({key}), MAX({key}) FROM {t}",
                t = quote_my_table(t),
            ),
            (None, Some(q)) => format!("SELECT MIN({key}), MAX({key}) FROM ({q}) AS _src"),
            (None, None) => return Err(EtlError::internal("key_bounds: no table or query")),
        };
        let row: Option<(Option<Value>, Option<Value>)> = conn
            .query_first(sql)
            .await
            .map_err(|e| EtlError::from(e).context("probing mysql key bounds"))?;
        let as_i64 = |v: Value| mysql_value_to_i128(v).and_then(|i| i64::try_from(i).ok());
        Ok(match row {
            Some((Some(lo), Some(hi))) => match (as_i64(lo), as_i64(hi)) {
                (Some(lo), Some(hi)) if hi >= lo => Some((lo, hi)),
                _ => None,
            },
            _ => None,
        })
    }

    /// Compute range partitions over `column`, either for a base table
    /// (`from_table`) or for a wrapped `source_query` (`base_query`). Falls back
    /// to a single partition when the column isn't an integer type or has no
    /// rows.
    ///
    /// `source_expr`, when set, replaces the bare `column` in both the
    /// `MIN`/`MAX` probe and the emitted range predicates (a raw SQL expression
    /// — typically the pass-through alias `source_query` projects the indexed
    /// key column under). This is what makes the `base_query` form partitionable
    /// at all; see `TransferConfig::partition_source_expr`. Kept in lockstep
    /// with `select_sql`, which AND-s these predicates into the same wrapper.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_partitions(
        &self,
        conn: &mut Conn,
        from_table: Option<&str>,
        base_query: Option<&str>,
        column: &str,
        source_expr: Option<&str>,
        column_type_id: u32,
        n: usize,
        column_nullable: bool,
        // Split only the keys above this one: see `sync::partitions_above`.
        above: Option<i64>,
    ) -> Result<Vec<Partition>> {
        let single = || {
            vec![Partition {
                label: "all".into(),
                predicate: None,
            }]
        };

        // With an explicit `source_expr` the type gate is the caller's job (the
        // expression need not be a projected column we have a type for), and a
        // non-integer there is a hard config error rather than a quiet fallback.
        if n <= 1 || (source_expr.is_none() && !is_range_partitionable(column_type_id)) {
            return Ok(single());
        }

        let key = source_expr
            .map(str::to_string)
            .unwrap_or_else(|| quote_my(column));
        let above_pred = above
            .map(|c| format!(" WHERE {key} > {c}"))
            .unwrap_or_default();
        let sql = match base_query {
            Some(q) => format!("SELECT MIN({key}), MAX({key}) FROM ({q}) AS _src{above_pred}"),
            None => format!(
                "SELECT MIN({key}), MAX({key}) FROM {t}{above_pred}",
                t = quote_my_table(from_table.expect("table or query required")),
            ),
        };
        // Decode as the raw wire `Value` rather than `i64` directly: a
        // BIGINT UNSIGNED column can legitimately hold values above
        // i64::MAX (up to u64::MAX), and MySQL reports those as
        // `Value::UInt`, not `Value::Int` — decoding straight to `i64` would
        // fail the whole probe (and abort the entire transfer) instead of
        // gracefully falling back to a single partition like every other
        // non-partitionable case below.
        let row: Option<(Option<Value>, Option<Value>)> =
            conn.query_first(sql).await.map_err(|e| {
                let e = EtlError::from(e);
                match source_expr {
                    // A bad `partition_source_expr` surfaces here as an opaque
                    // SQL error; name the knob so the fix is obvious. A
                    // transient failure stays one, so a retry can still help.
                    Some(expr) if !e.is_transient_source() => EtlError::config(format!(
                        "partition_source_expr='{expr}' could not be probed for a MIN/MAX range: \
                         {e}. It must be a raw SQL expression over a column source_query \
                         projects, and it must resolve to an integer type."
                    )),
                    _ => e.context("computing mysql partition bounds"),
                }
            })?;
        let as_i128 = mysql_value_to_i128;
        let (lo, hi) = match row {
            Some((Some(lo), Some(hi))) => match (as_i128(lo), as_i128(hi)) {
                (Some(lo), Some(hi)) if hi >= lo => (lo, hi),
                _ => return Ok(single()),
            },
            _ => return Ok(single()),
        };
        // From just past the cursor rather than the lowest key found above it,
        // so a key committed into that gap after the probe is still covered.
        let lo = above.map_or(lo, |c| i128::from(c) + 1);

        let mut parts = super::range_partitions(lo, hi, n, &key);
        // Above a cursor the read is `key > cursor`, which no NULL key matches.
        if column_nullable && above.is_none() {
            parts.push(Partition {
                label: "null-key".into(),
                predicate: Some(format!("{key} IS NULL")),
            });
        }
        Ok(parts)
    }

    /// Build the `SELECT ...` SQL for one partition. See `PgSource::copy_sql`
    /// for the `select_exprs` (per-column transform) and `keyset` (chunked
    /// resumable read) semantics — identical here. Byte-identical to the plain
    /// query when `select_exprs` is all-`None` and `keyset` is `None`.
    #[allow(clippy::too_many_arguments)]
    pub fn select_sql(
        &self,
        columns: &[String],
        select_exprs: &[Option<String>],
        from_table: Option<&str>,
        base_query: Option<&str>,
        partition: &Partition,
        extra_filter: Option<&str>,
        keyset: Option<Keyset>,
    ) -> String {
        let col_list = columns
            .iter()
            .enumerate()
            .map(
                |(i, c)| match select_exprs.get(i).and_then(|e| e.as_ref()) {
                    Some(expr) => format!("{expr} AS {}", quote_my(c)),
                    None => quote_my(c),
                },
            )
            .collect::<Vec<_>>()
            .join(", ");

        let keyset_pred = keyset.as_ref().and_then(super::keyset_predicate);
        let extra_owned = extra_filter.map(str::to_string);
        let extra_and_cursor = combine_filters(&extra_owned, keyset_pred.as_deref());
        let filters = combine_filters(&partition.predicate, extra_and_cursor.as_deref());
        // Only the ordered-limit form needs a sort; a bounded window does not.
        let order_limit = match keyset.as_ref() {
            Some(k) => match &k.bound {
                KeysetBound::OrderedLimit(n) => {
                    format!(" ORDER BY {} ASC LIMIT {n}", k.col_quoted)
                }
                KeysetBound::UpperBound(_) => String::new(),
            },
            None => String::new(),
        };

        let mut sql = if let Some(q) = base_query {
            format!("SELECT {col_list} FROM ({q}) AS _src")
        } else {
            let table = from_table.expect("table or query required");
            format!("SELECT {col_list} FROM {}", quote_my_table(table))
        };
        if let Some(f) = filters {
            sql.push_str(&format!(" WHERE {f}"));
        }
        sql.push_str(&order_limit);
        sql
    }

    /// The `AUTO_INCREMENT` counter behind `column` of `table`: see
    /// [`KeyGenerator`]. `Absent` when the column isn't the table's
    /// `AUTO_INCREMENT` one. An error when it can't be read: the table isn't
    /// in `information_schema` (a view, say), or MySQL 8 would serve the
    /// counter from its statistics cache, which can be a day old and would
    /// still show the counter of a table since dropped.
    ///
    /// `information_schema_stats_expiry = 0` turns that cache off for this
    /// session. MySQL 5.7 and MariaDB have no such variable and read the
    /// counter live, so a failed `SET` is fine there, and only there.
    pub async fn key_generator(conn: &mut Conn, table: &str, column: &str) -> Result<KeyGenerator> {
        if let Err(e) = conn
            .query_drop("SET SESSION information_schema_stats_expiry = 0")
            .await
        {
            let cached: Option<(String, String)> = conn
                .query_first("SHOW VARIABLES LIKE 'information_schema_stats_expiry'")
                .await?;
            if cached.is_some() {
                return Err(EtlError::from(e).context(
                    "turning off the information_schema statistics cache to read AUTO_INCREMENT",
                ));
            }
        }
        let (schema, name) = match table.split_once('.') {
            Some((s, t)) => (
                Some(s.trim().trim_matches('`').to_string()),
                t.trim().trim_matches('`').to_string(),
            ),
            None => (None, table.trim().trim_matches('`').to_string()),
        };
        let row: Option<(Option<u64>, Option<String>)> = conn
            .exec_first(
                "SELECT t.AUTO_INCREMENT, c.EXTRA FROM information_schema.TABLES t \
                 JOIN information_schema.COLUMNS c \
                   ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME \
                 WHERE t.TABLE_SCHEMA = COALESCE(?, DATABASE()) AND t.TABLE_NAME = ? \
                   AND c.COLUMN_NAME = ?",
                (schema, name, column),
            )
            .await
            .map_err(|e| EtlError::from(e).context("reading the mysql AUTO_INCREMENT counter"))?;
        match row {
            None => Err(EtlError::other(format!(
                "information_schema has no column '{column}' of a table '{table}'"
            ))),
            Some((_, extra))
                if !extra
                    .as_deref()
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .contains("auto_increment") =>
            {
                Ok(KeyGenerator::Absent)
            }
            Some((None, _)) => Err(EtlError::other(format!(
                "information_schema reports no AUTO_INCREMENT value for '{table}'"
            ))),
            Some((Some(next), _)) => Ok(KeyGenerator::HandedOut(i128::from(next) - 1)),
        }
    }

    /// Read the current max watermark value as text (for incremental sync).
    ///
    /// `source_expr`, when set, replaces the bare `watermark` column in this
    /// probe — see `TransferConfig::watermark_source_expr` and
    /// `build_watermark_filter_mysql`, which this is kept in lockstep with.
    pub async fn max_watermark(
        &self,
        conn: &mut Conn,
        from_table: Option<&str>,
        base_query: Option<&str>,
        watermark: &str,
        source_expr: Option<&str>,
    ) -> Result<Option<String>> {
        let sql = Self::max_watermark_sql(from_table, base_query, watermark, source_expr);
        // MAX() over an empty table (or an all-NULL column) returns one row
        // whose value is SQL NULL — must be requested as `Option<String>`,
        // not `String`, or mysql_common panics converting NULL to a bare
        // String instead of returning `None` (see FromRow documentation).
        conn.query_first::<Option<String>, _>(sql)
            .await
            .map(|row| row.flatten())
            .map_err(|e| EtlError::from(e).context("reading mysql max watermark"))
    }

    /// Whether `expr`, a scalar expression with no table reference, evaluates
    /// to NULL here — as `CAST('<unparseable>' AS DATETIME)` does outside
    /// strict mode, with only a warning. One round trip on a fresh connection.
    pub async fn is_null(&self, expr: &str) -> Result<bool> {
        Self::is_null_on(&mut self.connect().await?, expr).await
    }

    /// [`Self::is_null`] on a connection already open.
    pub async fn is_null_on(conn: &mut Conn, expr: &str) -> Result<bool> {
        conn.query_first::<i64, _>(format!("SELECT ({expr}) IS NULL"))
            .await
            .map(|v| v == Some(1))
            .map_err(|e| EtlError::from(e).context("checking the mysql lower bound"))
    }

    /// The SQL [`Self::max_watermark`] would run. Exposed so a caller can
    /// `EXPLAIN` the exact statement before deciding to pay for it.
    pub fn max_watermark_sql(
        from_table: Option<&str>,
        base_query: Option<&str>,
        watermark: &str,
        source_expr: Option<&str>,
    ) -> String {
        let w = source_expr
            .map(str::to_string)
            .unwrap_or_else(|| quote_my(watermark));
        if let Some(q) = base_query {
            format!("SELECT CAST(MAX({w}) AS CHAR) FROM ({q}) AS _src")
        } else {
            format!(
                "SELECT CAST(MAX({w}) AS CHAR) FROM {t}",
                t = quote_my_table(from_table.expect("table required"))
            )
        }
    }

    /// Count rows whose watermark value is NULL — see
    /// `PgSource::count_null_watermark` for why this matters. Same
    /// `source_expr` override as `max_watermark`/the incremental filter.
    pub async fn count_null_watermark(
        &self,
        conn: &mut Conn,
        from_table: Option<&str>,
        base_query: Option<&str>,
        watermark: &str,
        source_expr: Option<&str>,
    ) -> Result<i64> {
        let sql = Self::count_null_watermark_sql(from_table, base_query, watermark, source_expr);
        conn.query_first::<i64, _>(sql)
            .await
            .map(|v| v.unwrap_or(0))
            .map_err(|e| EtlError::from(e).context("reading mysql null-watermark count"))
    }

    /// The SQL [`Self::count_null_watermark`] would run, for `EXPLAIN`.
    pub fn count_null_watermark_sql(
        from_table: Option<&str>,
        base_query: Option<&str>,
        watermark: &str,
        source_expr: Option<&str>,
    ) -> String {
        let w = source_expr
            .map(str::to_string)
            .unwrap_or_else(|| quote_my(watermark));
        if let Some(q) = base_query {
            format!("SELECT count(*) FROM ({q}) AS _src WHERE {w} IS NULL")
        } else {
            format!(
                "SELECT count(*) FROM {t} WHERE {w} IS NULL",
                t = quote_my_table(from_table.expect("table required"))
            )
        }
    }

    /// Every distinct non-NULL value of `key`, as text, over the rows `window`
    /// admits — the MySQL half of a `reconcile::reconcile_keys` diff. See
    /// `PgSource::distinct_keys` for why the values come back as text.
    pub async fn distinct_keys(
        &self,
        conn: &mut Conn,
        from_table: Option<&str>,
        base_query: Option<&str>,
        key: &str,
        window: Option<&str>,
    ) -> Result<Vec<String>> {
        let k = quote_my(key);
        let where_sql = match window {
            Some(w) => format!("WHERE ({w}) AND {k} IS NOT NULL"),
            None => format!("WHERE {k} IS NOT NULL"),
        };
        // DISTINCT over `CAST(k AS CHAR)` compares under the connection's
        // collation (case- and accent-insensitive, PAD SPACE), so keys the
        // column itself keeps apart ('aB3x' vs 'Ab3X' under utf8mb4_bin)
        // collapsed into one, and reconcile deleted the rest as orphans.
        // Converting to utf8mb4 and then to BINARY keeps the text rendering but
        // makes DISTINCT byte-exact.
        let rendered = format!("CAST(CONVERT({k} USING utf8mb4) AS BINARY)");
        let sql = if let Some(q) = base_query {
            format!("SELECT DISTINCT {rendered} FROM ({q}) AS _src {where_sql}")
        } else {
            format!(
                "SELECT DISTINCT {rendered} FROM {t} {where_sql}",
                t = quote_my_table(from_table.expect("table required"))
            )
        };
        let rows: Vec<Option<String>> = conn
            .query(sql)
            .await
            .map_err(|e| EtlError::from(e).context("reading source keyset"))?;
        Ok(rows.into_iter().flatten().collect())
    }
}

fn combine_filters(a: &Option<String>, b: Option<&str>) -> Option<String> {
    match (a, b) {
        (Some(a), Some(b)) => Some(format!("({a}) AND ({b})")),
        (Some(a), None) => Some(a.clone()),
        (None, Some(b)) => Some(b.to_string()),
        (None, None) => None,
    }
}

/// Precision and scale of a `DECIMAL(P, S)` result column, from its metadata.
///
/// MySQL reports a decimal's *display* length rather than its precision:
/// `P`, plus one for the decimal point when `S > 0`, plus one for the sign
/// unless the column is `UNSIGNED` (`my_decimal_precision_to_length` in the
/// server). `decimals` is `S`. `None` when the result isn't something
/// `Decimal128` can hold (`1 <= P <= 38`, `S <= P`).
fn declared_decimal(column_length: u32, decimals: u8, unsigned: bool) -> Option<(u8, i8)> {
    let point = u32::from(decimals > 0);
    let sign = u32::from(!unsigned);
    let precision = column_length.checked_sub(point + sign)?;
    let scale = u32::from(decimals);
    if !(1..=38).contains(&precision) || scale > precision {
        return None;
    }
    Some((precision as u8, scale as i8))
}

/// Backtick-quote a MySQL identifier.
/// Whether a MySQL column type can be split into numeric ranges for parallel
/// partitioning. The single definition of that gate — used both by
/// [`MySqlSource::range_partitions`] (the implicit base-table path) and by
/// `sync`'s planner when `partition_source_expr` names a projected column.
pub(crate) fn is_range_partitionable(column_type_id: u32) -> bool {
    matches!(
        column_type_id,
        type_code::TINY
            | type_code::SHORT
            | type_code::INT24
            | type_code::LONG
            | type_code::LONGLONG
    )
}

pub(crate) fn quote_my(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Quote a possibly schema(database)-qualified table name.
pub(crate) fn quote_my_table(table: &str) -> String {
    match table.split_once('.') {
        Some((s, t)) => format!(
            "{}.{}",
            quote_my(s.trim().trim_matches('`')),
            quote_my(t.trim().trim_matches('`'))
        ),
        None => quote_my(table.trim().trim_matches('`')),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_decimal_recovers_precision_from_display_length() {
        // DECIMAL(15,2): 15 digits + point + sign.
        assert_eq!(declared_decimal(17, 2, false), Some((15, 2)));
        // DECIMAL(15,2) UNSIGNED: no sign position.
        assert_eq!(declared_decimal(16, 2, true), Some((15, 2)));
        // DECIMAL(10,0), MySQL's default DECIMAL: no point.
        assert_eq!(declared_decimal(11, 0, false), Some((10, 0)));
        // DECIMAL(38,10) is the widest Decimal128 holds...
        assert_eq!(declared_decimal(40, 10, false), Some((38, 10)));
        // ...and DECIMAL(65,30), MySQL's widest, is past it.
        assert_eq!(declared_decimal(67, 30, false), None);
        // Nonsense metadata doesn't underflow or invent a type.
        assert_eq!(declared_decimal(0, 0, false), None);
        assert_eq!(declared_decimal(2, 5, false), None);
    }

    #[test]
    fn mysql_value_decodes_the_text_protocols_bytes_encoding() {
        // The text protocol (query/query_first — what every MIN/MAX probe
        // uses) renders every non-NULL value, integers included, as
        // Value::Bytes: its ASCII text form. This is the path MIN/MAX probes
        // actually take, not a fallback for some other case.
        assert_eq!(mysql_value_to_i128(Value::Bytes(b"42".to_vec())), Some(42));
        assert_eq!(mysql_value_to_i128(Value::Bytes(b"-7".to_vec())), Some(-7));
        // BIGINT UNSIGNED above i64::MAX: representable in i128, not i64.
        assert_eq!(
            mysql_value_to_i128(Value::Bytes(b"18446744073709551615".to_vec())),
            Some(18_446_744_073_709_551_615)
        );
        // The binary protocol's own variants still decode directly.
        assert_eq!(mysql_value_to_i128(Value::Int(-7)), Some(-7));
        assert_eq!(mysql_value_to_i128(Value::UInt(42)), Some(42));
        // Non-integer text and other wire types are not silently misread as 0.
        assert_eq!(
            mysql_value_to_i128(Value::Bytes(b"not_a_number".to_vec())),
            None
        );
        assert_eq!(mysql_value_to_i128(Value::NULL), None);
        assert_eq!(mysql_value_to_i128(Value::Float(1.5)), None);
    }

    #[test]
    fn build_opts_requires_client_cert_and_key_together() {
        let err = build_opts("mysql://u@h/db", None, false, Some("/x/cert.pem"), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("must be provided together"), "{err}");
        // Neither is fine (plain, no client auth).
        assert!(build_opts("mysql://u@h/db", None, false, None, None).is_ok());
    }

    #[test]
    fn session_setup_is_one_statement_or_none() {
        assert_eq!(session_setup_sql(0, false, false), None);
        assert_eq!(
            session_setup_sql(30, false, false).as_deref(),
            Some("SET SESSION MAX_EXECUTION_TIME = 30000")
        );
        assert_eq!(
            session_setup_sql(0, true, false).as_deref(),
            Some("SET SESSION time_zone = '+00:00'")
        );
        assert_eq!(
            session_setup_sql(30, true, false).as_deref(),
            Some("SET SESSION MAX_EXECUTION_TIME = 30000, time_zone = '+00:00'")
        );
    }

    #[test]
    fn a_read_only_session_joins_the_same_one_statement() {
        assert_eq!(
            session_setup_sql(0, false, true).as_deref(),
            Some("SET SESSION transaction_read_only = ON")
        );
        assert_eq!(
            session_setup_sql(30, true, true).as_deref(),
            Some(
                "SET SESSION MAX_EXECUTION_TIME = 30000, time_zone = '+00:00', \
                 transaction_read_only = ON"
            )
        );
    }

    #[test]
    fn select_sql_with_table_and_filters() {
        let src = MySqlSource::new("mysql://x", 0, None, false, None, None, false, false);
        let part = Partition {
            label: "r0".into(),
            predicate: Some("`id` >= 1 AND `id` <= 100".into()),
        };
        let sql = src.select_sql(
            &["id".to_string(), "name".to_string()],
            &[None, None],
            Some("mydb.orders"),
            None,
            &part,
            Some("`updated_at` > '2024-01-01'"),
            None,
        );
        assert!(sql.starts_with("SELECT `id`, `name` FROM `mydb`.`orders`"));
        assert!(sql.contains("WHERE"));
        assert!(sql.contains("AND"));
        assert!(!sql.contains(" AS "));
        assert!(!sql.contains("ORDER BY"));
    }

    #[test]
    fn select_sql_with_query() {
        let src = MySqlSource::new("mysql://x", 0, None, false, None, None, false, false);
        let part = Partition {
            label: "all".into(),
            predicate: None,
        };
        let sql = src.select_sql(
            &["a".to_string()],
            &[None],
            None,
            Some("SELECT a FROM t"),
            &part,
            None,
            None,
        );
        assert_eq!(sql, "SELECT `a` FROM (SELECT a FROM t) AS _src");
    }

    #[test]
    fn select_sql_transform_and_keyset() {
        let src = MySqlSource::new("mysql://x", 0, None, false, None, None, false, false);
        let part = Partition {
            label: "all".into(),
            predicate: None,
        };
        let sql = src.select_sql(
            &["id".to_string(), "amt".to_string()],
            &[None, Some("ROUND(`amt`, 9)".to_string())],
            Some("t"),
            None,
            &part,
            None,
            Some(Keyset {
                col_quoted: "`id`".into(),
                cursor: Some("42".into()),
                bound: KeysetBound::OrderedLimit(500),
            }),
        );
        assert!(sql.contains("ROUND(`amt`, 9) AS `amt`"), "{sql}");
        assert!(sql.contains("`id` > 42"), "{sql}");
        assert!(sql.ends_with("ORDER BY `id` ASC LIMIT 500"), "{sql}");
    }

    #[test]
    fn quote_table_handles_schema_qualification() {
        assert_eq!(quote_my_table("db.t"), "`db`.`t`");
        assert_eq!(quote_my_table("t"), "`t`");
    }
}
