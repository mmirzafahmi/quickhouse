//! PostgreSQL source: schema resolution, parallel range partitioning, and
//! binary `COPY` streaming.
//!
//! Connections use rustls for TLS (matching the pure-Rust, no-OpenSSL stack
//! used elsewhere in this crate). Whether TLS is actually negotiated is
//! controlled the normal libpq way, via `sslmode` in the connection string
//! (`disable` | `prefer` (default) | `require`); the connector here just
//! makes TLS available when the server offers or requires it. The public
//! webpki-roots store is always trusted; pass `ca_cert_file` (a PEM file) to
//! additionally trust a private CA — e.g. AWS RDS's regional bundle, whose
//! certificates don't chain to any public root.

use bytes::Bytes;
use futures::{Stream, StreamExt};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
use tokio_postgres::Client;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::error::{EtlError, Result};
use crate::source::{KeyGenerator, Keyset, KeysetBound, ProbeCost};
use crate::types::{map_oid, oid, ColumnType};

fn load_extra_ca_certs(roots: &mut RootCertStore, path: &str) -> Result<()> {
    let file = std::fs::File::open(path)
        .map_err(|e| EtlError::config(format!("failed to open ca_cert_file '{path}': {e}")))?;
    let mut reader = std::io::BufReader::new(file);
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| EtlError::config(format!("failed to parse ca_cert_file '{path}': {e}")))?;
    if certs.is_empty() {
        return Err(EtlError::config(format!(
            "ca_cert_file '{path}' contained no PEM certificates"
        )));
    }
    for cert in certs {
        roots
            .add(cert)
            .map_err(|e| EtlError::config(format!("invalid CA certificate in '{path}': {e}")))?;
    }
    Ok(())
}

/// Load a client certificate chain + private key (both PEM) for mTLS.
fn load_client_identity(
    cert_path: &str,
    key_path: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let cert_file = std::fs::File::open(cert_path).map_err(|e| {
        EtlError::config(format!(
            "failed to open client_cert_file '{cert_path}': {e}"
        ))
    })?;
    let certs = rustls_pemfile::certs(&mut std::io::BufReader::new(cert_file))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            EtlError::config(format!(
                "failed to parse client_cert_file '{cert_path}': {e}"
            ))
        })?;
    if certs.is_empty() {
        return Err(EtlError::config(format!(
            "client_cert_file '{cert_path}' contained no PEM certificates"
        )));
    }
    let key_file = std::fs::File::open(key_path).map_err(|e| {
        EtlError::config(format!("failed to open client_key_file '{key_path}': {e}"))
    })?;
    let key = rustls_pemfile::private_key(&mut std::io::BufReader::new(key_file))
        .map_err(|e| {
            EtlError::config(format!("failed to parse client_key_file '{key_path}': {e}"))
        })?
        .ok_or_else(|| {
            EtlError::config(format!(
                "client_key_file '{key_path}' contained no private key"
            ))
        })?;
    Ok((certs, key))
}

fn tls_connector(
    ca_cert_file: Option<&str>,
    client_cert_file: Option<&str>,
    client_key_file: Option<&str>,
) -> Result<MakeRustlsConnect> {
    // Validate the mTLS pair up front (a pure config check, before touching the
    // crypto provider): both files, or neither.
    let client_auth = match (client_cert_file, client_key_file) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) => None,
        _ => {
            return Err(EtlError::config(
                "client_cert_file and client_key_file must be provided together for mTLS",
            ))
        }
    };
    // The process-wide rustls CryptoProvider is installed once, centrally,
    // in sync::run_transfer() — see its doc comment — so every source
    // (including this one) can assume it's already selected by the time
    // any connection is attempted.
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = ca_cert_file {
        load_extra_ca_certs(&mut roots, path)?;
    }
    // `ClientConfig::builder()` is deprecated from rustls 0.23.49. It read the
    // process default provider, so take that provider explicitly: same
    // behaviour, no deprecated call. The fallback covers a caller that
    // reaches here without going through run_transfer().
    crate::install_crypto_provider();
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .ok_or_else(|| EtlError::other("no rustls CryptoProvider installed"))?;
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| EtlError::other(format!("TLS protocol versions: {e}")))?
        .with_root_certificates(roots);
    let config = match client_auth {
        Some((cert, key)) => {
            let (chain, key_der) = load_client_identity(cert, key)?;
            builder.with_client_auth_cert(chain, key_der).map_err(|e| {
                EtlError::config(format!("invalid client certificate/key for mTLS: {e}"))
            })?
        }
        None => builder.with_no_client_auth(),
    };
    Ok(MakeRustlsConnect::new(config))
}

/// The DSN's connection settings, with TLS required if `require_tls` says so.
/// It outranks an `sslmode` in the DSN, `disable` included: the caller asked
/// for a connection that can't fall back to plaintext.
fn connection_config(dsn: &str, require_tls: bool) -> Result<tokio_postgres::Config> {
    let mut config: tokio_postgres::Config = dsn.parse()?;
    if require_tls {
        config.ssl_mode(tokio_postgres::config::SslMode::Require);
    }
    Ok(config)
}

/// A unit of parallel work: an optional `WHERE` predicate over the source.
#[derive(Debug, Clone)]
pub struct Partition {
    pub label: String,
    /// Predicate without the `WHERE` keyword; `None` = whole table.
    pub predicate: Option<String>,
}

pub struct PgSource {
    dsn: String,
    statement_timeout_secs: u64,
    ca_cert_file: Option<String>,
    require_tls: bool,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
    application_name: String,
}

impl PgSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dsn: impl Into<String>,
        statement_timeout_secs: u64,
        ca_cert_file: Option<String>,
        require_tls: bool,
        client_cert_file: Option<String>,
        client_key_file: Option<String>,
        application_name: impl Into<String>,
    ) -> Self {
        Self {
            dsn: dsn.into(),
            statement_timeout_secs,
            ca_cert_file,
            require_tls,
            client_cert_file,
            client_key_file,
            application_name: application_name.into(),
        }
    }

    /// Open a fresh connection. Each parallel COPY stream should use its own.
    pub async fn connect(&self) -> Result<Client> {
        let tls = tls_connector(
            self.ca_cert_file.as_deref(),
            self.client_cert_file.as_deref(),
            self.client_key_file.as_deref(),
        )?;
        let config = connection_config(&self.dsn, self.require_tls)?;
        let (client, connection) = config.connect(tls).await?;
        // The connection future must be driven for the client to work.
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::warn!("postgres connection error: {e}");
            }
        });
        // Session setup, run as one round-trip. `application_name` makes this
        // export visible (and killable) in `pg_stat_activity` — exactly what a
        // DBA wants when watching load from a bulk read. When a statement
        // timeout is configured we also cap `idle_in_transaction_session_timeout`
        // at the same value: defense-in-depth so a stalled connection can never
        // sit inside an open transaction holding an MVCC snapshot (which would
        // block vacuum and bloat the source). The bulk COPY itself runs in
        // autocommit, so statement_timeout is the primary guard; this covers the
        // edge/future transactional paths.
        // Single-quote-escape the (usually trivial) application_name for the
        // SQL string literal (standard_conforming_strings is on by default).
        let app = self.application_name.replace('\'', "''");
        let mut setup = format!("SET application_name = '{app}'");
        if self.statement_timeout_secs > 0 {
            let ms = self.statement_timeout_secs * 1000;
            setup.push_str(&format!("; SET statement_timeout = {ms}"));
            setup.push_str(&format!("; SET idle_in_transaction_session_timeout = {ms}"));
        }
        client.batch_execute(&setup).await?;
        Ok(client)
    }

    /// Resolve all output columns of `select_sql` (name, OID, nullability, types).
    ///
    /// `base_table` — when the source is a plain table — is used to look up
    /// NOT NULL constraints; for arbitrary queries columns default to nullable.
    pub async fn resolve_columns(
        &self,
        client: &Client,
        select_sql: &str,
        base_table: Option<&str>,
    ) -> Result<Vec<ColumnType>> {
        let stmt = client.prepare(select_sql).await?;

        let not_null = match base_table {
            Some(t) => self.not_null_columns(client, t).await.unwrap_or_default(),
            None => Default::default(),
        };

        let mut cols = Vec::with_capacity(stmt.columns().len());
        for c in stmt.columns() {
            let pg_oid = c.type_().oid();
            // `c.type_().name()` is already resolved by tokio_postgres's own
            // pg_type catalog lookup during `prepare()` — a real name like
            // "point"/"interval"/"_int4", not just a numeric oid — even for
            // types this crate doesn't otherwise recognize.
            let (arrow, ch_inner) = map_oid(pg_oid).ok_or_else(|| EtlError::UnsupportedType {
                engine: "PostgreSQL",
                column: c.name().to_string(),
                type_name: c.type_().name().to_string(),
            })?;
            let nullable = !not_null.contains(c.name());
            let declared_decimal = if pg_oid == oid::NUMERIC {
                numeric_precision_scale(c.type_modifier())
            } else {
                None
            };
            cols.push(ColumnType {
                name: c.name().to_string(),
                type_id: pg_oid,
                nullable,
                arrow,
                clickhouse_inner: ch_inner,
                arbitrary_precision_decimal: pg_oid == oid::NUMERIC,
                declared_decimal,
            });
        }
        Ok(cols)
    }

    /// Names of NOT NULL columns for a (optionally schema-qualified) table.
    async fn not_null_columns(
        &self,
        client: &Client,
        table: &str,
    ) -> Result<std::collections::HashSet<String>> {
        let (schema, name) = split_qualified(table);
        let rows = client
            .query(
                "SELECT a.attname
                   FROM pg_attribute a
                   JOIN pg_class c ON c.oid = a.attrelid
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE a.attnum > 0 AND NOT a.attisdropped
                    AND a.attnotnull
                    AND c.relname = $1
                    AND ($2::text IS NULL OR n.nspname = $2)",
                &[&name, &schema],
            )
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<_, String>(0)).collect())
    }

    /// Ask the planner what `sql` would cost, without running it.
    ///
    /// `EXPLAIN` without `ANALYZE` plans only — no rows are read — so this is
    /// safe to call against a query that would otherwise be a full sequential
    /// scan, which is exactly the case it exists to detect. See
    /// [`crate::source::explain`] for why the planner is asked instead of the
    /// catalog: it sees through a `source_query`'s derived table, where a
    /// `pg_index` lookup has no base relation to consult at all.
    ///
    /// Any failure — including this EXPLAIN itself being cancelled by a
    /// standby recovery conflict — yields [`ProbeCost::Unknown`], which skips
    /// the probe rather than running it.
    pub async fn explain_cost(&self, client: &Client, sql: &str) -> ProbeCost {
        let explain = super::explain::pg_explain_sql(sql);
        match client.query_one(&explain, &[]).await {
            Ok(row) => match row.try_get::<_, serde_json::Value>(0) {
                Ok(v) => super::explain::parse_pg_cost(&v.to_string()),
                Err(e) => {
                    tracing::debug!("EXPLAIN returned an unreadable plan: {e}");
                    ProbeCost::Unknown
                }
            },
            Err(e) => {
                tracing::debug!("EXPLAIN failed, treating the probe as too costly: {e}");
                ProbeCost::Unknown
            }
        }
    }

    /// Whether `column` of `query`'s result is provably never NULL, for a
    /// `chunk_rows` keyset read through a `source_query`, whose columns all
    /// resolve as nullable (see [`Self::resolve_columns`]).
    ///
    /// Proven when the column is a plain reference to a table column declared
    /// NOT NULL, and the query's plan has no outer join and no grouping sets.
    /// The plan check is what makes the origin trustworthy: PostgreSQL reports
    /// a column's table straight through the nullable side of a LEFT JOIN and
    /// through GROUPING SETS, and either can hand back NULL in a column still
    /// attributed to a NOT NULL one. A view's column reports the view, which
    /// declares no constraint, so it is never proven. Plans only; runs nothing.
    pub async fn result_column_not_null(
        &self,
        client: &Client,
        query: &str,
        column: &str,
    ) -> Result<bool> {
        let stmt = client.prepare(query).await?;
        let origin = stmt
            .columns()
            .iter()
            .find(|c| c.name() == column)
            .and_then(|c| Some((c.table_oid()?, c.column_id()?)))
            .filter(|&(table, attnum)| table != 0 && attnum > 0);
        let Some((table, attnum)) = origin else {
            return Ok(false);
        };
        let declared = client
            .query_opt(
                "SELECT attnotnull FROM pg_attribute WHERE attrelid = $1 AND attnum = $2",
                &[&table, &attnum],
            )
            .await?
            .is_some_and(|r| r.get::<_, bool>(0));
        if !declared {
            return Ok(false);
        }
        let plan = client
            .query_one(&super::explain::pg_explain_sql(query), &[])
            .await?
            .try_get::<_, serde_json::Value>(0)?;
        Ok(!super::explain::pg_plan_can_null_columns(&plan))
    }

    /// `(min, max)` of the windowing key, or `None` when the relation is empty.
    ///
    /// On an indexed key this is two index scans and costs ~1 — the same probe
    /// `range_partitions` uses. It is what bounds a windowed sweep, so it must
    /// stay cheap; a key without an index would make this a full scan, which is
    /// why windowing is gated on the key being indexed.
    pub async fn key_bounds(
        &self,
        client: &Client,
        from_table: Option<&str>,
        base_query: Option<&str>,
        column: &str,
        source_expr: Option<&str>,
    ) -> Result<Option<(i64, i64)>> {
        let key = source_expr
            .map(str::to_string)
            .unwrap_or_else(|| quote_pg(column));
        // `min()`/`max()`, despite the aggregate scanning a filtered relation.
        //
        // The obvious alternative — `ORDER BY key LIMIT 1` — is worse here, and
        // measurably so. It walks the key index from one end testing each row
        // against the relation's own filter, and when that filter selects
        // recent rows (a `write_date` window) it steps over millions of old
        // keys before its first match. Measured on a 130M-row table: aggregate
        // 5.6s, ordered LIMIT 1 cancelled after 111s.
        // The base table wins over the query when both are given, and that
        // preference is the whole point.
        //
        // A sweep needs the KEY SPACE, not the filtered set — any superset is
        // correct, because a window matching nothing just returns no rows. Read
        // through a `source_query` that embeds an unindexed predicate, this
        // aggregate inherits it and costs what the read costs: the probe that
        // decides whether we can avoid a doomed scan becomes a doomed scan.
        // Against the table it is an index-only scan on the primary key.
        let sql = match (from_table, base_query) {
            (Some(t), _) => format!(
                "SELECT min({key})::bigint, max({key})::bigint FROM {t}",
                t = quote_pg_table(t),
            ),
            (None, Some(q)) => {
                format!("SELECT min({key})::bigint, max({key})::bigint FROM ({q}) AS _src")
            }
            (None, None) => return Err(EtlError::internal("key_bounds: no table or query")),
        };
        let row = client.query_one(&sql, &[]).await?;
        let lo: Option<i64> = row.get(0);
        let hi: Option<i64> = row.get(1);
        Ok(match (lo, hi) {
            (Some(lo), Some(hi)) if hi >= lo => Some((lo, hi)),
            _ => None,
        })
    }

    /// Compute range partitions over `column`, either for a base table
    /// (`from_table`) or for a wrapped `source_query` (`base_query`). Falls back
    /// to a single partition when the column is not an integer or has no rows.
    ///
    /// `source_expr`, when set, replaces the bare `column` in both the
    /// `MIN`/`MAX` probe and the emitted range predicates (a raw SQL expression
    /// — typically the pass-through alias `source_query` projects the indexed
    /// key column under). This is what makes the `base_query` form partitionable
    /// at all; see `TransferConfig::partition_source_expr`. Kept in lockstep
    /// with `copy_sql`, which AND-s these predicates into the same wrapper.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_partitions(
        &self,
        client: &Client,
        from_table: Option<&str>,
        base_query: Option<&str>,
        column: &str,
        source_expr: Option<&str>,
        column_oid: u32,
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
        if n <= 1 || (source_expr.is_none() && !is_range_partitionable(column_oid)) {
            return Ok(single());
        }

        let key = source_expr
            .map(str::to_string)
            .unwrap_or_else(|| quote_pg(column));
        let above_pred = above
            .map(|c| format!(" WHERE {key} > {c}"))
            .unwrap_or_default();
        let sql = match base_query {
            Some(q) => format!(
                "SELECT min({key})::bigint, max({key})::bigint FROM ({q}) AS _src{above_pred}"
            ),
            None => format!(
                "SELECT min({key})::bigint, max({key})::bigint FROM {t}{above_pred}",
                t = quote_pg_table(from_table.expect("table or query required")),
            ),
        };
        let row = client.query_one(&sql, &[]).await.map_err(|e| {
            let e = EtlError::from(e);
            // A bad `partition_source_expr` surfaces here as an opaque SQL
            // error; name the knob so the fix is obvious. A transient failure
            // stays one, so a retry can still help.
            match source_expr {
                Some(expr) if !e.is_transient_source() => EtlError::config(format!(
                    "partition_source_expr='{expr}' could not be probed for a MIN/MAX range: {e}. \
                     It must be a raw SQL expression over a column source_query projects, and it \
                     must resolve to an integer type."
                )),
                _ => e,
            }
        })?;
        let lo: Option<i64> = row.get(0);
        let hi: Option<i64> = row.get(1);
        let (lo, hi) = match (lo, hi) {
            (Some(lo), Some(hi)) if hi >= lo => (lo, hi),
            _ => return Ok(single()),
        };
        // From just past the cursor rather than the lowest key found above it,
        // so a key committed into that gap after the probe is still covered.
        let lo = above.map_or(lo as i128, |c| i128::from(c) + 1);

        let mut parts = super::range_partitions(lo, hi as i128, n, &key);
        // Rows whose partition key is NULL would be skipped by range predicates.
        // Above a cursor the read is `key > cursor`, which no NULL key matches.
        if column_nullable && above.is_none() {
            parts.push(Partition {
                label: "null-key".into(),
                predicate: Some(format!("{key} IS NULL")),
            });
        }
        Ok(parts)
    }

    /// Build the `COPY (...) TO STDOUT (FORMAT binary)` SQL for one partition.
    ///
    /// `select_exprs` is parallel to `columns`: `Some(expr)` emits
    /// `<expr> AS <col>` (a per-column value transform), `None` reads the bare
    /// column. `keyset`, when set, folds a `col > cursor` predicate into the
    /// WHERE and appends `ORDER BY col ASC LIMIT n` for chunked resumable
    /// reads. With `select_exprs` all-`None` and `keyset` `None` the output is
    /// byte-identical to a plain full-partition read.
    #[allow(clippy::too_many_arguments)]
    pub fn copy_sql(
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
                    Some(expr) => format!("{expr} AS {}", quote_pg(c)),
                    None => quote_pg(c),
                },
            )
            .collect::<Vec<_>>()
            .join(", ");

        // Merge the incremental/extra filter with the keyset cursor predicate,
        // then with the partition predicate (all AND-ed). Cursor is a bare
        // validated integer literal — no quoting.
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

        let mut inner = if let Some(q) = base_query {
            // Wrap the user query so we can apply partition/incremental filters.
            format!("SELECT {col_list} FROM ({q}) AS _src")
        } else {
            let table = from_table.expect("table or query required");
            format!("SELECT {col_list} FROM {}", quote_pg_table(table))
        };
        if let Some(f) = filters {
            inner.push_str(&format!(" WHERE {f}"));
        }
        inner.push_str(&order_limit);

        format!("COPY ({inner}) TO STDOUT (FORMAT binary)")
    }

    /// Start a binary COPY and return the raw byte stream.
    pub async fn copy_stream(
        &self,
        client: &Client,
        copy_sql: &str,
    ) -> Result<impl Stream<Item = std::result::Result<Bytes, tokio_postgres::Error>>> {
        let stream = client.copy_out(copy_sql).await?;
        Ok(stream)
    }

    /// The sequence behind `column` of `table` (a `serial` or identity
    /// column's, as `pg_get_serial_sequence` finds it): see
    /// [`KeyGenerator`]. `Absent` when the column has none. An error when it
    /// can't be read: no `SELECT` or `USAGE` on the sequence (whose
    /// `last_value` would then read as NULL, the same as a sequence that has
    /// handed out nothing), or a descending one.
    pub async fn key_generator(client: &Client, table: &str, column: &str) -> Result<KeyGenerator> {
        let row = client
            .query_one(
                "SELECT pg_get_serial_sequence($1, $2)",
                &[&quote_pg_table(table), &column],
            )
            .await?;
        let Some(seq) = row.get::<_, Option<String>>(0) else {
            return Ok(KeyGenerator::Absent);
        };
        let row = client
            .query_one(
                "SELECT has_sequence_privilege($1::text::regclass, 'SELECT, USAGE'), \
                        s.seqincrement, s.seqstart, \
                        CASE WHEN has_sequence_privilege($1::text::regclass, 'SELECT, USAGE') \
                             THEN pg_sequence_last_value($1::text::regclass) END \
                 FROM pg_catalog.pg_sequence s WHERE s.seqrelid = $1::text::regclass",
                &[&seq],
            )
            .await?;
        let (allowed, increment, start, last) = (
            row.get::<_, bool>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2),
            row.get::<_, Option<i64>>(3),
        );
        if !allowed {
            return Err(EtlError::other(format!(
                "no SELECT or USAGE privilege on sequence {seq}"
            )));
        }
        if increment <= 0 {
            return Err(EtlError::other(format!(
                "sequence {seq} counts down (INCREMENT {increment})"
            )));
        }
        // NULL: the sequence hasn't handed out a value yet.
        Ok(KeyGenerator::HandedOut(match last {
            Some(v) => i128::from(v),
            None => i128::from(start) - 1,
        }))
    }

    /// Read the current max watermark value as text (for incremental sync).
    ///
    /// `source_expr`, when set, replaces the bare `watermark` column in this
    /// probe (a raw SQL expression, e.g. a pass-through alias projected by
    /// `source_query` for the underlying indexed column) — see
    /// `TransferConfig::watermark_source_expr`. Kept in lockstep with the
    /// incremental filter (`build_watermark_filter_pg`) so both compare the
    /// same domain.
    pub async fn max_watermark(
        &self,
        client: &Client,
        from_table: Option<&str>,
        base_query: Option<&str>,
        watermark: &str,
        source_expr: Option<&str>,
    ) -> Result<Option<String>> {
        let sql = Self::max_watermark_sql(from_table, base_query, watermark, source_expr);
        let row = client.query_one(&sql, &[]).await?;
        Ok(row.get::<_, Option<String>>(0))
    }

    /// Whether `expr`, a scalar expression with no table reference, evaluates
    /// to NULL here. One round trip on a fresh connection: the incremental
    /// lower-bound check (`sync::ensure_lower_bound_not_null`) runs after
    /// setup's connection is gone.
    pub async fn is_null(&self, expr: &str) -> Result<bool> {
        Self::is_null_on(&self.connect().await?, expr).await
    }

    /// [`Self::is_null`] on a connection already open.
    pub async fn is_null_on(client: &Client, expr: &str) -> Result<bool> {
        let row = client
            .query_one(&format!("SELECT ({expr}) IS NULL"), &[])
            .await?;
        Ok(row.get::<_, bool>(0))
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
            .unwrap_or_else(|| quote_pg(watermark));
        if let Some(q) = base_query {
            format!("SELECT max({w})::text FROM ({q}) AS _src")
        } else {
            format!(
                "SELECT max({w})::text FROM {t}",
                t = quote_pg_table(from_table.expect("table required"))
            )
        }
    }

    /// Count rows whose watermark value is NULL. A `WHERE wm > x` predicate
    /// never matches NULL, so a nullable watermark column silently excludes
    /// these rows from every incremental run, forever — callers use this to
    /// warn instead of finishing "clean" while quietly skipping them. Same
    /// `source_expr` override as `max_watermark`/the incremental filter,
    /// so the count reflects the column actually being filtered on.
    pub async fn count_null_watermark(
        &self,
        client: &Client,
        from_table: Option<&str>,
        base_query: Option<&str>,
        watermark: &str,
        source_expr: Option<&str>,
    ) -> Result<i64> {
        let sql = Self::count_null_watermark_sql(from_table, base_query, watermark, source_expr);
        let row = client.query_one(&sql, &[]).await?;
        Ok(row.get::<_, i64>(0))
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
            .unwrap_or_else(|| quote_pg(watermark));
        if let Some(q) = base_query {
            format!("SELECT count(*) FROM ({q}) AS _src WHERE {w} IS NULL")
        } else {
            format!(
                "SELECT count(*) FROM {t} WHERE {w} IS NULL",
                t = quote_pg_table(from_table.expect("table required"))
            )
        }
    }

    /// Every distinct non-NULL value of `key`, as text, over the rows `window`
    /// admits — the source half of a `reconcile::reconcile_keys` diff.
    ///
    /// `::text` rather than a typed read, because the two sides of the diff have
    /// to be comparable as strings and the destination renders its own keys the
    /// same way (`toString` / `CAST(… AS STRING)`). That holds exactly for the
    /// integer and string keys reconciliation is meant for; see
    /// `ReconcileConfig::key` for why other types are a bad idea here.
    ///
    /// Streamed rather than collected by the driver, so a multi-million-key
    /// table costs one `String` per key instead of a fully materialised
    /// `Vec<Row>` holding every raw wire buffer alongside it.
    pub async fn distinct_keys(
        &self,
        client: &Client,
        from_table: Option<&str>,
        base_query: Option<&str>,
        key: &str,
        window: Option<&str>,
    ) -> Result<Vec<String>> {
        let k = quote_pg(key);
        let where_sql = match window {
            Some(w) => format!("WHERE ({w}) AND {k} IS NOT NULL"),
            None => format!("WHERE {k} IS NOT NULL"),
        };
        // `format('%s', k)` renders through the type's own output function,
        // like `::text` does for every type except char(n): `::text` strips
        // its trailing padding, while binary COPY — and so the destination —
        // keeps it. The stripped 'XYZ' never matched the destination's
        // 'XYZ       ', so reconcile deleted every short char(n) key.
        let sql = if let Some(q) = base_query {
            format!("SELECT DISTINCT format('%s', {k}) FROM ({q}) AS _src {where_sql}")
        } else {
            format!(
                "SELECT DISTINCT format('%s', {k}) FROM {t} {where_sql}",
                t = quote_pg_table(from_table.expect("table required"))
            )
        };
        let params: [&(dyn tokio_postgres::types::ToSql + Sync); 0] = [];
        let stream = client
            .query_raw(&sql, params)
            .await
            .map_err(|e| EtlError::from(e).context("reading source keyset"))?;
        futures::pin_mut!(stream);
        let mut out = Vec::new();
        while let Some(row) = stream.next().await {
            let row = row.map_err(|e| EtlError::from(e).context("reading source keyset row"))?;
            if let Some(v) = row.get::<_, Option<String>>(0) {
                out.push(v);
            }
        }
        Ok(out)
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

/// Split `schema.table` into `(Some(schema), table)`, or `(None, table)`.
fn split_qualified(table: &str) -> (Option<String>, String) {
    match table.split_once('.') {
        Some((s, t)) => (Some(unquote(s)), unquote(t)),
        None => (None, unquote(table)),
    }
}

pub(crate) fn unquote(s: &str) -> String {
    s.trim().trim_matches('"').to_string()
}

/// Double-quote a PostgreSQL identifier.
/// Whether a Postgres column type can be split into numeric ranges for
/// parallel partitioning. The single definition of that gate — used both by
/// [`PgSource::range_partitions`] (the implicit base-table path) and by
/// `sync`'s planner when `partition_source_expr` names a projected column.
pub(crate) fn is_range_partitionable(column_oid: u32) -> bool {
    matches!(column_oid, oid::INT2 | oid::INT4 | oid::INT8)
}

/// Precision and scale a `numeric` column declares, from its type modifier.
///
/// The modifier packs `((precision << 16) | scale) + VARHDRSZ`, with the
/// scale an 11-bit signed field (PostgreSQL 15 allows a negative scale), and is
/// -1 for an unconstrained `numeric`. The prepared statement reports it for a
/// plain column and for a `CAST(... AS numeric(P, S))` alike. `None` unless the
/// result fits `Decimal128`: `1 <= P <= 38`, `0 <= S <= P`.
fn numeric_precision_scale(type_modifier: i32) -> Option<(u8, i8)> {
    const VARHDRSZ: i32 = 4;
    if type_modifier < VARHDRSZ {
        return None;
    }
    let packed = type_modifier - VARHDRSZ;
    let precision = (packed >> 16) & 0xFFFF;
    let scale = ((packed & 0x7FF) ^ 1024) - 1024;
    if !(1..=38).contains(&precision) || !(0..=precision).contains(&scale) {
        return None;
    }
    Some((precision as u8, scale as i8))
}

pub(crate) fn quote_pg(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quote a possibly schema-qualified table name.
pub(crate) fn quote_pg_table(table: &str) -> String {
    match table.split_once('.') {
        Some((s, t)) => format!("{}.{}", quote_pg(&unquote(s)), quote_pg(&unquote(t))),
        None => quote_pg(&unquote(table)),
    }
}

/// Make a `column_transforms` column arrive in the wire type its decoder
/// expects.
///
/// Binary COPY sends each value in its expression's own type, while the
/// decoder picks its path from the column's Arrow type and PostgreSQL OID. A
/// transformed column used to keep the *source* column's OID, so the
/// OID-specific paths misread it without error: `payload->>'user_id'` on a
/// jsonb column lost its first character (the jsonb version-byte strip),
/// `ROUND(ratio::numeric, 2)` declared Float64 was read as IEEE bits, and a
/// time column cast to text was read as microseconds.
///
/// So each transformed expression is cast to the PostgreSQL type that matches
/// its Arrow decode type, and its OID is set to that type. A transform whose
/// result cannot be cast that way now fails in PostgreSQL instead of being
/// decoded as garbage. Arrow types with no entry here are left as they were.
pub fn pin_transformed_wire_types(plan: &mut crate::transform::SelectPlan) {
    use arrow_schema::DataType;
    for (expr, col) in plan
        .source_select_exprs
        .iter_mut()
        .zip(plan.dest_columns.iter_mut())
    {
        let Some(e) = expr.as_mut() else { continue };
        let (pg_type, pg_oid) = match &col.arrow {
            DataType::Boolean => ("bool", oid::BOOL),
            DataType::Int16 => ("int2", oid::INT2),
            DataType::Int32 => ("int4", oid::INT4),
            DataType::Int64 => ("int8", oid::INT8),
            DataType::UInt32 => ("oid", oid::OID),
            DataType::Float32 => ("float4", oid::FLOAT4),
            DataType::Float64 => ("float8", oid::FLOAT8),
            DataType::Decimal128(_, _) => ("numeric", oid::NUMERIC),
            DataType::Utf8 => ("text", oid::TEXT),
            DataType::Binary => ("bytea", oid::BYTEA),
            DataType::Date32 => ("date", oid::DATE),
            DataType::Timestamp(_, None) => ("timestamp", oid::TIMESTAMP),
            DataType::Timestamp(_, Some(_)) => ("timestamptz", oid::TIMESTAMPTZ),
            _ => continue,
        };
        *e = format!("({e})::{pg_type}");
        col.type_id = pg_oid;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_type_modifier_yields_precision_and_scale() {
        // numeric(15, 2): ((15 << 16) | 2) + 4.
        assert_eq!(numeric_precision_scale((15 << 16 | 2) + 4), Some((15, 2)));
        assert_eq!(numeric_precision_scale((38 << 16 | 10) + 4), Some((38, 10)));
        assert_eq!(numeric_precision_scale((10 << 16) + 4), Some((10, 0)));
        // Unconstrained numeric: no modifier, no declared precision.
        assert_eq!(numeric_precision_scale(-1), None);
        // Wider than Decimal128.
        assert_eq!(numeric_precision_scale((50 << 16 | 2) + 4), None);
        // PostgreSQL 15's negative scale, numeric(5, -2): 11-bit two's complement.
        assert_eq!(
            numeric_precision_scale((5 << 16 | (-2i32 & 0x7FF)) + 4),
            None
        );
    }

    #[test]
    fn transformed_columns_are_cast_to_their_decode_type() {
        use arrow_schema::DataType;
        let col = |name: &str, type_id: u32, arrow: DataType| ColumnType {
            name: name.into(),
            type_id,
            nullable: true,
            arrow,
            clickhouse_inner: "String".into(),
            arbitrary_precision_decimal: false,
            declared_decimal: None,
        };
        let mut plan = crate::transform::SelectPlan {
            source_columns: vec!["payload".into(), "ratio".into(), "name".into()],
            source_select_exprs: vec![
                Some("payload->>'user_id'".into()),
                Some("ROUND(ratio::numeric, 2)".into()),
                None,
            ],
            dest_columns: vec![
                col("payload", oid::JSONB, DataType::Utf8),
                col("ratio", oid::FLOAT8, DataType::Float64),
                col("name", oid::TEXT, DataType::Utf8),
            ],
        };
        pin_transformed_wire_types(&mut plan);
        assert_eq!(
            plan.source_select_exprs,
            vec![
                Some("(payload->>'user_id')::text".to_string()),
                Some("(ROUND(ratio::numeric, 2))::float8".to_string()),
                None,
            ]
        );
        // The jsonb OID would strip a "version byte" from plain text.
        assert_eq!(plan.dest_columns[0].type_id, oid::TEXT);
        assert_eq!(plan.dest_columns[1].type_id, oid::FLOAT8);
        // An untransformed column keeps its source OID.
        assert_eq!(plan.dest_columns[2].type_id, oid::TEXT);
    }

    // Throwaway self-signed cert (openssl req -x509 -newkey rsa:2048 -nodes
    // -days 3650 -subj '/CN=test-ca.example.com'), used only to exercise the
    // PEM-parsing path in load_extra_ca_certs — not a real trust anchor.
    const TEST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIDHTCCAgWgAwIBAgIUMUDUzLaOof+PJdWnEkzqRiEc4I4wDQYJKoZIhvcNAQEL
BQAwHjEcMBoGA1UEAwwTdGVzdC1jYS5leGFtcGxlLmNvbTAeFw0yNjA3MTYxNDQ0
NTBaFw0zNjA3MTMxNDQ0NTBaMB4xHDAaBgNVBAMME3Rlc3QtY2EuZXhhbXBsZS5j
b20wggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDHvEJUDZZsBLPfK2dz
u71v/f7jRPERouFTd4U4AChcCE34s3TrMN9sDe00wDByQ6Z7Jkn+kzi65FLgpgEa
n1STX+GHMk3XgrSs6xBtIsLtfeNH4vZakPjJ8bg+IEVkZQXMM6yFjOvQZa0llgOf
mVDHN7IUrDvc2C1Hw1cSN3rtihQ21sq6GaFgu4GlaXXpJTnJrBxKQlOfha6R2rWS
cdAfa8synygQS2lQbPPF/tuaeONN+rd9GvHO8gv3z/rtH3kAUBfTCAHAjHjwTWGu
WOYghU96KJ1crNsUu/XWnH1G9TkvFJYnZevLAsJqFx5Qg/kJirEzoIisqmQ6ex1X
ZvkxAgMBAAGjUzBRMB0GA1UdDgQWBBSzPC1pmZm3vo7hzfrOApcZPjPOEjAfBgNV
HSMEGDAWgBSzPC1pmZm3vo7hzfrOApcZPjPOEjAPBgNVHRMBAf8EBTADAQH/MA0G
CSqGSIb3DQEBCwUAA4IBAQBsq9A4fn9aKXsczE82/BJvqiyzn8yu7f+UGuX/Rr4w
5+N1WjI3HUBiZH/vowvqnmJ4fYEnfsAxH861+UUTTD2Vj0Ig+X/X+k+WnWQFOf6U
23BDGBQHPjRvg7TrnTOj1n/AWmdZceeFlRHVr6hx3/Bmf/Zp1SCnJsIA+DhuDkLi
eIK+iJw8OmcWlO/xI9krijg2p8/EZIkeKe4MlypXcp4wee0hyYZ2/RAzfa7REg45
co6xgNpuI4l7lc+dGW08eWX9SWHmV0zVh4OmXQEnqFo1yOjEZV/xuTdMEkIA57ej
OCm3XK2CW4/x+Z55ntrAffyyonL3V3vHIz7fokiz5H+l
-----END CERTIFICATE-----
";

    fn write_temp_file(contents: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "quickhouse-test-{}-{}.pem",
            std::process::id(),
            contents.len()
        ));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn load_extra_ca_certs_accepts_valid_pem() {
        let path = write_temp_file(TEST_CERT_PEM);
        let mut roots = RootCertStore::empty();
        let before = roots.len();
        load_extra_ca_certs(&mut roots, path.to_str().unwrap()).unwrap();
        assert_eq!(roots.len(), before + 1);
        std::fs::remove_file(path).ok();
    }

    #[test]
    fn load_extra_ca_certs_rejects_garbage_file() {
        let path = write_temp_file("this is not a PEM certificate\n");
        let mut roots = RootCertStore::empty();
        assert!(load_extra_ca_certs(&mut roots, path.to_str().unwrap()).is_err());
        std::fs::remove_file(path).ok();
    }

    #[test]
    fn load_extra_ca_certs_rejects_missing_file() {
        let mut roots = RootCertStore::empty();
        assert!(load_extra_ca_certs(&mut roots, "/no/such/file.pem").is_err());
    }

    #[test]
    fn require_tls_outranks_the_dsn() {
        use tokio_postgres::config::SslMode;
        let mode =
            |dsn: &str, require_tls| connection_config(dsn, require_tls).unwrap().get_ssl_mode();
        let dsn = "postgresql://u@h/db";
        assert_eq!(mode(dsn, false), SslMode::Prefer);
        assert_eq!(mode(dsn, true), SslMode::Require);
        let disabled = "postgresql://u@h/db?sslmode=disable";
        assert_eq!(mode(disabled, false), SslMode::Disable);
        assert_eq!(mode(disabled, true), SslMode::Require);
        assert!(connection_config("postgresql://u@h/db?sslmode=verify-full", true).is_err());
    }

    #[test]
    fn tls_connector_requires_client_cert_and_key_together() {
        // The pair check is a pure config validation (before the crypto
        // provider is touched), so it holds even in a bare unit test.
        // `.err().unwrap()` (not `.unwrap_err()`) — the Ok type MakeRustlsConnect
        // isn't Debug, which `.unwrap_err()` would require.
        let err = tls_connector(None, Some("/x/cert.pem"), None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("must be provided together"), "{err}");
        let err = tls_connector(None, None, Some("/x/key.pem"))
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("must be provided together"), "{err}");
    }

    #[test]
    fn tls_connector_reports_a_missing_client_cert_file() {
        crate::install_crypto_provider();
        let err = tls_connector(None, Some("/no/such/cert.pem"), Some("/no/such/key.pem"))
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("client_cert_file"), "{err}");
    }

    #[test]
    fn copy_sql_with_table_and_filters() {
        let src = PgSource::new("postgresql://x", 0, None, false, None, None, "quickhouse");
        let part = Partition {
            label: "r0".into(),
            predicate: Some("\"id\" >= 1 AND \"id\" <= 100".into()),
        };
        let sql = src.copy_sql(
            &["id".to_string(), "name".to_string()],
            &[None, None],
            Some("public.orders"),
            None,
            &part,
            Some("\"updated_at\" > '2024-01-01'"),
            None,
        );
        assert!(sql.starts_with("COPY (SELECT \"id\", \"name\" FROM \"public\".\"orders\""));
        assert!(sql.contains("WHERE"));
        assert!(sql.ends_with("TO STDOUT (FORMAT binary)"));
        // No transform, no keyset -> no AS alias and no ORDER BY/LIMIT.
        assert!(!sql.contains(" AS "));
        assert!(!sql.contains("ORDER BY"));
    }

    #[test]
    fn copy_sql_applies_column_transform_expr() {
        let src = PgSource::new("postgresql://x", 0, None, false, None, None, "quickhouse");
        let part = Partition {
            label: "all".into(),
            predicate: None,
        };
        let sql = src.copy_sql(
            &["id".to_string(), "partner_id".to_string()],
            &[None, Some("CAST(\"partner_id\" AS TEXT)".to_string())],
            Some("t"),
            None,
            &part,
            None,
            None,
        );
        // Transformed column is emitted as "<expr> AS <col>"; the other is bare.
        assert!(
            sql.contains("SELECT \"id\", CAST(\"partner_id\" AS TEXT) AS \"partner_id\""),
            "{sql}"
        );
    }

    #[test]
    fn copy_sql_keyset_adds_cursor_and_order_limit() {
        let src = PgSource::new("postgresql://x", 0, None, false, None, None, "quickhouse");
        let part = Partition {
            label: "all".into(),
            predicate: None,
        };
        let keyset = Keyset {
            col_quoted: "\"id\"".into(),
            cursor: Some("500".into()),
            bound: KeysetBound::OrderedLimit(1000),
        };
        let sql = src.copy_sql(
            &["id".to_string()],
            &[None],
            Some("t"),
            None,
            &part,
            Some("\"wm\" <= '2024-01-01'"),
            Some(keyset),
        );
        assert!(sql.contains("WHERE"), "{sql}");
        assert!(
            sql.contains("\"id\" > 500"),
            "cursor predicate missing: {sql}"
        );
        assert!(
            sql.contains("\"wm\" <= '2024-01-01'"),
            "extra filter dropped: {sql}"
        );
        assert!(
            sql.contains("ORDER BY \"id\" ASC LIMIT 1000"),
            "order/limit missing: {sql}"
        );
        // First chunk (cursor=None) has ORDER BY/LIMIT but no `> cursor`.
        let first = src.copy_sql(
            &["id".to_string()],
            &[None],
            Some("t"),
            None,
            &part,
            None,
            Some(Keyset {
                col_quoted: "\"id\"".into(),
                cursor: None,
                bound: KeysetBound::OrderedLimit(1000),
            }),
        );
        assert!(first.contains("ORDER BY \"id\" ASC LIMIT 1000"), "{first}");
        assert!(
            !first.contains(" > "),
            "first chunk must not have a cursor predicate: {first}"
        );
    }

    #[test]
    fn qualified_split() {
        assert_eq!(
            split_qualified("public.t"),
            (Some("public".into()), "t".into())
        );
        assert_eq!(split_qualified("t"), (None, "t".into()));
    }

    #[test]
    fn quote_pg_table_doubles_embedded_double_quotes() {
        // Regression test: sync.rs's own schema-probe query used to quote
        // table names with a simpler, subtly different helper that trimmed
        // but never doubled an embedded `"` — inconsistent with this
        // function (used for the actual bulk COPY read), which correctly
        // doubles it. sync.rs now reuses this function directly instead of
        // maintaining a second, divergent implementation.
        assert_eq!(quote_pg_table("weird\"table"), "\"weird\"\"table\"");
        assert_eq!(
            quote_pg_table("public.weird\"table"),
            "\"public\".\"weird\"\"table\""
        );
    }
}
