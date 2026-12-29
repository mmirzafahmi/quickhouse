//! Configuration structs for a transfer. These are populated by the Python
//! binding (or constructed directly in Rust tests) and drive [`crate::sync`].

use std::collections::HashMap;

/// Where to read from.
#[derive(Debug, Clone)]
pub struct PostgresConfig {
    /// libpq-style connection string, e.g. `postgresql://user:pw@host:5432/db`.
    pub dsn: String,
    /// Server-side statement timeout (seconds) set on each connection this
    /// transfer opens; `0` = leave the server default alone.
    ///
    /// **Read this as a ceiling on the whole transfer, not on the query.**
    /// quickhouse streams the source result set straight into the destination,
    /// so the statement that produces it stays open from the first row to the
    /// last one written. The server therefore counts read + decode +
    /// destination write + backpressure against this timeout, and cancels the
    /// statement — reporting a *source* error — when the total crosses it. A
    /// sub-second source scan can fail here purely because the destination was
    /// slow that day, and because every retry restarts from zero against the
    /// same ceiling, `retry_max_attempts` cannot rescue it.
    ///
    /// Size it for the transfer, then use
    /// [`TransferConfig::read_idle_timeout_secs`] for the thing this knob's
    /// name suggests: failing when the *source* stops producing rows.
    pub statement_timeout_secs: u64,
    /// Path to a PEM file with extra trusted CA certificate(s) (e.g. AWS RDS's
    /// regional bundle), trusted in addition to the public webpki-roots store.
    /// Needed whenever the server's certificate doesn't chain to a public CA.
    pub ca_cert_file: Option<String>,
    /// Require TLS whatever `sslmode` the DSN has, or without one. The
    /// default, `prefer`, connects in plaintext when the server declines TLS.
    pub require_tls: bool,
    /// mTLS (client-certificate auth): path to the client certificate chain
    /// (PEM). Must be set together with `client_key_file`.
    pub client_cert_file: Option<String>,
    /// mTLS: path to the client private key (PEM). Must be set together with
    /// `client_cert_file`.
    pub client_key_file: Option<String>,
}

/// Where to read from, when the source is MySQL (e.g. AWS RDS for MySQL).
#[derive(Debug, Clone)]
pub struct MySqlConfig {
    /// MySQL connection string, e.g. `mysql://user:pw@host:3306/db`.
    pub dsn: String,
    /// Server-side statement timeout (seconds) set on each connection this
    /// transfer opens; `0` = leave the server default alone.
    ///
    /// **Read this as a ceiling on the whole transfer, not on the query.**
    /// quickhouse streams the source result set straight into the destination,
    /// so the statement that produces it stays open from the first row to the
    /// last one written. The server therefore counts read + decode +
    /// destination write + backpressure against this timeout, and cancels the
    /// statement — reporting a *source* error — when the total crosses it. A
    /// sub-second source scan can fail here purely because the destination was
    /// slow that day, and because every retry restarts from zero against the
    /// same ceiling, `retry_max_attempts` cannot rescue it.
    ///
    /// Size it for the transfer, then use
    /// [`TransferConfig::read_idle_timeout_secs`] for the thing this knob's
    /// name suggests: failing when the *source* stops producing rows.
    pub statement_timeout_secs: u64,
    /// Path to a PEM file with extra trusted CA certificate(s) (e.g. AWS RDS's
    /// regional bundle), trusted in addition to the public webpki-roots store.
    pub ca_cert_file: Option<String>,
    /// Require TLS for the connection (MySQL has no `sslmode` DSN parameter
    /// convention like libpq, so this is explicit).
    pub require_tls: bool,
    /// mTLS (client-certificate auth): path to the client certificate chain
    /// (DER or PEM). Must be set together with `client_key_file`.
    pub client_cert_file: Option<String>,
    /// mTLS: path to the client private key (DER or PEM). Must be set together
    /// with `client_cert_file`.
    pub client_key_file: Option<String>,
    /// Run every connection in UTC (`SET time_zone = '+00:00'`), so a
    /// `TIMESTAMP` column reads as the instant it stores.
    ///
    /// MySQL renders a `TIMESTAMP` in the session's time zone, and quickhouse
    /// stores the wall-clock time it receives as UTC. Left off, a server whose
    /// zone is not UTC lands every `TIMESTAMP` value shifted by its offset, and
    /// [`WarningKind::ShiftedTimestamp`] names the columns. Off by default
    /// because turning it on moves those values, and a cursor saved from a
    /// `TIMESTAMP` watermark, by the same offset. It also changes what
    /// `NOW()` and `CURDATE()` return in a `source_query`. `DATETIME` columns
    /// carry no zone and read the same either way.
    pub utc_session: bool,
    /// Make every connection's session read-only (`SET SESSION
    /// transaction_read_only = ON`, in the same statement as the settings
    /// above). MySQL then refuses any statement that would write — a
    /// `source_query` that calls a function which inserts, a `SELECT ... FOR
    /// UPDATE` — with error 1792, whatever the user's grants allow. A second
    /// guard on top of a read-only user, not a replacement for one. Needs
    /// MySQL 5.7.20 or later: a server that doesn't know the variable fails
    /// the connection rather than reading without it.
    pub read_only: bool,
}

/// Where to read from, when the source is Google BigQuery.
#[derive(Debug, Clone)]
pub struct BigQueryConfig {
    /// GCP project ID. If `None`, resolved from the credentials (both ADC and
    /// service-account key files normally embed/resolve a project ID).
    pub project_id: Option<String>,
    /// Path to a service-account JSON key file. If `None`, falls back to
    /// Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`,
    /// `GOOGLE_APPLICATION_CREDENTIALS_JSON`, the metadata server, or the
    /// gcloud CLI's well-known ADC file).
    pub credentials_file: Option<String>,
    /// Inline service-account JSON key contents (an alternative to writing a
    /// file — e.g. loaded straight from a secrets manager). Takes precedence
    /// over `credentials_file` when both are set.
    pub credentials_json: Option<String>,
}

/// Where to read from, when the source is ClickHouse itself.
///
/// The same fields as [`ClickHouseConfig`] minus the write-path ones, so a
/// single `quickhouse.ClickHouse(...)` descriptor serves as either end of a
/// transfer: ClickHouse -> ClickHouse (a cross-cluster or cross-database copy),
/// or ClickHouse -> BigQuery (publishing a mart into a warehouse).
#[derive(Debug, Clone)]
pub struct ClickHouseSourceConfig {
    /// Base HTTP(S) URL of the ClickHouse server, e.g. `http://host:8123`.
    pub url: String,
    pub database: String,
    pub user: String,
    pub password: String,
    /// Server-side `max_execution_time` (seconds) applied to every request this
    /// source makes; `0` = leave the server default alone.
    ///
    /// The same whole-transfer ceiling the other SQL sources' statement
    /// timeouts are — read + decode + destination write all count against it,
    /// because the SELECT stays open from the first row to the last one
    /// written. See [`PostgresConfig::statement_timeout_secs`] for the longer
    /// version, and [`TransferConfig::read_idle_timeout_secs`] for the knob
    /// that fails only on a stalled *source*.
    pub statement_timeout_secs: u64,
    /// Arbitrary ClickHouse settings sent as URL query parameters on every
    /// request this source makes — the read-side twin of
    /// [`ClickHouseConfig::settings`]. Applied *after* the settings quickhouse
    /// chooses for the Arrow read path, so an explicit value always wins.
    pub settings: std::collections::BTreeMap<String, String>,
    /// Whether quickhouse's own reads of `source_table` add `FINAL` (the
    /// Python descriptor's `final=`). `None` adds it when the table's engine
    /// merges rows sharing a sorting key (`ReplacingMergeTree`,
    /// `CollapsingMergeTree`, `VersionedCollapsingMergeTree`,
    /// `SummingMergeTree`, `AggregatingMergeTree`, in their `Replicated*` and
    /// `Shared*` forms too), which keep old row versions until a background
    /// merge removes them. `Some(true)` always adds it, `Some(false)` never
    /// does. A `source_query` is sent as written either way. See
    /// [`crate::source::ClickHouseSource::resolve_final`].
    pub read_final: Option<bool>,
}

/// One declared output column for an HTTP API source. API responses have no
/// catalog to resolve a schema from, so the user declares the destination
/// column `name`, its BigQuery type (`bq_type` — a BigQuery type-name string:
/// `STRING`/`INTEGER`/`FLOAT`/`BOOLEAN`/`TIMESTAMP`/`DATETIME`/`DATE`/`TIME`/
/// `NUMERIC`/`BIGNUMERIC`/`BYTES`/`JSON`), and — for a nested-JSON source
/// (CleverTap) — an optional dotted `path` locating the value inside each
/// record (e.g. `"profile.identity"`, `"event_props.amount"`). `path=None`
/// looks the value up by `name` at the record's top level. For AppsFlyer CSV,
/// `path` (if set) is the CSV header to read from; else `name` is the header.
#[derive(Debug, Clone)]
pub struct ApiColumn {
    pub name: String,
    pub bq_type: String,
    pub path: Option<String>,
}

/// Read from CleverTap's Data Export API (events). Auth is Account ID +
/// Passcode; the host is region-specific (e.g. `https://sg1.api.clevertap.com`).
#[derive(Debug, Clone)]
pub struct CleverTapConfig {
    /// Region base URL, e.g. `https://sg1.api.clevertap.com`.
    pub base_url: String,
    pub account_id: String,
    pub passcode: String,
    /// Event to export (the `event_name` in the create-export request).
    pub event_name: String,
    /// `?batch_size=N` per page; `0` uses the client default.
    pub batch_size: u32,
    pub columns: Vec<ApiColumn>,
    /// Window start `"YYYY-MM-DD"` (full-mode start / incremental first-run floor).
    pub from_date: Option<String>,
    /// Window end `"YYYY-MM-DD"` (defaults to today).
    pub to_date: Option<String>,
    /// Incremental/append re-pull window: start `N` days *before* the committed
    /// watermark so late-arriving/restated events past the boundary day are
    /// re-fetched. `0` = only the boundary day. MERGE-on-key dedups the overlap
    /// (incremental); in append mode the overlap re-appends (downstream dedups).
    pub lookback_days: u32,
}

/// Read from AppsFlyer's raw-data Pull API. Auth is a V2.0 bearer token. The
/// Pull API has hard daily-call and row caps — for high volume, Data Locker
/// (files in a bucket) is the vendor-recommended path.
#[derive(Debug, Clone)]
pub struct AppsFlyerConfig {
    /// API host, default `https://hq1.appsflyer.com`.
    pub base_url: String,
    pub api_token: String,
    pub app_id: String,
    /// e.g. `installs_report`, `in_app_events_report`, `organic_installs_report`.
    pub report_type: String,
    /// Extra query params appended to the report URL (e.g. `timezone`, `maximum_rows`).
    pub extra_params: HashMap<String, String>,
    pub columns: Vec<ApiColumn>,
    pub from_date: Option<String>,
    pub to_date: Option<String>,
    /// See [`CleverTapConfig::lookback_days`].
    pub lookback_days: u32,
}

/// Response body shape for a generic [`HttpApiConfig`] source.
#[derive(Debug, Clone)]
pub enum HttpFormat {
    /// A JSON body. `records_path` is a dotted path to the array of record
    /// objects (e.g. `"data.rows"`); `None` means the body itself is the array
    /// (or a single object, treated as one record).
    Json { records_path: Option<String> },
    /// A CSV body (header row + data rows), parsed like the AppsFlyer report.
    Csv,
}

/// Request the endpoint once per id: `{id}` in the URL or body is replaced by
/// each id, and the id is written into every record at `as_column` (#67).
#[derive(Debug, Clone)]
pub struct HttpFanOut {
    /// The ids, given directly. Exactly one of `ids` and `ids_query` is set.
    pub ids: Option<Vec<String>>,
    /// A query run against the destination, whose first column is the ids.
    pub ids_query: Option<String>,
    /// The column each record gets its id in. `None` leaves records as served.
    pub as_column: Option<String>,
    /// Requests in flight at once, across ids and windows. At least 1.
    pub max_workers: usize,
    /// A failed id fails the transfer (`false`, the default). `true` retries
    /// the failed ids once more after the others, and reports any still
    /// failing as [`WarningKind::IncompleteExport`] instead.
    pub retry_failed: bool,
}

/// Pagination driven by the request rather than by a cursor in the response:
/// a page number or a row offset, sent as query parameters (#67).
#[derive(Debug, Clone)]
pub enum HttpPaging {
    /// `?{param}=start, start+1, ...` with `?{size_param}=size`.
    Page {
        param: String,
        size_param: Option<String>,
        size: u64,
        start: u64,
    },
    /// `?{param}=0, size, 2*size, ...` with `?{size_param}=size`.
    Offset {
        param: String,
        size_param: Option<String>,
        size: u64,
    },
}

/// A non-JSON response that means "you're blocked for a while", such as a
/// firewall's HTML `403` page. Every request of the transfer pauses, and the
/// pause doesn't use up a request's own attempts.
#[derive(Debug, Clone)]
pub struct HttpBlockPage {
    pub status: u16,
    /// Matched as a prefix of the response's `Content-Type`, case ignored.
    pub content_type: String,
    pub pause_secs: u64,
    /// The transfer fails once its pauses add up to more than this.
    pub pause_budget_secs: u64,
}

/// Which responses an `HttpApi` request retries, and how often (#67).
#[derive(Debug, Clone)]
pub struct HttpRetry {
    /// Attempts per request, the first included. At least 1.
    pub attempts: u32,
    /// Statuses retried. `None` is `429` and every `5xx`.
    pub statuses: Option<Vec<u16>>,
    /// A response with this status whose body contains one of these texts is
    /// retried too, `200` included: some APIs answer a transient error that
    /// way.
    pub body_contains: Vec<(u16, Vec<String>)>,
    pub block_page: Option<HttpBlockPage>,
}

impl Default for HttpRetry {
    fn default() -> Self {
        HttpRetry {
            attempts: crate::sink::MAX_INSERT_ATTEMPTS,
            statuses: None,
            body_contains: Vec::new(),
            block_page: None,
        }
    }
}

/// Headers computed for each request, for a signature over the request
/// (HMAC) or a refreshed token. Called with the method, the path and query
/// as sent, and the `Date` header value the request carries.
pub type HttpAuthFn =
    dyn Fn(&str, &str, &str) -> crate::error::Result<Vec<(String, String)>> + Send + Sync;

/// An [`HttpAuthFn`], wrapped so the config stays `Debug` and `Clone`.
#[derive(Clone)]
pub struct HttpAuth(pub std::sync::Arc<HttpAuthFn>);

impl std::fmt::Debug for HttpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HttpAuth(<callable>)")
    }
}

/// Read from a generic HTTP/REST or CSV endpoint. Auth is whatever `headers`
/// you supply (e.g. an `Authorization` header). The `{from}` and `{to}` tokens
/// in `url` and `body` are replaced with the window's date bounds.
#[derive(Debug, Clone)]
pub struct HttpApiConfig {
    pub url: String,
    /// `"GET"` (default) or `"POST"`.
    pub method: String,
    pub headers: HashMap<String, String>,
    /// Request body (for `POST`); `{from}`/`{to}` are substituted. `None` = none.
    pub body: Option<String>,
    pub format: HttpFormat,
    /// Cursor pagination: a dotted path to the next-cursor value in the response
    /// and the query-param name to send it back as. Both set ⇒ keep paging until
    /// the cursor is absent/empty; `None` ⇒ a single request.
    pub next_cursor_path: Option<String>,
    pub cursor_param: Option<String>,
    /// JSON only. When `records_path` doesn't resolve in a response, read the
    /// page as empty and raise [`WarningKind::IncompleteExport`], instead of
    /// failing the transfer (the default). For an API that leaves the key out
    /// when it has nothing to return. A path that resolves to `[]` or `null`
    /// is an empty page either way.
    pub allow_missing_records_path: bool,
    /// Page-number or offset pagination. Not with `next_cursor_path`.
    pub paging: Option<HttpPaging>,
    /// One request (chain) per id.
    pub fan_out: Option<HttpFanOut>,
    /// Split `[from, to]` into requests of at most this many days each, both
    /// ends inclusive. `None` makes one request for the whole window.
    pub window_days: Option<u32>,
    /// Requests per second, shared by every worker of the transfer.
    pub max_requests_per_second: Option<f64>,
    pub retry: HttpRetry,
    pub auth: Option<HttpAuth>,
    /// Stable identity for this source's incremental cursor in the state table
    /// (there's no `source_table`); defaults to the `url` when unset, masked
    /// if it holds a login or query values (see `redact::url_key`).
    pub state_id: Option<String>,
    pub columns: Vec<ApiColumn>,
    pub from_date: Option<String>,
    pub to_date: Option<String>,
    /// See [`CleverTapConfig::lookback_days`].
    pub lookback_days: u32,
}

impl HttpApiConfig {
    /// Refuse a combination of options that can't work, naming the fix. Run
    /// when the source is built, and by the Python constructor, so a mistake
    /// surfaces before any request is made.
    pub fn validate(&self) -> crate::error::Result<()> {
        use crate::error::EtlError;
        let csv = matches!(self.format, HttpFormat::Csv);
        if self.next_cursor_path.is_some() != self.cursor_param.is_some() {
            return Err(EtlError::config(
                "next_cursor_path and cursor_param must be set together for cursor pagination",
            ));
        }
        if let Some(paging) = &self.paging {
            if self.next_cursor_path.is_some() {
                return Err(EtlError::config(
                    "choose one pagination: a response cursor (next_cursor_path) or page/offset",
                ));
            }
            if csv {
                return Err(EtlError::config(
                    "page and offset pagination need format='json'",
                ));
            }
            let (HttpPaging::Page { size, .. } | HttpPaging::Offset { size, .. }) = paging;
            if *size == 0 {
                return Err(EtlError::config(
                    "a page size (size_value) must be at least 1",
                ));
            }
        }
        if let Some(f) = &self.fan_out {
            if f.ids.is_some() == f.ids_query.is_some() {
                return Err(EtlError::config(
                    "FanOut needs exactly one of ids and ids_query",
                ));
            }
            let in_body = self.body.as_deref().is_some_and(|b| b.contains("{id}"));
            if !self.url.contains("{id}") && !in_body {
                return Err(EtlError::config(
                    "FanOut needs an {id} placeholder in the url (or the body) to put each id in",
                ));
            }
            if f.max_workers == 0 {
                return Err(EtlError::config("FanOut max_workers must be at least 1"));
            }
            if let Some(col) = &f.as_column {
                if !self.columns.iter().any(|c| &c.name == col) {
                    return Err(EtlError::config(format!(
                        "FanOut as_column={col:?} isn't one of the declared columns; declare it \
                         (for example as STRING) to keep the id"
                    )));
                }
            }
        }
        if self.window_days == Some(0) {
            return Err(EtlError::config("window_days must be at least 1"));
        }
        if let Some(rate) = self.max_requests_per_second {
            if !(rate.is_finite() && rate > 0.0) {
                return Err(EtlError::config("max_requests_per_second must be above 0"));
            }
        }
        if self.retry.attempts == 0 {
            return Err(EtlError::config("RetryPolicy attempts must be at least 1"));
        }
        Ok(())
    }
}

/// Read from an in-memory DataFrame, handed in as a serialized Arrow IPC
/// stream. Backs `quickhouse.from_pandas`.
///
/// Nothing here knows about Python: the binding's Python layer converts
/// pandas/polars/pyarrow/DuckDB to a `pyarrow.Table`, normalises its schema to
/// the types this crate maps, and serializes it. That keeps the architecture's
/// standing invariant — no live Python object crosses `Python::allow_threads` —
/// intact for the first source that has one to begin with.
#[derive(Clone)]
pub struct ArrowFrameConfig {
    /// A complete Arrow IPC **stream**: schema message, record batches, then
    /// the end-of-stream marker.
    ///
    /// `Arc<[u8]>` rather than `Vec<u8>` because [`crate::sync::run_transfer`]
    /// clones the whole `SourceConfig` once per retry attempt — including the
    /// first. A `Vec` here would deep-copy the caller's entire frame on a code
    /// path that exists for source errors a frame source cannot produce.
    pub ipc: std::sync::Arc<[u8]>,
    /// Optional caller-supplied label, used for log lines and the persisted
    /// state key. `None` falls back to the destination table name.
    pub label: Option<String>,
}

/// Hand-written, never derived: `SourceConfig` is `Debug`-formatted into
/// tracing spans and error context, and a derived impl would dump the caller's
/// entire serialized frame — potentially gigabytes — into a single log line.
impl std::fmt::Debug for ArrowFrameConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowFrameConfig")
            .field("ipc_bytes", &self.ipc.len())
            .field("label", &self.label)
            .finish()
    }
}

/// Which engine/API to read from.
// Built once per transfer and never stored in bulk, so the size of its
// largest variant (`HttpApi`) costs nothing worth a `Box`.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum SourceConfig {
    Postgres(PostgresConfig),
    MySql(MySqlConfig),
    BigQuery(BigQueryConfig),
    ClickHouse(ClickHouseSourceConfig),
    CleverTap(CleverTapConfig),
    AppsFlyer(AppsFlyerConfig),
    HttpApi(HttpApiConfig),
    Arrow(ArrowFrameConfig),
}

/// How a source is *read*, as opposed to which engine it is — the axis
/// [`TransferConfig::validate_impl`] and [`crate::sync`]'s dispatcher actually
/// branch on.
///
/// This was a `bool` (`is_api`) until the DataFrame source arrived and made it a
/// three-way question. An enum rather than a second bool on purpose: two bools
/// make a four-state truth table out of a three-state one, and the two
/// impossible states are exactly where a silent validation gap would live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceShape {
    /// Postgres/MySQL/BigQuery/ClickHouse: a connection, a schema to probe, and
    /// (for the first two and the last) partitions to fan out over.
    Db,
    /// CleverTap/AppsFlyer/HttpApi: a declared schema and a paginated date
    /// window, with no catalog to probe.
    Api,
    /// An in-memory Arrow frame: the schema arrives with the data, and there is
    /// no source to connect to, filter, partition or pace.
    Frame,
}

impl SourceShape {
    /// The noun to use in a validation error message about this shape.
    pub fn label(&self) -> &'static str {
        match self {
            SourceShape::Db => "a database source",
            SourceShape::Api => "an API source",
            SourceShape::Frame => "a DataFrame source",
        }
    }
}

impl SourceConfig {
    /// A short label identifying the source, used to persist watermark state
    /// under a source-qualified key (so the same table name in different
    /// engines doesn't collide) and in log lines.
    pub fn kind(&self) -> &'static str {
        match self {
            SourceConfig::Postgres(_) => "postgres",
            SourceConfig::MySql(_) => "mysql",
            SourceConfig::BigQuery(_) => "bigquery",
            SourceConfig::ClickHouse(_) => "clickhouse",
            SourceConfig::CleverTap(_) => "clevertap",
            SourceConfig::AppsFlyer(_) => "appsflyer",
            SourceConfig::HttpApi(_) => "http",
            SourceConfig::Arrow(_) => "arrow",
        }
    }

    /// How this source is read — see [`SourceShape`].
    pub fn shape(&self) -> SourceShape {
        match self {
            SourceConfig::CleverTap(_) | SourceConfig::AppsFlyer(_) | SourceConfig::HttpApi(_) => {
                SourceShape::Api
            }
            SourceConfig::Arrow(_) => SourceShape::Frame,
            SourceConfig::Postgres(_)
            | SourceConfig::MySql(_)
            | SourceConfig::BigQuery(_)
            | SourceConfig::ClickHouse(_) => SourceShape::Db,
        }
    }

    /// Whether this is an HTTP API source (CleverTap/AppsFlyer/HttpApi) —
    /// those take a declared schema + date window and bypass the DB
    /// schema-resolution / partition machinery. They write to either
    /// destination (BigQuery or ClickHouse) since `bc1ab45`.
    pub fn is_api(&self) -> bool {
        self.shape() == SourceShape::Api
    }

    /// A stable identity string for a source that has no `source_table` to key
    /// its `_quickhouse_state` cursor on — the API sources, and a DataFrame.
    /// `None` for a source that does have one.
    pub fn api_state_identity(&self) -> Option<String> {
        match self {
            SourceConfig::CleverTap(c) => Some(format!("clevertap:{}", c.event_name)),
            SourceConfig::AppsFlyer(a) => Some(format!("appsflyer:{}:{}", a.app_id, a.report_type)),
            SourceConfig::HttpApi(h) => Some(
                h.state_id
                    .clone()
                    .unwrap_or_else(|| format!("http:{}", crate::redact::url_key(&h.url))),
            ),
            SourceConfig::Arrow(f) => f.label.as_ref().map(|l| format!("frame:{l}")),
            _ => None,
        }
    }

    /// The identity [`Self::api_state_identity`] gave this source up to
    /// 0.24.1, when that differs: an `HttpApi`'s whole URL, secrets included.
    /// A cursor saved then is still under it. Never to be shown.
    pub(crate) fn earlier_state_identity(&self) -> Option<String> {
        match self {
            SourceConfig::HttpApi(h) if h.state_id.is_none() => Some(format!("http:{}", h.url)),
            _ => None,
        }
        .filter(|earlier| self.api_state_identity().as_ref() != Some(earlier))
    }
}

/// Where to write to.
#[derive(Debug, Clone)]
pub struct ClickHouseConfig {
    /// Base HTTP(S) URL of the ClickHouse server, e.g. `http://host:8123`.
    pub url: String,
    pub database: String,
    pub user: String,
    pub password: String,
    /// `"none" | "lz4" | "zstd" | "gzip"` — HTTP body compression for inserts.
    pub compression: Compression,
    /// Attach a generated `insert_deduplication_token` to every insert, making
    /// the retry path exactly-once instead of at-least-once. `false` (default).
    ///
    /// Inserts retry on transient failures, and a transient failure includes
    /// "the server committed the block but the ack was lost" — so a retry can
    /// duplicate one block's rows. Incremental mode hides this (a
    /// `ReplacingMergeTree` collapses by key), but a full refresh into a plain
    /// `MergeTree` keeps the duplicates. With this on, each insert carries a
    /// token that is unique per insert and identical across that insert's own
    /// retries, so the server recognises and discards the repeat.
    ///
    /// **Why it is opt-in.** ClickHouse deduplicates per *block*, not per
    /// request. A single insert large enough to be split into several blocks
    /// server-side shares one token across them, and if that makes blocks after
    /// the first look like duplicates of it, they are silently dropped — data
    /// loss, not a visible error. Coalesced inserts (see
    /// `TransferConfig::insert_bytes`) make multi-block inserts more likely, so
    /// this ships off by default until it has been verified against the
    /// ClickHouse version you actually run. Verify on a `Replicated*MergeTree`
    /// with a large insert, comparing row counts, before enabling it in
    /// production.
    ///
    /// Also note it only does anything on `Replicated*MergeTree` engines (or a
    /// `MergeTree` with `non_replicated_deduplication_window` set) — elsewhere
    /// ClickHouse ignores the token. An explicit
    /// `settings["insert_deduplication_token"]` always wins over this, though a
    /// hand-set constant token is a much worse idea than it looks: shared by
    /// every insert of the run, it would make ClickHouse discard all of them
    /// after the first.
    pub insert_dedup_token: bool,
    /// Arbitrary ClickHouse settings, sent as URL query parameters on **every**
    /// request this sink makes (DDL, inserts, reads, swaps) — the HTTP
    /// interface's own mechanism for per-request settings.
    ///
    /// This is deliberately an open passthrough rather than a fixed set of
    /// typed knobs. Server-side behavior that only ClickHouse can decide —
    /// `async_insert`, `max_insert_block_size`, `max_execution_time`,
    /// `insert_deduplication_token`, `select_sequential_consistency` — was
    /// previously unreachable from the client at any price, so tuning one meant
    /// waiting for a quickhouse release. One concrete case: on a ClickHouse
    /// Cloud service with lagging replicas, quickhouse's own post-swap row-count
    /// guard can read a stale replica, see 0 rows, and fail a run that in fact
    /// succeeded; `select_sequential_consistency=1` fixes it server-side and is
    /// now settable from the caller.
    ///
    /// A `BTreeMap` (not `HashMap`) so the generated query string is stable
    /// across runs — worth it for reproducible request logs.
    ///
    /// Names are passed through verbatim and unvalidated: ClickHouse rejects an
    /// unknown setting itself, with a better message than a client-side
    /// allowlist could give. Avoid `database`, which the sink already sends.
    pub settings: std::collections::BTreeMap<String, String>,
    /// Optional: also archive every synced batch as Parquet into cloud object
    /// storage — a secondary, best-effort-free data lake for backup/historical
    /// analysis, independent of ClickHouse's own retention. `None` (default)
    /// disables this entirely; the ClickHouse write path is unaffected either
    /// way.
    pub archive: Option<ArchiveConfig>,
}

/// HTTP body compression for ClickHouse inserts. Measured single-threaded on
/// ~35 MiB ArrowStream bodies of TPC-H `lineitem`, on a busy 2-vCPU VM: zstd
/// (level 3) ~120 MB/s at a 4.9x ratio, lz4 ~480 MB/s at 2.7x, gzip ~30 MB/s
/// at 4.9x. The order holds on an idle machine; the rates are higher. So zstd
/// for a constrained link (WAN, ClickHouse Cloud), lz4 or none on a fast one where
/// CPU rather than bandwidth is the limit, and gzip effectively never: it caps
/// each upload at roughly its compression speed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Lz4,
    Zstd,
}

/// Parquet's own internal (column/page) compression for archived files —
/// distinct from `Compression` above, which is ClickHouse's HTTP transport
/// compression and has no bearing on the archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParquetCompression {
    #[default]
    Zstd,
    Snappy,
    Uncompressed,
}

/// Optional S3 (or S3-compatible) data-lake archive. Every batch synced to
/// the destination is also written as Parquet to
/// `s3://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
/// part-<partition>.parquet` — one streamed file per parallel partition,
/// never fully buffered in memory (see `crate::archive`).
#[derive(Debug, Clone)]
pub struct S3ArchiveConfig {
    pub bucket: String,
    /// Key prefix within the bucket; empty string writes at the bucket root.
    pub prefix: String,
    /// `None` resolves the standard AWS credential chain (env vars, IAM
    /// role) via `AmazonS3Builder::from_env()` — set explicitly to override.
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    /// Custom endpoint for S3-compatible services (e.g. MinIO). When set,
    /// plain HTTP is allowed automatically (real AWS S3 always uses HTTPS).
    pub endpoint: Option<String>,
    pub compression: ParquetCompression,
}

/// Optional Google Cloud Storage data-lake archive — the GCS counterpart of
/// [`S3ArchiveConfig`], writing the identical Hive-style layout to
/// `gs://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
/// part-<partition>.parquet`.
#[derive(Debug, Clone)]
pub struct GcsArchiveConfig {
    pub bucket: String,
    /// Object-name prefix within the bucket; empty string writes at the
    /// bucket root.
    pub prefix: String,
    /// Path to a service-account JSON key file. With both this and
    /// `credentials_json` `None`, credentials resolve from the environment
    /// (`SERVICE_ACCOUNT`, `GOOGLE_SERVICE_ACCOUNT*`) and Application Default
    /// Credentials via `GoogleCloudStorageBuilder::from_env()`.
    pub credentials_file: Option<String>,
    /// Inline service-account JSON key contents — e.g. straight from a
    /// secrets manager. Takes precedence over `credentials_file` when both
    /// are set, matching [`BigQueryDestConfig`].
    pub credentials_json: Option<String>,
    /// Alternate GCS base URL — a proxy or private endpoint. Unlike S3,
    /// `object_store`'s GCS builder exposes no endpoint setter: the only hook
    /// is a `gcs_base_url` key inside the service-account JSON, so
    /// `crate::archive` synthesizes an unauthenticated key from this, which
    /// also means the request carries no credentials. Leave unset for
    /// ordinary GCS. Note this does not make `fake-gcs-server` usable — see
    /// `crate::archive::unauthenticated_service_account_key`.
    pub endpoint: Option<String>,
    pub compression: ParquetCompression,
}

/// Which object store an archive writes to. The rest of the pipeline is
/// backend-blind — `crate::archive::build_store` turns this into an
/// `Arc<dyn ObjectStore>` once per run and nothing downstream looks at the
/// variant again.
#[derive(Debug, Clone)]
pub enum ArchiveConfig {
    S3(S3ArchiveConfig),
    Gcs(GcsArchiveConfig),
}

impl ArchiveConfig {
    /// Object-name prefix within the bucket, whichever backend this is.
    pub fn prefix(&self) -> &str {
        match self {
            ArchiveConfig::S3(c) => &c.prefix,
            ArchiveConfig::Gcs(c) => &c.prefix,
        }
    }

    /// Parquet's internal compression for the files this archive writes.
    pub fn compression(&self) -> ParquetCompression {
        match self {
            ArchiveConfig::S3(c) => c.compression,
            ArchiveConfig::Gcs(c) => c.compression,
        }
    }

    /// The target bucket, used for the non-empty check at the Python
    /// boundary and for error messages.
    pub fn bucket(&self) -> &str {
        match self {
            ArchiveConfig::S3(c) => &c.bucket,
            ArchiveConfig::Gcs(c) => &c.bucket,
        }
    }

    /// Short backend label that prefixes every archive error message. Which
    /// store a write or finalize failed against is the first thing an
    /// operator needs, and it is not otherwise recoverable from the message.
    pub fn kind(&self) -> &'static str {
        match self {
            ArchiveConfig::S3(_) => "s3",
            ArchiveConfig::Gcs(_) => "gcs",
        }
    }
}

/// How to write rows into BigQuery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BigQueryWriteMethod {
    /// `tabledata.insertAll` — a plain JSON POST over the REST API. The
    /// default: proven, no extra dependencies, but the older/lower-throughput
    /// path (and it bills, unlike the free Storage Write API).
    #[default]
    InsertAll,
    /// The BigQuery Storage Write API (gRPC, protobuf) — modern, free, and
    /// higher-throughput. Opt-in: rows are encoded to protobuf and appended to
    /// the table's `_default` stream. See `sink::bigquery_proto`.
    StorageWrite,
}

/// Where to write to, when the destination is Google BigQuery.
#[derive(Debug, Clone)]
pub struct BigQueryDestConfig {
    /// GCP project ID. If `None`, resolved from the credentials (both ADC and
    /// service-account key files normally embed/resolve a project ID).
    pub project_id: Option<String>,
    /// Path to a service-account JSON key file. If `None`, falls back to
    /// Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`,
    /// `GOOGLE_APPLICATION_CREDENTIALS_JSON`, the metadata server, or the
    /// gcloud CLI's well-known ADC file).
    pub credentials_file: Option<String>,
    /// Inline service-account JSON key contents (an alternative to writing a
    /// file — e.g. loaded straight from a secrets manager). Takes precedence
    /// over `credentials_file` when both are set.
    pub credentials_json: Option<String>,
    /// Destination dataset (BigQuery's equivalent of ClickHouse's `database`).
    /// `dest_table` names a bare table within it.
    pub dataset_id: String,
    /// How rows are written into BigQuery (default `InsertAll`). Only meaningful
    /// when BigQuery is the destination; ignored when it's the source.
    pub write_method: BigQueryWriteMethod,
    /// Optional: also archive every synced batch as Parquet into cloud object
    /// storage, exactly as for a ClickHouse destination. Independent of
    /// BigQuery's own snapshots and time travel; `None` (default) disables it
    /// and leaves the BigQuery write path untouched.
    pub archive: Option<ArchiveConfig>,
}

/// Compression of the part files a CSV destination writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CsvCompression {
    /// Plain `.csv` files.
    #[default]
    None,
    /// One gzip member per part, `.csv.gz`.
    Gzip,
}

impl CsvCompression {
    /// How the manifest and error messages name it: `None` or `"gzip"`, as
    /// the Python descriptor takes it.
    pub fn label(&self) -> Option<&'static str> {
        match self {
            CsvCompression::None => None,
            CsvCompression::Gzip => Some("gzip"),
        }
    }
}

/// Where to write to, when the destination is CSV files on a local path
/// (new in 0.21.0). Each table is a folder, `<path>/<dest_table>/`, holding one
/// or more part files and a `_quickhouse_manifest.json`; see
/// [`crate::sink::csv`] for the layout, the format and the swap.
#[derive(Debug, Clone)]
pub struct CsvDestConfig {
    /// The root folder. Created on the first write when it doesn't exist.
    pub path: std::path::PathBuf,
    /// The field delimiter: one ASCII character other than `"`, CR or LF.
    pub delimiter: u8,
    /// Write the column names as the first row of every part.
    pub header: bool,
    pub compression: CsvCompression,
    /// A part file closes and the next one opens after this many rows, so a
    /// large table never becomes one huge file. At least 1.
    pub max_rows_per_file: u64,
}

/// Which destination engine to write to. Mirrors [`SourceConfig`]. `sync.rs`
/// builds the matching [`crate::sink::Sink`] from this and dispatches DDL,
/// inserts, atomic full-refresh swap, and incremental watermark state through
/// it uniformly regardless of which destination is chosen.
#[derive(Debug, Clone)]
pub enum DestinationConfig {
    ClickHouse(ClickHouseConfig),
    BigQuery(BigQueryDestConfig),
    Csv(CsvDestConfig),
    /// Arrow record batches in memory (0.23.0): what `quickhouse.read`
    /// reads into. See [`crate::sink::memory`].
    Memory(MemoryDestConfig),
}

/// Where to write to, when the destination is memory (new in 0.23.0): a
/// [`crate::sink::memory::MemoryStore`] the caller keeps a handle on, to take
/// the table out once the transfer returns. Full refresh only. See
/// [`crate::read_blocking`].
#[derive(Debug, Clone, Default)]
pub struct MemoryDestConfig {
    pub store: std::sync::Arc<crate::sink::memory::MemoryStore>,
}

impl DestinationConfig {
    /// A short label identifying the destination, used in log lines.
    pub fn kind(&self) -> &'static str {
        match self {
            DestinationConfig::ClickHouse(_) => "clickhouse",
            DestinationConfig::BigQuery(_) => "bigquery",
            DestinationConfig::Csv(_) => "csv",
            DestinationConfig::Memory(_) => "memory",
        }
    }

    pub fn dest_kind(&self) -> DestKind {
        match self {
            DestinationConfig::ClickHouse(_) => DestKind::ClickHouse,
            DestinationConfig::BigQuery(_) => DestKind::BigQuery,
            DestinationConfig::Csv(_) => DestKind::Csv,
            DestinationConfig::Memory(_) => DestKind::Memory,
        }
    }

    /// The optional Parquet data-lake archive, whichever destination this is.
    /// Both database destinations archive identically, so `sync.rs` reads it
    /// through here rather than matching on the variant. A CSV destination
    /// takes no archive: it is files already. Nor does an in-memory read.
    pub fn archive(&self) -> Option<&ArchiveConfig> {
        match self {
            DestinationConfig::ClickHouse(c) => c.archive.as_ref(),
            DestinationConfig::BigQuery(c) => c.archive.as_ref(),
            DestinationConfig::Csv(_) | DestinationConfig::Memory(_) => None,
        }
    }
}

/// Which destination engine a transfer targets — a light discriminant threaded
/// into [`crate::transform::plan`] for destination-aware type decisions (e.g.
/// promoting a `NUMERIC`-overridden column to `Decimal128` only for BigQuery)
/// without carrying the whole [`DestinationConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DestKind {
    ClickHouse,
    BigQuery,
    /// CSV files (0.21.0). Every column can be empty, so the plan makes none
    /// NOT NULL, and there are no column types to keep.
    Csv,
    /// Arrow record batches in memory (0.23.0), for `quickhouse.read`. The
    /// columns keep the source's nullability and Arrow types, and a read's
    /// table is created fresh every time, so there are no column types to
    /// keep either.
    Memory,
}

/// Full-refresh reloads everything; Incremental upserts rows past a watermark;
/// Append inserts rows past a watermark WITHOUT merge/dedup (a bronze-landing
/// write — the caller de-duplicates downstream). Append is supported for HTTP
/// API and DataFrame sources into any destination, and for database sources
/// into a CSV destination, which can't upsert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Full,
    Incremental,
    Append,
}

impl SyncMode {
    /// Whether a run in this mode reads past a saved cursor and saves a new
    /// one: incremental and append. A full refresh reads everything.
    pub fn keeps_cursor(self) -> bool {
        matches!(self, SyncMode::Incremental | SyncMode::Append)
    }
}

/// How to seed the incremental cursor on the **first** run for a state
/// identity (i.e. when `_quickhouse_state` has no row yet). Once a real
/// watermark has been persisted this is ignored, so it self-retires after the
/// first successful run — a safe no-op thereafter.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WatermarkSeed {
    /// First run reads the whole table (today's behavior).
    #[default]
    None,
    /// First run reads only rows past this explicit watermark floor.
    Value(String),
    /// First run seeds the cursor to the source's current MAX(watermark),
    /// reading (almost) nothing — for when the destination already holds
    /// complete data from a prior/legacy pipeline and a full first pull would
    /// be a doomed waste. Replaces the manual `INSERT INTO _quickhouse_state`
    /// hack.
    CurrentMax,
}

/// One table transfer.
#[derive(Debug, Clone)]
pub struct TransferConfig {
    /// Source table (schema-qualified allowed). When `source_query` is set too,
    /// schema and data come from the query, and the table is used only for the
    /// probes a filter would distort: a windowed read's key bounds, the check
    /// of a cursor that is ahead of the query's `MAX(watermark)`, and that
    /// `MAX` itself when it is too costly through the query, which then bounds
    /// the read while the cursor is the largest watermark read.
    pub source_table: Option<String>,
    /// Custom SELECT to read from instead of a whole table.
    pub source_query: Option<String>,
    /// Destination table name (a bare name within the ClickHouse `database` or
    /// BigQuery `dataset_id`).
    pub dest_table: String,
    /// Stable identity for the persisted incremental cursor in
    /// `_quickhouse_state`. `None` (default) derives it from `source_table`,
    /// else the `source_query` text (byte-identical to pre-`state_key`
    /// behavior — so existing state is never orphaned). Set it to (a) keep the
    /// cursor stable when you edit a `source_query`'s WHERE/SELECT (whose text
    /// would otherwise change the derived key and silently reset the cursor),
    /// and (b) give two syncs that share a `dest_table` but track different
    /// `watermark` columns distinct cursors (which otherwise collide on one
    /// state row). See [`TransferConfig::effective_state_key`].
    pub state_key: Option<String>,

    pub mode: SyncMode,

    /// Column used for the incremental high-water mark (required for Incremental).
    /// `WHERE watermark > x` never matches a NULL value, so if this column is
    /// nullable, rows with a NULL watermark are silently excluded from every
    /// incremental run, forever (the transfer still reports success). A
    /// Postgres/MySQL source warns once per run (with the count) when this is
    /// detected — see `sync::warn_on_null_watermark`.
    pub watermark: Option<String>,
    /// Postgres/MySQL only: a raw SQL expression used in place of `watermark`
    /// when building the incremental filter and the boundary-max probe (the
    /// projected `watermark` output is left untouched). `None` (default) uses
    /// `watermark` itself, byte-identical to before.
    ///
    /// **Why this exists.** With `source_query`, the generated read is `SELECT
    /// ... FROM (<source_query>) AS _src WHERE <watermark> > $1` — an outer
    /// wrapper around whatever `source_query` projects. If `source_query`
    /// computes `watermark` from an expression (a cast, a timezone shift, a
    /// concatenation — anything other than a bare pass-through of an indexed
    /// base-table column), the filter binds to that *computed* value, not the
    /// underlying column, so no index on the base table can serve it — a full
    /// scan on every incremental run regardless of table size. Have
    /// `source_query` additionally project the raw, indexed column under a
    /// second name (e.g. `write_date AS write_date_raw`) and set
    /// `watermark_source_expr="write_date_raw"`: the filter and probe then
    /// bind to that bare pass-through column (which Postgres/MySQL can push
    /// down to the index), while `watermark`'s own projection keeps emitting
    /// the transformed value used everywhere else (DDL, dest column, persisted
    /// cursor comparison domain).
    pub watermark_source_expr: Option<String>,
    /// Widen the tracked watermark's lower bound by this many seconds before
    /// filtering, so a run re-includes a trailing window of already-synced
    /// rows (catches late-arriving/edited rows that don't monotonically bump
    /// the watermark). `0` disables this (default; byte-identical to the
    /// pre-lookback filter). Requires `key` or `order_by` to be set (relies
    /// on the destination's upsert/dedup to replace the overlap rather than
    /// duplicate them) and a `watermark` column that resolves to a date or
    /// timestamp type.
    pub lookback_seconds: u64,
    /// The integer counterpart of [`Self::lookback_seconds`]: widen the
    /// tracked watermark's lower bound by this many ids, so a run re-reads
    /// rows whose id is up to `lookback_ids` below the cursor. Catches rows
    /// whose id was handed out before the cursor (an auto-increment, a
    /// sequence) but whose transaction committed after the run that set it
    /// read past them. `0` disables this (default). The bound saturates at the
    /// column type's minimum rather than overflowing. Same requirements as
    /// `lookback_seconds` (incremental mode, `key` or `order_by` set), but the
    /// `watermark` column must resolve to an integer type, and the two
    /// lookbacks are mutually exclusive. New in 0.23.0.
    pub lookback_ids: u64,
    /// How to seed the incremental cursor on the first run for this state
    /// identity (default [`WatermarkSeed::None`] = read the whole table, as
    /// before). Only meaningful in incremental mode; ignored once a real
    /// watermark has been persisted. See [`WatermarkSeed`].
    pub seed_watermark: WatermarkSeed,
    /// Whether a successful incremental run persists (advances) the watermark.
    /// `true` (default) is today's behavior. Set `false` to read+merge a
    /// window WITHOUT moving the scheduled cursor — the primitive a bounded
    /// backfill needs so it doesn't rewind the regular schedule. Incremental
    /// mode only.
    pub advance_watermark: bool,
    /// Business/dedup key, named as the destination column (after `rename`).
    /// ClickHouse: contributes to `ORDER BY` when no explicit `order_by` is
    /// given. BigQuery: contributes to `Clustering` alongside `order_by` (see
    /// its docs) — BigQuery has no dedicated key concept.
    pub key: Vec<String>,

    // ---- DDL / auto-create ----
    pub create_if_missing: bool,
    /// ClickHouse engine, e.g. `MergeTree` or `ReplacingMergeTree`. Ignored
    /// for a BigQuery destination (no engine concept there).
    /// When `None`, chosen by mode (Full -> MergeTree, Incremental -> ReplacingMergeTree).
    pub engine: Option<String>,
    /// ClickHouse: `ORDER BY` columns for generated DDL (falls back to `key`
    /// if empty). BigQuery: combined with `key` into `Clustering.fields` (at
    /// most 4 columns total — a clear config error if more are given, not a
    /// silent truncation). `order_by` leads, except in incremental mode, where
    /// `key` does: the `MERGE`'s key bound prunes only when the key leads the
    /// clustering.
    pub order_by: Vec<String>,
    /// ClickHouse: a `PARTITION BY` SQL expression (e.g. `toYYYYMM(date)`).
    /// BigQuery: must instead be a bare `DATE`/`TIMESTAMP`/`DATETIME` column
    /// name (BigQuery's time partitioning takes a column, not an expression)
    /// — mapped to `TimePartitioning`; a clear error if the name doesn't
    /// resolve to one of those types.
    pub partition_by: Option<String>,
    pub primary_key: Vec<String>,
    /// BigQuery-destination incremental only: prune the `MERGE`'s destination
    /// scan to the staging batch's range on this column, so BigQuery reads only
    /// the touched partitions instead of full-scanning the (possibly huge)
    /// destination table on every merge. `None` (default) full-scans, as before.
    ///
    /// **Correctness contract — read before setting.** This is ONLY safe when
    /// the named column is IMMUTABLE for a given merge `key` (its value never
    /// changes across updates to the same row), and it should be the table's
    /// partition column. A `create_date`/inserted-at column is safe: a row's
    /// value stays put, so the existing target row always lives in the
    /// partition the staging row implies. A `write_date`/updated-at column is
    /// **NOT** safe: an updated row's new `write_date` points at a different
    /// partition than where the old row lives, so pruning would miss it, fall
    /// through to `WHEN NOT MATCHED`, and INSERT A DUPLICATE KEY instead of
    /// updating. (This is the historical `merge_query_filter` duplicate-id bug;
    /// do not "optimize" a mutable partition column into this field.) quickhouse
    /// cannot detect mutability, so this is a deliberate per-table opt-in.
    ///
    /// The bound is expressed as literals resolved from the staging batch before
    /// the statement is built, not as subqueries over staging — see
    /// [`Self::merge_prune_key_range`] for why it has to be, and what that
    /// costs.
    pub merge_prune_partition_by: Option<String>,
    /// BigQuery-destination incremental only: bound the `MERGE`'s destination
    /// scan to the staging batch's `[MIN, MAX]` range on the merge `key` itself.
    /// `true` (default) emits the bound; `false` restores the unbounded
    /// `ON T.key = S.key`.
    ///
    /// **Why this is on by default**, unlike
    /// [`Self::merge_prune_partition_by`]. That knob bounds a *different*
    /// column than the one being joined, which is why it needs an immutability
    /// contract: an updated row whose `write_date` moved lives in a partition
    /// the staging row no longer implies, so pruning misses it and the merge
    /// inserts a duplicate key. Bounding on the join key has no such hazard,
    /// because it is tautological rather than an assumption — a destination row
    /// can only match a staging row by holding that row's exact key value, and
    /// that value is inside the staging batch's own `[MIN, MAX]` by
    /// construction. Nothing matchable can fall outside the bound, so there is
    /// no configuration in which this changes which rows merge; a NULL key is
    /// equally unmatchable with or without it.
    ///
    /// It pays off when `dest` is clustered by the merge key — which is what
    /// quickhouse's own generated DDL does (see [`Self::key`]) — since BigQuery
    /// can then skip whole blocks instead of scanning the full destination on
    /// every run. On an unclustered or differently-clustered table it costs one
    /// small query against the staging table (the probe below) plus a predicate
    /// evaluated during a scan that was happening anyway.
    ///
    /// **How the bound is expressed, and why it matters.** As literals:
    /// quickhouse probes the staging batch's `[MIN, MAX]` per key column, then
    /// pastes the values into the `ON` clause. It cannot be the obvious
    /// `BETWEEN (SELECT MIN(k) FROM staging) AND (SELECT MAX(k) FROM staging)`,
    /// because BigQuery rejects a subquery referencing a table inside a join
    /// predicate — `Unsupported subquery with table in join predicate` — while
    /// it *analyses* the statement, which means for every batch including an
    /// empty one. 0.14.0 shipped that form and every BigQuery `MERGE` failed;
    /// see the 0.14.1 changelog entry. BigQuery renders the literals itself
    /// (`FORMAT('%T', …)`), so quickhouse formats no types by hand and the
    /// `MIN`/`MAX` that picks a bound is evaluated by the same engine, over the
    /// same table, as the `BETWEEN` that uses it.
    ///
    /// An empty batch leaves `MIN`/`MAX` NULL, so no bound is emitted at all —
    /// always safe, since an absent bound only widens the scan.
    ///
    /// Ignored when [`Self::delete_stale_in_window`] is set: that feature's
    /// `WHEN NOT MATCHED BY SOURCE` clause deletes destination rows the source
    /// pull no longer has, and it can only see rows the `ON` clause admits — so
    /// a key-range bound there would quietly narrow "replace this window" to
    /// "replace this key range", leaving deleted-at-source rows outside the
    /// batch's key span alive. Those transfers keep the partition-scoped bound
    /// they already required.
    pub merge_prune_key_range: bool,
    /// BigQuery-destination incremental only: when the staging batch holds at
    /// most this many distinct merge-key values, bound the `MERGE`'s
    /// destination scan to that exact key *list* (`T.k IN (v1, v2, …)`) instead
    /// of the `[MIN, MAX]` range of [`Self::merge_prune_key_range`]. `0`
    /// (default) disables it and keeps the range bound alone.
    ///
    /// **Why a list, when a range is already emitted.** Both are the same
    /// tautology — a destination row can only match a key the batch contains —
    /// so neither needs an immutability contract and neither can change which
    /// rows merge. They differ entirely in how well they *bind*. A range bound
    /// prunes in proportion to how tightly the changed keys cluster: on a
    /// table whose rows are only ever appended, the delta sits at the top of
    /// the key space and `[MIN, MAX]` is narrow. On a table whose rows are
    /// updated after insert — a user profile, an order status, a voucher
    /// redemption — the changed keys are scattered across the whole key space,
    /// `[MIN, MAX]` covers nearly the entire table, and the prune is correct
    /// and useless at the same time. A key list does not degrade that way: it
    /// names exactly the keys in the batch, and BigQuery prunes an `IN` list
    /// against a clustered table as well as it prunes a range.
    ///
    /// **What it costs.** One extra query over the staging table per merge, to
    /// read up to `merge_prune_key_list_max + 1` distinct key values. If the
    /// batch turns out to hold more distinct keys than the limit, the list is
    /// abandoned and the run falls back to the range bound — so the ceiling is
    /// a real ceiling on statement size, not just a hint. Set it to a few
    /// thousand: large enough to cover a normal incremental delta, small
    /// enough that the generated `IN` list stays a sane statement.
    ///
    /// **Applies only to a single-column `key`.** A composite key would need
    /// an `IN UNNEST([STRUCT(…), …])` form whose pruning behaviour is not the
    /// same; those transfers keep the per-column range bound.
    ///
    /// Ignored — like [`Self::merge_prune_key_range`] — when
    /// [`Self::delete_stale_in_window`] is set, for the same reason: narrowing
    /// the `ON` clause would strand deleted-at-source rows outside the batch's
    /// keys.
    pub merge_prune_key_list_max: usize,
    /// Incremental only: additionally `DELETE` destination rows *inside the
    /// merged window* that are absent from the source pull, giving "replace
    /// this window" semantics and making a NULL merge key self-correct (net
    /// replace) instead of duplicating on re-runs. This is the only way an
    /// ordinary sync converges with a source that hard-deletes rows.
    ///
    /// **Requires `merge_prune_partition_by`** (a hard config error otherwise):
    /// the DELETE is scoped to that immutable column's `[MIN, MAX]` range in the
    /// staging batch — the SAME bound the prune uses. Without a window bound
    /// the delete would remove the ENTIRE destination history outside the
    /// delta, so it is never allowed unscoped. `false` (default) keeps the
    /// insert-or-update-only merge.
    ///
    /// **Requires `watermark` to be that same column** (a hard config error
    /// otherwise, as is a `watermark_source_expr`): the delete takes every row
    /// in the window the batch doesn't hold, so the batch must hold every
    /// source row in it. A read filtered on the window column does — it
    /// returns every row past `cursor - lookback_seconds` there. A read
    /// filtered on an update watermark like `write_date` holds only the rows
    /// that changed, and the delete would take the unchanged rows between
    /// them, which the source still has (#34). The safe set-up: `watermark`
    /// set to the window column, a `lookback_seconds` that covers how long a
    /// row can still change or be deleted, and a `state_key` of its own. A
    /// DataFrame source is exempt, since nothing filters it: the frame must
    /// hold the whole window itself.
    ///
    /// **How each destination performs it.**
    /// - BigQuery: a `WHEN NOT MATCHED BY SOURCE AND <window>` clause inside
    ///   the same `MERGE`, so it is atomic with the upsert. BigQuery reports
    ///   one combined affected-row count for the statement, so
    ///   [`TransferResult::rows_deleted`] stays `0` here.
    /// - ClickHouse: a lightweight `DELETE FROM dest WHERE <window> AND key
    ///   NOT IN (SELECT key FROM staging)`, run just before the staged rows are
    ///   promoted. This forces the run to stage (ClickHouse incremental
    ///   otherwise inserts directly), because the delete needs a materialised
    ///   batch to subtract from. Not atomic with the insert: a reader between
    ///   the two statements sees the window with stale rows already removed and
    ///   the new ones not yet in. `rows_deleted` reports the exact count.
    ///
    /// To *measure* drift against a source without repairing it — including
    /// outside any sync — see [`crate::reconcile::reconcile_keys`].
    pub delete_stale_in_window: bool,

    /// Full-refresh only: allow the swap even when it would leave the
    /// destination with FEWER rows than it had before.
    ///
    /// `mode="full"` replaces the destination wholesale — ClickHouse
    /// `EXCHANGE TABLES`, BigQuery `TRUNCATE` + `INSERT ... SELECT`. **Neither
    /// is partition-aware.** A run that reads one partition's worth of data and
    /// swaps it in therefore destroys every *other* partition, atomically and
    /// with no error. That is not an API-source quirk: a Postgres full refresh
    /// scoped to one month, swapped into a monthly-partitioned destination,
    /// loses the other eleven months by exactly the same code path.
    ///
    /// `false` (the default) turns that into a hard error *before* the swap
    /// runs. Set `true` only when a full refresh is genuinely expected to
    /// shrink the destination — i.e. the source really did lose rows. To add
    /// to a destination rather than replace it, use `mode="incremental"` with
    /// `key=`, or `mode="append"`.
    pub allow_full_refresh_shrink: bool,

    // ---- parallelism / batching ----
    /// How many partitions read concurrently. `0` means "derive from the host"
    /// — [`crate::host::available_cpus`], which already reflects a container's
    /// CPU quota rather than the whole machine's core count. Resolved in
    /// [`Self::normalize`], so everything downstream sees a concrete number.
    ///
    /// Note this is a ceiling on *available* fan-out, not a promise of it: the
    /// read must also be partitionable for it to matter at all (see
    /// [`Self::partition_source_expr`], without which a `source_query` transfer
    /// runs single-stream no matter what this says).
    pub parallelism: usize,
    /// `true` when `parallelism` was `0` and [`Self::normalize`] derived it
    /// from the host, rather than the caller asking for a number. A derived
    /// fan-out that can't happen is no surprise, so
    /// [`WarningKind::ParallelismInert`] is raised only for an asked-for one.
    pub parallelism_derived: bool,
    /// Per-batch granularity: flush a RecordBatch once it reaches this many
    /// rows. Controls how big each individual insert is (a throughput/overhead
    /// knob), NOT the overall memory ceiling — that's `max_memory_bytes`.
    pub batch_rows: usize,
    /// Per-batch granularity: also flush once a batch's accumulated (estimated)
    /// source bytes reach this many, even if `batch_rows` hasn't been hit yet,
    /// so a single batch of wide rows doesn't grow unbounded. `0` disables this
    /// per-batch byte cap (row count alone decides batch size). This bounds one
    /// *batch*; the total in-flight memory across all partitions and in-flight
    /// inserts is bounded separately by `max_memory_bytes`.
    pub batch_bytes: usize,
    /// Size `max_memory_bytes` as this fraction of the memory this process is
    /// actually allowed to use, instead of as an absolute byte count. `0.0`
    /// (default) keeps `max_memory_bytes` as given. Values above `1.0` are
    /// clamped.
    ///
    /// **Why a fraction is the better unit.** An absolute ceiling can't know how
    /// many peers it has. Four containers capped at 4 GiB each on one 16 GiB VM
    /// all want a different number from one container that owns the whole box,
    /// and only the container itself knows which it is. Resolved against the
    /// cgroup limit where there is one (so it reads *this* container's share,
    /// not the host's total), falling back to total system memory. If the host
    /// won't say — notably on non-Linux — `max_memory_bytes` is left exactly as
    /// configured, so a fraction never silently becomes "unbounded".
    ///
    /// Suggested starting point: `0.25`. The pipeline's measured peak RSS is
    /// ~100 MB at default batch sizes, so the ceiling normally has plenty of
    /// headroom; its job is to bound the pathological case, not the usual one.
    pub max_memory_fraction: f64,
    /// Target size of one insert to the destination, in bytes of real Arrow
    /// memory (measured the same way `batch_bytes` and `max_memory_bytes` are —
    /// not post-compression wire size). Decoded batches accumulate until they
    /// reach this, then go out as a single insert. `0` disables coalescing
    /// entirely: one insert per decoded batch, the pre-0.14 behavior.
    ///
    /// **Why this is separate from `batch_bytes`.** `batch_bytes` is decode
    /// granularity — how much Arrow to build before handing a batch onward — and
    /// that is all it was ever documented to be. But every insert call site
    /// passed exactly one batch, so it silently became the *insert* size too. At
    /// the 4 MiB default, a 19.4M-row table meant 900+ HTTP round-trips and 900+
    /// new ClickHouse parts, when ClickHouse's own guidance is fewer and larger
    /// (10k–100k rows minimum) precisely to hold down part count and the
    /// background merge load it creates — which on ClickHouse Cloud competes
    /// with query memory on the same service.
    ///
    /// Raising this does not raise peak memory: `max_memory_bytes` still bounds
    /// everything decoded-but-not-yet-landed (each buffered batch holds its own
    /// reservation), and the destination serializes its payload incrementally
    /// rather than materializing it, so a larger insert costs a larger *stream*,
    /// not a larger buffer.
    pub insert_bytes: usize,
    /// Hard ceiling on total in-flight Arrow batch memory across the whole
    /// transfer — every partition's decoded-but-not-yet-sent batches plus all
    /// batches currently being uploaded. Enforced against each batch's real
    /// `RecordBatch::get_array_memory_size()`, so it holds regardless of
    /// `parallelism`, row width, or partition skew. When the ceiling is
    /// reached, decoding blocks (backpressure) until in-flight inserts drain.
    /// `0` disables the ceiling (unbounded — memory then scales with
    /// parallelism and batch size, the pre-`max_memory_bytes` behavior).
    pub max_memory_bytes: usize,
    /// Column used to split the table into parallel range partitions.
    /// Defaults to the first `key` column, else the sync falls back to a single stream.
    pub partition_column: Option<String>,
    /// Postgres/MySQL only: a raw SQL expression that resolves the partition
    /// column *inside* a `source_query`, which is what makes range partitioning
    /// possible at all for a custom query. `None` (default) keeps the old
    /// behavior exactly: a `source_query` transfer runs single-stream.
    ///
    /// **Why this exists.** Range partitioning needs two things a bare
    /// `source_table` gives for free: a cheap `MIN`/`MAX` probe to find the key
    /// span, and a per-partition `key >= lo AND key <= hi` predicate an index
    /// can serve. With `source_query` set, the planner had no column it could
    /// trust for either, so it returned a single partition — meaning
    /// `parallelism` was silently inert for every custom-query transfer, however
    /// large. Since a `CAST` (or any other projection fix-up) can only live in
    /// `source_query`, that covered essentially every non-trivial table.
    ///
    /// Set this to the name `source_query` projects the raw, indexed key column
    /// under (e.g. `id AS id_raw` -> `partition_source_expr="id_raw"`). The
    /// planner then probes `SELECT MIN(<expr>), MAX(<expr>) FROM (<source_query>)
    /// AS _src` and builds its range predicates over `<expr>`, so both bind to a
    /// bare pass-through column the source can push down to the index — exactly
    /// the arrangement [`Self::watermark_source_expr`] establishes for the
    /// incremental filter. It may name the same column as `partition_column`
    /// when `source_query` passes that column through unchanged.
    ///
    /// **Two costs to know.** (1) The `MIN`/`MAX` probe now runs against the
    /// wrapped query, not a base table. A single-table `source_query` flattens
    /// and still resolves via index, but a query with joins or aggregation pays
    /// for one extra evaluation per run. (2) Unlike the implicit base-table path
    /// — which degrades quietly to one stream when the key isn't range-able —
    /// an expression set here that is missing or non-integer is a hard error,
    /// not a silent fallback: you asked for fan-out explicitly, so failing to
    /// deliver it silently would just recreate the bug this field fixes.
    pub partition_source_expr: Option<String>,
    /// Optional cap on how many source rows are pulled **per second**, summed
    /// across all parallel partitions (a global limiter, not per-connection).
    /// Deliberately paces the read so a small/production database isn't
    /// hammered by a bulk export: after each batch is read, the reader sleeps
    /// long enough to hold the aggregate rate at this ceiling, which — because
    /// `COPY TO STDOUT` streams only as fast as the client consumes — makes the
    /// server-side scan itself back off (TCP backpressure), not just the
    /// client. `None` (default) reads as fast as possible. Applies to the
    /// PostgreSQL and MySQL sources; ignored for a BigQuery source (its read
    /// path is a managed, separately-metered API).
    pub read_max_rows_per_sec: Option<u64>,
    /// Fail the transfer when **no source rows arrive** for this many seconds.
    /// `0` (default) disables it.
    ///
    /// **This is the knob that `statement_timeout_secs` is not.** A source-side
    /// `statement_timeout` looks like a cap on query duration, but quickhouse
    /// streams the source result set straight into the destination, so the
    /// source statement's cursor stays open for the *entire* transfer. That
    /// makes `statement_timeout_secs` a ceiling on read + decode + destination
    /// write + backpressure — a source query that takes 0.6 seconds server-side
    /// still trips it when the *destination* is throttling, and it reports the
    /// failure as a source error (`57014 canceling statement due to statement
    /// timeout`), pointing an operator at a query and an index that are fine.
    /// Worse, retries cannot rescue it: every attempt restarts from zero
    /// against the same ceiling, so a table that crosses the line fails every
    /// attempt, on a condition that has nothing to do with the source.
    ///
    /// This timer measures only the awaits on the source stream itself,
    /// including the wait for a statement's first row (#41), which PostgreSQL,
    /// MySQL and ClickHouse hold back until the statement produces it. Time
    /// spent decoding, inserting, or blocked on the memory budget does not
    /// count toward it, so a slow destination never trips it — which is what
    /// makes it safe to set tightly. A genuinely hung source does trip it,
    /// which is the condition an operator actually wants to detect.
    ///
    /// The resulting error is classified transient, so `retry_max_attempts`
    /// retries the whole transfer.
    ///
    /// Applies to the PostgreSQL, MySQL and BigQuery source reads. API sources
    /// are paced by their own per-request HTTP timeouts instead.
    ///
    /// Setting this lets `statement_timeout_secs` go back to meaning what its
    /// name says — a guard on the source database against a runaway scan — at
    /// a value sized for the source rather than for the destination's worst day.
    pub read_idle_timeout_secs: u64,

    // ---- 0.5.0 block (kept contiguous; append new fields here) ----
    /// Incremental only: read the source in keyset-ordered chunks of this many
    /// rows, committing the watermark per chunk so a mid-read failure resumes
    /// instead of restarting from the last run's watermark. A destination that
    /// stages incremental loads (BigQuery) merges each chunk through its own
    /// staging table before committing it, one `MERGE` per chunk. `None` (default) = one unbounded read per partition, as
    /// before. Requires a keyset ordering column (see [`Self::keyset_column`])
    /// that is a **unique, NOT NULL integer** — ties or NULLs would silently
    /// skip rows. Chunked mode runs single-stream (range partitioning is off).
    pub chunk_rows: Option<usize>,
    /// `chunk_rows` through a `source_query`: assert that the keyset column is
    /// never NULL where quickhouse can't prove it. A PostgreSQL `source_query`
    /// is proven when the keyset is a plain NOT NULL table column and the plan
    /// has no outer join or grouping sets; a MySQL one carries the flag in its
    /// result metadata. Anything else (a view, a join) needs this. A NULL key
    /// is silently skipped by the cursor, so a wrong assertion loses those
    /// rows. Only with `chunk_rows` and `source_query`.
    pub keyset_not_null: bool,
    /// Max total attempts for the whole transfer when it fails with a
    /// *transient source* error (PostgreSQL hot-standby recovery conflict /
    /// statement cancel; MySQL server-gone-away / lock-wait / deadlock /
    /// interrupted query / `MAX_EXECUTION_TIME`). `1` (default) = no retry,
    /// byte-identical to before. Sink/write-side retries are separate and
    /// always on (see `sink::backoff_delay`).
    ///
    /// Each attempt starts over, so rows a failed attempt already inserted
    /// are inserted again. Into a ClickHouse table whose engine keeps
    /// duplicates (a `MergeTree` other than `ReplacingMergeTree`), an
    /// incremental run with retries therefore writes each attempt to its own
    /// staging table and moves it into the destination with one
    /// `INSERT ... SELECT` at the end, so a failed attempt leaves nothing
    /// behind. Elsewhere a retry that follows a partial write raises
    /// [`WarningKind::RetriedAfterPartialWrite`] and counts the rows in
    /// [`TransferResult::rows_written_failed_attempts`].
    pub retry_max_attempts: u32,
    /// Warning kinds that fail the run instead of being returned on
    /// [`TransferResult::warnings`]. Checked inside the transfer, before each
    /// step that makes anything permanent: before a full refresh's swap,
    /// before an incremental run's `MERGE` or insert-select, before its cursor
    /// is saved, and before each `chunk_rows` chunk is committed. A run stopped
    /// before its `MERGE` or swap leaves the destination untouched; one that
    /// inserts straight into the destination (ClickHouse incremental) has
    /// written its rows, but doesn't save the cursor, so the next run reads the
    /// same range again once the cause is fixed. Raising on a kind after
    /// `sync()` returns can't do that: the cursor is saved by then, and a
    /// retry starts past the rows the warning was about. Empty (default):
    /// nothing is fatal.
    pub fail_on_warnings: Vec<WarningKind>,
    /// Skip a setup-phase watermark probe when the planner estimates it will
    /// cost more than this. `0` disables the gate, running every probe
    /// unconditionally as before.
    ///
    /// **What this protects against.** An incremental run probes the watermark
    /// column before any data moves: `MAX(watermark)` for the snapshot bound,
    /// and on a nullable column `count(*) WHERE watermark IS NULL` for the
    /// completeness check. Served by an index they are trivial; unserved they
    /// are full sequential scans of the whole table, on every scheduled run.
    /// Measured on a 14.9 GB Odoo table whose watermark has no index: 56.65s
    /// and 57.19s respectively, against planner costs of 2.07 and 0.65 for the
    /// same probes on an indexed column. On a hot standby they are worse than
    /// slow — three of six measured runs were cancelled outright by
    /// `max_standby_streaming_delay` (`SQLSTATE 40001`), which ends the
    /// transfer.
    ///
    /// **Why a planner estimate rather than an index lookup.** Reading
    /// `pg_index` cannot see through a `source_query` — there is no base table
    /// to look up — so the check would be inert for exactly the non-trivial
    /// transfers that need it. `EXPLAIN` (never `ANALYZE`, so nothing is
    /// executed) plans the real query and reports what will actually happen.
    ///
    /// The default sits between the two regimes measured on real hardware:
    /// indexed probes cost 0.65–8.49, unindexed ones 1.6M–11.2M. Cost units are
    /// each engine's own and are not comparable between them, nor to wall-clock
    /// time; the value is chosen to separate those measured populations, not to
    /// mean anything absolute.
    pub probe_max_cost: f64,
    /// Ceiling on the width, in key units, of a **windowed read** — the sweep
    /// used when the read's own filter is a sequential scan. `None` uses
    /// [`crate::source::DEFAULT_READ_WINDOW_ROWS`].
    ///
    /// This is a runaway guard, not the governor: the sweep starts well below
    /// it and [`Self::window_target_secs`] decides the width in practice.
    ///
    /// **What this is for.** On a hot standby, any read longer than
    /// `max_standby_streaming_delay` is cancelled with `SQLSTATE 40001`, and
    /// retrying cannot converge: every attempt restarts the same scan against
    /// the same window. Measured on a real replica with a 30s tolerance, reads
    /// of this shape took 75-162s and several never completed in three
    /// attempts.
    ///
    /// A window bounds the **key range examined** (`key > lo AND key <= hi`),
    /// not the rows returned. With an index on the key, the work is
    /// proportional to the range whatever the rest of the WHERE selects — so
    /// each read's duration is predictable, which is what lets it finish inside
    /// the tolerance. A window cancelled anyway is retried at half the width,
    /// down to a floor, so the sweep reaches a size that fits instead of
    /// re-running a doomed scan.
    ///
    /// Note this is *not* `chunk_rows`, which bounds by `ORDER BY key LIMIT n`
    /// — that bounds matching rows *found*, and is unbounded work when the
    /// other predicates are selective and unindexed.
    ///
    /// Windowing activates automatically from the planner-cost probe (see
    /// [`Self::probe_max_cost`]), or on request (see [`Self::windowed`]); this
    /// only sizes it. The whole key space is still swept, so the total work is
    /// unchanged — the gain is that the run completes rather than being
    /// cancelled.
    pub read_window_rows: Option<u64>,

    /// What one **windowed read** should take, in seconds. `None` uses
    /// [`crate::source::DEFAULT_WINDOW_TARGET_SECS`].
    ///
    /// The sweep re-sizes its window after every read to converge here, which
    /// is what keeps each read inside a hot standby's
    /// `max_standby_streaming_delay` without anyone guessing a row count — a
    /// fixed width cannot know how wide the rows are.
    ///
    /// Keep this well under the standby's delay. Window duration is far more
    /// variable than width (measured: p50 3.2s, p90 9.6s, max 82s on one
    /// table), because it depends on how many rows in a key range actually
    /// match. Raising the target buys little — the scan work is fixed, so a
    /// wider window mostly moves the same work around — while shifting the
    /// whole duration distribution, tail included, toward the cancellation
    /// limit. What actually costs time is a cancelled window: its work is
    /// thrown away and redone. Measured, 21 cancellations accounted for ~420s
    /// of a 2603s sweep.
    pub window_target_secs: Option<f64>,
    /// Sweep the read in **bounded key windows** whatever the probes cost.
    /// `false` (default) leaves it to the probes: the sweep switches on by
    /// itself only when `MAX(watermark)` is too costly (see
    /// [`Self::read_window_rows`]).
    ///
    /// **Why this exists.** A read can be long for another reason than an
    /// unindexed watermark. A bounded backfill on an indexed primary key
    /// (`watermark="id"`, `advance_watermark=false`) has a cheap probe, so it
    /// was read in one pass, and on a hot standby a pass that outlives
    /// `max_standby_streaming_delay` is cancelled on every retry, since each
    /// one restarts the same scan. Healing 487M ids of a 924M-row table took
    /// about 974 calls of 500k ids each, and a call of 5M ids was cancelled on
    /// all 10 of its attempts.
    ///
    /// The window key is [`Self::keyset_column`]'s, and it has to be an
    /// integer column the transfer reads untransformed: the run is refused
    /// rather than read in the one pass it asked to avoid. Its bounds are
    /// probed (`MIN`/`MAX`, on `source_table` when it is set) unless
    /// [`Self::window_bounds`] gives them. Incremental mode, PostgreSQL and
    /// MySQL sources only. The sweep is single-stream, so `chunk_rows`,
    /// `partition_source_expr` and an explicit `parallelism` above 1 are
    /// refused rather than silently ignored.
    pub windowed: bool,
    /// The inclusive key range `(lo, hi)` a windowed read sweeps, instead of
    /// probing the window key's `MIN`/`MAX`. Implies [`Self::windowed`].
    ///
    /// The bounds are the range the run reads: a row whose key is outside
    /// them, or NULL, is not read, whatever `source_query` selects. So they
    /// need `advance_watermark=false`, since the cursor a run computes is the
    /// source's `MAX(watermark)`, past rows outside the bounds it never read.
    /// For the same reason they rule out [`Self::delete_stale_in_window`],
    /// whose delete reaches every row in its window the run didn't stage.
    pub window_bounds: Option<(i64, i64)>,
    /// Per-column SQL value transforms applied in the source `SELECT`
    /// (source-column name -> expression, e.g. `"CAST(x AS TEXT)"`,
    /// `"col AT TIME ZONE 'UTC'"`, `"ROUND(amt, 9)"`). Applied over
    /// `source_table=` so range partitioning is preserved (unlike a
    /// `source_query`). Changes the *value*, not the resolved column type —
    /// combine with `type_overrides` if the destination type must change too.
    /// Not supported for a BigQuery source (use `source_query` there).
    pub column_transforms: HashMap<String, String>,
    /// Declares the Arrow decode type a `column_transforms` entry's SQL
    /// actually produces on the wire (source column name -> one of
    /// `"Boolean"`, `"Int16"`, `"Int32"`, `"Int64"`, `"UInt32"`, `"Float32"`,
    /// `"Float64"`, `"Utf8"`, `"Binary"`, `"Date32"`). Requires a matching
    /// `column_transforms` entry for the same column — a config error
    /// otherwise.
    ///
    /// **Why this exists (bug report B6).** `column_transforms`' own doc
    /// says "changes the value, not the resolved type — pair it with
    /// `type_overrides` if the type must change too", but that pairing
    /// doesn't actually work: `type_overrides` only changes the *declared
    /// destination* type string, not what this crate decodes the source's
    /// binary wire data as (still the untransformed source column's own
    /// type). So `column_transforms={"active": "CAST(active AS TEXT)"}`
    /// with `type_overrides={"active": "STRING"}` still decodes the wire
    /// bytes as the original `bool`, corrupting values (or, downstream,
    /// erroring as a bool-vs-STRING proto/type mismatch). Set
    /// `column_transform_types={"active": "Utf8"}` alongside the transform
    /// to fix the decode side too. A datetime or decimal type change should
    /// still go through `type_overrides`, which already carries the extra
    /// timezone/precision info those need and isn't affected by this field.
    pub column_transform_types: HashMap<String, String>,
    /// Opt-in schema evolution: when the source has a column the existing
    /// destination table lacks, `ALTER TABLE ADD COLUMN` (as Nullable) instead
    /// of hard-erroring. `false` (default) preserves today's behavior. Never
    /// drops or retypes a column.
    ///
    /// Full-refresh against an *existing* destination now also needs this to
    /// pick up a genuinely new source column (fixed alongside bug report B4:
    /// full-refresh staging mirrors the destination's actual DDL instead of
    /// silently rebuilding it from `cfg`, so a new column is no longer added
    /// to staging for free the way it used to be — it's evolved in, same as
    /// incremental).
    pub evolve_schema: bool,

    // ---- 0.9.0 block (configurable internal names; defaults preserve prior behavior) ----
    /// Name of quickhouse's internal watermark/chunk-cursor bookkeeping table,
    /// created inside the destination database/dataset. Default
    /// `_quickhouse_state`. Override for teams with table-naming policies (an
    /// incremental cursor persisted under the old name won't be found after a
    /// rename — treat a change as a first run).
    pub state_table_name: String,
    /// Suffix for the per-run staging table name (`{dest}{suffix}_{run_id}`).
    /// Default `_quickhouse_tmp`.
    pub staging_suffix: String,
    /// Client application name announced to the source server — PostgreSQL
    /// `application_name` (visible in `pg_stat_activity`, so a DBA can see/kill
    /// the export). Default `quickhouse`.
    pub application_name: String,

    // ---- transforms ----
    /// Per-column destination type overrides (column name -> the
    /// destination's own type name, e.g. ClickHouse `"Decimal(18, 2)"` or
    /// BigQuery `"NUMERIC"`/`"BIGNUMERIC"`).
    pub type_overrides: HashMap<String, String>,
    /// Source column -> destination column renames.
    pub rename: HashMap<String, String>,
    /// If non-empty, only these source columns are transferred.
    pub include: Vec<String>,
    /// Source columns to drop.
    pub exclude: Vec<String>,
    /// Destination (post-rename) column names to force `NOT NULL` in
    /// generated DDL, regardless of the source's own resolved nullability.
    ///
    /// **Why this exists (bug report B5).** Nullability is otherwise always
    /// taken from the source: a `key`/`order_by`/`primary_key` column is
    /// already forced non-nullable (ClickHouse rejects a nullable sort key
    /// outright), but a column used only in `partition_by`'s expression
    /// (e.g. `toYYYYMM(create_date)`) isn't covered by that check, so if the
    /// source reports it nullable — e.g. every BigQuery column not
    /// explicitly declared `REQUIRED` — the generated `Nullable(...)`
    /// partition key is then rejected by ClickHouse
    /// (`allow_nullable_key` is off by default). List such columns here.
    /// Only affects DDL generated *from scratch* (a table created fresh) —
    /// full-refresh against an *existing* destination now clones its actual
    /// DDL/nullability instead of regenerating it (see `Sink::clone_table_structure`),
    /// so this has nothing to add there.
    pub not_null: Vec<String>,
    /// Set by the Python boundary when the *source* descriptor carried an
    /// `archive`, which is write-path only and therefore dropped. Unlike
    /// every other field here this mirrors no `sync()` kwarg — it exists so
    /// core can raise `WarningKind::IgnoredSourceArchive` through the same
    /// channel as every other warning, rather than the mistake passing in
    /// silence.
    pub source_archive_ignored: bool,
    /// Default destination type for **every** arbitrary-precision decimal
    /// column (PostgreSQL `numeric`, MySQL `DECIMAL`/`NEWDECIMAL`, BigQuery
    /// `NUMERIC`) that has no `type_overrides` entry of its own — e.g.
    /// `"Decimal(38, 9)"`, or `"Float64"` for the historical mapping. `None`
    /// (default) maps a column that declares its precision to that exact
    /// `Decimal(P, S)`, within the limits `transform::declared_decimal_default`
    /// documents, and anything else to `Float64`.
    ///
    /// **Why this exists (bug report B7b).** Those source types are exact
    /// decimals with no `f64` equivalent, so the default mapping round-trips
    /// them through IEEE-754 and reproduces the result: a stored `32.9` can
    /// arrive as `32.89999999999999`. Confirmed in production — 2,457 of
    /// 179,478 sampled rows of one Odoo `numeric` column already carry exactly
    /// this noise, and 7 of 734,047 rows of another.
    ///
    /// Exact decoding was always reachable per column
    /// (`type_overrides={col: "Decimal(P,S)"}`), which is the problem: it has to
    /// be remembered for every affected column in every table, and forgetting it
    /// is silent. Setting this once covers them all.
    ///
    /// A blanket decimal isn't the default because it changes the
    /// *destination column type* of every decimal column at once: against a
    /// table that already exists with a `Float64`/`FLOAT64` column, switching
    /// the decode type to `Decimal128` would mean writing a decimal into a
    /// float column. (The declared-precision default checks the destination
    /// first; this setting doesn't.) Choose the precision and scale deliberately —
    /// a value that doesn't fit is coerced to NULL (counted and warned about,
    /// see `warn_coerced_decimals`), so pick a scale that covers the column's
    /// real range. P > 38 needs `Decimal256`, which isn't supported yet.
    pub numeric_as_decimal: Option<String>,
    /// MySQL only: whether a `tinyint(1)` column is mapped to Boolean
    /// (`Bool`/`BOOL`) rather than a small integer. Default `true`.
    ///
    /// **Why this exists (bug report B8).** MySQL doesn't have a boolean type;
    /// `BOOL` is an alias for `tinyint(1)`, so the *display width* of 1 is the
    /// only signal that a `tinyint` was meant as a flag. That convention holds
    /// for Rails/PHP-style ORMs, and this crate followed it unconditionally —
    /// but it does not hold universally: Odoo, for one, declares genuinely
    /// integer columns as `tinyint(1)`. For those, every non-zero value
    /// (`2`, `3`, `-5`, ...) decoded to `true` and landed as `1`, silently
    /// destroying the distinction between them — a real production incident.
    ///
    /// `type_overrides` can't repair this: it changes only the *declared
    /// destination* type, while the value is already flattened by the Boolean
    /// Arrow builder before that type is relevant. Set this to `false` to
    /// decode such columns as the integers they are (`Int8`, or `UInt8` when
    /// the column is UNSIGNED). Rows that were *already* written as
    /// `true`/`false` keep whatever the destination stored; only future reads
    /// change. When left `true`, any value outside `{0, 1}` is counted and
    /// warned about at the end of the read rather than passing unnoticed.
    pub tinyint1_as_bool: bool,
}

impl TransferConfig {
    pub fn effective_engine(&self) -> String {
        if let Some(e) = &self.engine {
            return e.clone();
        }
        match self.mode {
            // Append never upserts, so a plain MergeTree is the sensible
            // engine for the ClickHouse-DDL path.
            SyncMode::Full | SyncMode::Append => "MergeTree".to_string(),
            SyncMode::Incremental => "ReplacingMergeTree".to_string(),
        }
    }

    /// Clear fields that a given mode doesn't use, so the effective config
    /// matches what actually runs. In full-refresh mode the watermark is
    /// meaningless — there's no "since last run" filter and the generated DDL
    /// uses a plain `MergeTree` (not `ReplacingMergeTree(<watermark>)`) — so a
    /// watermark passed alongside `mode="full"` is dropped here, and the
    /// returned `new_watermark` is `None`.
    pub fn normalize(&mut self) {
        // Host-derived tuning, resolved once so every later reader — the
        // partition planner, `buffer_unordered`, `MemoryBudget` — sees a
        // concrete number rather than a sentinel.
        if self.parallelism == 0 {
            self.parallelism_derived = true;
            self.parallelism = crate::host::available_cpus();
            tracing::info!(
                "parallelism derived from the host: {} CPU(s) available",
                self.parallelism
            );
        }
        if let Some(bytes) = crate::host::memory_fraction_bytes(self.max_memory_fraction) {
            tracing::info!(
                "max_memory_bytes derived from the host: {bytes} bytes ({} of the memory limit)",
                self.max_memory_fraction
            );
            self.max_memory_bytes = bytes;
        } else if self.max_memory_fraction > 0.0 {
            tracing::warn!(
                "max_memory_fraction={} was requested but this host's memory limit could not be \
                 determined; keeping max_memory_bytes={}",
                self.max_memory_fraction,
                self.max_memory_bytes
            );
        }
        if self.mode == SyncMode::Full {
            self.watermark = None;
            self.watermark_source_expr = None;
            // The seed only meaningfully floors an incremental cursor; a
            // full refresh has none, so clear it (mirrors `watermark`).
            self.seed_watermark = WatermarkSeed::None;
            // Chunked resumable reads are incremental-only (validate rejects
            // this combo; clearing keeps the effective config honest).
            self.chunk_rows = None;
            self.keyset_not_null = false;
        }
    }

    /// Identity of the persisted watermark row in `_quickhouse_state`.
    /// Overridable via `state_key`; otherwise the source table name, else the
    /// query text (unchanged default — so existing state rows keep matching).
    pub fn effective_state_key(&self) -> String {
        self.state_key
            .clone()
            .or_else(|| self.source_table.clone())
            .or_else(|| self.source_query.clone())
            .unwrap_or_default()
    }

    /// The keyset ordering column for chunked resumable reads: `partition_column`
    /// if set, else the first `key` column. Same resolution the range-partition
    /// planner uses, so chunked and partitioned reads agree on the column.
    pub fn keyset_column(&self) -> Option<String> {
        self.partition_column
            .clone()
            .or_else(|| self.key.first().cloned())
    }

    /// Whether the read is swept in key windows whatever the probes cost:
    /// [`Self::windowed`], or [`Self::window_bounds`], which implies it.
    pub fn windowed_read(&self) -> bool {
        self.windowed || self.window_bounds.is_some()
    }

    /// Which read a `chunk_rows` resume marker belongs to, recorded with it so
    /// that only the same read resumes it. The state key alone can't say:
    /// `state_key` is meant to stay put across query edits, and without one,
    /// reads that set the same `source_table` share theirs. A stable hash
    /// (64-bit FNV-1a, as hex) of what decides the rows a keyset cursor
    /// walks: `source_table`, `source_query`, the keyset column, `watermark`
    /// and `watermark_source_expr`.
    pub fn chunk_read_id(&self) -> String {
        let keyset = self.keyset_column();
        let parts = [
            self.source_table.as_deref(),
            self.source_query.as_deref(),
            keyset.as_deref(),
            self.watermark.as_deref(),
            self.watermark_source_expr.as_deref(),
        ];
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut feed = |bytes: &[u8]| {
            for &b in bytes {
                hash ^= u64::from(b);
                hash = hash.wrapping_mul(0x0100_0000_01b3);
            }
        };
        // Each part is tagged and length-prefixed, so no two different
        // tuples feed the same bytes.
        for part in parts {
            match part {
                None => feed(&[0]),
                Some(s) => {
                    feed(&[1]);
                    feed(&(s.len() as u64).to_le_bytes());
                    feed(s.as_bytes());
                }
            }
        }
        format!("{hash:016x}")
    }

    /// Validation for a DB source (Postgres/MySQL/BigQuery/ClickHouse) —
    /// byte-identical to the original `validate`.
    pub fn validate(&self) -> crate::error::Result<()> {
        self.validate_impl(SourceShape::Db)
    }

    /// Validation for an HTTP API source (CleverTap/AppsFlyer): no
    /// `source_table`/`source_query` is expected (the "what to read" lives on
    /// the source descriptor), and a few DB-only knobs are rejected.
    pub fn validate_api(&self) -> crate::error::Result<()> {
        self.validate_impl(SourceShape::Api)
    }

    /// Validation for an in-memory DataFrame source. Shares the API source's
    /// "no table, no SQL" rules and adds its own: there is no source to
    /// connect to, so nothing about filtering, partitioning, pacing or
    /// resuming applies — and incremental upserts on `key` alone, with no
    /// watermark, because the frame you passed *is* the delta.
    pub fn validate_frame(&self) -> crate::error::Result<()> {
        self.validate_impl(SourceShape::Frame)
    }

    /// The validation for a `shape` source writing into a `dest` destination:
    /// the shape's own rules ([`Self::validate`], [`Self::validate_api`],
    /// [`Self::validate_frame`]), except that a database source may append
    /// into a CSV destination. CSV can't upsert, so append is how it keeps a
    /// cursor (0.21.0). The CSV destination's own option checks are
    /// [`crate::sink::csv::refuse_unsupported_options`].
    pub fn validate_for(&self, shape: SourceShape, dest: DestKind) -> crate::error::Result<()> {
        self.validate_with(shape, dest == DestKind::Csv)
    }

    fn validate_impl(&self, shape: SourceShape) -> crate::error::Result<()> {
        self.validate_with(shape, false)
    }

    fn validate_with(
        &self,
        shape: SourceShape,
        db_append_allowed: bool,
    ) -> crate::error::Result<()> {
        use crate::error::EtlError;
        let noun = shape.label();
        if shape == SourceShape::Db && self.source_table.is_none() && self.source_query.is_none() {
            return Err(EtlError::config(
                "either source_table or source_query must be set",
            ));
        }
        // Everything that is not a database read shares these: there is no SQL
        // for a transform to live in, and no cursor to chunk or widen.
        if shape != SourceShape::Db {
            if !self.column_transforms.is_empty() {
                return Err(EtlError::config(format!(
                    "column_transforms is not supported for {noun} (there is no source SQL for the \
                     expression to live in)"
                )));
            }
            if !self.column_transform_types.is_empty() {
                return Err(EtlError::config(format!(
                    "column_transform_types is not supported for {noun} (it overrides the decode \
                     type for a column_transforms entry, which is itself unsupported here)"
                )));
            }
            if self.chunk_rows.is_some() {
                return Err(EtlError::config(format!(
                    "chunk_rows (keyset resumable reads) is not supported for {noun}"
                )));
            }
            if self.lookback_seconds > 0 {
                return Err(EtlError::config(format!(
                    "lookback_seconds is not supported for {noun}"
                )));
            }
            if self.lookback_ids > 0 {
                return Err(EtlError::config(format!(
                    "lookback_ids is not supported for {noun}"
                )));
            }
            if self.windowed_read() {
                return Err(EtlError::config(format!(
                    "windowed=True and window_bounds (a sweep of key windows) are not supported \
                     for {noun}"
                )));
            }
        }
        // A DataFrame source is exempt: a watermark drives a *resumable read
        // window*, and a frame has no read to resume — the caller already holds
        // every row. Incremental from a frame upserts on `key` instead, which
        // the rule below makes mandatory in its place.
        if matches!(self.mode, SyncMode::Incremental | SyncMode::Append)
            && self.watermark.is_none()
            && shape != SourceShape::Frame
        {
            return Err(EtlError::config(
                "watermark column is required for incremental and append mode (it drives the \
                 resumable date window)",
            ));
        }
        if shape == SourceShape::Frame
            && self.mode == SyncMode::Incremental
            && self.key.is_empty()
            && self.watermark.is_none()
        {
            return Err(EtlError::config(
                "incremental from a DataFrame upserts on key= alone, so key is required: \
                 key=[\"id\"]. There is no watermark to resume from — the frame you passed IS \
                 the delta. (Pass watermark= as well if you want it used as the version column \
                 for dedup ordering.)",
            ));
        }
        if self.lookback_seconds > 0 && self.mode != SyncMode::Incremental {
            return Err(EtlError::config(
                "lookback_seconds only applies to incremental mode",
            ));
        }
        if self.lookback_ids > 0 && self.mode != SyncMode::Incremental {
            return Err(EtlError::config(
                "lookback_ids only applies to incremental mode",
            ));
        }
        if self.lookback_ids > 0 && self.lookback_seconds > 0 {
            return Err(EtlError::config(
                "lookback_ids and lookback_seconds are mutually exclusive: lookback_ids widens \
                 an integer watermark's lower bound by a number of ids, lookback_seconds a date \
                 or timestamp watermark's by a number of seconds, and a watermark is one or the \
                 other. Set the one that matches the watermark column's type",
            ));
        }
        // Append is a bronze-landing write: no merge, no swap. It makes sense
        // wherever the caller already knows the rows are new — an API window,
        // or a frame they just built — and from a database source into a CSV
        // destination, which can't upsert.
        if self.mode == SyncMode::Append && shape == SourceShape::Db && !db_append_allowed {
            return Err(EtlError::config(
                "append mode is currently supported only for HTTP API sources \
                 (CleverTap/AppsFlyer/HttpApi), DataFrame sources, and a database source into \
                 a CSV destination",
            ));
        }
        if shape == SourceShape::Frame {
            self.validate_frame_only()?;
        }
        // seed_watermark / advance_watermark drive the resumable cursor, which
        // both incremental and append use (append inserts instead of merging).
        let cursor_mode = matches!(self.mode, SyncMode::Incremental | SyncMode::Append);
        if self.seed_watermark != WatermarkSeed::None && !cursor_mode {
            return Err(EtlError::config(
                "seed_watermark only applies to incremental or append mode",
            ));
        }
        if !self.advance_watermark && !cursor_mode {
            return Err(EtlError::config(
                "advance_watermark=false only applies to incremental or append mode",
            ));
        }
        if self.lookback_seconds > 0 && self.key.is_empty() && self.order_by.is_empty() {
            return Err(EtlError::config(
                "lookback_seconds requires key or order_by (otherwise the re-synced \
                 overlap window produces duplicate rows instead of an upsert)",
            ));
        }
        if self.lookback_ids > 0 && self.key.is_empty() && self.order_by.is_empty() {
            return Err(EtlError::config(
                "lookback_ids requires key or order_by (otherwise the re-synced overlap \
                 window produces duplicate rows instead of an upsert)",
            ));
        }
        // `parallelism == 0` is no longer an error but the "derive from the
        // host" request; `normalize` turns it into a concrete count before
        // anything reads it. Nothing to validate here.
        if self.max_memory_fraction < 0.0 || self.max_memory_fraction > 1.0 {
            return Err(EtlError::config(
                "max_memory_fraction must be between 0.0 (use max_memory_bytes as given) and 1.0",
            ));
        }
        if self.batch_rows == 0 {
            return Err(EtlError::config("batch_rows must be >= 1"));
        }
        // A non-zero ceiling must at least admit a single batch's worth of
        // rows-ish of memory; guard against pathologically tiny values that
        // would stall every transfer. (0 = unbounded, always allowed.)
        if self.max_memory_bytes != 0 && self.max_memory_bytes < 64 * 1024 {
            return Err(EtlError::config(
                "max_memory_bytes must be 0 (unbounded) or >= 65536",
            ));
        }
        if self.read_max_rows_per_sec == Some(0) {
            return Err(EtlError::config(
                "read_max_rows_per_sec must be None (unlimited) or >= 1",
            ));
        }
        if self.chunk_rows == Some(0) {
            return Err(EtlError::config(
                "chunk_rows must be None (one-shot) or >= 1",
            ));
        }
        if self.chunk_rows.is_some() && self.mode != SyncMode::Incremental {
            return Err(EtlError::config(
                "chunk_rows (keyset resumable reads) only applies to incremental mode",
            ));
        }
        if self.keyset_not_null && (self.chunk_rows.is_none() || self.source_query.is_none()) {
            return Err(EtlError::config(
                "keyset_not_null only applies to chunk_rows with a source_query (with \
                 source_table, quickhouse reads the keyset column's NOT NULL constraint itself)",
            ));
        }
        if self.chunk_rows.is_some() && self.keyset_column().is_none() {
            return Err(EtlError::config(
                "chunk_rows requires a keyset ordering column: set partition_column or key \
                 (it must be a UNIQUE, NOT NULL integer column, or ties silently skip rows)",
            ));
        }
        // A sweep asked for is single-stream, over an integer key, and part of
        // the incremental read: each knob that can't hold is refused here
        // rather than quietly ignored. The key's type is checked once the
        // source's columns are known (`sync::forced_window_key`).
        if self.windowed_read() {
            if self.mode != SyncMode::Incremental {
                return Err(EtlError::config(
                    "windowed=True and window_bounds only apply to incremental mode: the sweep \
                     is part of the incremental read, and a full refresh replaces the whole \
                     destination with what it reads, which window_bounds would cut down to \
                     its range",
                ));
            }
            if self.chunk_rows.is_some() {
                return Err(EtlError::config(
                    "windowed=True and window_bounds are not supported together with \
                     chunk_rows: a chunked read already bounds each statement through its own \
                     keyset loop, which a sweep would bypass. Pick one: chunk_rows resumes \
                     after its last chunk when a run fails, and a sweep halves a window the \
                     source cancels",
                ));
            }
            if self.parallelism > 1 {
                return Err(EtlError::config(format!(
                    "windowed=True and window_bounds read single-stream, one key window after \
                     another, so parallelism={} can't apply: leave it at 0 or set it to 1",
                    self.parallelism
                )));
            }
            if self.partition_source_expr.is_some() {
                return Err(EtlError::config(
                    "windowed=True and window_bounds read single-stream, so \
                     partition_source_expr, which splits a source_query into parallel range \
                     partitions, can't apply: drop it",
                ));
            }
            if self.keyset_column().is_none() {
                return Err(EtlError::config(
                    "windowed=True and window_bounds sweep windows of a key: set \
                     partition_column, or key (an integer column an index serves, such as the \
                     primary key)",
                ));
            }
            if self.read_window_rows == Some(0) {
                return Err(EtlError::config(
                    "read_window_rows=0 turns the windowed read off, so it can't be combined \
                     with windowed=True or window_bounds",
                ));
            }
        }
        if let Some((lo, hi)) = self.window_bounds {
            if lo > hi {
                return Err(EtlError::config(format!(
                    "window_bounds=({lo}, {hi}) is empty: lo can't be greater than hi"
                )));
            }
            if self.advance_watermark {
                return Err(EtlError::config(
                    "window_bounds needs advance_watermark=False: the bounds are the range the \
                     run reads, and the cursor it computes is the source's MAX(watermark), past \
                     every row outside them, which it never read",
                ));
            }
            if self.delete_stale_in_window {
                return Err(EtlError::config(
                    "window_bounds is not supported together with delete_stale_in_window: the \
                     delete removes the destination rows in its window that the run didn't \
                     stage, and a run reads only the rows inside the bounds",
                ));
            }
        }
        if self.delete_stale_in_window {
            if self.mode != SyncMode::Incremental {
                return Err(EtlError::config(
                    "delete_stale_in_window only applies to incremental mode",
                ));
            }
            if self.merge_prune_partition_by.is_none() {
                return Err(EtlError::config(
                    "delete_stale_in_window requires merge_prune_partition_by (the immutable \
                     window column to scope the DELETE); without it, WHEN NOT MATCHED BY SOURCE \
                     would delete the ENTIRE destination history outside the current batch",
                ));
            }
            if self.chunk_rows.is_some() {
                return Err(EtlError::config(
                    "delete_stale_in_window is not supported together with chunk_rows: it \
                     deletes the destination rows in the window that the staged batch doesn't \
                     hold, and each chunk holds only part of the window, so every chunk would \
                     delete the rows the others land",
                ));
            }
            // The same hazard as chunk_rows, from the read itself: the delete
            // needs the batch to hold every source row in its range of the
            // window column. A read filtered on that column does, since it
            // returns every row past `cursor - lookback_seconds` there. One
            // filtered on another column (an update watermark like
            // `write_date`) holds only the rows that changed, and the delete
            // takes the unchanged rows between them, which the source still
            // has: 989 of 1,000 in #34. A frame is exempt: nothing filters it,
            // so the window holds whatever the frame does, which only the
            // caller knows.
            let window = self.merge_prune_partition_by.as_deref().unwrap_or_default();
            if shape != SourceShape::Frame {
                let watermark = self.watermark.as_deref().unwrap_or_default();
                let landed = self.rename.get(watermark).map_or(watermark, String::as_str);
                if landed != window {
                    let renamed = if landed == watermark {
                        String::new()
                    } else {
                        format!(", renamed to '{landed}'")
                    };
                    // The source column that lands as the window column.
                    let wanted = self
                        .rename
                        .iter()
                        .find(|(_, dest)| dest.as_str() == window)
                        .map_or(window, |(source, _)| source.as_str());
                    return Err(EtlError::config(format!(
                        "delete_stale_in_window needs watermark to be the merge_prune_partition_by \
                         column '{window}', not '{watermark}'{renamed}: the delete removes the \
                         destination rows in the staged batch's range of '{window}' that the \
                         batch doesn't hold, and a read filtered on another column holds only \
                         the rows that changed, so it would delete rows the source still has. \
                         Set watermark='{wanted}', a lookback_seconds that covers how long a row \
                         can still change or be deleted, and a state_key of its own (its cursor \
                         is on '{window}', so it can't share one with a sync on another column)"
                    )));
                }
            }
            if self.watermark_source_expr.is_some() {
                return Err(EtlError::config(format!(
                    "delete_stale_in_window is not supported together with watermark_source_expr: \
                     the delete needs the read to return every row past the cursor on the window \
                     column '{window}', and watermark_source_expr filters on an expression \
                     instead, which quickhouse can't tell is that column. Drop it, so the read \
                     filters on '{window}' itself"
                )));
            }
        }
        Ok(())
    }

    /// The knobs that mean nothing when the source is a frame already sitting in
    /// memory. Every one of these would otherwise be silently ignored, which is
    /// the failure mode this crate spends the most effort avoiding — so each
    /// names the knob *and* why it cannot apply.
    ///
    /// Deliberately **not** rejected, and simply ignored instead:
    /// `parallelism` (the read is single-stream, but the *write* side still
    /// fans out through `SendCtx::flush`'s `JoinSet`), `application_name`
    /// (Postgres-only), `tinyint1_as_bool` (MySQL-only) and `batch_rows` (the
    /// frame's own batch boundaries decide). Rejecting those would break a
    /// caller passing one shared kwargs dict to several transfers.
    fn validate_frame_only(&self) -> crate::error::Result<()> {
        use crate::error::EtlError;
        let reject = |msg: &str| -> crate::error::Result<()> { Err(EtlError::config(msg)) };
        if self.source_table.is_some() || self.source_query.is_some() {
            return reject(
                "source_table/source_query do not apply to a DataFrame source: it reads the frame \
                 you passed, not a table or a query. Filter the frame itself before handing it \
                 over.",
            );
        }
        if self.partition_source_expr.is_some() || self.watermark_source_expr.is_some() {
            return reject(
                "partition_source_expr/watermark_source_expr do not apply to a DataFrame source: \
                 there is no source query for an expression to resolve against.",
            );
        }
        if self.partition_column.is_some() {
            return reject(
                "partition_column does not apply to a DataFrame source: the frame is decoded \
                 single-stream from its own Arrow batches, so there is no range to split.",
            );
        }
        if self.read_max_rows_per_sec.is_some() {
            return reject(
                "read_max_rows_per_sec does not apply to a DataFrame source: there is no source \
                 server to be gentle to — the rows are already in memory.",
            );
        }
        if self.read_idle_timeout_secs > 0 {
            return reject(
                "read_idle_timeout_secs does not apply to a DataFrame source: there is no source \
                 stream that can stall.",
            );
        }
        if self.seed_watermark != WatermarkSeed::None || !self.advance_watermark {
            return reject(
                "seed_watermark/advance_watermark do not apply to a DataFrame source: it has no \
                 resumable cursor to seed or advance.",
            );
        }
        if self.retry_max_attempts > 1 {
            return reject(
                "retry_max_attempts does not apply to a DataFrame source: a whole-transfer retry \
                 exists to re-read a source that failed transiently, and there is nothing to \
                 re-read — the bytes are already in memory, so a retry would only redo the DDL. \
                 Destination blips are already retried at the insert layer.",
            );
        }
        Ok(())
    }
}

/// What a [`TransferWarning`] is about. Every variant names a condition
/// quickhouse detects and recovers from on its own — the transfer still
/// succeeds — but which changes what the destination now contains. These used
/// to be `tracing::warn!` lines only, which meant an orchestrator could not act
/// on them: a Dagster asset reported success while a column quietly rotted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WarningKind {
    /// A MySQL `tinyint(1)` value outside `{0, 1}` was flattened to a boolean,
    /// losing the difference between e.g. 2 and 3. See
    /// [`TransferConfig::tinyint1_as_bool`].
    CollapsedBool,
    /// A date/datetime was coerced to NULL: a zero-date, or a year outside
    /// ClickHouse's representable `[1900, 2299]` window. In a column the
    /// destination can't hold NULL in, the row was left out instead
    /// ([`WarningKind::NullKey`], [`WarningKind::NullWatermark`]), or the
    /// column type's default was written ([`WarningKind::NullDefaulted`],
    /// which counts it too); the message says which.
    CoercedDate,
    /// A decimal was coerced to NULL: it exceeded the declared `Decimal(P,S)`
    /// precision, or was NaN/Infinity. In a column the destination can't hold
    /// NULL in, as for [`WarningKind::CoercedDate`].
    CoercedDecimal,
    /// An API source's scalar (int/float/bool/bytes) failed to parse -> NULL.
    /// In a column the destination can't hold NULL in, as for
    /// [`WarningKind::CoercedDate`].
    CoercedScalar,
    /// The incremental watermark column is nullable and rows currently hold a
    /// NULL there. `WHERE watermark > x` never matches NULL, so those rows are
    /// excluded from this and every future incremental run — silently, and
    /// permanently. The most dangerous condition in this list.
    ///
    /// Also raised, with `count` the rows, when rows the run read were left
    /// out because their watermark was NULL where the destination's can't be
    /// (a ClickHouse `ReplacingMergeTree`'s version column): from a source
    /// with no read filter (an API, a DataFrame), or a value the decoder
    /// couldn't read. These used to land with the type's default, which lost
    /// to the row already stored, or fail the insert.
    NullWatermark,
    /// Rows were left out because a `key` column was NULL in them, which no
    /// destination can hold: a ClickHouse sorting key can't be NULL, and in a
    /// BigQuery `MERGE` a NULL key never matches, so the row would be inserted
    /// again on every run. `column` is the key column (as `key` names it) and
    /// `count` the rows left out; a row with several NULL keys counts once,
    /// against the first. A value the decoder couldn't read counts too (with
    /// its `coerced_*` warning). Counted while reading, so `fail_on_warnings`
    /// acts on it at the swap, `MERGE`, cursor or chunk commit that follows.
    /// A database source used to fail the write with an Arrow error, and an
    /// API source stored the type's default (`''`, `0`), so such rows
    /// collapsed into one.
    NullKey,
    /// A column the plan makes NOT NULL, other than a key or the version
    /// watermark ([`WarningKind::NullKey`], [`WarningKind::NullWatermark`]),
    /// was NULL in rows the run read, and the column type's default was
    /// written in its place: `''`, `0`, `false`, `1970-01-01`, an `Enum`'s
    /// lowest value, the zero `UUID`. Such a column is one `order_by`,
    /// `primary_key` or `not_null` names, or a ClickHouse engine's sign or
    /// version column. `column` is the destination column and `count` the
    /// rows; the message says which option made it NOT NULL. A value the
    /// decoder couldn't read counts too (with its `coerced_*` warning).
    /// Counted while reading, so `fail_on_warnings` acts on it as on
    /// `NullKey`. Before 0.20.13 a database source or a DataFrame failed the
    /// write with an Arrow error, and an API source stored the default
    /// silently.
    NullDefaulted,
    /// A full refresh left the destination with fewer rows than it had, and
    /// `allow_full_refresh_shrink` permitted it. (Without that flag the same
    /// condition is a hard error, not a warning.)
    FullRefreshShrink,
    /// The incremental watermark column has no btree index leading with it, so
    /// `WHERE watermark > x` cannot use one and every incremental run scans the
    /// whole table. Raised when the `MAX(watermark)` probe is too costly to run
    /// (see `probe_max_cost`); quickhouse then skips it, takes the cursor from
    /// the read when it can, and sweeps the read in key windows. Not a data
    /// problem on its own — a cost one. A skipped NULL-watermark count is
    /// reported separately, as [`WarningKind::NullCheckSkipped`].
    UnindexedWatermark,
    /// A BigQuery `MERGE` ran against a destination that is not clustered by
    /// the merge key, so the key-range prune had nothing to prune with and the
    /// statement scanned the whole table. Not a data problem — a cost one.
    UnclusteredMergeTarget,
    /// An `archive` was configured on the descriptor passed as the *source*,
    /// where it does nothing. Archiving is a write-path concern, so it is
    /// read off the destination only — a backup asked for this way is
    /// silently never written, which is the one way a backup fails that the
    /// user cannot see. Move `archive=` to the destination descriptor.
    IgnoredSourceArchive,
    /// An API export finished in a state that means the destination holds
    /// *fewer* records than the source has, and the run still succeeded.
    ///
    /// Raised for the paging anomalies a CleverTap export can end on: a cursor
    /// that stopped advancing, a chain that ended after a single page for an
    /// event that should be busy, or a page carrying a `partial` status the
    /// vendor is not documented to send. Also raised for an `HttpApi` read
    /// whose cursor stopped advancing, or whose response had nothing at
    /// `records_path` under `allow_missing_records_path`. None of these can be
    /// distinguished from a genuinely small day by the run itself — which is
    /// exactly why the
    /// caller has to be told rather than left to read a log line. A paging
    /// defect of this family was once measured reading 4,991 of 146,852
    /// records (3.40%) and reporting the run clean.
    IncompleteExport,
    /// The destination already mixes exact decimals and non-decimal columns
    /// (`Float64` / `FLOAT64`) among the columns fed by a source that declares
    /// its precision. ClickHouse defines no arithmetic between `Decimal` and
    /// `Float64`, and no common supertype for `if`, `coalesce` or `UNION ALL`,
    /// so models that treat the columns alike fail. Typically left by 0.20.1,
    /// whose schema evolution added a new declared-precision column as
    /// `Decimal(P, S)` to a table of floats. Table-level: `column` is `None`
    /// and the message names both sets.
    DecimalMappingMixed,
    /// The `MAX(watermark)` probe found a value past the run's lower bound,
    /// yet the read returned 0 rows. The row holding that MAX satisfies the
    /// filter, so the two facts contradict each other: something between the
    /// bound and the predicate is wrong (a cursor the source compares
    /// differently than it was written), or that row changed between the probe
    /// and the read. Only raised when the probe ran.
    WatermarkNotAdvanced,
    /// The saved cursor (or `seed_watermark`) is past the source's current
    /// `MAX(watermark)`: a cursor shifted by a time-zone conversion, seeded
    /// from the wrong table, or a source whose newest rows were deleted.
    /// Raised whenever the run reads that MAX, which it does for every
    /// incremental run but a resumed `chunk_rows` read and one whose cursor
    /// comes from the rows it reads (a timestamp watermark whose MAX is
    /// priced out by `probe_max_cost`, with `lookback_seconds`). The run
    /// moves the cursor back to the MAX. For an integer watermark the
    /// source's id generator is asked first: past the cursor, the newest
    /// rows were deleted and the move costs a re-read; at or below it, the
    /// run fails with [`Self::SourceKeyReset`] instead; when it can't be
    /// read, the message says the move skips a recreated table's rows up to
    /// the MAX.
    WatermarkAheadOfSource,
    /// A MySQL `TIMESTAMP` column is read in a session whose time zone is not
    /// UTC. MySQL renders each value in that zone and quickhouse stores the
    /// wall-clock time as UTC, so every value lands shifted by the offset.
    /// Raised at setup, once per column, with `count` `0` and the session's
    /// offset as `sample`. Not raised for a column overridden to a naive
    /// type, which asks for that wall-clock time. See
    /// [`MySqlConfig::utc_session`].
    ShiftedTimestamp,
    /// The read plans as a sequential scan and should have been swept in
    /// bounded key windows, but the key-bounds probe that windowing needs kept
    /// failing (a hot standby's recovery conflict, a statement timeout), so
    /// the read ran in one pass: the long scan windowing exists to avoid,
    /// which a standby is likely to cancel. Not a data problem on its own.
    /// `column` is the window key.
    WindowBoundsUnavailable,
    /// The nullable watermark's completeness count (`count(*) WHERE watermark
    /// IS NULL`) was too costly to run (see `probe_max_cost`), so this run
    /// cannot say whether rows hold a NULL watermark, which an incremental
    /// filter excludes for good. Its own warning since 0.20.7: a watermark
    /// served by an index can still price this count high when many rows are
    /// NULL, and that says nothing about the read, which `unindexed_watermark`
    /// is about. `column` is the watermark.
    NullCheckSkipped,
    /// `retry_max_attempts` re-ran the transfer after an attempt that had
    /// already written rows into the destination, and the retry writes them
    /// again. A `ReplacingMergeTree` collapses the copies at its next merge
    /// (`count()` runs high until then); an engine that keeps duplicates
    /// keeps them. `count` is the rows the failed attempts wrote, also on
    /// [`TransferResult::rows_written_failed_attempts`]. Table-level: `column`
    /// is `None`.
    RetriedAfterPartialWrite,
    /// A BigQuery Storage Write stream finalized with a different number of
    /// rows than were appended to it: an offset failed to deduplicate a
    /// retried append (more rows), or an append was lost (fewer). `count` is
    /// the difference and `sample` the table. Into a staging table it fails
    /// the run before the `MERGE` or swap, so the destination is untouched; it
    /// is only reported when the rows went straight into the destination
    /// (append), where failing would take nothing back.
    StorageWriteCountMismatch,
    /// The existing destination has a column that no source column feeds
    /// (after `rename` / `include` / `exclude`) and that it doesn't fill
    /// itself: no `DEFAULT`, nor on ClickHouse a `MATERIALIZED`, `ALIAS` or
    /// `EPHEMERAL` expression. Every row the run writes lands without a value
    /// there. On ClickHouse that is the type's default (NULL when
    /// `Nullable`), and in a `ReplacingMergeTree` the row replaces the stored
    /// one, value and all. On BigQuery a `MERGE` leaves the column alone on
    /// rows it updates and NULL on rows it inserts. A full refresh rebuilds
    /// every row without it. Raised at setup, before anything is written,
    /// once per column with `count` `0`; `column` is the destination column.
    UnsourcedDestinationColumn,
    /// The state key held the resume marker of an unfinished `chunk_rows`
    /// read of a different query (see [`TransferConfig::chunk_read_id`]), so
    /// the run didn't resume it: a marker's keyset cursor and frozen upper
    /// bound mean nothing to another query, whose resume would read only
    /// their overlap and report success. It read from the committed cursor
    /// instead, so nothing it selects is skipped. The other query's rows past
    /// its marker stay unread until it runs again, which matters when nothing
    /// else reads them (`advance_watermark=false`). `sample` is the marker's
    /// cursor. Raised at setup, before anything is written. Table-level:
    /// `column` is `None`.
    AbandonedResumeMarker,
    /// A source column (after `rename` / `include` / `exclude`) has no column
    /// in the existing ClickHouse destination, and `evolve_schema` is off, so
    /// ClickHouse leaves it out of every row the run writes. Turning
    /// `evolve_schema` on later adds the column but leaves it NULL on those
    /// rows, which a cursor has already passed. Not raised for BigQuery, which
    /// refuses such a write, nor for a ClickHouse incremental run that stages
    /// (its insert-select names the column and fails). Raised at setup,
    /// before anything is written, once per column with `count` `0`;
    /// `column` is the source column.
    DroppedSourceColumn,
    /// The destination didn't exist, so the run created it, but its state key
    /// still held a saved cursor or a `chunk_rows` resume marker: the
    /// position of the table it replaces, typically dropped by hand to change
    /// an `engine` or `order_by` that only applies when a table is created.
    /// Starting past it would fill the new table with only the rows after
    /// it, so the run starts over as a first run does (`seed_watermark`
    /// applies) and clears the old cursor. `sample` is that cursor. Raised at
    /// setup, before anything is written. Table-level: `column` is `None`.
    RecreatedDestination,
    /// An incremental run with a `key` writes into an existing ClickHouse
    /// table whose engine keeps every row it is sent (a plain `MergeTree`,
    /// such as one `mode="full"` created) rather than replacing a row with a
    /// newer one of the same key the way a `ReplacingMergeTree` does. Each
    /// changed row is written again and the table keeps both copies; a run
    /// with nothing to start from (no saved cursor, resume marker or
    /// `seed_watermark`) writes the whole source again, and only then does
    /// the message say so. Not raised when `engine=` names such an engine,
    /// which says the copies are wanted. Raised at setup, before anything is
    /// written; `sample` is the engine. Table-level: `column` is `None`.
    NonReplacingIncrementalTarget,
    /// A `type_overrides` entry names a column the existing destination
    /// already has, as another type. An override applies only when
    /// quickhouse creates the table (or adds the column under
    /// `evolve_schema`), so the column keeps its type. The same type spelled
    /// another way isn't one: spaces, a `Nullable(...)` wrapper and, on
    /// ClickHouse, an alias the server resolves (`numeric(12, 2)`,
    /// `Decimal64(2)`), or on BigQuery a legacy name (`FLOAT` for
    /// `FLOAT64`), don't count. Raised at setup, before anything is written,
    /// once per column with `count` `0`; `column` is the `type_overrides` key
    /// and `sample` the column's existing type.
    IgnoredTypeOverride,
    /// An integer watermark's saved cursor is past the source's `MAX`, and
    /// the source's id generator (MySQL's `AUTO_INCREMENT`, the PostgreSQL
    /// sequence behind a `serial` or identity column) has handed out ids
    /// only up to the cursor or below it: the table was recreated, or its
    /// ids reset, so ids the destination already holds are handed out again.
    /// Neither keeping the cursor nor moving it back is safe, so the run
    /// fails before anything is read or written, and the cursor stays as it
    /// was, whatever `fail_on_warnings` says. Also raised for a table
    /// recreated empty, which holds no rows yet. `sample` is the cursor;
    /// `column` the watermark.
    SourceKeyReset,
    /// `parallelism` above 1 was asked for (not derived from the host, as
    /// `parallelism=0` does), but the read runs single-stream:
    /// a `source_query` hides the key column range partitioning probes and
    /// bounds, and no `partition_source_expr` names the raw key the query
    /// projects. Raised at setup, before anything is read, on the
    /// PostgreSQL, MySQL and ClickHouse sources; not raised for a chunked or
    /// windowed read, which is single-stream by design. `sample` is the
    /// `parallelism` asked for; table-level, so `column` is `None` (#64).
    ParallelismInert,
}

impl WarningKind {
    /// Stable machine-readable name, for a caller matching on the kind (and
    /// what the Python binding exposes as `warning.kind`). Never reworded
    /// without a deprecation cycle, unlike the human-facing `message`.
    pub fn as_str(&self) -> &'static str {
        match self {
            WarningKind::CollapsedBool => "collapsed_bool",
            WarningKind::CoercedDate => "coerced_date",
            WarningKind::CoercedDecimal => "coerced_decimal",
            WarningKind::CoercedScalar => "coerced_scalar",
            WarningKind::NullWatermark => "null_watermark",
            WarningKind::NullKey => "null_key",
            WarningKind::NullDefaulted => "null_defaulted",
            WarningKind::FullRefreshShrink => "full_refresh_shrink",
            WarningKind::UnclusteredMergeTarget => "unclustered_merge_target",
            WarningKind::IgnoredSourceArchive => "ignored_source_archive",
            WarningKind::IncompleteExport => "incomplete_export",
            WarningKind::UnindexedWatermark => "unindexed_watermark",
            WarningKind::DecimalMappingMixed => "decimal_mapping_mixed",
            WarningKind::WatermarkNotAdvanced => "watermark_not_advanced",
            WarningKind::WatermarkAheadOfSource => "watermark_ahead_of_source",
            WarningKind::ShiftedTimestamp => "shifted_timestamp",
            WarningKind::WindowBoundsUnavailable => "window_bounds_unavailable",
            WarningKind::NullCheckSkipped => "null_check_skipped",
            WarningKind::RetriedAfterPartialWrite => "retried_after_partial_write",
            WarningKind::StorageWriteCountMismatch => "storage_write_count_mismatch",
            WarningKind::UnsourcedDestinationColumn => "unsourced_destination_column",
            WarningKind::AbandonedResumeMarker => "abandoned_resume_marker",
            WarningKind::DroppedSourceColumn => "dropped_source_column",
            WarningKind::RecreatedDestination => "recreated_destination",
            WarningKind::NonReplacingIncrementalTarget => "non_replacing_incremental_target",
            WarningKind::IgnoredTypeOverride => "ignored_type_override",
            WarningKind::SourceKeyReset => "source_key_reset",
            WarningKind::ParallelismInert => "parallelism_inert",
        }
    }

    /// The kind named `name` (as [`Self::as_str`] spells it), if any.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.as_str() == name)
    }

    /// Every kind, in declaration order.
    pub const ALL: [WarningKind; 28] = [
        WarningKind::CollapsedBool,
        WarningKind::CoercedDate,
        WarningKind::CoercedDecimal,
        WarningKind::CoercedScalar,
        WarningKind::NullWatermark,
        WarningKind::NullKey,
        WarningKind::NullDefaulted,
        WarningKind::FullRefreshShrink,
        WarningKind::UnindexedWatermark,
        WarningKind::UnclusteredMergeTarget,
        WarningKind::IgnoredSourceArchive,
        WarningKind::IncompleteExport,
        WarningKind::DecimalMappingMixed,
        WarningKind::WatermarkNotAdvanced,
        WarningKind::WatermarkAheadOfSource,
        WarningKind::ShiftedTimestamp,
        WarningKind::WindowBoundsUnavailable,
        WarningKind::NullCheckSkipped,
        WarningKind::RetriedAfterPartialWrite,
        WarningKind::StorageWriteCountMismatch,
        WarningKind::UnsourcedDestinationColumn,
        WarningKind::AbandonedResumeMarker,
        WarningKind::DroppedSourceColumn,
        WarningKind::RecreatedDestination,
        WarningKind::NonReplacingIncrementalTarget,
        WarningKind::IgnoredTypeOverride,
        WarningKind::SourceKeyReset,
        WarningKind::ParallelismInert,
    ];
}

/// One structured warning from a transfer — the data form of what also goes to
/// the log. Collected on [`TransferResult::warnings`] so a scheduler can *fail*
/// a run on a signal quickhouse already computes, instead of scraping stderr.
///
/// Warnings are aggregated per `(kind, column)` across the whole run, not
/// emitted per row: `count` is how many values tripped it, so a badly-legacy
/// table yields one entry with a large count rather than millions of entries.
#[derive(Debug, Clone)]
pub struct TransferWarning {
    pub kind: WarningKind,
    /// The source column responsible, when the condition is attributable to
    /// one: for [`WarningKind::UnsourcedDestinationColumn`], the destination
    /// column no source column feeds; for
    /// [`WarningKind::IgnoredTypeOverride`], the `type_overrides` key. `None`
    /// for table-level conditions (a full-refresh shrink, an unclustered
    /// merge target).
    pub column: Option<String>,
    /// How many values/rows tripped this condition. Table-level warnings use
    /// the count that makes the condition concrete (rows lost to a shrink,
    /// rows holding a NULL watermark); `0` where no count applies: a warning
    /// about the destination or the run's setup rather than about rows, such
    /// as the ones raised before anything is written. A `fail_on_warnings`
    /// error leaves a `0` out.
    pub count: u64,
    /// A representative offending value, where capturing one is free at the
    /// point of detection. `None` otherwise — an absent sample never means the
    /// count is uncertain.
    pub sample: Option<String>,
    /// Human-facing text, the same sentence written to the log. Format is not
    /// stable; match on `kind` instead.
    pub message: String,
}

/// Summary returned to the caller after a transfer.
///
/// Beyond the row/byte counters, this carries the two things a caller
/// previously had to reconstruct from logs and follow-up queries: the
/// structured [`warnings`](Self::warnings) quickhouse detected, and a
/// phase breakdown of where the time went.
#[derive(Debug, Clone, Default)]
pub struct TransferResult {
    pub rows_read: u64,
    pub rows_written: u64,
    pub bytes_written: u64,
    /// Destination rows deleted by this run: the window-scoped delete of
    /// [`TransferConfig::delete_stale_in_window`] on a ClickHouse destination,
    /// or a [`crate::reconcile::reconcile_keys`] repair. `0` everywhere else.
    ///
    /// **BigQuery caveat:** a BigQuery `delete_stale_in_window` performs its
    /// delete inside the `MERGE`'s `WHEN NOT MATCHED BY SOURCE` clause, and
    /// BigQuery reports only one combined `numDmlAffectedRows` for the whole
    /// statement — inserts, updates and deletes together. There is no way to
    /// attribute the delete portion, so this stays `0` for that path rather
    /// than reporting a number that is really the merge's total.
    pub rows_deleted: u64,
    pub duration_secs: f64,
    /// Cumulative time the source readers spent *waiting on source rows* — the
    /// awaits on the source stream itself, excluding decode, insert and any
    /// backpressure. Summed across parallel readers, so with `parallelism > 1`
    /// it can legitimately exceed [`stage_secs`](Self::stage_secs); compare
    /// `read_secs / parallelism` against `stage_secs` to judge whether the
    /// source or the write path is the bottleneck.
    pub read_secs: f64,
    /// Wall time of the streaming phase: reading, decoding and writing every
    /// row into the destination (or into this run's staging table). Ends when
    /// the last partition finishes.
    pub stage_secs: f64,
    /// Wall time of the promotion that follows the streaming phase — the
    /// full-refresh `EXCHANGE`/swap, the incremental `MERGE` or insert-select,
    /// the window-scoped delete, and the watermark persist. On a BigQuery
    /// destination this is usually most of the run.
    pub promote_secs: f64,
    pub new_watermark: Option<String>,
    /// Structured warnings, aggregated per `(kind, column)`. Empty on a clean
    /// run. See [`TransferWarning`].
    pub warnings: Vec<TransferWarning>,
    /// Rows that attempts which then failed had already written into the
    /// destination, before `retry_max_attempts` ran the transfer again.
    /// [`rows_written`](Self::rows_written) counts the successful attempt only.
    /// `0` when no retry followed a partial write.
    pub rows_written_failed_attempts: u64,
}

/// A default `TransferConfig` for tests in other modules (e.g. `sync`), which
/// can't reach this module's private test `cfg()` helper. Full mode, single
/// stream, all optional features off.
#[cfg(test)]
pub(crate) fn default_test_config() -> TransferConfig {
    TransferConfig {
        source_archive_ignored: false,
        source_table: Some("t".into()),
        source_query: None,
        dest_table: "t".into(),
        state_key: None,
        mode: SyncMode::Full,
        watermark: None,
        watermark_source_expr: None,
        lookback_seconds: 0,
        lookback_ids: 0,
        parallelism_derived: false,
        seed_watermark: WatermarkSeed::None,
        advance_watermark: true,
        key: vec![],
        create_if_missing: true,
        engine: None,
        order_by: vec![],
        partition_by: None,
        primary_key: vec![],
        merge_prune_partition_by: None,
        merge_prune_key_range: true,
        merge_prune_key_list_max: 0,
        delete_stale_in_window: false,
        allow_full_refresh_shrink: false,
        parallelism: 1,
        batch_rows: 1000,
        batch_bytes: 0,
        insert_bytes: 0,
        max_memory_bytes: 0,
        max_memory_fraction: 0.0,
        partition_column: None,
        partition_source_expr: None,
        read_max_rows_per_sec: None,
        read_idle_timeout_secs: 0,
        chunk_rows: None,
        keyset_not_null: false,
        retry_max_attempts: 1,
        fail_on_warnings: Vec::new(),
        probe_max_cost: crate::source::DEFAULT_PROBE_MAX_COST,
        read_window_rows: None,
        window_target_secs: None,
        windowed: false,
        window_bounds: None,
        column_transforms: HashMap::new(),
        column_transform_types: HashMap::new(),
        evolve_schema: false,
        state_table_name: "_quickhouse_state".into(),
        staging_suffix: "_quickhouse_tmp".into(),
        application_name: "quickhouse".into(),
        type_overrides: HashMap::new(),
        rename: HashMap::new(),
        include: vec![],
        exclude: vec![],
        not_null: vec![],
        tinyint1_as_bool: true,
        numeric_as_decimal: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_parallelism_is_resolved_from_the_host_not_rejected() {
        // The shipped default is now 0 = "derive", so validate must let it
        // through and normalize must turn it into a real count.
        let mut c = default_test_config();
        c.parallelism = 0;
        c.validate().expect("0 is a request, not an error");
        c.normalize();
        assert_eq!(c.parallelism, crate::host::available_cpus());
        assert!(c.parallelism >= 1, "downstream needs a concrete count");
    }

    #[test]
    fn an_explicit_parallelism_is_left_alone() {
        let mut c = default_test_config();
        c.parallelism = 3;
        c.normalize();
        assert_eq!(c.parallelism, 3);
    }

    #[test]
    fn a_memory_fraction_outside_zero_to_one_is_rejected() {
        let mut c = default_test_config();
        c.max_memory_fraction = 1.5;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("max_memory_fraction"));
        c.max_memory_fraction = -0.5;
        assert!(c.validate().is_err());
    }

    #[test]
    fn no_memory_fraction_leaves_the_byte_ceiling_as_configured() {
        let mut c = default_test_config();
        c.max_memory_bytes = 12_345;
        c.max_memory_fraction = 0.0;
        c.normalize();
        assert_eq!(c.max_memory_bytes, 12_345);
    }

    #[test]
    fn a_memory_fraction_only_lowers_the_ceiling_when_the_host_is_known() {
        let mut c = default_test_config();
        c.max_memory_bytes = 512 * 1024 * 1024;
        c.max_memory_fraction = 0.25;
        c.normalize();
        match crate::host::memory_limit_bytes() {
            // Where the host reports a limit, the ceiling is that share of it.
            Some(limit) => assert_eq!(c.max_memory_bytes, ((limit as f64) * 0.25) as usize),
            // Where it doesn't, the configured value must survive untouched —
            // a fraction must never silently become "unbounded".
            None => assert_eq!(c.max_memory_bytes, 512 * 1024 * 1024),
        }
    }

    fn cfg(mode: SyncMode, watermark: Option<&str>) -> TransferConfig {
        TransferConfig {
            source_archive_ignored: false,
            source_table: Some("t".into()),
            source_query: None,
            dest_table: "t".into(),
            state_key: None,
            mode,
            watermark: watermark.map(str::to_string),
            watermark_source_expr: None,
            lookback_seconds: 0,
            lookback_ids: 0,
            parallelism_derived: false,
            seed_watermark: WatermarkSeed::None,
            advance_watermark: true,
            key: vec!["id".into()],
            create_if_missing: true,
            engine: None,
            order_by: vec![],
            partition_by: None,
            primary_key: vec![],
            merge_prune_partition_by: None,
            merge_prune_key_range: true,
            merge_prune_key_list_max: 0,
            delete_stale_in_window: false,
            allow_full_refresh_shrink: false,
            parallelism: 1,
            batch_rows: 1000,
            batch_bytes: 0,
            insert_bytes: 0,
            max_memory_bytes: 0,
            max_memory_fraction: 0.0,
            partition_column: None,
            partition_source_expr: None,
            read_max_rows_per_sec: None,
            read_idle_timeout_secs: 0,
            chunk_rows: None,
            keyset_not_null: false,
            retry_max_attempts: 1,
            fail_on_warnings: Vec::new(),
            probe_max_cost: crate::source::DEFAULT_PROBE_MAX_COST,
            read_window_rows: None,
            window_target_secs: None,
            windowed: false,
            window_bounds: None,
            column_transforms: HashMap::new(),
            column_transform_types: HashMap::new(),
            evolve_schema: false,
            state_table_name: "_quickhouse_state".into(),
            staging_suffix: "_quickhouse_tmp".into(),
            application_name: "quickhouse".into(),
            type_overrides: HashMap::new(),
            rename: HashMap::new(),
            include: vec![],
            exclude: vec![],
            not_null: vec![],
            tinyint1_as_bool: true,
            numeric_as_decimal: None,
        }
    }

    #[test]
    fn normalize_clears_watermark_in_full_mode() {
        let mut c = cfg(SyncMode::Full, Some("write_date"));
        c.normalize();
        assert_eq!(c.watermark, None, "watermark is unused in full mode");
    }

    #[test]
    fn normalize_keeps_watermark_in_incremental_mode() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.normalize();
        assert_eq!(c.watermark.as_deref(), Some("write_date"));
    }

    #[test]
    fn validate_rejects_lookback_in_full_mode() {
        let mut c = cfg(SyncMode::Full, None);
        c.lookback_seconds = 60;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("lookback_seconds"), "got: {err}");
        assert!(err.contains("incremental"), "got: {err}");
    }

    #[test]
    fn validate_rejects_lookback_without_key_or_order_by() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.key = vec![];
        c.order_by = vec![];
        c.lookback_seconds = 60;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("lookback_seconds"), "got: {err}");
        assert!(err.contains("key or order_by"), "got: {err}");
    }

    #[test]
    fn validate_accepts_lookback_with_order_by_but_no_key() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.key = vec![];
        c.order_by = vec!["id".into()];
        c.lookback_seconds = 60;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_lookback_ids_outside_incremental_mode() {
        for mode in [SyncMode::Full, SyncMode::Append] {
            let mut c = cfg(mode, Some("id"));
            c.lookback_ids = 100;
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains("lookback_ids"), "got: {err}");
            assert!(err.contains("incremental"), "got: {err}");
        }
    }

    #[test]
    fn validate_rejects_lookback_ids_without_key_or_order_by() {
        let mut c = cfg(SyncMode::Incremental, Some("id"));
        c.key = vec![];
        c.order_by = vec![];
        c.lookback_ids = 100;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("lookback_ids"), "got: {err}");
        assert!(err.contains("key or order_by"), "got: {err}");
        c.order_by = vec!["id".into()];
        c.validate().unwrap();
    }

    #[test]
    fn validate_rejects_both_lookbacks() {
        let mut c = cfg(SyncMode::Incremental, Some("id"));
        c.lookback_ids = 100;
        c.validate().unwrap();
        c.lookback_seconds = 60;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("mutually exclusive"), "got: {err}");
    }

    #[test]
    fn validate_accepts_lookback_with_key_in_incremental_mode() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.lookback_seconds = 60;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_zero_read_rate() {
        let mut c = cfg(SyncMode::Full, None);
        c.read_max_rows_per_sec = Some(0);
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("read_max_rows_per_sec"), "got: {err}");
    }

    #[test]
    fn validate_accepts_none_or_positive_read_rate() {
        let mut c = cfg(SyncMode::Full, None);
        c.read_max_rows_per_sec = None;
        assert!(c.validate().is_ok());
        c.read_max_rows_per_sec = Some(10_000);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn effective_state_key_prefers_override_then_table_then_query() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        // Default: source_table.
        assert_eq!(c.effective_state_key(), "t");
        // source_query wins over nothing but loses to source_table.
        c.source_table = None;
        c.source_query = Some("SELECT * FROM t WHERE x".into());
        assert_eq!(c.effective_state_key(), "SELECT * FROM t WHERE x");
        // explicit override wins over both — and is stable across query edits.
        c.state_key = Some("orders:write_date".into());
        assert_eq!(c.effective_state_key(), "orders:write_date");
        c.source_query = Some("SELECT * FROM t WHERE y /* edited */".into());
        assert_eq!(c.effective_state_key(), "orders:write_date");
    }

    #[test]
    fn a_chunk_read_id_names_the_read_not_the_state_key() {
        let c = cfg(SyncMode::Incremental, Some("write_date"));
        // Persisted with every resume marker, so it can never change between
        // releases: an unfinished read would no longer recognise its marker.
        assert_eq!(c.chunk_read_id(), "72e7c1b8e7a66aec");
        let id = |f: &dyn Fn(&mut TransferConfig)| {
            let mut c = cfg(SyncMode::Incremental, Some("write_date"));
            f(&mut c);
            c.chunk_read_id()
        };
        // The state key and the projection don't decide which rows a keyset
        // cursor walks.
        assert_eq!(id(&|c| c.state_key = Some("k".into())), c.chunk_read_id());
        assert_eq!(id(&|c| c.exclude = vec!["note".into()]), c.chunk_read_id());
        // What does, does.
        for changed in [
            id(&|c| c.source_query = Some("SELECT * FROM t WHERE id > 5".into())),
            id(&|c| c.partition_column = Some("seq".into())),
            id(&|c| c.watermark = Some("id".into())),
            id(&|c| c.watermark_source_expr = Some("write_date + 1".into())),
        ] {
            assert_ne!(changed, c.chunk_read_id());
        }
        // Fields are kept apart: the same text split differently is a
        // different read.
        assert_ne!(
            id(&|c| {
                c.source_table = Some("ab".into());
                c.source_query = None;
            }),
            id(&|c| {
                c.source_table = Some("a".into());
                c.source_query = Some("b".into());
            })
        );
    }

    #[test]
    fn validate_rejects_seed_and_freeze_outside_incremental() {
        let mut c = cfg(SyncMode::Full, None);
        c.seed_watermark = WatermarkSeed::CurrentMax;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("seed_watermark"));
        c.seed_watermark = WatermarkSeed::None;
        c.advance_watermark = false;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("advance_watermark"));
    }

    #[test]
    fn validate_accepts_seed_and_freeze_in_incremental() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.seed_watermark = WatermarkSeed::Value("2026-01-01".into());
        c.advance_watermark = false;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn normalize_clears_seed_in_full_mode() {
        let mut c = cfg(SyncMode::Full, Some("write_date"));
        c.seed_watermark = WatermarkSeed::CurrentMax;
        c.normalize();
        assert_eq!(c.seed_watermark, WatermarkSeed::None);
    }

    #[test]
    fn every_warning_kind_is_listed_and_named_once() {
        let names: Vec<&str> = WarningKind::ALL.iter().map(|k| k.as_str()).collect();
        let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
        assert_eq!(unique.len(), names.len(), "a kind listed twice");
        for k in WarningKind::ALL {
            assert_eq!(WarningKind::from_name(k.as_str()), Some(k));
        }
        assert_eq!(WarningKind::from_name("collapsed_boolean"), None);
        // A kind left out of ALL can't be named in fail_on_warnings. This match
        // fails to compile when a kind is added, as a reminder to list it.
        let listed = |k: WarningKind| match k {
            WarningKind::CollapsedBool
            | WarningKind::CoercedDate
            | WarningKind::CoercedDecimal
            | WarningKind::CoercedScalar
            | WarningKind::NullWatermark
            | WarningKind::NullKey
            | WarningKind::NullDefaulted
            | WarningKind::FullRefreshShrink
            | WarningKind::UnindexedWatermark
            | WarningKind::UnclusteredMergeTarget
            | WarningKind::IgnoredSourceArchive
            | WarningKind::IncompleteExport
            | WarningKind::DecimalMappingMixed
            | WarningKind::WatermarkNotAdvanced
            | WarningKind::WatermarkAheadOfSource
            | WarningKind::ShiftedTimestamp
            | WarningKind::WindowBoundsUnavailable
            | WarningKind::NullCheckSkipped
            | WarningKind::RetriedAfterPartialWrite
            | WarningKind::StorageWriteCountMismatch
            | WarningKind::UnsourcedDestinationColumn
            | WarningKind::AbandonedResumeMarker
            | WarningKind::DroppedSourceColumn
            | WarningKind::RecreatedDestination
            | WarningKind::NonReplacingIncrementalTarget
            | WarningKind::IgnoredTypeOverride
            | WarningKind::SourceKeyReset
            | WarningKind::ParallelismInert => WarningKind::ALL.contains(&k),
        };
        assert!(WarningKind::ALL.into_iter().all(listed));
    }

    /// A config shaped the way `from_pandas` builds one: no source table, and
    /// (for incremental) a key but no watermark.
    fn frame_cfg(mode: SyncMode) -> TransferConfig {
        let mut c = cfg(mode, None);
        c.source_table = None;
        c
    }

    #[test]
    fn frame_incremental_needs_no_watermark_but_does_need_a_key() {
        // The whole point: the frame IS the delta, so there is no window to
        // resume and nothing for a watermark to mean.
        frame_cfg(SyncMode::Incremental).validate_frame().unwrap();
        frame_cfg(SyncMode::Append).validate_frame().unwrap();
        frame_cfg(SyncMode::Full).validate_frame().unwrap();

        // ...but `key` takes over the watermark's old job of making the
        // relaxation safe, so a keyless incremental is refused here rather than
        // much later, in DDL generation, with a vaguer message.
        let mut c = frame_cfg(SyncMode::Incremental);
        c.key = vec![];
        let err = c.validate_frame().unwrap_err().to_string();
        assert!(err.contains("upserts on key= alone"), "{err}");
        // A watermark is still accepted, as the dedup ordering column.
        c.watermark = Some("updated_at".into());
        c.validate_frame().unwrap();
    }

    #[test]
    fn frame_relaxations_do_not_leak_to_the_other_sources() {
        // The regression guard that matters: relaxing two rules for frames must
        // not weaken them for the seven sources that had them before.
        let mut db = cfg(SyncMode::Incremental, None);
        db.key = vec![];
        let err = db.validate().unwrap_err().to_string();
        assert!(err.contains("watermark column is required"), "{err}");

        let db = cfg(SyncMode::Append, Some("updated_at"));
        let err = db.validate().unwrap_err().to_string();
        assert!(err.contains("append mode"), "{err}");

        let mut api = cfg(SyncMode::Incremental, None);
        api.source_table = None;
        let err = api.validate_api().unwrap_err().to_string();
        assert!(err.contains("watermark column is required"), "{err}");
    }

    #[test]
    fn frame_rejects_the_knobs_that_cannot_apply_to_it() {
        // Each of these would otherwise be silently ignored — the failure mode
        // this crate works hardest to avoid.
        type Knob = (&'static str, Box<dyn Fn(&mut TransferConfig)>);
        let cases: Vec<Knob> = vec![
            (
                "source_table",
                Box::new(|c: &mut TransferConfig| c.source_table = Some("t".into())),
            ),
            (
                "source_query",
                Box::new(|c: &mut TransferConfig| c.source_query = Some("SELECT 1".into())),
            ),
            (
                "watermark_source_expr",
                Box::new(|c: &mut TransferConfig| c.watermark_source_expr = Some("x".into())),
            ),
            (
                "partition_source_expr",
                Box::new(|c: &mut TransferConfig| c.partition_source_expr = Some("x".into())),
            ),
            (
                "partition_column",
                Box::new(|c: &mut TransferConfig| c.partition_column = Some("id".into())),
            ),
            (
                "read_max_rows_per_sec",
                Box::new(|c: &mut TransferConfig| c.read_max_rows_per_sec = Some(100)),
            ),
            (
                "read_idle_timeout_secs",
                Box::new(|c: &mut TransferConfig| c.read_idle_timeout_secs = 30),
            ),
            (
                "seed_watermark",
                Box::new(|c: &mut TransferConfig| {
                    c.seed_watermark = WatermarkSeed::Value("x".into())
                }),
            ),
            (
                "retry_max_attempts",
                Box::new(|c: &mut TransferConfig| c.retry_max_attempts = 3),
            ),
            (
                "chunk_rows",
                Box::new(|c: &mut TransferConfig| c.chunk_rows = Some(1000)),
            ),
            (
                "lookback_seconds",
                Box::new(|c: &mut TransferConfig| c.lookback_seconds = 60),
            ),
            (
                "lookback_ids",
                Box::new(|c: &mut TransferConfig| c.lookback_ids = 100),
            ),
            (
                "windowed",
                Box::new(|c: &mut TransferConfig| c.windowed = true),
            ),
            (
                "window_bounds",
                Box::new(|c: &mut TransferConfig| c.window_bounds = Some((1, 100))),
            ),
            (
                "column_transforms",
                Box::new(|c: &mut TransferConfig| {
                    c.column_transforms.insert("a".into(), "lower(a)".into());
                }),
            ),
        ];
        for (name, apply) in cases {
            let mut c = frame_cfg(SyncMode::Incremental);
            apply(&mut c);
            let err = match c.validate_frame() {
                Err(e) => e.to_string(),
                Ok(()) => panic!("{name} should be rejected for a frame source, but passed"),
            };
            // The message has to name the knob, or the caller is left guessing
            // which of their arguments was the problem.
            assert!(
                err.contains(name),
                "{name}: message does not name it: {err}"
            );
        }
    }

    #[test]
    fn keyset_column_prefers_partition_column_then_key() {
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        assert_eq!(c.keyset_column().as_deref(), Some("id")); // default key
        c.partition_column = Some("pk".into());
        assert_eq!(c.keyset_column().as_deref(), Some("pk"));
        c.partition_column = None;
        c.key = vec![];
        assert_eq!(c.keyset_column(), None);
    }

    #[test]
    fn validate_api_allows_no_table_and_rejects_db_only_knobs() {
        // No source_table/query is fine under the API rules.
        let mut c = cfg(SyncMode::Full, None);
        c.source_table = None;
        c.source_query = None;
        assert!(c.validate_api().is_ok());
        assert!(
            c.validate().is_err(),
            "DB validation still requires a table/query"
        );
        // API rejects column_transforms / chunk_rows / lookback.
        let mut c = cfg(SyncMode::Incremental, Some("ts"));
        c.column_transforms = HashMap::from([("x".to_string(), "y".to_string())]);
        assert!(c
            .validate_api()
            .unwrap_err()
            .to_string()
            .contains("column_transforms"));
        let mut c = cfg(SyncMode::Incremental, Some("ts"));
        c.chunk_rows = Some(1000);
        assert!(c
            .validate_api()
            .unwrap_err()
            .to_string()
            .contains("chunk_rows"));
        let mut c = cfg(SyncMode::Incremental, Some("ts"));
        c.lookback_ids = 10;
        assert!(c
            .validate_api()
            .unwrap_err()
            .to_string()
            .contains("lookback_ids"));
    }

    #[test]
    fn validate_chunk_rows_rules() {
        // Zero rejected.
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.chunk_rows = Some(0);
        assert!(c.validate().unwrap_err().to_string().contains("chunk_rows"));
        // Full mode rejected.
        let mut c = cfg(SyncMode::Full, None);
        c.chunk_rows = Some(1000);
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("incremental"));
        // No keyset column rejected.
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.chunk_rows = Some(1000);
        c.key = vec![];
        c.partition_column = None;
        assert!(c.validate().unwrap_err().to_string().contains("keyset"));
        // Valid: incremental + a key.
        let mut c = cfg(SyncMode::Incremental, Some("write_date"));
        c.chunk_rows = Some(1000);
        assert!(c.validate().is_ok());
        // keyset_not_null asserts something only a source_query needs asserted.
        c.delete_stale_in_window = false;
        c.keyset_not_null = true;
        let msg = c.validate().unwrap_err().to_string();
        assert!(msg.contains("keyset_not_null"), "{msg}");
        c.source_query = Some("SELECT * FROM t".into());
        assert!(c.validate().is_ok());
        c.chunk_rows = None;
        assert!(c.validate().is_err());
        c.chunk_rows = Some(1000);
        c.keyset_not_null = false;
        c.source_query = None;
        // A window-scoped delete can't be split across chunks.
        c.delete_stale_in_window = true;
        c.merge_prune_partition_by = Some("order_date".into());
        let msg = c.validate().unwrap_err().to_string();
        assert!(
            msg.contains("delete_stale_in_window") && msg.contains("chunk_rows"),
            "{msg}"
        );
    }

    #[test]
    fn append_mode_is_api_only_and_needs_watermark() {
        // Append is rejected for a DB source, allowed for an API source.
        let c = cfg(SyncMode::Append, Some("ts"));
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("append mode"));
        assert!(c.validate_api().is_ok());
        // Append without a watermark (the resume cursor) is rejected.
        let c2 = cfg(SyncMode::Append, None);
        assert!(c2
            .validate_api()
            .unwrap_err()
            .to_string()
            .contains("watermark"));
        // seed_watermark / advance_watermark are allowed in append mode.
        let mut c3 = cfg(SyncMode::Append, Some("ts"));
        c3.seed_watermark = WatermarkSeed::CurrentMax;
        c3.advance_watermark = false;
        assert!(c3.validate_api().is_ok());
    }

    #[test]
    fn delete_stale_requires_prune_and_incremental() {
        // Incremental without a prune column -> rejected (would nuke history).
        let mut c = cfg(SyncMode::Incremental, Some("create_date"));
        c.delete_stale_in_window = true;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("merge_prune_partition_by"));
        // With an immutable prune column that the watermark reads -> ok.
        c.merge_prune_partition_by = Some("create_date".into());
        assert!(c.validate().is_ok());
        // Full mode -> rejected.
        let mut c2 = cfg(SyncMode::Full, None);
        c2.delete_stale_in_window = true;
        c2.merge_prune_partition_by = Some("create_date".into());
        assert!(c2
            .validate()
            .unwrap_err()
            .to_string()
            .contains("incremental"));
    }

    #[test]
    fn delete_stale_is_refused_unless_the_watermark_is_the_window_column() {
        let stale = |watermark: &str| {
            let mut c = cfg(SyncMode::Incremental, Some(watermark));
            c.delete_stale_in_window = true;
            c.merge_prune_partition_by = Some("create_date".into());
            c
        };
        stale("create_date").validate().unwrap();
        // #34: a read on an update watermark holds only the rows that
        // changed, so the delete would take the unchanged rows between them.
        // The refusal names the set-up that is safe.
        let msg = stale("write_date").validate().unwrap_err().to_string();
        for needle in [
            "not 'write_date'",
            "watermark='create_date'",
            "lookback_seconds",
            "state_key",
        ] {
            assert!(msg.contains(needle), "{needle}: {msg}");
        }
        // The same for an API source, whose read the watermark filters too.
        let msg = stale("write_date").validate_api().unwrap_err().to_string();
        assert!(msg.contains("not 'write_date'"), "{msg}");
        stale("create_date").validate_api().unwrap();
        // The window column is a destination column, so a renamed watermark
        // is compared as the column it lands in.
        let mut c = stale("created");
        c.rename = HashMap::from([("created".into(), "create_date".into())]);
        c.validate().unwrap();
        let mut c = stale("create_date");
        c.rename = HashMap::from([("create_date".into(), "created".into())]);
        refused(&c, "renamed to 'created'");
        // The fix it names is the source column that lands there.
        let mut c = stale("write_date");
        c.rename = HashMap::from([("created".into(), "create_date".into())]);
        refused(&c, "watermark='created'");
        // An expression in place of the watermark may read another column,
        // and quickhouse can't tell.
        let mut c = stale("create_date");
        c.watermark_source_expr = Some("create_date_raw".into());
        refused(&c, "watermark_source_expr");
        // Nothing filters a frame: the window holds what the frame does.
        let mut c = cfg(SyncMode::Incremental, None);
        c.source_table = None;
        c.delete_stale_in_window = true;
        c.merge_prune_partition_by = Some("create_date".into());
        c.validate_frame().unwrap();
        c.watermark = Some("write_date".into());
        c.validate_frame().unwrap();
    }

    fn refused(c: &TransferConfig, needle: &str) {
        let msg = c.validate().unwrap_err().to_string();
        assert!(msg.contains(needle), "{needle}: {msg}");
    }

    #[test]
    fn a_sweep_asked_for_is_refused_where_it_cannot_run() {
        let windowed = || {
            let mut c = cfg(SyncMode::Incremental, Some("id"));
            c.windowed = true;
            c
        };
        assert!(windowed().windowed_read());
        windowed().validate().unwrap();
        // Part of the incremental read.
        let mut c = windowed();
        c.mode = SyncMode::Full;
        c.watermark = None;
        refused(&c, "incremental");
        // A chunked read bounds its statements through its own keyset loop.
        let mut c = windowed();
        c.chunk_rows = Some(1000);
        refused(&c, "chunk_rows");
        // Single-stream: an explicit fan-out can't happen. 0 (from the host)
        // and 1 ask for none.
        let mut c = windowed();
        c.parallelism = 4;
        refused(&c, "parallelism=4");
        for p in [0, 1] {
            let mut c = windowed();
            c.parallelism = p;
            c.validate().unwrap();
        }
        let mut c = windowed();
        c.partition_source_expr = Some("id_raw".into());
        refused(&c, "partition_source_expr");
        // No key to sweep.
        let mut c = windowed();
        c.key = vec![];
        refused(&c, "partition_column");
        let mut c = windowed();
        c.read_window_rows = Some(0);
        refused(&c, "read_window_rows=0");
        // Not for a source with no SQL statement to bound.
        let mut c = windowed();
        c.source_table = None;
        let msg = c.validate_api().unwrap_err().to_string();
        assert!(
            msg.contains("windowed=True") && msg.contains("an API source"),
            "{msg}"
        );
    }

    #[test]
    fn window_bounds_imply_a_sweep_of_a_backfill_range() {
        let backfill = || {
            let mut c = cfg(SyncMode::Incremental, Some("id"));
            c.advance_watermark = false;
            c.window_bounds = Some((201, 800));
            c
        };
        assert!(backfill().windowed_read(), "the bounds ask for a sweep");
        backfill().validate().unwrap();
        // So everything a sweep can't do is refused for them too.
        let mut c = backfill();
        c.chunk_rows = Some(1000);
        refused(&c, "chunk_rows");
        // One key is a range; an inverted pair is empty.
        let mut c = backfill();
        c.window_bounds = Some((5, 5));
        c.validate().unwrap();
        c.window_bounds = Some((800, 201));
        refused(&c, "window_bounds=(800, 201)");
        // The rows outside the bounds aren't read: the cursor the run computes
        // would pass them, and the window-scoped delete would remove them.
        let mut c = backfill();
        c.advance_watermark = true;
        refused(&c, "advance_watermark=False");
        let mut c = backfill();
        c.delete_stale_in_window = true;
        c.merge_prune_partition_by = Some("id".into());
        refused(&c, "delete_stale_in_window");
        // A sweep of the whole key range reads what one pass would, so both
        // stay open to it.
        c.window_bounds = None;
        c.windowed = true;
        c.advance_watermark = true;
        c.validate().unwrap();
    }
}
