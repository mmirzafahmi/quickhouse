//! PyO3 bindings for quickhouse-core.
//!
//! Exposes `Postgres`, `MySQL`, `BigQuery`, `ClickHouse`, `Csv`, `sync(...)`,
//! and the result/progress types. `BigQuery` and `ClickHouse` each double as
//! either a source or a destination for `sync()` (see their doc comments);
//! `Csv` is a destination only. The transfer
//! runs on a Tokio runtime inside
//! `Python::allow_threads`, so the GIL is released for the duration and only
//! re-acquired to fire `on_progress`.
//!
//! `#![allow(clippy::useless_conversion)]`: the `#[pyfunction]` macro's own
//! generated wrapper around `sync()`'s `PyResult` return type trips this lint
//! once a second fallible `?` conversion (`target.into_config()?`, alongside
//! the pre-existing `parse_mode(&mode)?`) is present in the function body —
//! the warning's span lands in macro-generated code no local `#[allow]` on
//! the visible function/statement can reach; confirmed not a real redundant
//! conversion in this file's own code.
#![allow(clippy::useless_conversion)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Once, PoisonError};

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use quickhouse_core as core;

fn map_err(e: core::EtlError) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

/// `s` as Python's own `repr()` writes it, for the `__repr__`s here: Rust's
/// `{:?}` double-quotes a string and writes an `Option` as `Some("...")`
/// (#45).
fn py_repr(s: &str) -> String {
    Python::with_gil(|py| match pyo3::types::PyString::new_bound(py, s).repr() {
        Ok(r) => r.to_string_lossy().into_owned(),
        Err(_) => format!("{s:?}"),
    })
}

/// [`py_repr`] for an optional string, with `None` written as Python does.
fn py_repr_opt(s: Option<&str>) -> String {
    s.map_or_else(|| "None".to_string(), py_repr)
}

/// What the transfer error says when the `validate=` gate raised.
const GATE_REJECTED: &str = "data-quality validation rejected the staged data";

/// The exception `sync()` raises for a failed transfer. When the `validate=`
/// gate raised, it is that exception, unchanged — `ValidationFailed` with its
/// `.result`, or a custom gate's own type — with a note naming the transfer:
/// `"orders -> analytics.orders: data-quality validation rejected the staged
/// data"`. Any other failure is a `RuntimeError`, as [`map_err`] makes it.
///
/// The gate's exception is only ever set when the gate raised, and the core
/// returns that rejection as the transfer's error: cleanup after it never
/// replaces it.
fn transfer_error(py: Python<'_>, e: core::EtlError, gate_error: &Mutex<Option<PyErr>>) -> PyErr {
    let Some(gate) = gate_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    else {
        return map_err(e);
    };
    // The error's own text repeats the exception's message after the
    // sentence, so the note keeps only where it happened.
    let mut note = Vec::new();
    let mut cur = &e;
    while let core::EtlError::Context { context, source } = cur {
        note.push(context.as_str());
        cur = source.as_ref();
    }
    note.push(GATE_REJECTED);
    add_note(py, &gate, &note.join(": "));
    gate
}

/// Attach `note` to `err` as PEP 678 has it: `add_note` on Python 3.11+, and
/// on older versions the `__notes__` list it would have written, which pytest
/// and the `exceptiongroup` backport display.
fn add_note(py: Python<'_>, err: &PyErr, note: &str) {
    let value = err.value_bound(py);
    if value.call_method1("add_note", (note,)).is_ok() {
        return;
    }
    let notes = match value.getattr("__notes__") {
        Ok(notes) => notes,
        Err(_) => {
            let notes = pyo3::types::PyList::empty_bound(py).into_any();
            if value.setattr("__notes__", &notes).is_err() {
                return;
            }
            notes
        }
    };
    let _ = notes.call_method1("append", (note,));
}

static INIT_LOGGING: Once = Once::new();

/// Print `quickhouse_core`'s step-by-step `tracing` logs to stderr the first
/// time `sync()` runs. Defaults to INFO level for our own crate (connect,
/// schema resolution, DDL, per-partition progress, watermark handling, swap)
/// while staying quiet about noisy dependency internals (tokio/hyper/tonic/
/// etc.); override with the `RUST_LOG` env var, e.g. `RUST_LOG=debug` for
/// everything or `RUST_LOG=quickhouse_core=debug` for just this crate's SQL/DDL
/// text. This is separate from `on_progress`/`progress_bar()`, which only
/// fires during the actual row-ingestion loop.
fn init_logging() {
    INIT_LOGGING.call_once(|| {
        use tracing_subscriber::EnvFilter;
        let filter = EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new("quickhouse_core=info"));
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .with_writer(std::io::stderr)
            .try_init();
    });
}

/// Assemble a `scheme://user:pass@host:port/db` DSN from discrete fields,
/// percent-encoding the userinfo/database so special characters (`@ : / ...`)
/// survive. Over-encoding unreserved chars is harmless — the driver's URL parser
/// decodes them back. `host`/`port` are used verbatim.
fn build_dsn(
    scheme: &str,
    host: &str,
    port: Option<u16>,
    user: Option<&str>,
    password: Option<&str>,
    database: Option<&str>,
) -> String {
    use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
    let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
    let mut url = format!("{scheme}://");
    if let Some(u) = user {
        url.push_str(&enc(u));
        if let Some(p) = password {
            url.push(':');
            url.push_str(&enc(p));
        }
        url.push('@');
    }
    url.push_str(host);
    if let Some(port) = port {
        url.push_str(&format!(":{port}"));
    }
    url.push('/');
    if let Some(db) = database {
        url.push_str(&enc(db));
    }
    url
}

/// Resolve a connection to a single DSN string from either an explicit `dsn` or
/// discrete `host`/`port`/... fields (exactly one path must be given).
#[allow(clippy::too_many_arguments)]
fn resolve_dsn(
    scheme: &str,
    role: &str,
    dsn: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    user: Option<String>,
    password: Option<String>,
    database: Option<String>,
) -> PyResult<String> {
    match (dsn, host) {
        (Some(d), None) => Ok(d),
        (None, Some(h)) => Ok(build_dsn(
            scheme,
            &h,
            port,
            user.as_deref(),
            password.as_deref(),
            database.as_deref(),
        )),
        (Some(_), Some(_)) => Err(PyRuntimeError::new_err(format!(
            "{role}: pass either `dsn` or discrete host/port/user/... fields, not both"
        ))),
        (None, None) => Err(PyRuntimeError::new_err(format!(
            "{role}: pass a `dsn`, or discrete `host` (with optional port/user/password/database)"
        ))),
    }
}

/// PostgreSQL source connection descriptor.
#[pyclass]
#[derive(Clone)]
struct Postgres {
    dsn: String,
    statement_timeout_secs: u64,
    ca_cert_file: Option<String>,
    require_tls: bool,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
}

#[pymethods]
impl Postgres {
    #[new]
    #[pyo3(signature = (dsn=None, *, host=None, port=None, user=None, password=None, database=None, statement_timeout_secs=0, ca_cert_file=None, client_cert_file=None, client_key_file=None, require_tls=false))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        dsn: Option<String>,
        host: Option<String>,
        port: Option<u16>,
        user: Option<String>,
        password: Option<String>,
        database: Option<String>,
        statement_timeout_secs: u64,
        ca_cert_file: Option<String>,
        client_cert_file: Option<String>,
        client_key_file: Option<String>,
        require_tls: bool,
    ) -> PyResult<Self> {
        let dsn = resolve_dsn(
            "postgresql",
            "Postgres",
            dsn,
            host,
            port,
            user,
            password,
            database,
        )?;
        Ok(Postgres {
            dsn,
            statement_timeout_secs,
            ca_cert_file,
            require_tls,
            client_cert_file,
            client_key_file,
        })
    }

    fn __repr__(&self) -> String {
        "Postgres(dsn=***)".to_string()
    }
}

/// MySQL source connection descriptor (e.g. AWS RDS for MySQL).
#[pyclass]
#[derive(Clone)]
struct MySQL {
    dsn: String,
    statement_timeout_secs: u64,
    ca_cert_file: Option<String>,
    require_tls: bool,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
    utc_session: bool,
    read_only: bool,
}

#[pymethods]
impl MySQL {
    #[new]
    #[pyo3(signature = (dsn=None, *, host=None, port=None, user=None, password=None, database=None, statement_timeout_secs=0, ca_cert_file=None, require_tls=false, client_cert_file=None, client_key_file=None, utc_session=false, read_only=false))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        dsn: Option<String>,
        host: Option<String>,
        port: Option<u16>,
        user: Option<String>,
        password: Option<String>,
        database: Option<String>,
        statement_timeout_secs: u64,
        ca_cert_file: Option<String>,
        require_tls: bool,
        client_cert_file: Option<String>,
        client_key_file: Option<String>,
        utc_session: bool,
        read_only: bool,
    ) -> PyResult<Self> {
        let dsn = resolve_dsn("mysql", "MySQL", dsn, host, port, user, password, database)?;
        Ok(MySQL {
            dsn,
            statement_timeout_secs,
            ca_cert_file,
            require_tls,
            client_cert_file,
            client_key_file,
            utc_session,
            read_only,
        })
    }

    fn __repr__(&self) -> String {
        "MySQL(dsn=***)".to_string()
    }
}

/// Google BigQuery connection descriptor — usable as either a `source` or a
/// `target` for `sync()`.
///
/// Authenticates via a service-account JSON key file (`credentials_file`) if
/// given, otherwise falls back to Application Default Credentials (ADC) —
/// `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_APPLICATION_CREDENTIALS_JSON`,
/// the GCE/GKE metadata server, or the `gcloud` CLI's well-known ADC file.
///
/// `dataset_id` is only required when this is plugged in as `target=`
/// (BigQuery's equivalent of ClickHouse's `database`) — as a `source=` it's
/// unused, since `source_table`/`source_query` already carry the dataset.
///
/// `write_method` (`"insert_all"` (default) or `"storage_write"`) selects how
/// rows are written when this is a `target=`; ignored as a `source=`.
#[pyclass]
#[derive(Clone)]
struct BigQuery {
    project_id: Option<String>,
    credentials_file: Option<String>,
    credentials_json: Option<String>,
    dataset_id: Option<String>,
    write_method: String,
    archive: Option<AnyArchive>,
}

#[pymethods]
impl BigQuery {
    #[new]
    #[pyo3(signature = (project_id=None, *, credentials_file=None, credentials_json=None, dataset_id=None, write_method="storage_write".to_string(), archive=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        project_id: Option<String>,
        credentials_file: Option<String>,
        credentials_json: Option<String>,
        dataset_id: Option<String>,
        write_method: String,
        archive: Option<AnyArchive>,
    ) -> Self {
        BigQuery {
            project_id,
            credentials_file,
            credentials_json,
            dataset_id,
            write_method,
            archive,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "BigQuery(project_id={}, dataset_id={}, write_method={})",
            py_repr_opt(self.project_id.as_deref()),
            py_repr_opt(self.dataset_id.as_deref()),
            py_repr(&self.write_method)
        )
    }
}

/// Parse a declared-column spec into `ApiColumn`s. Accepts either a list of
/// `(name, type)` / `(name, type, path)` tuples, or a `{name: type}` dict
/// (with optional `paths={name: dotted_path}`).
fn parse_columns(
    columns: &Bound<'_, PyAny>,
    paths: Option<HashMap<String, String>>,
) -> PyResult<Vec<core::ApiColumn>> {
    let paths = paths.unwrap_or_default();
    let mut out = Vec::new();
    if let Ok(dict) = columns.downcast::<pyo3::types::PyDict>() {
        for (k, v) in dict.iter() {
            let name: String = k.extract()?;
            let bq_type: String = v.extract()?;
            let path = paths.get(&name).cloned();
            out.push(core::ApiColumn {
                name,
                bq_type,
                path,
            });
        }
        if out.is_empty() {
            return Err(PyRuntimeError::new_err(
                "columns is empty; declare at least one column",
            ));
        }
        return Ok(out);
    }
    for item in columns.iter()? {
        let item = item?;
        if let Ok((name, bq_type, path)) = item.extract::<(String, String, String)>() {
            out.push(core::ApiColumn {
                name,
                bq_type,
                path: Some(path),
            });
        } else if let Ok((name, bq_type)) = item.extract::<(String, String)>() {
            let path = paths.get(&name).cloned();
            out.push(core::ApiColumn {
                name,
                bq_type,
                path,
            });
        } else {
            return Err(PyRuntimeError::new_err(
                "each column must be (name, type) or (name, type, path), or use a {name: type} dict",
            ));
        }
    }
    if out.is_empty() {
        return Err(PyRuntimeError::new_err(
            "columns is empty; declare at least one column",
        ));
    }
    Ok(out)
}

/// CleverTap Data Export API source (events). Writes to BigQuery or ClickHouse.
///
/// `columns` declares the output schema (list of `(name, bq_type)` /
/// `(name, bq_type, dotted_path)` tuples, or a `{name: bq_type}` dict); `path`
/// (or `paths={name: "a.b"}`) extracts a value from the nested event JSON.
/// Auth is `account_id` + `passcode`; `region` picks the API host (default
/// `sg1` -> `https://sg1.api.clevertap.com`). The `[from_date, to_date]` window
/// (`"YYYY-MM-DD"`) is the full-refresh window / incremental first-run floor.
#[pyclass]
#[derive(Clone)]
struct CleverTap {
    base_url: String,
    account_id: String,
    passcode: String,
    event_name: String,
    batch_size: u32,
    columns: Vec<core::ApiColumn>,
    from_date: Option<String>,
    to_date: Option<String>,
    lookback_days: u32,
}

#[pymethods]
impl CleverTap {
    #[new]
    #[pyo3(signature = (account_id, passcode, event_name, columns, *, region="sg1".to_string(), batch_size=5000, from_date=None, to_date=None, lookback_days=0, paths=None, base_url=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        account_id: String,
        passcode: String,
        event_name: String,
        columns: &Bound<'_, PyAny>,
        region: String,
        batch_size: u32,
        from_date: Option<String>,
        to_date: Option<String>,
        lookback_days: u32,
        paths: Option<HashMap<String, String>>,
        base_url: Option<String>,
    ) -> PyResult<Self> {
        let columns = parse_columns(columns, paths)?;
        let base_url = base_url.unwrap_or_else(|| format!("https://{region}.api.clevertap.com"));
        Ok(CleverTap {
            base_url,
            account_id,
            passcode,
            event_name,
            batch_size,
            columns,
            from_date,
            to_date,
            lookback_days,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "CleverTap(event_name={}, columns={}, account_id=***, passcode=***)",
            py_repr(&self.event_name),
            self.columns.len()
        )
    }
}

/// AppsFlyer raw-data Pull API source (CSV report). Writes to BigQuery or ClickHouse.
///
/// `columns` declares the output schema; each column reads the CSV header equal
/// to its `path` (or its `name`). Auth is the V2.0 `api_token`. The Pull API has
/// hard daily-call/row caps — for high volume use AppsFlyer Data Locker.
#[pyclass]
#[derive(Clone)]
struct AppsFlyer {
    base_url: String,
    api_token: String,
    app_id: String,
    report_type: String,
    extra_params: HashMap<String, String>,
    columns: Vec<core::ApiColumn>,
    from_date: Option<String>,
    to_date: Option<String>,
    lookback_days: u32,
}

#[pymethods]
impl AppsFlyer {
    #[new]
    #[pyo3(signature = (api_token, app_id, report_type, columns, *, from_date=None, to_date=None, lookback_days=0, paths=None, extra_params=None, base_url="https://hq1.appsflyer.com".to_string()))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        api_token: String,
        app_id: String,
        report_type: String,
        columns: &Bound<'_, PyAny>,
        from_date: Option<String>,
        to_date: Option<String>,
        lookback_days: u32,
        paths: Option<HashMap<String, String>>,
        extra_params: Option<HashMap<String, String>>,
        base_url: String,
    ) -> PyResult<Self> {
        let columns = parse_columns(columns, paths)?;
        Ok(AppsFlyer {
            base_url,
            api_token,
            app_id,
            report_type,
            extra_params: extra_params.unwrap_or_default(),
            columns,
            from_date,
            to_date,
            lookback_days,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "AppsFlyer(app_id={}, report_type={}, columns={}, api_token=***)",
            py_repr(&self.app_id),
            py_repr(&self.report_type),
            self.columns.len()
        )
    }
}

/// Request an `HttpApi` endpoint once per id: `{id}` in its URL (or body) is
/// replaced by each id (#67). `ids` lists them; `ids_query` reads them from
/// the destination, the query's first column being the ids (on BigQuery,
/// cast it to STRING). `as_column` writes each record's id into that column,
/// which must be declared. `max_workers` is how many requests run at once.
/// A failed id fails the transfer; `retry_failed=True` retries the failed ids
/// after the others, and reports any still failing as `incomplete_export`.
#[pyclass(frozen)]
#[derive(Clone)]
struct FanOut {
    inner: core::HttpFanOut,
}

#[pymethods]
impl FanOut {
    #[new]
    #[pyo3(signature = (*, ids=None, ids_query=None, as_column=None, max_workers=4, retry_failed=false))]
    fn new(
        ids: Option<Vec<String>>,
        ids_query: Option<String>,
        as_column: Option<String>,
        max_workers: usize,
        retry_failed: bool,
    ) -> PyResult<Self> {
        if ids.is_some() == ids_query.is_some() {
            return Err(PyValueError::new_err(
                "FanOut needs exactly one of ids and ids_query",
            ));
        }
        if max_workers == 0 {
            return Err(PyValueError::new_err(
                "FanOut max_workers must be at least 1",
            ));
        }
        Ok(FanOut {
            inner: core::HttpFanOut {
                ids,
                ids_query,
                as_column,
                max_workers,
                retry_failed,
            },
        })
    }

    fn __repr__(&self) -> String {
        let f = &self.inner;
        let source = match (&f.ids, &f.ids_query) {
            (Some(ids), _) => format!("ids=<{} ids>", ids.len()),
            (None, Some(q)) => format!("ids_query={}", py_repr(q)),
            (None, None) => String::new(),
        };
        format!(
            "FanOut({source}, as_column={}, max_workers={}, retry_failed={})",
            py_repr_opt(f.as_column.as_deref()),
            f.max_workers,
            if f.retry_failed { "True" } else { "False" },
        )
    }
}

/// Page-number pagination for `HttpApi`: sends `?{page}=start, start+1, ...`,
/// plus `?{size}=size_value` unless `size` is `None`. Stops on an empty page,
/// or a page shorter than `size_value` (#67).
#[pyclass(frozen)]
#[derive(Clone)]
struct PageParams {
    inner: core::HttpPaging,
}

#[pymethods]
impl PageParams {
    #[new]
    #[pyo3(signature = (*, page="page".to_string(), size=Some("limit".to_string()), size_value=100, start=1))]
    fn new(page: String, size: Option<String>, size_value: u64, start: u64) -> PyResult<Self> {
        if size_value == 0 {
            return Err(PyValueError::new_err("size_value must be at least 1"));
        }
        Ok(PageParams {
            inner: core::HttpPaging::Page {
                param: page,
                size_param: size,
                size: size_value,
                start,
            },
        })
    }

    fn __repr__(&self) -> String {
        match &self.inner {
            core::HttpPaging::Page {
                param,
                size_param,
                size,
                start,
            } => format!(
                "PageParams(page={}, size={}, size_value={size}, start={start})",
                py_repr(param),
                py_repr_opt(size_param.as_deref())
            ),
            core::HttpPaging::Offset { .. } => unreachable!(),
        }
    }
}

/// Offset pagination for `HttpApi`: sends `?{offset}=0, size_value,
/// 2*size_value, ...`, plus `?{size}=size_value` unless `size` is `None`.
/// Stops on an empty page, or a page shorter than `size_value` (#67).
#[pyclass(frozen)]
#[derive(Clone)]
struct OffsetParams {
    inner: core::HttpPaging,
}

#[pymethods]
impl OffsetParams {
    #[new]
    #[pyo3(signature = (*, offset="offset".to_string(), size=Some("limit".to_string()), size_value=100))]
    fn new(offset: String, size: Option<String>, size_value: u64) -> PyResult<Self> {
        if size_value == 0 {
            return Err(PyValueError::new_err("size_value must be at least 1"));
        }
        Ok(OffsetParams {
            inner: core::HttpPaging::Offset {
                param: offset,
                size_param: size,
                size: size_value,
            },
        })
    }

    fn __repr__(&self) -> String {
        match &self.inner {
            core::HttpPaging::Offset {
                param,
                size_param,
                size,
            } => format!(
                "OffsetParams(offset={}, size={}, size_value={size})",
                py_repr(param),
                py_repr_opt(size_param.as_deref())
            ),
            core::HttpPaging::Page { .. } => unreachable!(),
        }
    }
}

/// A response that means "you're blocked for a while", such as a firewall's
/// HTML `403` page: matched on `status` and a `Content-Type` that starts with
/// `content_type`. Every request of the transfer then pauses `pause_secs`,
/// without using up a request's attempts, and the transfer fails once the
/// pauses pass `pause_budget_secs` (#67).
#[pyclass(frozen)]
#[derive(Clone)]
struct BlockPage {
    inner: core::HttpBlockPage,
}

#[pymethods]
impl BlockPage {
    #[new]
    #[pyo3(signature = (*, status=403, content_type="text/html".to_string(), pause_secs=120, pause_budget_secs=1200))]
    fn new(status: u16, content_type: String, pause_secs: u64, pause_budget_secs: u64) -> Self {
        BlockPage {
            inner: core::HttpBlockPage {
                status,
                content_type,
                pause_secs,
                pause_budget_secs,
            },
        }
    }

    fn __repr__(&self) -> String {
        let b = &self.inner;
        format!(
            "BlockPage(status={}, content_type={}, pause_secs={}, pause_budget_secs={})",
            b.status,
            py_repr(&b.content_type),
            b.pause_secs,
            b.pause_budget_secs
        )
    }
}

/// Which `HttpApi` responses are retried (#67). `attempts` counts the first
/// one. `statuses` replaces the default set, `429` and every `5xx`.
/// `body_contains` maps a status to texts: a response with that status whose
/// body contains one is retried too, `200` included. `block_page` pauses every
/// request on a block page.
#[pyclass(frozen)]
#[derive(Clone)]
struct RetryPolicy {
    inner: core::HttpRetry,
}

#[pymethods]
impl RetryPolicy {
    #[new]
    #[pyo3(signature = (*, attempts=4, statuses=None, body_contains=None, block_page=None))]
    fn new(
        attempts: u32,
        statuses: Option<Vec<u16>>,
        body_contains: Option<BTreeMap<u16, Vec<String>>>,
        block_page: Option<BlockPage>,
    ) -> PyResult<Self> {
        if attempts == 0 {
            return Err(PyValueError::new_err(
                "RetryPolicy attempts must be at least 1",
            ));
        }
        Ok(RetryPolicy {
            inner: core::HttpRetry {
                attempts,
                statuses,
                body_contains: body_contains.unwrap_or_default().into_iter().collect(),
                block_page: block_page.map(|b| b.inner),
            },
        })
    }

    fn __repr__(&self) -> String {
        let r = &self.inner;
        format!(
            "RetryPolicy(attempts={}, statuses={:?}, body_contains={:?}, block_page={})",
            r.attempts,
            r.statuses,
            r.body_contains,
            if r.block_page.is_some() {
                "BlockPage(...)"
            } else {
                "None"
            },
        )
    }
}

/// An `HttpApi` `auth=` callable, as core takes it: called for every request
/// from a Tokio worker thread, taking the GIL for each call. It gets the
/// method, the path and query, and the `Date` header value, and returns a
/// mapping of headers.
fn http_auth(cb: Arc<PyObject>) -> core::HttpAuth {
    core::HttpAuth(Arc::new(
        move |method: &str, path_and_query: &str, date: &str| {
            Python::with_gil(|py| {
                let out = cb
                    .call1(py, (method, path_and_query, date))
                    .and_then(|v| v.extract::<HashMap<String, String>>(py))
                    .map_err(|e| {
                        core::EtlError::other(format!("HttpApi auth callable failed: {e}"))
                    })?;
                Ok(out.into_iter().collect())
            })
        },
    ))
}

/// Generic HTTP/REST or CSV API source (BigQuery or ClickHouse destination).
///
/// Issues a `GET`/`POST` to `url` with the given `headers` (put auth here), then
/// parses the response as JSON (`format="json"`, with `records_path` locating
/// the records array) or CSV (`format="csv"`). `{from}`/`{to}` in `url`/`body`
/// are replaced with the window dates. For cursor pagination, set
/// `next_cursor_path` (where the next cursor is in the JSON response) and
/// `cursor_param` (the query param to send it back as). Declare the output
/// schema via `columns` (same forms as `CleverTap`).
#[pyclass]
#[derive(Clone)]
struct HttpApi {
    url: String,
    method: String,
    headers: HashMap<String, String>,
    body: Option<String>,
    format: core::HttpFormat,
    next_cursor_path: Option<String>,
    cursor_param: Option<String>,
    allow_missing_records_path: bool,
    paging: Option<core::HttpPaging>,
    fan_out: Option<core::HttpFanOut>,
    window_days: Option<u32>,
    max_requests_per_second: Option<f64>,
    retry: core::HttpRetry,
    auth: Option<Arc<PyObject>>,
    state_id: Option<String>,
    columns: Vec<core::ApiColumn>,
    from_date: Option<String>,
    to_date: Option<String>,
    lookback_days: u32,
}

#[pymethods]
impl HttpApi {
    #[new]
    #[pyo3(signature = (url, columns, *, method="GET".to_string(), headers=None, body=None, format="json".to_string(), records_path=None, next_cursor_path=None, cursor_param=None, allow_missing_records_path=false, page=None, offset=None, fan_out=None, window_days=None, max_requests_per_second=None, retry=None, auth=None, state_id=None, from_date=None, to_date=None, lookback_days=0, paths=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        url: String,
        columns: &Bound<'_, PyAny>,
        method: String,
        headers: Option<HashMap<String, String>>,
        body: Option<String>,
        format: String,
        records_path: Option<String>,
        next_cursor_path: Option<String>,
        cursor_param: Option<String>,
        allow_missing_records_path: bool,
        page: Option<PageParams>,
        offset: Option<OffsetParams>,
        fan_out: Option<FanOut>,
        window_days: Option<u32>,
        max_requests_per_second: Option<f64>,
        retry: Option<RetryPolicy>,
        auth: Option<PyObject>,
        state_id: Option<String>,
        from_date: Option<String>,
        to_date: Option<String>,
        lookback_days: u32,
        paths: Option<HashMap<String, String>>,
        py: Python<'_>,
    ) -> PyResult<Self> {
        let columns = parse_columns(columns, paths)?;
        let format = match format.to_ascii_lowercase().as_str() {
            "json" => core::HttpFormat::Json { records_path },
            "csv" => core::HttpFormat::Csv,
            other => {
                return Err(PyRuntimeError::new_err(format!(
                    "invalid format {other:?}; expected 'json' or 'csv'"
                )))
            }
        };
        match (&next_cursor_path, &cursor_param) {
            (Some(_), Some(_)) | (None, None) => {}
            _ => {
                return Err(PyRuntimeError::new_err(
                    "next_cursor_path and cursor_param must be set together for cursor pagination",
                ))
            }
        }
        if page.is_some() && offset.is_some() {
            return Err(PyValueError::new_err("choose one of page= and offset="));
        }
        if let Some(cb) = &auth {
            if !cb.bind(py).is_callable() {
                return Err(PyValueError::new_err(
                    "auth must be a callable: auth(method, path_and_query, date) -> dict of headers",
                ));
            }
        }
        let api = HttpApi {
            url,
            method,
            headers: headers.unwrap_or_default(),
            body,
            format,
            next_cursor_path,
            cursor_param,
            allow_missing_records_path,
            paging: page.map(|p| p.inner).or(offset.map(|o| o.inner)),
            fan_out: fan_out.map(|f| f.inner),
            window_days,
            max_requests_per_second,
            retry: retry.map(|r| r.inner).unwrap_or_default(),
            auth: auth.map(Arc::new),
            state_id,
            columns,
            from_date,
            to_date,
            lookback_days,
        };
        // Checked here, not first at `sync()`, so a mistake in the constructor
        // call surfaces where it was made.
        api.to_core()
            .validate()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(api)
    }

    fn __repr__(&self) -> String {
        // headers may carry auth — never echo them; nor what a url may hide.
        format!(
            "HttpApi(url={}, method={}, columns={}, headers=***)",
            py_repr(&core::mask_url(&self.url)),
            py_repr(&self.method),
            self.columns.len()
        )
    }
}

impl HttpApi {
    fn to_core(&self) -> core::HttpApiConfig {
        core::HttpApiConfig {
            url: self.url.clone(),
            method: self.method.clone(),
            headers: self.headers.clone(),
            body: self.body.clone(),
            format: self.format.clone(),
            next_cursor_path: self.next_cursor_path.clone(),
            cursor_param: self.cursor_param.clone(),
            allow_missing_records_path: self.allow_missing_records_path,
            paging: self.paging.clone(),
            fan_out: self.fan_out.clone(),
            window_days: self.window_days,
            max_requests_per_second: self.max_requests_per_second,
            retry: self.retry.clone(),
            auth: self.auth.clone().map(http_auth),
            state_id: self.state_id.clone(),
            columns: self.columns.clone(),
            from_date: self.from_date.clone(),
            to_date: self.to_date.clone(),
            lookback_days: self.lookback_days,
        }
    }
}

/// The serialized Arrow IPC stream `quickhouse.from_pandas` produces.
///
/// A hand-written extractor rather than `Vec<u8>`: the derived one would accept
/// any sequence of small ints, so a caller passing something odd would be
/// matched here instead of failing against the real descriptors.
///
/// The bytes are copied out while the GIL is still held. pyo3 0.22 offers
/// `PyBackedBytes`, which would avoid the copy, but it keeps a `Py<PyBytes>`
/// alive — and this module's whole boundary discipline (see the module docs) is
/// that no live Python object crosses `allow_threads`. The copy is the price of
/// that, and it is paid once.
struct FrameBytes(Vec<u8>);

impl<'py> FromPyObject<'py> for FrameBytes {
    fn extract_bound(ob: &Bound<'py, PyAny>) -> PyResult<Self> {
        Ok(FrameBytes(
            ob.downcast::<pyo3::types::PyBytes>()
                .map_err(|_| {
                    PyRuntimeError::new_err(
                        "expected a connection descriptor (Postgres, MySQL, BigQuery, ClickHouse, \
                         CleverTap, AppsFlyer, HttpApi) as the sync() source",
                    )
                })?
                .as_bytes()
                .to_vec(),
        ))
    }
}

/// Accepts `Postgres`, `MySQL`, `BigQuery`, `ClickHouse`, `CleverTap`,
/// `AppsFlyer`, or `HttpApi` as `sync()`'s `source` argument.
///
/// `Frame` is private and undocumented: it is how `quickhouse.from_pandas`
/// hands an already-serialized DataFrame to the engine, and it is last so every
/// real descriptor is tried first.
// Extracted once per call, so `HttpApi`'s size costs nothing worth a `Box`.
#[allow(clippy::large_enum_variant)]
#[derive(FromPyObject)]
enum AnySource {
    Postgres(Postgres),
    MySQL(MySQL),
    BigQuery(BigQuery),
    ClickHouse(ClickHouse),
    CleverTap(CleverTap),
    AppsFlyer(AppsFlyer),
    HttpApi(HttpApi),
    Frame(FrameBytes),
}

impl AnySource {
    /// True when this descriptor carries an `archive` that will be dropped.
    /// `ClickHouse` and `BigQuery` double as destinations, so both accept an
    /// `archive=` that only means something in that role; core turns this
    /// into a `WarningKind::IgnoredSourceArchive` so the mistake is visible
    /// instead of producing no backup and no complaint.
    fn archive_ignored(&self) -> bool {
        match self {
            AnySource::ClickHouse(c) => c.archive.is_some(),
            AnySource::BigQuery(b) => b.archive.is_some(),
            _ => false,
        }
    }
}

impl From<AnySource> for core::SourceConfig {
    fn from(source: AnySource) -> Self {
        match source {
            AnySource::Postgres(p) => core::SourceConfig::Postgres(core::PostgresConfig {
                dsn: p.dsn,
                statement_timeout_secs: p.statement_timeout_secs,
                ca_cert_file: p.ca_cert_file,
                require_tls: p.require_tls,
                client_cert_file: p.client_cert_file,
                client_key_file: p.client_key_file,
            }),
            AnySource::MySQL(m) => core::SourceConfig::MySql(core::MySqlConfig {
                dsn: m.dsn,
                statement_timeout_secs: m.statement_timeout_secs,
                ca_cert_file: m.ca_cert_file,
                require_tls: m.require_tls,
                client_cert_file: m.client_cert_file,
                client_key_file: m.client_key_file,
                utc_session: m.utc_session,
                read_only: m.read_only,
            }),
            AnySource::BigQuery(b) => core::SourceConfig::BigQuery(core::BigQueryConfig {
                project_id: b.project_id,
                credentials_file: b.credentials_file,
                credentials_json: b.credentials_json,
                // dataset_id is a target-only field (see BigQuery's doc comment) — ignored here.
            }),
            AnySource::ClickHouse(c) => {
                core::SourceConfig::ClickHouse(core::ClickHouseSourceConfig {
                    url: c.url,
                    database: c.database,
                    user: c.user,
                    password: c.password,
                    statement_timeout_secs: c.statement_timeout_secs,
                    settings: c.settings,
                    read_final: c.read_final,
                    // compression/archive/insert_dedup_token are write-path
                    // fields (see ClickHouse's doc comment) — ignored here.
                })
            }
            AnySource::CleverTap(c) => core::SourceConfig::CleverTap(core::CleverTapConfig {
                base_url: c.base_url,
                account_id: c.account_id,
                passcode: c.passcode,
                event_name: c.event_name,
                batch_size: c.batch_size,
                columns: c.columns,
                from_date: c.from_date,
                to_date: c.to_date,
                lookback_days: c.lookback_days,
            }),
            AnySource::AppsFlyer(a) => core::SourceConfig::AppsFlyer(core::AppsFlyerConfig {
                base_url: a.base_url,
                api_token: a.api_token,
                app_id: a.app_id,
                report_type: a.report_type,
                extra_params: a.extra_params,
                columns: a.columns,
                from_date: a.from_date,
                to_date: a.to_date,
                lookback_days: a.lookback_days,
            }),
            AnySource::HttpApi(h) => core::SourceConfig::HttpApi(h.to_core()),
            AnySource::Frame(b) => core::SourceConfig::Arrow(core::ArrowFrameConfig {
                ipc: b.0.into(),
                label: None,
            }),
        }
    }
}

/// Optional S3 (or S3-compatible, e.g. MinIO) data-lake archive attached to a
/// `ClickHouse` or `BigQuery` destination via its `archive=` parameter —
/// every batch synced is also written as Parquet, one file per parallel
/// partition, to `s3://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
/// part-<partition>.parquet`. A secondary, best-effort-free backup/historical
/// side channel; omitting `archive` entirely disables it and has zero effect
/// on the destination write path. See `GcsArchive` for the GCS equivalent.
///
/// `region`/`access_key_id`/`secret_access_key` default to the standard AWS
/// credential chain (env vars, IAM role) when omitted — set them explicitly
/// to override, or to point at an S3-compatible service via `endpoint`
/// (plain HTTP is allowed automatically whenever `endpoint` is set; real AWS
/// S3 always uses HTTPS).
#[pyclass]
#[derive(Clone)]
struct S3Archive {
    bucket: String,
    prefix: String,
    region: Option<String>,
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    endpoint: Option<String>,
    compression: String,
}

#[pymethods]
impl S3Archive {
    #[new]
    #[pyo3(signature = (bucket, *, prefix="".to_string(), region=None, access_key_id=None, secret_access_key=None, endpoint=None, compression="zstd".to_string()))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        bucket: String,
        prefix: String,
        region: Option<String>,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        endpoint: Option<String>,
        compression: String,
    ) -> PyResult<Self> {
        // Checked here, not first at `sync()`, which is too late for a wrong
        // literal in the constructor call (#45).
        parse_parquet_compression(&compression)?;
        Ok(S3Archive {
            bucket,
            prefix,
            region,
            access_key_id,
            secret_access_key,
            endpoint,
            compression,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "S3Archive(bucket={}, prefix={}, endpoint={})",
            py_repr(&self.bucket),
            py_repr(&self.prefix),
            py_repr_opt(self.endpoint.as_deref())
        )
    }
}

/// Optional Google Cloud Storage data-lake archive — the GCS counterpart of
/// `S3Archive`, attached to a `ClickHouse` or `BigQuery` destination via its
/// `archive=` parameter and writing the identical Hive-style layout to
/// `gs://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
/// part-<partition>.parquet`.
///
/// With neither `credentials_file` nor `credentials_json` set, credentials
/// resolve from the environment (`SERVICE_ACCOUNT`, `GOOGLE_SERVICE_ACCOUNT*`)
/// and Application Default Credentials, exactly as for the `BigQuery`
/// descriptor. `credentials_json` takes precedence over `credentials_file`.
///
/// `endpoint` sets an alternate GCS base URL (a proxy or private endpoint)
/// and makes the request unauthenticated; leave it unset for ordinary GCS.
/// Unlike S3 there is no region to set.
#[pyclass]
#[derive(Clone)]
struct GcsArchive {
    bucket: String,
    prefix: String,
    credentials_file: Option<String>,
    credentials_json: Option<String>,
    endpoint: Option<String>,
    compression: String,
}

#[pymethods]
impl GcsArchive {
    #[new]
    #[pyo3(signature = (bucket, *, prefix="".to_string(), credentials_file=None, credentials_json=None, endpoint=None, compression="zstd".to_string()))]
    fn new(
        bucket: String,
        prefix: String,
        credentials_file: Option<String>,
        credentials_json: Option<String>,
        endpoint: Option<String>,
        compression: String,
    ) -> PyResult<Self> {
        // As for `S3Archive`: a bad literal fails the call that holds it.
        parse_parquet_compression(&compression)?;
        Ok(GcsArchive {
            bucket,
            prefix,
            credentials_file,
            credentials_json,
            endpoint,
            compression,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "GcsArchive(bucket={}, prefix={}, endpoint={})",
            py_repr(&self.bucket),
            py_repr(&self.prefix),
            py_repr_opt(self.endpoint.as_deref())
        )
    }
}

/// Accepts either archive backend as a destination's `archive=` argument.
/// Unlike `AnyDestination` this needs no `#[allow(clippy::large_enum_variant)]`
/// — both variants are a handful of `Option<String>`s and differ by ~24 bytes.
#[derive(FromPyObject, Clone)]
enum AnyArchive {
    S3(S3Archive),
    Gcs(GcsArchive),
}

/// Convert a destination's `archive=` into core config. Shared by both
/// destination arms of `AnyDestination::into_config`, so ClickHouse and
/// BigQuery cannot drift in how they validate an archive.
///
/// The non-empty-bucket check lives here rather than in core: `object_store`'s
/// builders accept an empty bucket name and it would only surface later as a
/// rejected request, and this mirrors how `BigQueryDestConfig::dataset_id`
/// requiredness is checked at this same boundary.
fn archive_config(archive: Option<AnyArchive>) -> PyResult<Option<core::ArchiveConfig>> {
    let Some(a) = archive else {
        return Ok(None);
    };
    Ok(Some(match a {
        AnyArchive::S3(a) => {
            if a.bucket.is_empty() {
                return Err(PyRuntimeError::new_err(
                    "S3Archive(...) requires a non-empty bucket",
                ));
            }
            core::ArchiveConfig::S3(core::S3ArchiveConfig {
                bucket: a.bucket,
                prefix: a.prefix,
                region: a.region,
                access_key_id: a.access_key_id,
                secret_access_key: a.secret_access_key,
                endpoint: a.endpoint,
                compression: parse_parquet_compression(&a.compression)?,
            })
        }
        AnyArchive::Gcs(a) => {
            if a.bucket.is_empty() {
                return Err(PyRuntimeError::new_err(
                    "GcsArchive(...) requires a non-empty bucket",
                ));
            }
            core::ArchiveConfig::Gcs(core::GcsArchiveConfig {
                bucket: a.bucket,
                prefix: a.prefix,
                credentials_file: a.credentials_file,
                credentials_json: a.credentials_json,
                endpoint: a.endpoint,
                compression: parse_parquet_compression(&a.compression)?,
            })
        }
    }))
}

/// ClickHouse connection descriptor — usable as either a `source` or a
/// `target` for `sync()`, like `BigQuery`.
///
/// `url`, `database`, `user`, `password` and `settings` apply in both roles.
/// `compression`, `archive` and `insert_dedup_token` are write-path only and
/// are ignored when this is plugged in as a `source=`; `statement_timeout_secs`
/// and `final` are read-path only and are ignored as a `target=`.
///
/// As a source, reads go over the same HTTP interface in `FORMAT ArrowStream`,
/// which makes ClickHouse -> ClickHouse (a cross-cluster or cross-database
/// copy) and ClickHouse -> BigQuery (publishing a mart into a warehouse) both
/// ordinary transfers with the full partition / incremental / chunk-resume
/// machinery behind them.
#[pyclass]
#[derive(Clone)]
struct ClickHouse {
    url: String,
    database: String,
    user: String,
    password: String,
    compression: String,
    archive: Option<AnyArchive>,
    settings: BTreeMap<String, String>,
    insert_dedup_token: bool,
    statement_timeout_secs: u64,
    /// `final=`: see `core::ClickHouseSourceConfig::read_final`.
    read_final: Option<bool>,
}

#[pymethods]
impl ClickHouse {
    /// `final` is a reserved word in Rust, so the argument is the raw
    /// identifier `r#final`, which pyo3 exposes to Python as `final`.
    #[new]
    #[pyo3(signature = (url, *, database="default".to_string(), user="default".to_string(), password="".to_string(), compression="zstd".to_string(), archive=None, settings=None, insert_dedup_token=false, statement_timeout_secs=0, r#final=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        url: String,
        database: String,
        user: String,
        password: String,
        compression: String,
        archive: Option<AnyArchive>,
        settings: Option<BTreeMap<String, String>>,
        insert_dedup_token: bool,
        statement_timeout_secs: u64,
        r#final: Option<bool>,
    ) -> Self {
        ClickHouse {
            url,
            database,
            user,
            password,
            compression,
            archive,
            settings: settings.unwrap_or_default(),
            insert_dedup_token,
            statement_timeout_secs,
            read_final: r#final,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "ClickHouse(url={}, database={})",
            py_repr(&core::mask_url(&self.url)),
            py_repr(&self.database)
        )
    }
}

/// CSV files on a local path, as a `sync()` target (new in 0.21.0). Each
/// table is a folder, `<path>/<dest_table>/`, of part files
/// (`part-<run_id>-<n>.csv`, or `.csv.gz` with `compression="gzip"`) and a
/// `_quickhouse_manifest.json`. A destination only: it can't be a `source=`.
///
/// `delimiter` is one ASCII character other than `"`, CR or LF. `header`
/// writes the column names as the first row of every part. A part closes and
/// the next opens every `max_rows_per_file` rows. The values are checked
/// here, so a bad one fails at construction rather than inside `sync()`.
#[pyclass]
#[derive(Clone)]
struct Csv {
    path: std::path::PathBuf,
    delimiter: u8,
    header: bool,
    compression: core::CsvCompression,
    max_rows_per_file: u64,
}

#[pymethods]
impl Csv {
    #[new]
    #[pyo3(signature = (path, *, delimiter=",".to_string(), header=true, compression=None, max_rows_per_file=1_000_000))]
    fn new(
        path: std::path::PathBuf,
        delimiter: String,
        header: bool,
        compression: Option<String>,
        max_rows_per_file: u64,
    ) -> PyResult<Self> {
        if path.as_os_str().is_empty() {
            return Err(PyValueError::new_err("Csv(path) needs a non-empty path"));
        }
        let delimiter = match delimiter.as_bytes() {
            [b] if core::sink::csv::check_delimiter(*b).is_ok() => *b,
            _ => {
                return Err(PyValueError::new_err(format!(
                    "Csv(delimiter={}): the delimiter must be one ASCII character other than a \
                     double quote, CR or LF",
                    py_repr(&delimiter)
                )))
            }
        };
        let compression = match compression
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None => core::CsvCompression::None,
            Some("gzip") => core::CsvCompression::Gzip,
            Some(_) => {
                return Err(PyValueError::new_err(format!(
                    "Csv(compression={}): expected None or 'gzip'",
                    py_repr_opt(compression.as_deref())
                )))
            }
        };
        if max_rows_per_file == 0 {
            return Err(PyValueError::new_err(
                "Csv(max_rows_per_file=0): it must be at least 1",
            ));
        }
        Ok(Csv {
            path,
            delimiter,
            header,
            compression,
            max_rows_per_file,
        })
    }

    fn __repr__(&self) -> String {
        let path = self.path.display().to_string();
        let delimiter = (self.delimiter as char).to_string();
        format!(
            "Csv(path={}, delimiter={}, header={}, compression={}, max_rows_per_file={})",
            py_repr(&path),
            py_repr(&delimiter),
            if self.header { "True" } else { "False" },
            py_repr_opt(self.compression.label()),
            self.max_rows_per_file
        )
    }
}

/// Accepts `ClickHouse`, `BigQuery` or `Csv` as `sync()`'s `target` argument.
///
/// `#[allow(clippy::large_enum_variant)]`: the `ClickHouse` descriptor is a few
/// hundred bytes wider than the `BigQuery` one — its `url`/`database`/`user`/
/// `password` strings and `settings` map, since both now carry an `archive` —
/// and the obvious fix, boxing the variant, doesn't apply here: `FromPyObject`
/// is derived and pyo3 has no `Box<T>` extraction to derive through. One
/// short-lived value per `sync()` call; not worth a hand-written extractor.
#[allow(clippy::large_enum_variant)]
#[derive(FromPyObject)]
enum AnyDestination {
    ClickHouse(ClickHouse),
    BigQuery(BigQuery),
    Csv(Csv),
}

impl AnyDestination {
    /// Fallible unlike `AnySource`'s plain `From` — a BigQuery target without
    /// `dataset_id` is a config error we can catch here, before ever
    /// touching the network.
    fn into_config(self) -> PyResult<core::DestinationConfig> {
        match self {
            AnyDestination::ClickHouse(c) => {
                let archive = archive_config(c.archive)?;
                Ok(core::DestinationConfig::ClickHouse(
                    core::ClickHouseConfig {
                        url: c.url,
                        database: c.database,
                        user: c.user,
                        password: c.password,
                        compression: parse_compression(&c.compression)?,
                        insert_dedup_token: c.insert_dedup_token,
                        settings: c.settings,
                        archive,
                    },
                ))
            }
            AnyDestination::BigQuery(b) => {
                let dataset_id = b.dataset_id.ok_or_else(|| {
                    PyRuntimeError::new_err(
                        "BigQuery(...) used as a sync() target requires dataset_id, \
                         e.g. quickhouse.BigQuery(\"my-project\", dataset_id=\"analytics\")",
                    )
                })?;
                Ok(core::DestinationConfig::BigQuery(
                    core::BigQueryDestConfig {
                        project_id: b.project_id,
                        credentials_file: b.credentials_file,
                        credentials_json: b.credentials_json,
                        dataset_id,
                        write_method: parse_bq_write_method(&b.write_method)?,
                        archive: archive_config(b.archive)?,
                    },
                ))
            }
            AnyDestination::Csv(c) => Ok(core::DestinationConfig::Csv(core::CsvDestConfig {
                path: c.path,
                delimiter: c.delimiter,
                header: c.header,
                compression: c.compression,
                max_rows_per_file: c.max_rows_per_file,
            })),
        }
    }
}

/// Live progress passed to an `on_progress` callback.
#[pyclass]
#[derive(Clone)]
struct Progress {
    #[pyo3(get)]
    rows_read: u64,
    #[pyo3(get)]
    rows_written: u64,
    #[pyo3(get)]
    bytes_written: u64,
    #[pyo3(get)]
    elapsed_secs: f64,
    #[pyo3(get)]
    rows_per_sec: f64,
}

#[pymethods]
impl Progress {
    fn __repr__(&self) -> String {
        format!(
            "Progress(rows_written={}, rows_per_sec={:.0}, elapsed_secs={:.1})",
            self.rows_written, self.rows_per_sec, self.elapsed_secs
        )
    }
}

impl From<core::Progress> for Progress {
    fn from(p: core::Progress) -> Self {
        Progress {
            rows_read: p.rows_read,
            rows_written: p.rows_written,
            bytes_written: p.bytes_written,
            elapsed_secs: p.elapsed_secs,
            rows_per_sec: p.rows_per_sec,
        }
    }
}

/// Context passed to a `validate=` staged-validation callback: the per-run
/// staging table (fully loaded, not yet promoted) and where it lives.
#[pyclass]
#[derive(Clone)]
struct StagedInfo {
    #[pyo3(get)]
    staging_table: String,
    #[pyo3(get)]
    database: String,
    #[pyo3(get)]
    dest_kind: String,
    #[pyo3(get)]
    rows_written: u64,
}

#[pymethods]
impl StagedInfo {
    fn __repr__(&self) -> String {
        format!(
            "StagedInfo(staging_table={}, database={}, dest_kind={}, rows_written={})",
            py_repr(&self.staging_table),
            py_repr(&self.database),
            py_repr(&self.dest_kind),
            self.rows_written
        )
    }
}

impl StagedInfo {
    fn from_core(info: &core::StagedInfo) -> Self {
        StagedInfo {
            staging_table: info.staging_table.clone(),
            database: info.database.clone(),
            dest_kind: match info.dest_kind {
                core::config::DestKind::ClickHouse => "clickhouse".to_string(),
                core::config::DestKind::BigQuery => "bigquery".to_string(),
                core::config::DestKind::Csv => "csv".to_string(),
                core::config::DestKind::Memory => "memory".to_string(),
            },
            rows_written: info.rows_written,
        }
    }
}

/// Summary returned by `sync`.
/// One structured warning from a transfer — a condition quickhouse detected,
/// recovered from, and kept going past, but which changed what the destination
/// now holds.
///
/// Named `TransferWarning`, not `Warning`, because `Warning` is a Python
/// builtin exception class and shadowing it in a caller's namespace would be a
/// trap. These are values, not exceptions: nothing is raised, and it is the
/// caller who decides whether any of them should fail their run.
#[pyclass]
struct TransferWarning {
    /// Stable machine-readable kind, e.g. `"collapsed_bool"`. Match on this;
    /// `message` is human-facing and its wording is not stable.
    #[pyo3(get)]
    kind: String,
    /// Source column responsible, or `None` for a table-level condition.
    #[pyo3(get)]
    column: Option<String>,
    /// How many values/rows tripped the condition.
    #[pyo3(get)]
    count: u64,
    /// A representative offending value where one was free to capture.
    #[pyo3(get)]
    sample: Option<String>,
    #[pyo3(get)]
    message: String,
}

#[pymethods]
impl TransferWarning {
    fn __repr__(&self) -> String {
        format!(
            "TransferWarning(kind={}, column={}, count={}, sample={})",
            py_repr(&self.kind),
            py_repr_opt(self.column.as_deref()),
            self.count,
            py_repr_opt(self.sample.as_deref())
        )
    }

    fn __str__(&self) -> String {
        self.message.clone()
    }
}

impl TransferWarning {
    fn from_core(w: &core::TransferWarning) -> Self {
        Self {
            kind: w.kind.as_str().to_string(),
            column: w.column.clone(),
            count: w.count,
            sample: w.sample.clone(),
            message: w.message.clone(),
        }
    }
}

#[pyclass]
struct TransferResult {
    #[pyo3(get)]
    rows_read: u64,
    #[pyo3(get)]
    rows_written: u64,
    #[pyo3(get)]
    bytes_written: u64,
    #[pyo3(get)]
    rows_deleted: u64,
    #[pyo3(get)]
    duration_secs: f64,
    #[pyo3(get)]
    read_secs: f64,
    #[pyo3(get)]
    stage_secs: f64,
    #[pyo3(get)]
    promote_secs: f64,
    #[pyo3(get)]
    new_watermark: Option<String>,
    #[pyo3(get)]
    warnings: Vec<Py<TransferWarning>>,
    #[pyo3(get)]
    rows_written_failed_attempts: u64,
}

impl TransferResult {
    fn from_core(py: Python<'_>, result: core::TransferResult) -> PyResult<Self> {
        // Warnings are re-boxed as Python objects here rather than lazily, so a
        // caller can hold onto `result.warnings` after the GIL is handed back.
        let warnings = result
            .warnings
            .iter()
            .map(|w| Py::new(py, TransferWarning::from_core(w)))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(TransferResult {
            rows_read: result.rows_read,
            rows_written: result.rows_written,
            bytes_written: result.bytes_written,
            rows_deleted: result.rows_deleted,
            duration_secs: result.duration_secs,
            read_secs: result.read_secs,
            stage_secs: result.stage_secs,
            promote_secs: result.promote_secs,
            new_watermark: result.new_watermark,
            warnings,
            rows_written_failed_attempts: result.rows_written_failed_attempts,
        })
    }
}

#[pymethods]
impl TransferResult {
    fn __repr__(&self) -> String {
        format!(
            "TransferResult(rows_read={}, rows_written={}, bytes_written={}, rows_deleted={}, \
             duration_secs={:.3}, read_secs={:.3}, stage_secs={:.3}, promote_secs={:.3}, \
             new_watermark={}, warnings={}, rows_written_failed_attempts={})",
            self.rows_read,
            self.rows_written,
            self.bytes_written,
            self.rows_deleted,
            self.duration_secs,
            self.read_secs,
            self.stage_secs,
            self.promote_secs,
            py_repr_opt(self.new_watermark.as_deref()),
            self.warnings.len(),
            self.rows_written_failed_attempts,
        )
    }
}

/// What a `reconcile_keys()` diff found, and what it did about it.
#[pyclass]
struct ReconcileResult {
    #[pyo3(get)]
    source_keys: u64,
    #[pyo3(get)]
    dest_keys: u64,
    #[pyo3(get)]
    orphan_keys: u64,
    #[pyo3(get)]
    missing_keys: u64,
    #[pyo3(get)]
    rows_deleted: u64,
    #[pyo3(get)]
    orphan_sample: Vec<String>,
    #[pyo3(get)]
    missing_sample: Vec<String>,
    #[pyo3(get)]
    duration_secs: f64,
}

#[pymethods]
impl ReconcileResult {
    fn __repr__(&self) -> String {
        format!(
            "ReconcileResult(source_keys={}, dest_keys={}, orphan_keys={}, missing_keys={}, \
             rows_deleted={}, duration_secs={:.3})",
            self.source_keys,
            self.dest_keys,
            self.orphan_keys,
            self.missing_keys,
            self.rows_deleted,
            self.duration_secs,
        )
    }
}

/// One column's drift, from `reconcile_values()`.
#[pyclass]
struct ColumnDrift {
    #[pyo3(get)]
    column: String,
    #[pyo3(get)]
    compared: u64,
    #[pyo3(get)]
    mismatched: u64,
    #[pyo3(get)]
    null_in_dest_only: u64,
    #[pyo3(get)]
    null_in_source_only: u64,
    #[pyo3(get)]
    sample: Vec<String>,
}

#[pymethods]
impl ColumnDrift {
    fn __repr__(&self) -> String {
        format!(
            "ColumnDrift(column={}, compared={}, mismatched={}, null_in_dest_only={}, \
             null_in_source_only={})",
            py_repr(&self.column),
            self.compared,
            self.mismatched,
            self.null_in_dest_only,
            self.null_in_source_only,
        )
    }
}

/// What a `reconcile_values()` comparison found.
#[pyclass]
struct ValueReconcileResult {
    #[pyo3(get)]
    source_rows: u64,
    #[pyo3(get)]
    dest_rows: u64,
    #[pyo3(get)]
    compared_keys: u64,
    #[pyo3(get)]
    missing_keys: u64,
    #[pyo3(get)]
    orphan_keys: u64,
    #[pyo3(get)]
    duplicate_keys: u64,
    #[pyo3(get)]
    columns: Vec<Py<ColumnDrift>>,
    #[pyo3(get)]
    skipped_columns: Vec<(String, String)>,
    #[pyo3(get)]
    duration_secs: f64,
}

#[pymethods]
impl ValueReconcileResult {
    fn __repr__(&self, py: Python<'_>) -> String {
        let drifting = self
            .columns
            .iter()
            .filter(|c| c.borrow(py).mismatched > 0)
            .count();
        format!(
            "ValueReconcileResult(source_rows={}, dest_rows={}, compared_keys={}, \
             missing_keys={}, orphan_keys={}, duplicate_keys={}, columns={}, \
             drifting_columns={}, duration_secs={:.3})",
            self.source_rows,
            self.dest_rows,
            self.compared_keys,
            self.missing_keys,
            self.orphan_keys,
            self.duplicate_keys,
            self.columns.len(),
            drifting,
            self.duration_secs,
        )
    }
}

/// `tolerance=`: one number for every numeric column, or a dict of column
/// name to number for the columns named.
fn parse_tolerance(tolerance: Option<Bound<'_, PyAny>>) -> PyResult<(f64, HashMap<String, f64>)> {
    let Some(t) = tolerance else {
        return Ok((0.0, HashMap::new()));
    };
    if let Ok(per_column) = t.extract::<HashMap<String, f64>>() {
        return Ok((0.0, per_column));
    }
    t.extract::<f64>()
        .map(|all| (all, HashMap::new()))
        .map_err(|_| {
            PyRuntimeError::new_err(
                "tolerance must be a number, or a dict of column name to number, e.g. \
                 tolerance={\"amount\": 0.01}",
            )
        })
}

/// `mode` has no safe default, so there isn't one.
///
/// It used to default to `"full"`, which means "replace the destination
/// wholesale" — the single most destructive of the three modes, handed to
/// anyone who did not think about the argument. Against a partitioned table a
/// full refresh scoped to one partition destroys the rest. Requiring the caller
/// to name the mode costs one keyword and removes a footgun that fires silently.
fn require_mode(mode: Option<String>) -> PyResult<String> {
    mode.ok_or_else(|| {
        PyRuntimeError::new_err(
            "sync() requires mode=: \"full\" REPLACES the destination table (and is not              partition-aware, so a partial run destroys the rest), \"incremental\" upserts on key=              or watermark=, \"append\" inserts without deduplicating. This used to default to              \"full\"; it no longer does, because that default silently replaced tables nobody              meant to replace.",
        )
    })
}

fn parse_mode(mode: &str) -> PyResult<core::SyncMode> {
    match mode.to_ascii_lowercase().as_str() {
        "full" => Ok(core::SyncMode::Full),
        "incremental" | "inc" => Ok(core::SyncMode::Incremental),
        "append" => Ok(core::SyncMode::Append),
        other => Err(PyRuntimeError::new_err(format!(
            "invalid mode {other:?}; expected 'full', 'incremental', or 'append'"
        ))),
    }
}

fn parse_compression(c: &str) -> PyResult<core::Compression> {
    match c.to_ascii_lowercase().as_str() {
        "none" | "off" | "" => Ok(core::Compression::None),
        "gzip" | "gz" => Ok(core::Compression::Gzip),
        "lz4" => Ok(core::Compression::Lz4),
        "zstd" | "zst" => Ok(core::Compression::Zstd),
        other => Err(PyRuntimeError::new_err(format!(
            "invalid compression {other:?}; expected 'none', 'lz4', 'zstd', or 'gzip'"
        ))),
    }
}

fn parse_bq_write_method(m: &str) -> PyResult<core::BigQueryWriteMethod> {
    match m.to_ascii_lowercase().as_str() {
        "insert_all" | "insertall" | "insert" => Ok(core::BigQueryWriteMethod::InsertAll),
        "storage_write" | "storagewrite" | "storage" => Ok(core::BigQueryWriteMethod::StorageWrite),
        other => Err(PyRuntimeError::new_err(format!(
            "invalid write_method {other:?}; expected 'insert_all' or 'storage_write'"
        ))),
    }
}

/// `fail_on_warnings=`: any iterable of kind names (a set, a list), or one
/// name, as `TransferWarning.kind` spells them. An unknown name is an error
/// rather than a kind that silently never fires.
fn parse_warning_kinds(kinds: &Bound<'_, PyAny>) -> PyResult<Vec<core::WarningKind>> {
    let names: Vec<String> = match kinds.extract::<String>() {
        Ok(one) => vec![one],
        Err(_) => kinds
            .iter()?
            .map(|k| k.and_then(|k| k.extract::<String>()))
            .collect::<PyResult<_>>()?,
    };
    names
        .iter()
        .map(|name| {
            core::WarningKind::from_name(name).ok_or_else(|| {
                let known = core::WarningKind::ALL
                    .iter()
                    .map(|k| k.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                PyRuntimeError::new_err(format!(
                    "fail_on_warnings: unknown warning kind {name:?}; the kinds are: {known}"
                ))
            })
        })
        .collect()
}

fn parse_parquet_compression(c: &str) -> PyResult<core::ParquetCompression> {
    match c.to_ascii_lowercase().as_str() {
        "zstd" | "zst" => Ok(core::ParquetCompression::Zstd),
        "snappy" | "snap" => Ok(core::ParquetCompression::Snappy),
        "none" | "uncompressed" | "off" => Ok(core::ParquetCompression::Uncompressed),
        other => Err(PyRuntimeError::new_err(format!(
            "invalid archive compression {other:?}; expected 'zstd', 'snappy', or 'uncompressed'"
        ))),
    }
}

/// Transfer one table from PostgreSQL, MySQL, BigQuery or ClickHouse into
/// ClickHouse or BigQuery.
#[pyfunction]
#[pyo3(signature = (
    source,
    target,
    dest_table,
    *,
    source_table=None,
    source_query=None,
    state_key=None,
    mode=None,
    watermark=None,
    watermark_source_expr=None,
    lookback_seconds=0,
    lookback_ids=0,
    seed_watermark=None,
    skip_to_max=false,
    advance_watermark=true,
    key=None,
    create_if_missing=true,
    engine=None,
    order_by=None,
    partition_by=None,
    primary_key=None,
    merge_prune_partition_by=None,
    merge_prune_key_range=true,
    merge_prune_key_list_max=0,
    delete_stale_in_window=false,
    allow_full_refresh_shrink=false,
    parallelism=0,
    batch_rows=100_000,
    batch_bytes=4_194_304,
    insert_bytes=33_554_432,
    max_memory_bytes=536_870_912,
    max_memory_fraction=0.0,
    partition_column=None,
    partition_source_expr=None,
    read_max_rows_per_sec=None,
    read_idle_timeout_secs=0,
    chunk_rows=None,
    keyset_not_null=false,
    retry_max_attempts=1,
    fail_on_warnings=None,
    probe_max_cost=core::source::DEFAULT_PROBE_MAX_COST,
    read_window_rows=None,
    window_target_secs=None,
    windowed=false,
    window_bounds=None,
    column_transforms=None,
    column_transform_types=None,
    evolve_schema=false,
    state_table_name="_quickhouse_state".to_string(),
    staging_suffix="_quickhouse_tmp".to_string(),
    application_name="quickhouse".to_string(),
    type_overrides=None,
    rename=None,
    include=None,
    exclude=None,
    not_null=None,
    tinyint1_as_bool=true,
    numeric_as_decimal=None,
    on_progress=None,
    validate=None,
))]
#[allow(clippy::too_many_arguments)]
fn sync(
    py: Python<'_>,
    source: AnySource,
    target: AnyDestination,
    dest_table: String,
    source_table: Option<String>,
    source_query: Option<String>,
    state_key: Option<String>,
    mode: Option<String>,
    watermark: Option<String>,
    watermark_source_expr: Option<String>,
    lookback_seconds: u64,
    lookback_ids: u64,
    seed_watermark: Option<String>,
    skip_to_max: bool,
    advance_watermark: bool,
    key: Option<Vec<String>>,
    create_if_missing: bool,
    engine: Option<String>,
    order_by: Option<Vec<String>>,
    partition_by: Option<String>,
    primary_key: Option<Vec<String>>,
    merge_prune_partition_by: Option<String>,
    merge_prune_key_range: bool,
    merge_prune_key_list_max: usize,
    delete_stale_in_window: bool,
    allow_full_refresh_shrink: bool,
    parallelism: usize,
    batch_rows: usize,
    batch_bytes: usize,
    insert_bytes: usize,
    max_memory_bytes: usize,
    max_memory_fraction: f64,
    partition_column: Option<String>,
    partition_source_expr: Option<String>,
    read_max_rows_per_sec: Option<u64>,
    read_idle_timeout_secs: u64,
    chunk_rows: Option<usize>,
    keyset_not_null: bool,
    retry_max_attempts: u32,
    fail_on_warnings: Option<Bound<'_, PyAny>>,
    probe_max_cost: f64,
    read_window_rows: Option<u64>,
    window_target_secs: Option<f64>,
    windowed: bool,
    window_bounds: Option<Vec<i64>>,
    column_transforms: Option<HashMap<String, String>>,
    column_transform_types: Option<HashMap<String, String>>,
    evolve_schema: bool,
    state_table_name: String,
    staging_suffix: String,
    application_name: String,
    type_overrides: Option<HashMap<String, String>>,
    rename: Option<HashMap<String, String>>,
    include: Option<Vec<String>>,
    exclude: Option<Vec<String>>,
    not_null: Option<Vec<String>>,
    tinyint1_as_bool: bool,
    numeric_as_decimal: Option<String>,
    on_progress: Option<PyObject>,
    validate: Option<PyObject>,
) -> PyResult<TransferResult> {
    init_logging();
    let source_archive_ignored = source.archive_ignored();
    let source_cfg: core::SourceConfig = source.into();
    let dest_cfg = target.into_config()?;
    // `seed_watermark` (an explicit floor) and `skip_to_max` (seed to the
    // source's current MAX) are mutually exclusive ways to seed the first run.
    let seed_watermark = match (seed_watermark, skip_to_max) {
        (Some(_), true) => {
            return Err(PyRuntimeError::new_err(
                "seed_watermark and skip_to_max are mutually exclusive",
            ))
        }
        (Some(v), false) => core::WatermarkSeed::Value(v),
        (None, true) => core::WatermarkSeed::CurrentMax,
        (None, false) => core::WatermarkSeed::None,
    };
    let fail_on_warnings = match fail_on_warnings {
        Some(kinds) => parse_warning_kinds(&kinds)?,
        None => Vec::new(),
    };
    // A pair, as a tuple or as the list a TOML job file writes.
    let window_bounds = match window_bounds.as_deref() {
        None => None,
        Some(&[lo, hi]) => Some((lo, hi)),
        Some(other) => {
            return Err(PyRuntimeError::new_err(format!(
                "window_bounds must be a pair (lo, hi), got {} value(s)",
                other.len()
            )))
        }
    };
    let cfg = core::TransferConfig {
        source_archive_ignored,
        source_table,
        source_query,
        dest_table,
        state_key,
        mode: parse_mode(&require_mode(mode)?)?,
        watermark,
        watermark_source_expr,
        lookback_seconds,
        lookback_ids,
        parallelism_derived: false,
        seed_watermark,
        advance_watermark,
        key: key.unwrap_or_default(),
        create_if_missing,
        engine,
        order_by: order_by.unwrap_or_default(),
        partition_by,
        primary_key: primary_key.unwrap_or_default(),
        merge_prune_partition_by,
        merge_prune_key_range,
        merge_prune_key_list_max,
        delete_stale_in_window,
        allow_full_refresh_shrink,
        parallelism,
        batch_rows,
        batch_bytes,
        insert_bytes,
        max_memory_bytes,
        max_memory_fraction,
        partition_column,
        partition_source_expr,
        read_max_rows_per_sec,
        read_idle_timeout_secs,
        chunk_rows,
        keyset_not_null,
        retry_max_attempts,
        fail_on_warnings,
        probe_max_cost,
        read_window_rows,
        window_target_secs,
        windowed,
        window_bounds,
        column_transforms: column_transforms.unwrap_or_default(),
        column_transform_types: column_transform_types.unwrap_or_default(),
        evolve_schema,
        state_table_name,
        staging_suffix,
        application_name,
        type_overrides: type_overrides.unwrap_or_default(),
        rename: rename.unwrap_or_default(),
        include: include.unwrap_or_default(),
        exclude: exclude.unwrap_or_default(),
        not_null: not_null.unwrap_or_default(),
        tinyint1_as_bool,
        numeric_as_decimal,
    };

    let progress = progress_callback(on_progress);

    // Build the staged-validation gate (fires once, before the swap/merge).
    // Unlike `on_progress`, a raising callback here is NOT swallowed: it is
    // turned into a transfer error so the promotion is aborted and staging is
    // dropped. Core knows only `EtlError`, so the exception itself waits in
    // `gate_error` and is what `sync()` raises once the transfer has failed
    // (see `transfer_error`). Flattened into a `RuntimeError` holding its
    // text, as it used to be, a `ValidationFailed` lost its type and `.result`.
    let gate_error: Arc<Mutex<Option<PyErr>>> = Arc::new(Mutex::new(None));
    let on_staged: Option<core::StagedValidationCb> = validate.map(|cb| {
        let cb = Arc::new(cb);
        let gate_error = gate_error.clone();
        Arc::new(move |info: &core::StagedInfo| -> core::Result<()> {
            Python::with_gil(|py| {
                let arg = StagedInfo::from_core(info);
                match cb.call1(py, (arg,)) {
                    Ok(_) => Ok(()),
                    Err(e) => {
                        let message = format!("{GATE_REJECTED}: {e}");
                        *gate_error.lock().unwrap_or_else(PoisonError::into_inner) = Some(e);
                        Err(core::EtlError::other(message))
                    }
                }
            })
        }) as core::StagedValidationCb
    });

    // Run with the GIL released so Python threads keep moving and the callbacks
    // can re-acquire it without deadlocking.
    let result = py
        .allow_threads(|| {
            core::run_transfer_blocking(source_cfg, dest_cfg, cfg, progress, on_staged)
        })
        .map_err(|e| transfer_error(py, e, &gate_error))?;

    TransferResult::from_core(py, result)
}

/// The `on_progress` callback as core takes it. It fires from Tokio worker
/// threads, taking the GIL for each call.
fn progress_callback(on_progress: Option<PyObject>) -> Option<core::ProgressCb> {
    on_progress.map(|cb| {
        let cb = Arc::new(cb);
        Arc::new(move |p: core::Progress| {
            Python::with_gil(|py| {
                let arg = Progress::from(p);
                // A raising callback must not abort or corrupt the transfer:
                // print and clear it rather than leaving the error indicator set.
                if let Err(e) = cb.call1(py, (arg,)) {
                    e.print_and_set_sys_last_vars(py);
                }
            });
        }) as core::ProgressCb
    })
}

/// Read a source into memory, as Arrow IPC streams: the engine behind
/// `quickhouse.read` (new in 0.23.0), whose Python wrapper opens them into one
/// `pyarrow.Table`.
///
/// Returns `(parts, result)`. Each part is a complete Arrow IPC stream (the
/// schema, then a batch); a result with no rows is one part holding only the
/// schema. One part per batch rather than one stream for the whole table, so
/// that each batch is let go as soon as it is copied into Python and the
/// table is never held twice.
#[pyfunction]
#[pyo3(name = "_read", signature = (
    source,
    *,
    source_table=None,
    source_query=None,
    parallelism=0,
    batch_rows=100_000,
    batch_bytes=4_194_304,
    max_memory_bytes=536_870_912,
    max_memory_fraction=0.0,
    partition_column=None,
    partition_source_expr=None,
    read_max_rows_per_sec=None,
    read_idle_timeout_secs=0,
    retry_max_attempts=1,
    fail_on_warnings=None,
    column_transforms=None,
    column_transform_types=None,
    application_name="quickhouse".to_string(),
    type_overrides=None,
    rename=None,
    include=None,
    exclude=None,
    tinyint1_as_bool=true,
    numeric_as_decimal=None,
    on_progress=None,
))]
#[allow(clippy::too_many_arguments)]
fn read_ipc(
    py: Python<'_>,
    source: AnySource,
    source_table: Option<String>,
    source_query: Option<String>,
    parallelism: usize,
    batch_rows: usize,
    batch_bytes: usize,
    max_memory_bytes: usize,
    max_memory_fraction: f64,
    partition_column: Option<String>,
    partition_source_expr: Option<String>,
    read_max_rows_per_sec: Option<u64>,
    read_idle_timeout_secs: u64,
    retry_max_attempts: u32,
    fail_on_warnings: Option<Bound<'_, PyAny>>,
    column_transforms: Option<HashMap<String, String>>,
    column_transform_types: Option<HashMap<String, String>>,
    application_name: String,
    type_overrides: Option<HashMap<String, String>>,
    rename: Option<HashMap<String, String>>,
    include: Option<Vec<String>>,
    exclude: Option<Vec<String>>,
    tinyint1_as_bool: bool,
    numeric_as_decimal: Option<String>,
    on_progress: Option<PyObject>,
) -> PyResult<(Vec<PyObject>, TransferResult)> {
    init_logging();
    let source_cfg: core::SourceConfig = source.into();
    let fail_on_warnings = match fail_on_warnings {
        Some(kinds) => parse_warning_kinds(&kinds)?,
        None => Vec::new(),
    };
    let cfg = core::TransferConfig {
        // A read has no destination for an archive to belong to, and a
        // descriptor shared with syncs may carry one: nothing to warn about.
        source_archive_ignored: false,
        source_table,
        source_query,
        // Names the read in log lines and errors: "orders -> pyarrow.Table: ...".
        dest_table: "pyarrow.Table".to_string(),
        state_key: None,
        mode: core::SyncMode::Full,
        watermark: None,
        watermark_source_expr: None,
        lookback_seconds: 0,
        lookback_ids: 0,
        parallelism_derived: false,
        seed_watermark: core::WatermarkSeed::None,
        advance_watermark: true,
        key: Vec::new(),
        create_if_missing: true,
        engine: None,
        order_by: Vec::new(),
        partition_by: None,
        primary_key: Vec::new(),
        merge_prune_partition_by: None,
        merge_prune_key_range: true,
        merge_prune_key_list_max: 0,
        delete_stale_in_window: false,
        allow_full_refresh_shrink: false,
        parallelism,
        batch_rows,
        batch_bytes,
        // Nothing to coalesce for: each decoded batch is kept as it is.
        insert_bytes: 0,
        max_memory_bytes,
        max_memory_fraction,
        partition_column,
        partition_source_expr,
        read_max_rows_per_sec,
        read_idle_timeout_secs,
        chunk_rows: None,
        keyset_not_null: false,
        retry_max_attempts,
        fail_on_warnings,
        probe_max_cost: core::source::DEFAULT_PROBE_MAX_COST,
        read_window_rows: None,
        window_target_secs: None,
        windowed: false,
        window_bounds: None,
        column_transforms: column_transforms.unwrap_or_default(),
        column_transform_types: column_transform_types.unwrap_or_default(),
        evolve_schema: false,
        state_table_name: "_quickhouse_state".to_string(),
        staging_suffix: "_quickhouse_tmp".to_string(),
        application_name,
        type_overrides: type_overrides.unwrap_or_default(),
        rename: rename.unwrap_or_default(),
        include: include.unwrap_or_default(),
        exclude: exclude.unwrap_or_default(),
        not_null: Vec::new(),
        tinyint1_as_bool,
        numeric_as_decimal,
    };
    let progress = progress_callback(on_progress);
    let (result, table) = py
        .allow_threads(|| core::read_blocking(source_cfg, cfg, progress))
        .map_err(map_err)?;

    let core::MemoryTable { schema, batches } = table;
    let mut parts: Vec<PyObject> = Vec::with_capacity(batches.len().max(1));
    if batches.is_empty() {
        let bytes = core::sink::memory::ipc_stream(&schema, &[]).map_err(map_err)?;
        parts.push(
            pyo3::types::PyBytes::new_bound(py, &bytes)
                .into_any()
                .unbind(),
        );
    }
    for batch in batches {
        // Encoded without the GIL; each batch and its encoding are dropped
        // once copied into Python.
        let bytes = py
            .allow_threads(|| core::sink::memory::ipc_stream(&schema, std::slice::from_ref(&batch)))
            .map_err(map_err)?;
        drop(batch);
        parts.push(
            pyo3::types::PyBytes::new_bound(py, &bytes)
                .into_any()
                .unbind(),
        );
    }
    Ok((parts, TransferResult::from_core(py, result)?))
}

/// Diff a source table's keyset against a destination's, and optionally delete
/// the rows the source no longer has.
///
/// An incremental sync never removes anything: a row hard-deleted at the source
/// has no watermark to move, so the destination keeps it forever. This measures
/// that drift for a bounded window, and repairs it only when `delete=True`.
#[pyfunction]
#[pyo3(signature = (
    source,
    target,
    dest_table,
    *,
    key,
    source_table=None,
    source_query=None,
    window=None,
    dest_window=None,
    delete=false,
    max_delete_keys=0,
    sample_limit=10,
))]
#[allow(clippy::too_many_arguments)]
fn reconcile_keys(
    py: Python<'_>,
    source: AnySource,
    target: AnyDestination,
    dest_table: String,
    key: String,
    source_table: Option<String>,
    source_query: Option<String>,
    window: Option<String>,
    dest_window: Option<String>,
    delete: bool,
    max_delete_keys: u64,
    sample_limit: usize,
) -> PyResult<ReconcileResult> {
    init_logging();
    let source_cfg: core::SourceConfig = source.into();
    let dest_cfg = target.into_config()?;
    let cfg = core::ReconcileConfig {
        source_table,
        source_query,
        dest_table,
        key,
        window,
        dest_window,
        delete,
        max_delete_keys,
        sample_limit,
    };
    let result = py
        .allow_threads(|| core::reconcile_keys_blocking(source_cfg, dest_cfg, cfg))
        .map_err(map_err)?;
    Ok(ReconcileResult {
        source_keys: result.source_keys,
        dest_keys: result.dest_keys,
        orphan_keys: result.orphan_keys,
        missing_keys: result.missing_keys,
        rows_deleted: result.rows_deleted,
        orphan_sample: result.orphan_sample,
        missing_sample: result.missing_sample,
        duration_secs: result.duration_secs,
    })
}

/// Compare the values a destination holds with its source's, per column, over
/// a key window. Measures only.
///
/// `reconcile_keys()` sees rows the source deleted; this sees rows whose keys
/// match but whose values don't, which every count-based check misses. Its
/// `null_in_dest_only` count is the signature of a sync that wrote a column as
/// NULL over values the source still has.
#[pyfunction]
#[pyo3(signature = (
    source,
    target,
    dest_table,
    *,
    key,
    window,
    source_table=None,
    source_query=None,
    dest_window=None,
    columns=None,
    tolerance=None,
    sample_limit=10,
))]
#[allow(clippy::too_many_arguments)]
fn reconcile_values(
    py: Python<'_>,
    source: AnySource,
    target: AnyDestination,
    dest_table: String,
    key: String,
    window: String,
    source_table: Option<String>,
    source_query: Option<String>,
    dest_window: Option<String>,
    columns: Option<Vec<String>>,
    tolerance: Option<Bound<'_, PyAny>>,
    sample_limit: usize,
) -> PyResult<ValueReconcileResult> {
    init_logging();
    let source_cfg: core::SourceConfig = source.into();
    let dest_cfg = target.into_config()?;
    let (tolerance, column_tolerance) = parse_tolerance(tolerance)?;
    let cfg = core::ValueReconcileConfig {
        source_table,
        source_query,
        dest_table,
        key,
        columns: columns.unwrap_or_default(),
        window,
        dest_window,
        tolerance,
        column_tolerance,
        sample_limit,
    };
    let result = py
        .allow_threads(|| core::reconcile_values_blocking(source_cfg, dest_cfg, cfg))
        .map_err(map_err)?;
    let columns = result
        .columns
        .into_iter()
        .map(|c| {
            Py::new(
                py,
                ColumnDrift {
                    column: c.column,
                    compared: c.compared,
                    mismatched: c.mismatched,
                    null_in_dest_only: c.null_in_dest_only,
                    null_in_source_only: c.null_in_source_only,
                    sample: c.sample,
                },
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    Ok(ValueReconcileResult {
        source_rows: result.source_rows,
        dest_rows: result.dest_rows,
        compared_keys: result.compared_keys,
        missing_keys: result.missing_keys,
        orphan_keys: result.orphan_keys,
        duplicate_keys: result.duplicate_keys,
        columns,
        skipped_columns: result.skipped_columns,
        duration_secs: result.duration_secs,
    })
}

/// One cursor in the state table: see `state_keys()`.
#[pyclass]
struct StateKey {
    #[pyo3(get)]
    state_key: String,
    #[pyo3(get)]
    dest_table: String,
    #[pyo3(get)]
    last_watermark: String,
    #[pyo3(get)]
    last_run: String,
    #[pyo3(get)]
    state_rows: u64,
}

#[pymethods]
impl StateKey {
    fn __repr__(&self) -> String {
        format!(
            "StateKey(state_key={}, dest_table={}, last_watermark={}, last_run={}, \
             state_rows={})",
            py_repr(&self.state_key),
            py_repr(&self.dest_table),
            py_repr(&self.last_watermark),
            py_repr(&self.last_run),
            self.state_rows
        )
    }
}

/// Delete every row of the state table that isn't the newest for its
/// `(state_key, dest_table)`, so cursor reads stay cheap. Returns the rows
/// deleted. The cursor every sync reads is unchanged; safe between syncs.
#[pyfunction]
#[pyo3(signature = (target, *, state_table_name="_quickhouse_state".to_string()))]
fn compact_state(
    py: Python<'_>,
    target: AnyDestination,
    state_table_name: String,
) -> PyResult<u64> {
    init_logging();
    let dest_cfg = target.into_config()?;
    py.allow_threads(|| core::compact_state_blocking(dest_cfg, &state_table_name))
        .map_err(map_err)
}

/// Every key in the state table with its newest cursor, oldest first. With
/// `idle_days`, only the keys no sync has written in that many days.
#[pyfunction]
#[pyo3(signature = (target, *, state_table_name="_quickhouse_state".to_string(), idle_days=None))]
fn state_keys(
    py: Python<'_>,
    target: AnyDestination,
    state_table_name: String,
    idle_days: Option<u32>,
) -> PyResult<Vec<StateKey>> {
    init_logging();
    let dest_cfg = target.into_config()?;
    let keys = py
        .allow_threads(|| core::state_keys_blocking(dest_cfg, &state_table_name, idle_days))
        .map_err(map_err)?;
    Ok(keys
        .into_iter()
        .map(|k| StateKey {
            state_key: k.state_key,
            dest_table: k.dest_table,
            last_watermark: k.last_watermark,
            last_run: k.last_run,
            state_rows: k.state_rows,
        })
        .collect())
}

/// Return the package version compiled into the extension.
#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[pymodule]
fn _quickhouse(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Postgres>()?;
    m.add_class::<MySQL>()?;
    m.add_class::<BigQuery>()?;
    m.add_class::<CleverTap>()?;
    m.add_class::<AppsFlyer>()?;
    m.add_class::<HttpApi>()?;
    m.add_class::<FanOut>()?;
    m.add_class::<PageParams>()?;
    m.add_class::<OffsetParams>()?;
    m.add_class::<RetryPolicy>()?;
    m.add_class::<BlockPage>()?;
    m.add_class::<ClickHouse>()?;
    m.add_class::<Csv>()?;
    m.add_class::<S3Archive>()?;
    m.add_class::<GcsArchive>()?;
    m.add_class::<Progress>()?;
    m.add_class::<StagedInfo>()?;
    m.add_class::<TransferResult>()?;
    m.add_class::<TransferWarning>()?;
    m.add_class::<ReconcileResult>()?;
    m.add_class::<ValueReconcileResult>()?;
    m.add_class::<ColumnDrift>()?;
    m.add_class::<StateKey>()?;
    m.add_function(wrap_pyfunction!(sync, m)?)?;
    m.add_function(wrap_pyfunction!(read_ipc, m)?)?;
    m.add_function(wrap_pyfunction!(reconcile_keys, m)?)?;
    m.add_function(wrap_pyfunction!(reconcile_values, m)?)?;
    m.add_function(wrap_pyfunction!(compact_state, m)?)?;
    m.add_function(wrap_pyfunction!(state_keys, m)?)?;
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
