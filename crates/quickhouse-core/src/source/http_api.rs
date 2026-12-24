//! Generic HTTP/REST + CSV API source.
//!
//! A config-driven source for arbitrary endpoints (the CleverTap/AppsFlyer
//! sources are purpose-built; this one is the escape hatch). It issues a
//! GET/POST with caller-supplied headers, substitutes `{from}`/`{to}` date
//! tokens into the URL/body, parses the response as JSON (a records array at a
//! dotted path) or CSV (reusing the AppsFlyer parser), and optionally follows a
//! response cursor for pagination. Records flow into the same [`ApiBatcher`]
//! (`decode_api`) as the other API sources.
//!
//! [`ApiBatcher`]: crate::decode_api::ApiBatcher

use std::time::Duration;

use serde_json::Value;

use crate::config::{
    HttpApiConfig, HttpAuth, HttpBlockPage, HttpFanOut, HttpFormat, HttpPaging, HttpRetry,
};
use crate::error::{EtlError, Result};

/// Replace `{from}` / `{to}` tokens in a URL or body template.
pub(crate) fn substitute_dates(template: &str, from: &str, to: &str) -> String {
    template.replace("{from}", from).replace("{to}", to)
}

/// Walk a dotted path (`"data.rows"`) through a JSON value; a missing key or a
/// non-object mid-walk yields `None`. An empty path returns the value itself.
fn resolve_path<'a>(v: &'a Value, path: &str) -> Option<&'a Value> {
    if path.is_empty() {
        return Some(v);
    }
    let mut cur = v;
    for seg in path.split('.') {
        cur = cur.as_object()?.get(seg)?;
    }
    Some(cur)
}

/// Extract the record objects from a parsed JSON body. `records_path` (dotted)
/// locates the array; `None`/empty means the body itself is the array, or — if
/// it's a single object — that one object is the sole record.
///
/// `None` when `records_path` doesn't resolve: the body has no records key at
/// all, which is how vendors answer `200` with an error body (#66). That is not
/// an empty page, and the caller decides what it means. A path that resolves
/// to `[]` or `null` is a genuinely empty page: `Some(vec![])`.
pub(crate) fn extract_records(body: &Value, records_path: Option<&str>) -> Option<Vec<Value>> {
    let target = resolve_path(body, records_path.unwrap_or(""))?;
    Some(match target {
        Value::Array(items) => items.clone(),
        Value::Null => Vec::new(),
        other => vec![other.clone()], // a lone object -> one record
    })
}

/// Read a cursor value at a dotted path; `None` if absent/null/empty. Accepts a
/// string or a number (stringified), so `{"next":123}` paginates too.
pub(crate) fn extract_cursor(body: &Value, path: &str) -> Option<String> {
    match resolve_path(body, path)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Everything but the unreserved characters of RFC 3986.
const RESERVED: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// How a fan-out id is written where `{id}` stands, so that it stays one
/// value: ids often come from a table, and one holding `/`, `?`, `&` or `"`
/// could otherwise ask for something else than the template does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdEncoding {
    /// Percent-encoded: the URL, or a form body.
    Percent,
    /// Escaped as the inside of a JSON string.
    Json,
    /// As it is: a body in a format this module doesn't know.
    Raw,
}

impl IdEncoding {
    /// What a body calls for: its `Content-Type`, or else how it starts.
    fn of_body(body: &str, headers: &std::collections::HashMap<String, String>) -> Self {
        let content_type = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("content-type"))
            .map(|(_, v)| v.to_ascii_lowercase())
            .unwrap_or_default();
        if content_type.contains("x-www-form-urlencoded") {
            IdEncoding::Percent
        } else if content_type.contains("json") || body.trim_start().starts_with(['{', '[']) {
            IdEncoding::Json
        } else {
            IdEncoding::Raw
        }
    }

    fn encode(self, id: &str) -> String {
        match self {
            IdEncoding::Percent => percent_encoding::utf8_percent_encode(id, RESERVED).to_string(),
            IdEncoding::Json => {
                let quoted = Value::String(id.to_string()).to_string();
                quoted[1..quoted.len() - 1].to_string()
            }
            IdEncoding::Raw => id.to_string(),
        }
    }
}

/// Replace `{from}`, `{to}` and, under fan-out, `{id}` in a URL or body.
fn substitute(
    template: &str,
    from: &str,
    to: &str,
    id: Option<&str>,
    encoding: IdEncoding,
) -> String {
    let s = substitute_dates(template, from, to);
    match id {
        Some(id) => s.replace("{id}", &encoding.encode(id)),
        None => s,
    }
}

/// Split the inclusive date window `[from, to]` into windows of at most `days`
/// days each, both ends inclusive and none overlapping. `None` (or a window
/// that isn't two `YYYY-MM-DD` dates in order) is the window itself.
pub(crate) fn split_window(
    from: &str,
    to: &str,
    days: Option<u32>,
) -> Result<Vec<(String, String)>> {
    let Some(days) = days else {
        return Ok(vec![(from.to_string(), to.to_string())]);
    };
    let parse = |d: &str| {
        chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").map_err(|_| {
            EtlError::config(format!(
                "window_days needs the window's bounds as YYYY-MM-DD dates; got {d:?}"
            ))
        })
    };
    let (first, last) = (parse(from)?, parse(to)?);
    if first > last {
        return Ok(vec![(from.to_string(), to.to_string())]);
    }
    let span = chrono::Days::new(u64::from(days.max(1)) - 1);
    let mut out = Vec::new();
    let mut start = first;
    loop {
        let end = start.checked_add_days(span).map_or(last, |e| e.min(last));
        out.push((
            start.format("%Y-%m-%d").to_string(),
            end.format("%Y-%m-%d").to_string(),
        ));
        match end.succ_opt() {
            Some(next) if end < last => start = next,
            _ => break,
        }
    }
    Ok(out)
}

/// A request chain: one date window and, under fan-out, one id.
#[derive(Debug, Clone)]
pub(crate) struct HttpTask {
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) id: Option<String>,
}

impl HttpTask {
    fn label(&self) -> String {
        match &self.id {
            Some(id) => format!("id {id} [{}, {}]", self.from, self.to),
            None => format!("[{}, {}]", self.from, self.to),
        }
    }
}

/// What one task read.
#[derive(Default)]
struct TaskOutcome {
    records: Vec<Value>,
    pages: u64,
    incomplete: Vec<String>,
    missing_pages: u64,
    missing_sample: Option<String>,
}

/// What [`HttpApiSource::fetch_all`] read across every task.
#[derive(Debug, Default)]
pub(crate) struct HttpReport {
    pub(crate) tasks: u64,
    pub(crate) pages: u64,
    pub(crate) records: u64,
    /// Why the read may hold fewer records than the source has, worded for an
    /// `incomplete_export` warning. One entry per distinct cause.
    pub(crate) incomplete: Vec<String>,
    /// Under `FanOut(retry_failed=True)`: the tasks still failing after the
    /// repair pass.
    pub(crate) failed: u64,
    missing_pages: u64,
    missing_sample: Option<String>,
}

impl HttpReport {
    fn absorb(&mut self, o: &mut TaskOutcome) {
        self.tasks += 1;
        self.pages += o.pages;
        self.records += o.records.len() as u64;
        self.incomplete.append(&mut o.incomplete);
        self.missing_pages += o.missing_pages;
        if self.missing_sample.is_none() {
            self.missing_sample = o.missing_sample.take();
        }
    }
}

/// Spaces requests at most `1 / rate` seconds apart, across every worker.
struct RateLimit {
    interval: Duration,
    next: tokio::sync::Mutex<tokio::time::Instant>,
}

impl RateLimit {
    fn new(per_second: f64) -> Self {
        RateLimit {
            interval: Duration::from_secs_f64(1.0 / per_second),
            next: tokio::sync::Mutex::new(tokio::time::Instant::now()),
        }
    }

    async fn wait(&self) {
        let slot = {
            let mut next = self.next.lock().await;
            let slot = (*next).max(tokio::time::Instant::now());
            *next = slot + self.interval;
            slot
        };
        tokio::time::sleep_until(slot).await;
    }
}

/// The transfer-wide pause a block page starts.
#[derive(Default)]
struct Pause {
    until: Option<tokio::time::Instant>,
    spent: Duration,
}

pub(crate) struct HttpApiSource {
    client: reqwest::Client,
    url: String,
    method: reqwest::Method,
    body: Option<String>,
    /// How an id is written in `body`.
    body_ids: IdEncoding,
    format: HttpFormat,
    next_cursor_path: Option<String>,
    cursor_param: Option<String>,
    allow_missing_records_path: bool,
    paging: Option<HttpPaging>,
    fan_out: Option<HttpFanOut>,
    window_days: Option<u32>,
    retry: HttpRetry,
    auth: Option<HttpAuth>,
    rate: Option<RateLimit>,
    pause: std::sync::Mutex<Pause>,
}

impl HttpApiSource {
    pub(crate) fn new(cfg: &HttpApiConfig) -> Result<Self> {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        cfg.validate()?;
        let mut headers = HeaderMap::new();
        for (k, v) in &cfg.headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|_| EtlError::config(format!("invalid HTTP header name '{k}'")))?;
            let mut val = HeaderValue::from_str(v)
                .map_err(|_| EtlError::config(format!("invalid value for HTTP header '{k}'")))?;
            val.set_sensitive(true); // headers often carry auth — keep them out of logs
            headers.insert(name, val);
        }
        let method = match cfg.method.to_ascii_uppercase().as_str() {
            "GET" => reqwest::Method::GET,
            "POST" => reqwest::Method::POST,
            other => {
                return Err(EtlError::config(format!(
                    "unsupported HTTP method '{other}' (expected GET or POST)"
                )))
            }
        };
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .redirect(crate::redirect::policy())
            .gzip(true)
            .timeout(Duration::from_secs(300))
            .build()
            .map_err(|e| EtlError::other(format!("building HTTP client: {e}")))?;
        Ok(Self {
            client,
            url: cfg.url.clone(),
            method,
            body: cfg.body.clone(),
            body_ids: IdEncoding::of_body(cfg.body.as_deref().unwrap_or(""), &cfg.headers),
            format: cfg.format.clone(),
            next_cursor_path: cfg.next_cursor_path.clone(),
            cursor_param: cfg.cursor_param.clone(),
            allow_missing_records_path: cfg.allow_missing_records_path,
            paging: cfg.paging.clone(),
            fan_out: cfg.fan_out.clone(),
            window_days: cfg.window_days,
            retry: cfg.retry.clone(),
            auth: cfg.auth.clone(),
            rate: cfg.max_requests_per_second.map(RateLimit::new),
            pause: std::sync::Mutex::new(Pause::default()),
        })
    }

    /// Requests in flight at once: the fan-out's `max_workers`, else one.
    pub(crate) fn workers(&self) -> usize {
        self.fan_out.as_ref().map_or(1, |f| f.max_workers.max(1))
    }

    /// Wait out a block-page pause another request started.
    async fn wait_out_pause(&self) {
        loop {
            let until = self.pause.lock().unwrap_or_else(|p| p.into_inner()).until;
            match until {
                Some(u) if u > tokio::time::Instant::now() => tokio::time::sleep_until(u).await,
                _ => return,
            }
        }
    }

    /// Start a transfer-wide pause for a block page, unless one is already
    /// running. Fails once the pauses would pass `pause_budget_secs`.
    fn start_pause(
        &self,
        bp: &HttpBlockPage,
        status: reqwest::StatusCode,
        head: &str,
    ) -> Result<()> {
        let mut p = self.pause.lock().unwrap_or_else(|p| p.into_inner());
        let now = tokio::time::Instant::now();
        if p.until.is_some_and(|u| u > now) {
            return Ok(()); // another request already paused everyone
        }
        let pause = Duration::from_secs(bp.pause_secs);
        let budget = Duration::from_secs(bp.pause_budget_secs);
        if p.spent + pause > budget {
            return Err(EtlError::other(format!(
                "HTTP {status}: still blocked after pausing {}s, the whole \
                 pause_budget_secs={}: {head}",
                p.spent.as_secs(),
                bp.pause_budget_secs,
            )));
        }
        p.spent += pause;
        p.until = Some(now + pause);
        tracing::warn!(
            "HTTP {status} block page; pausing every request for {}s ({}s of the {}s budget used)",
            bp.pause_secs,
            p.spent.as_secs(),
            bp.pause_budget_secs,
        );
        Ok(())
    }

    /// Whether a response is worth another attempt under the retry policy.
    fn is_transient(&self, status: reqwest::StatusCode, body: &[u8]) -> bool {
        let code = status.as_u16();
        let by_status = match &self.retry.statuses {
            Some(list) => list.contains(&code),
            None => code == 429 || status.is_server_error(),
        };
        if by_status && !status.is_success() {
            return true;
        }
        self.retry.body_contains.iter().any(|(s, needles)| {
            *s == code && {
                let text = String::from_utf8_lossy(body);
                needles.iter().any(|n| text.contains(n.as_str()))
            }
        })
    }

    /// One request, with the retry policy, the rate cap, any block-page pause
    /// and per-request auth; returns the raw response body.
    async fn send(&self, url: &reqwest::Url, body: Option<&str>) -> Result<Vec<u8>> {
        let max = self.retry.attempts.max(1);
        let mut attempt = 1u32;
        loop {
            self.wait_out_pause().await;
            if let Some(rate) = &self.rate {
                rate.wait().await;
            }
            let mut req = self.client.request(self.method.clone(), url.clone());
            if let Some(auth) = &self.auth {
                let date = chrono::Utc::now()
                    .format("%a, %d %b %Y %H:%M:%S GMT")
                    .to_string();
                let path_and_query = match url.query() {
                    Some(q) => format!("{}?{q}", url.path()),
                    None => url.path().to_string(),
                };
                let mut has_date = false;
                for (k, v) in (auth.0)(self.method.as_str(), &path_and_query, &date)? {
                    has_date |= k.eq_ignore_ascii_case("date");
                    let mut val = reqwest::header::HeaderValue::from_str(&v).map_err(|_| {
                        EtlError::config(format!("auth returned an invalid value for header '{k}'"))
                    })?;
                    val.set_sensitive(true);
                    req = req.header(k.as_str(), val);
                }
                if !has_date {
                    req = req.header(reqwest::header::DATE, date);
                }
            }
            if let Some(b) = body {
                req = req.body(b.to_string());
            }
            match req.send().await {
                Ok(r) => {
                    let status = r.status();
                    let header = |name| {
                        r.headers()
                            .get(name)
                            .and_then(|v: &reqwest::header::HeaderValue| v.to_str().ok())
                            .map(str::to_string)
                    };
                    let retry_after =
                        header(reqwest::header::RETRY_AFTER).and_then(|s| s.parse::<u64>().ok());
                    let content_type = header(reqwest::header::CONTENT_TYPE).unwrap_or_default();
                    let redirect = crate::redirect::refused(&r);
                    let bytes = match r.bytes().await {
                        Ok(b) => b.to_vec(),
                        Err(e) if status.is_success() => {
                            let e = crate::redact::http_error(e);
                            return Err(EtlError::other(format!("HTTP body read: {e}")));
                        }
                        Err(_) => Vec::new(),
                    };
                    let head = crate::source::body_head(&bytes, 200);
                    if let Some(bp) = &self.retry.block_page {
                        if status.as_u16() == bp.status
                            && content_type
                                .to_ascii_lowercase()
                                .starts_with(&bp.content_type.to_ascii_lowercase())
                        {
                            self.start_pause(bp, status, &head)?;
                            continue; // a pause doesn't use up an attempt
                        }
                    }
                    if let Some(why) = redirect {
                        return Err(EtlError::other(format!("HTTP {status}: {why}")));
                    }
                    let transient = self.is_transient(status, &bytes);
                    if status.is_success() && !transient {
                        return Ok(bytes);
                    }
                    if transient && attempt < max {
                        let delay = retry_after
                            .map(Duration::from_secs)
                            .unwrap_or_else(|| crate::sink::backoff_delay(attempt));
                        tracing::warn!(
                            "HTTP {status} (attempt {attempt}/{max}); retrying in {delay:?}: {}",
                            crate::source::body_head(&bytes, 120),
                        );
                        tokio::time::sleep(delay).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(EtlError::other(format!("HTTP {status}: {head}")));
                }
                Err(e) if attempt < max && (e.is_timeout() || e.is_connect() || e.is_request()) => {
                    let e = crate::redact::http_error(e);
                    let delay = crate::sink::backoff_delay(attempt);
                    tracing::warn!(
                        "HTTP request error (attempt {attempt}/{max}): {e}; retrying in {delay:?}"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
                Err(e) => {
                    let e = crate::redact::http_error(e);
                    return Err(EtlError::other(format!("HTTP request failed: {e}")));
                }
            }
        }
    }

    /// Read every page of one task. Its records are returned together, so a
    /// task that fails partway leaves nothing behind for a retry to duplicate.
    ///
    /// A JSON page whose `records_path` doesn't resolve fails the task, unless
    /// `allow_missing_records_path` is set: it then counts as an empty page and
    /// is reported. Failing is what keeps an incremental run's window-end
    /// watermark from moving past a window the vendor answered with an error
    /// body (#66).
    ///
    /// Cursor pagination stops when the cursor is absent, or repeats one
    /// already sent: a repeat can't advance the chain. Page and offset
    /// pagination stop on an empty or short page. A page byte-identical to an
    /// earlier one was served twice: its records are not added again, and
    /// paging stops. Both stops are reported, since a stuck paginator usually
    /// means pages were skipped.
    async fn fetch_task(
        &self,
        task: &HttpTask,
        expected_headers: &[String],
    ) -> Result<TaskOutcome> {
        use std::collections::HashSet;
        use std::hash::{Hash, Hasher};

        let (from, to, id) = (task.from.as_str(), task.to.as_str(), task.id.as_deref());
        // A path segment of dots means "here" or "one up", encoded or not.
        if let (Some(id @ ("." | "..")), true) = (id, self.url.contains("{id}")) {
            return Err(EtlError::config(format!(
                "the FanOut id {id:?} can't be put in a url: it would name another path"
            )));
        }
        let url_text = substitute(&self.url, from, to, id, IdEncoding::Percent);
        let base = reqwest::Url::parse(&url_text).map_err(|e| {
            let shown = crate::redact::mask_url(&url_text);
            EtlError::config(format!("invalid HttpApi url {shown:?}: {e}"))
        })?;
        let body = self
            .body
            .as_ref()
            .map(|b| substitute(b, from, to, id, self.body_ids));
        let label = task.label();
        let mut out = TaskOutcome::default();
        let mut cursor: Option<String> = None;
        let mut sent_cursors: HashSet<String> = HashSet::new();
        let mut page_hashes: HashSet<u64> = HashSet::new();
        let (mut page_no, mut offset) = match &self.paging {
            Some(HttpPaging::Page { start, .. }) => (*start, 0),
            _ => (0, 0),
        };
        loop {
            let mut params: Vec<(String, String)> = Vec::new();
            if let (Some(param), Some(c)) = (&self.cursor_param, &cursor) {
                params.push((param.clone(), c.clone()));
            }
            match &self.paging {
                Some(HttpPaging::Page {
                    param,
                    size_param,
                    size,
                    ..
                }) => {
                    params.push((param.clone(), page_no.to_string()));
                    if let Some(sp) = size_param {
                        params.push((sp.clone(), size.to_string()));
                    }
                }
                Some(HttpPaging::Offset {
                    param,
                    size_param,
                    size,
                }) => {
                    params.push((param.clone(), offset.to_string()));
                    if let Some(sp) = size_param {
                        params.push((sp.clone(), size.to_string()));
                    }
                }
                None => {}
            }
            let mut url = base.clone();
            if !params.is_empty() {
                url.query_pairs_mut().extend_pairs(&params);
            }
            let bytes = self.send(&url, body.as_deref()).await?;
            out.pages += 1;
            let records_path = match &self.format {
                HttpFormat::Csv => {
                    out.records
                        .extend(crate::source::appsflyer::csv_bytes_to_records(
                            &bytes,
                            expected_headers,
                            "HTTP",
                        )?);
                    break; // CSV: no pagination
                }
                HttpFormat::Json { records_path } => records_path.as_deref(),
            };
            let v: Value = serde_json::from_slice(&bytes)
                .map_err(|e| EtlError::other(format!("HTTP JSON parse: {e}")))?;
            let mut h = std::collections::hash_map::DefaultHasher::new();
            bytes.hash(&mut h);
            if !page_hashes.insert(h.finish()) {
                out.incomplete.push(format!(
                    "HTTP API pagination for {label} stopped at page {}: the response was \
                     identical to an earlier page, so paging was not advancing. That page's \
                     records were not added again; the destination may hold fewer records than \
                     the source has.",
                    out.pages
                ));
                break;
            }
            let page = match extract_records(&v, records_path) {
                Some(recs) => recs,
                None if self.allow_missing_records_path => {
                    out.missing_pages += 1;
                    if out.missing_sample.is_none() {
                        out.missing_sample = Some(crate::source::body_head(&bytes, 200));
                    }
                    Vec::new()
                }
                None => {
                    return Err(EtlError::other(format!(
                        "HTTP response for {label} has no records at records_path '{}' (page \
                         {}): {}. An error body with a 200 status looks like this; nothing was \
                         written for the window. If the API leaves the key out when there are \
                         no records, set allow_missing_records_path=True.",
                        records_path.unwrap_or(""),
                        out.pages,
                        crate::source::body_head(&bytes, 200),
                    )))
                }
            };
            let n = page.len() as u64;
            out.records.extend(page);
            if let (Some(path), Some(_)) = (&self.next_cursor_path, &self.cursor_param) {
                match extract_cursor(&v, path) {
                    Some(next) if !sent_cursors.contains(&next) => {
                        sent_cursors.insert(next.clone());
                        cursor = Some(next);
                    }
                    Some(next) => {
                        out.incomplete.push(format!(
                            "HTTP API pagination for {label} stopped after {} page(s): the \
                             response's next cursor {next:?} was already sent, so the cursor was \
                             not advancing. The destination may hold fewer records than the \
                             source has.",
                            out.pages
                        ));
                        break;
                    }
                    None => break,
                }
                continue;
            }
            match &self.paging {
                Some(HttpPaging::Page { size, .. }) if n > 0 && n >= *size => page_no += 1,
                Some(HttpPaging::Offset { size, .. }) if n > 0 && n >= *size => offset += *size,
                _ => break,
            }
        }
        if let (Some(id), Some(col)) =
            (id, self.fan_out.as_ref().and_then(|f| f.as_column.as_ref()))
        {
            for rec in &mut out.records {
                if let Value::Object(map) = rec {
                    map.insert(col.clone(), Value::String(id.to_string()));
                }
            }
        }
        Ok(out)
    }

    /// Read `[from, to]`: every window of `window_days` and, under fan-out,
    /// every id, `workers()` tasks at a time. Each task's records are sent to
    /// `tx` once all its pages are read.
    ///
    /// A failed task fails the read, naming its id and window, unless the
    /// fan-out sets `retry_failed`: then the failed tasks are tried once more
    /// after the rest, one at a time, and any still failing are reported in
    /// [`HttpReport::incomplete`].
    pub(crate) async fn fetch_all(
        &self,
        from: &str,
        to: &str,
        ids: Option<Vec<String>>,
        expected_headers: &[String],
        tx: tokio::sync::mpsc::Sender<Vec<Value>>,
    ) -> Result<HttpReport> {
        use futures::StreamExt;

        let windows = split_window(from, to, self.window_days)?;
        let tasks: Vec<HttpTask> = match &ids {
            Some(ids) => ids
                .iter()
                .flat_map(|id| {
                    windows.iter().map(move |(f, t)| HttpTask {
                        from: f.clone(),
                        to: t.clone(),
                        id: Some(id.clone()),
                    })
                })
                .collect(),
            None => windows
                .iter()
                .map(|(f, t)| HttpTask {
                    from: f.clone(),
                    to: t.clone(),
                    id: None,
                })
                .collect(),
        };
        let labelled = tasks.len() > 1 || ids.is_some();
        let retry_failed = self.fan_out.as_ref().is_some_and(|f| f.retry_failed);
        if tasks.len() > 1 {
            tracing::info!(
                "http api: {} request chain(s) ({} id(s) x {} window(s)), {} at a time",
                tasks.len(),
                ids.as_ref().map_or(1, Vec::len),
                windows.len(),
                self.workers(),
            );
        }
        let name = |task: &HttpTask, e: EtlError| {
            if labelled {
                EtlError::other(format!("HttpApi {}: {e}", task.label()))
            } else {
                e
            }
        };
        let mut report = HttpReport::default();
        let mut failed: Vec<HttpTask> = Vec::new();
        {
            let mut results = futures::stream::iter(tasks.into_iter().map(|task| async move {
                let r = self.fetch_task(&task, expected_headers).await;
                (task, r)
            }))
            .buffer_unordered(self.workers());
            while let Some((task, result)) = results.next().await {
                match result {
                    Ok(mut o) => {
                        report.absorb(&mut o);
                        if tx.send(o.records).await.is_err() {
                            return Err(EtlError::internal("http api: the record writer stopped"));
                        }
                    }
                    Err(e) if retry_failed => {
                        tracing::warn!("{}; retrying it after the others", name(&task, e));
                        failed.push(task);
                    }
                    Err(e) => return Err(name(&task, e)),
                }
            }
        }
        let mut still_failing: Vec<String> = Vec::new();
        for task in failed {
            match self.fetch_task(&task, expected_headers).await {
                Ok(mut o) => {
                    report.absorb(&mut o);
                    if tx.send(o.records).await.is_err() {
                        return Err(EtlError::internal("http api: the record writer stopped"));
                    }
                }
                Err(e) => {
                    let e = name(&task, e).to_string();
                    tracing::warn!("{e}; failed again, its records are missing");
                    still_failing.push(e);
                }
            }
        }
        if !still_failing.is_empty() {
            report.failed = still_failing.len() as u64;
            let shown: Vec<String> = still_failing
                .iter()
                .take(5)
                .map(|e| crate::source::body_head(e.as_bytes(), 300))
                .collect();
            report.incomplete.push(format!(
                "HTTP API read for [{from}, {to}]: {} request chain(s) still failed after a retry, \
                 and their records are missing (FanOut retry_failed=True). {}{}",
                still_failing.len(),
                shown.join(" | "),
                if still_failing.len() > shown.len() { " | ..." } else { "" },
            ));
        }
        if report.missing_pages > 0 {
            report.incomplete.push(format!(
                "HTTP API read for [{from}, {to}]: {} of {} page(s) had nothing at records_path \
                 '{}' and were read as empty (allow_missing_records_path=True). If that was an \
                 error body rather than an empty answer, the window's records were lost. First \
                 such body: {}",
                report.missing_pages,
                report.pages,
                match &self.format {
                    HttpFormat::Json { records_path } => records_path.as_deref().unwrap_or(""),
                    HttpFormat::Csv => "",
                },
                report.missing_sample.as_deref().unwrap_or(""),
            ));
        }
        for m in &report.incomplete {
            tracing::warn!("{m}");
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ApiColumn;

    #[test]
    fn substitute_dates_replaces_both_tokens() {
        let u = substitute_dates(
            "https://x/api?from={from}&to={to}",
            "2026-07-01",
            "2026-07-02",
        );
        assert_eq!(u, "https://x/api?from=2026-07-01&to=2026-07-02");
        // Repeated tokens all replaced.
        assert_eq!(substitute_dates("{from}/{from}", "a", "b"), "a/a");
    }

    #[test]
    fn extract_records_handles_path_array_and_lone_object() {
        // Array at a dotted path.
        let body = serde_json::json!({"data": {"rows": [{"id": 1}, {"id": 2}]}});
        assert_eq!(extract_records(&body, Some("data.rows")).unwrap().len(), 2);
        // Top-level array (no path).
        let arr = serde_json::json!([{"id": 1}]);
        assert_eq!(extract_records(&arr, None).unwrap().len(), 1);
        // A lone object with no path -> one record.
        let obj = serde_json::json!({"id": 9});
        let recs = extract_records(&obj, None).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0]["id"], 9);
    }

    #[test]
    fn extract_records_tells_a_missing_path_from_an_empty_page() {
        // #66: an error body with a 200 status has no records key at all.
        let err = serde_json::json!({"errors": ["Undefined property: stdClass::$data"]});
        assert!(extract_records(&err, Some("data")).is_none());
        assert!(extract_records(&err, Some("data.rows")).is_none());
        // A path through a non-object is missing too.
        let odd = serde_json::json!({"data": 5});
        assert!(extract_records(&odd, Some("data.rows")).is_none());
        // `[]` and `null` at the path are genuinely empty pages.
        let empty = serde_json::json!({"data": []});
        assert_eq!(extract_records(&empty, Some("data")).unwrap().len(), 0);
        let null = serde_json::json!({"data": null});
        assert_eq!(extract_records(&null, Some("data")).unwrap().len(), 0);
        // No path never misses: the body itself is the records.
        assert!(extract_records(&err, None).is_some());
    }

    #[test]
    fn extract_cursor_reads_string_or_number_and_stops_on_empty() {
        assert_eq!(
            extract_cursor(
                &serde_json::json!({"paging": {"next": "abc"}}),
                "paging.next"
            )
            .as_deref(),
            Some("abc")
        );
        assert_eq!(
            extract_cursor(&serde_json::json!({"next": 123}), "next").as_deref(),
            Some("123")
        );
        assert!(extract_cursor(&serde_json::json!({"next": ""}), "next").is_none());
        assert!(extract_cursor(&serde_json::json!({"next": null}), "next").is_none());
        assert!(extract_cursor(&serde_json::json!({}), "next").is_none());
    }

    type Responder = dyn Fn(usize, &str) -> (u16, &'static str, String) + Send + Sync;

    /// Answer each request with `respond(n, head)`: `n` counts requests from 0,
    /// `head` is the request line and headers. Returns the base URL (with
    /// `{from}`/`{to}` in its query) and the request lines seen.
    async fn serve_with(
        respond: std::sync::Arc<Responder>,
        path: &str,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (respond, log, count) = (respond.clone(), log.clone(), count.clone());
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let read = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..read]).to_string();
                    log.lock()
                        .unwrap()
                        .push(head.lines().next().unwrap_or("").to_string());
                    let n = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let (status, ctype, body) = respond(n, &head);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: {ctype}\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}{path}?from={{from}}&to={{to}}"), seen)
    }

    /// Serve `bodies` in order, one per request (the last repeats), each a
    /// `200` JSON response.
    async fn serve(
        bodies: Vec<&'static str>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        serve_with(
            std::sync::Arc::new(move |n, _| {
                (
                    200,
                    "application/json",
                    bodies[n.min(bodies.len() - 1)].to_string(),
                )
            }),
            "/a",
        )
        .await
    }

    fn cfg(url: String, cursor: bool, allow_missing: bool) -> HttpApiConfig {
        HttpApiConfig {
            url,
            method: "GET".into(),
            headers: Default::default(),
            body: None,
            format: HttpFormat::Json {
                records_path: Some("data".into()),
            },
            next_cursor_path: cursor.then(|| "next".into()),
            cursor_param: cursor.then(|| "cursor".into()),
            allow_missing_records_path: allow_missing,
            paging: None,
            fan_out: None,
            window_days: None,
            max_requests_per_second: None,
            retry: HttpRetry::default(),
            auth: None,
            state_id: None,
            columns: Vec::new(),
            from_date: None,
            to_date: None,
            lookback_days: 0,
        }
    }

    fn fan_out(ids: &[&str]) -> HttpFanOut {
        HttpFanOut {
            ids: Some(ids.iter().map(|s| s.to_string()).collect()),
            ids_query: None,
            as_column: None,
            max_workers: 3,
            retry_failed: false,
        }
    }

    /// Run `fetch_all` over 2026-12-01..2026-12-21 and collect its records.
    async fn fetch(
        src: &HttpApiSource,
        ids: Option<Vec<String>>,
    ) -> Result<(Vec<Value>, HttpReport)> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let collect = async {
            let mut all = Vec::new();
            while let Some(recs) = rx.recv().await {
                all.extend(recs);
            }
            all
        };
        let (report, records) = tokio::join!(
            src.fetch_all("2026-12-01", "2026-12-21", ids, &[], tx),
            collect
        );
        report.map(|r| (records, r))
    }

    fn ids(list: &[&str]) -> Option<Vec<String>> {
        Some(list.iter().map(|s| s.to_string()).collect())
    }

    #[tokio::test]
    async fn headers_do_not_follow_a_redirect_to_another_origin() {
        for status in [302, 307] {
            let (url, reached) = crate::redirect::testing::redirector(status).await;
            let mut c = cfg(url, false, false);
            c.headers.insert("X-Api-Key".into(), "key".into());
            let src = HttpApiSource::new(&c).unwrap();
            let msg = fetch(&src, None).await.err().unwrap().to_string();
            crate::redirect::testing::assert_refused(&msg, &reached);
        }
    }

    #[tokio::test]
    async fn a_redirect_within_the_origin_is_followed_with_the_headers() {
        let (url, seen) = serve_with(
            std::sync::Arc::new(|n, head| {
                if n == 0 {
                    return (302, "text/plain\r\nLocation: /moved", String::new());
                }
                assert!(head.to_ascii_lowercase().contains("x-api-key: key"));
                (200, "application/json", r#"{"data":[{"id":1}]}"#.into())
            }),
            "/a",
        )
        .await;
        let mut c = cfg(url, false, false);
        c.headers.insert("X-Api-Key".into(), "key".into());
        let src = HttpApiSource::new(&c).unwrap();
        let (records, _) = fetch(&src, None).await.unwrap();
        assert_eq!(records.len(), 1);
        assert!(seen.lock().unwrap()[1].starts_with("GET /moved "));
    }

    #[tokio::test]
    async fn a_200_error_body_fails_the_read_naming_the_path_and_body() {
        let (url, _) = serve(vec![
            r#"{"errors":["Undefined property: stdClass::$data"]}"#,
        ])
        .await;
        let src = HttpApiSource::new(&cfg(url, false, false)).unwrap();
        let msg = fetch(&src, None).await.err().unwrap().to_string();
        assert!(msg.contains("records_path 'data'"), "{msg}");
        assert!(msg.contains("Undefined property"), "{msg}");
        assert!(msg.contains("allow_missing_records_path"), "{msg}");
    }

    #[tokio::test]
    async fn allow_missing_records_path_reads_empty_and_reports_it() {
        let (url, _) = serve(vec![r#"{"errors":["nope"]}"#]).await;
        let src = HttpApiSource::new(&cfg(url, false, true)).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert!(records.is_empty());
        assert_eq!(report.incomplete.len(), 1);
        assert!(
            report.incomplete[0].contains("1 of 1 page(s)"),
            "{:?}",
            report.incomplete
        );
        assert!(
            report.incomplete[0].contains("nope"),
            "{:?}",
            report.incomplete
        );
    }

    #[tokio::test]
    async fn an_empty_array_is_an_empty_page_not_a_warning() {
        let (url, _) = serve(vec![r#"{"data":[]}"#]).await;
        let src = HttpApiSource::new(&cfg(url, false, false)).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert!(records.is_empty());
        assert!(report.incomplete.is_empty());
    }

    #[tokio::test]
    async fn a_page_served_twice_is_not_appended_again() {
        // The server ignores the cursor: every page is the same body, whose
        // next cursor never changes.
        let (url, seen) = serve(vec![r#"{"data":[{"id":1},{"id":2}],"next":"X"}"#]).await;
        let src = HttpApiSource::new(&cfg(url, true, false)).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert_eq!(records.len(), 2, "the repeated page was appended again");
        assert_eq!(report.pages, 2);
        assert_eq!(report.incomplete.len(), 1);
        assert!(report.incomplete[0].contains("identical to an earlier page"));
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_cursor_that_repeats_stops_paging_with_a_note() {
        // New records on each page, but the chain loops back to cursor A.
        let (url, seen) = serve(vec![
            r#"{"data":[{"id":1}],"next":"A"}"#,
            r#"{"data":[{"id":2}],"next":"B"}"#,
            r#"{"data":[{"id":3}],"next":"A"}"#,
        ])
        .await;
        let src = HttpApiSource::new(&cfg(url, true, false)).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(report.pages, 3);
        assert_eq!(report.incomplete.len(), 1);
        assert!(
            report.incomplete[0].contains("\"A\" was already sent"),
            "{:?}",
            report.incomplete
        );
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert!(
            seen[1].contains("cursor=A") && seen[2].contains("cursor=B"),
            "{seen:?}"
        );
    }

    #[tokio::test]
    async fn a_cursor_chain_that_ends_reads_every_page_cleanly() {
        let (url, _) = serve(vec![
            r#"{"data":[{"id":1}],"next":"A"}"#,
            r#"{"data":[{"id":2}],"next":null}"#,
        ])
        .await;
        let src = HttpApiSource::new(&cfg(url, true, false)).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert_eq!(records.len(), 2);
        assert!(report.incomplete.is_empty());
    }

    #[test]
    fn split_window_makes_inclusive_non_overlapping_windows() {
        let w = split_window("2026-12-01", "2026-12-21", Some(7)).unwrap();
        assert_eq!(
            w,
            vec![
                ("2026-12-01".into(), "2026-12-07".into()),
                ("2026-12-08".into(), "2026-12-14".into()),
                ("2026-12-15".into(), "2026-12-21".into()),
            ]
        );
        let w = split_window("2026-12-01", "2026-12-10", Some(7)).unwrap();
        assert_eq!(
            w.last().unwrap(),
            &("2026-12-08".into(), "2026-12-10".into())
        );
        // One day per request, and a single-day window.
        assert_eq!(
            split_window("2026-12-01", "2026-12-03", Some(1))
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            split_window("2026-12-05", "2026-12-05", Some(7))
                .unwrap()
                .len(),
            1
        );
        // No window_days: the window itself, whatever its form.
        assert_eq!(
            split_window("a", "b", None).unwrap(),
            vec![("a".into(), "b".into())]
        );
        assert!(split_window("2026/12/01", "2026-12-05", Some(2)).is_err());
    }

    #[tokio::test]
    async fn window_days_splits_the_window_into_requests() {
        let (url, seen) = serve(vec![r#"{"data":[{"id":1}]}"#]).await;
        let mut c = cfg(url, false, false);
        c.window_days = Some(7);
        let src = HttpApiSource::new(&c).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert_eq!((records.len(), report.tasks), (3, 3));
        let seen = seen.lock().unwrap();
        for (f, t) in [("01", "07"), ("08", "14"), ("15", "21")] {
            let want = format!("from=2026-12-{f}&to=2026-12-{t}");
            assert!(
                seen.iter().any(|l| l.contains(&want)),
                "{want} not in {seen:?}"
            );
        }
    }

    #[tokio::test]
    async fn fan_out_requests_each_id_and_stamps_it_into_its_records() {
        let (url, seen) = serve_with(
            std::sync::Arc::new(|_, head: &str| {
                // Echo the id from the path: /u/<id>?...
                let id = head.split("/u/").nth(1).unwrap().split('?').next().unwrap();
                let body = format!(r#"{{"data":[{{"n":"{id}-a"}},{{"n":"{id}-b"}}]}}"#);
                (200, "application/json", body)
            }),
            "/u/{id}",
        )
        .await;
        let mut c = cfg(url, false, false);
        c.columns = vec![ApiColumn {
            name: "uid".into(),
            bq_type: "STRING".into(),
            path: None,
        }];
        c.fan_out = Some(HttpFanOut {
            as_column: Some("uid".into()),
            ..fan_out(&["101", "102", "103"])
        });
        let src = HttpApiSource::new(&c).unwrap();
        let (records, report) = fetch(&src, ids(&["101", "102", "103"])).await.unwrap();
        assert_eq!((records.len(), report.tasks), (6, 3));
        for r in &records {
            let n = r["n"].as_str().unwrap();
            assert!(n.starts_with(r["uid"].as_str().unwrap()), "{r}");
        }
        assert_eq!(seen.lock().unwrap().len(), 3);
    }

    /// An id is one value of the request, whatever it holds: it can't reach
    /// another path, another parameter or another host.
    #[tokio::test]
    async fn an_id_stays_one_value_of_the_url() {
        let (url, seen) = serve(vec![r#"{"data":[{"n":1}]}"#]).await;
        let mut c = cfg(url.replace("/a?", "/u/{id}/x?u={id}&"), false, false);
        c.fan_out = Some(fan_out(&["x"]));
        let src = HttpApiSource::new(&c).unwrap();
        for (id, sent) in [
            ("a-1_b.c~2", "a-1_b.c~2"),
            ("../admin", "..%2Fadmin"),
            ("1?all=1#", "1%3Fall%3D1%23"),
            ("1&u=2", "1%26u%3D2"),
            ("50%2F", "50%252F"),
            ("a b+c@d", "a%20b%2Bc%40d"),
            ("é", "%C3%A9"),
            ("{to}", "%7Bto%7D"),
        ] {
            seen.lock().unwrap().clear();
            fetch(&src, ids(&[id])).await.unwrap();
            let line = seen.lock().unwrap()[0].clone();
            assert!(
                line.starts_with(&format!("GET /u/{sent}/x?u={sent}&from=")),
                "{id}: {line}"
            );
        }

        seen.lock().unwrap().clear();
        for dots in [".", ".."] {
            let msg = fetch(&src, ids(&[dots])).await.err().unwrap().to_string();
            assert!(msg.contains("another path"), "{msg}");
        }
        let mut c = cfg("http://{id}.x.test/a".into(), false, false);
        c.fan_out = Some(fan_out(&["x"]));
        let src = HttpApiSource::new(&c).unwrap();
        for id in ["evil.test/", "evil.test?", "evil.test#", "u@evil.test:80"] {
            let msg = fetch(&src, ids(&[id])).await.err().unwrap().to_string();
            assert!(msg.contains("invalid HttpApi url"), "{id}: {msg}");
        }
        assert!(seen.lock().unwrap().is_empty());
    }

    #[test]
    fn an_id_stays_one_value_of_a_json_or_form_body() {
        let headers = |v: &str| [("content-TYPE".to_string(), v.to_string())].into();
        let written = |body: &str, headers| {
            let encoding = IdEncoding::of_body(body, &headers);
            substitute(body, "a", "b", Some("1\",\"x\":\"é&y=2"), encoding)
        };
        let json = written(r#"{"id": "{id}", "from": "{from}"}"#, Default::default());
        let v: Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"id": "1\",\"x\":\"é&y=2", "from": "a"})
        );
        assert_eq!(
            written("\"{id}\"", headers("application/json")),
            r#""1\",\"x\":\"é&y=2""#
        );
        assert_eq!(
            written(
                "id={id}",
                headers("application/x-www-form-urlencoded; charset=utf-8")
            ),
            "id=1%22%2C%22x%22%3A%22%C3%A9%26y%3D2"
        );
        // Another format's rules aren't known here.
        assert_eq!(
            written("<id>{id}</id>", Default::default()),
            "<id>1\",\"x\":\"é&y=2</id>"
        );
        // An ordinary id is written as it is everywhere.
        assert_eq!(
            substitute(r#"{"ids": [{id}]}"#, "", "", Some("42"), IdEncoding::Json),
            r#"{"ids": [42]}"#
        );
    }

    #[tokio::test]
    async fn a_failed_request_does_not_show_the_url() {
        // Port 1 refuses the connection; the second url doesn't parse.
        for (url, shown) in [
            (
                "http://127.0.0.1:1/s3cret?key=s3cret",
                "http://127.0.0.1:1/***",
            ),
            (
                "http://u:s3cret@h:99999/?key=s3cret",
                "http://***@h:99999/?key=***",
            ),
        ] {
            let mut c = cfg(url.into(), false, false);
            c.retry.attempts = 1;
            let src = HttpApiSource::new(&c).unwrap();
            let msg = fetch(&src, None).await.err().unwrap().to_string();
            assert!(!msg.contains("s3cret") && msg.contains(shown), "{msg}");
        }
    }

    #[tokio::test]
    async fn a_failed_id_fails_the_read_or_is_reported_after_a_retry() {
        let (url, seen) = serve_with(
            std::sync::Arc::new(|_, head: &str| {
                if head.starts_with("GET /u/bad") {
                    (500, "application/json", r#"{"error":"boom"}"#.to_string())
                } else {
                    (200, "application/json", r#"{"data":[{"n":1}]}"#.to_string())
                }
            }),
            "/u/{id}",
        )
        .await;
        let mut c = cfg(url, false, false);
        c.retry.attempts = 1;
        c.fan_out = Some(fan_out(&["1", "bad", "2"]));
        let src = HttpApiSource::new(&c).unwrap();
        let msg = fetch(&src, ids(&["1", "bad", "2"]))
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(msg.contains("id bad") && msg.contains("500"), "{msg}");

        c.fan_out = Some(HttpFanOut {
            retry_failed: true,
            ..fan_out(&["1", "bad", "2"])
        });
        let src = HttpApiSource::new(&c).unwrap();
        seen.lock().unwrap().clear();
        let (records, report) = fetch(&src, ids(&["1", "bad", "2"])).await.unwrap();
        assert_eq!((records.len(), report.failed), (2, 1));
        assert!(
            report.incomplete[0].contains("id bad"),
            "{:?}",
            report.incomplete
        );
        // Tried once, then once more in the repair pass.
        let bad = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains("/u/bad"))
            .count();
        assert_eq!(bad, 2);
    }

    #[tokio::test]
    async fn page_pagination_stops_on_a_short_page() {
        let (url, seen) = serve(vec![
            r#"{"data":[{"n":1},{"n":2}]}"#,
            r#"{"data":[{"n":3},{"n":4}]}"#,
            r#"{"data":[{"n":5}]}"#,
        ])
        .await;
        let mut c = cfg(url, false, false);
        c.paging = Some(HttpPaging::Page {
            param: "page".into(),
            size_param: Some("limit".into()),
            size: 2,
            start: 1,
        });
        let src = HttpApiSource::new(&c).unwrap();
        let (records, report) = fetch(&src, None).await.unwrap();
        assert_eq!((records.len(), report.pages), (5, 3));
        assert!(report.incomplete.is_empty());
        let seen = seen.lock().unwrap();
        for (i, line) in seen.iter().enumerate() {
            assert!(
                line.contains(&format!("page={}&limit=2", i + 1)),
                "{seen:?}"
            );
        }
    }

    #[tokio::test]
    async fn offset_pagination_stops_on_an_empty_page() {
        let (url, seen) = serve(vec![
            r#"{"data":[{"n":1},{"n":2}]}"#,
            r#"{"data":[{"n":3},{"n":4}]}"#,
            r#"{"data":[]}"#,
        ])
        .await;
        let mut c = cfg(url, false, false);
        c.paging = Some(HttpPaging::Offset {
            param: "offset".into(),
            size_param: Some("limit".into()),
            size: 2,
        });
        let src = HttpApiSource::new(&c).unwrap();
        let (records, _) = fetch(&src, None).await.unwrap();
        assert_eq!(records.len(), 4);
        let seen = seen.lock().unwrap();
        assert!(seen[2].contains("offset=4&limit=2"), "{seen:?}");
    }

    #[tokio::test]
    async fn the_rate_cap_is_shared_by_every_worker() {
        let (url, _) = serve(vec![r#"{"data":[{"n":1}]}"#]).await;
        let mut c = cfg(url.replace("/a?", "/a/{id}?"), false, false);
        c.fan_out = Some(fan_out(&["1", "2", "3", "4", "5", "6"]));
        c.max_requests_per_second = Some(20.0);
        let src = HttpApiSource::new(&c).unwrap();
        let started = std::time::Instant::now();
        let (records, _) = fetch(&src, ids(&["1", "2", "3", "4", "5", "6"]))
            .await
            .unwrap();
        assert_eq!(records.len(), 6);
        // Six requests 50 ms apart, with three workers: at least 250 ms.
        assert!(
            started.elapsed() >= Duration::from_millis(250),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn retry_statuses_and_body_texts_are_configurable() {
        let flaky = |first: u16, body: &'static str| -> std::sync::Arc<Responder> {
            std::sync::Arc::new(move |n, _| {
                if n == 0 {
                    (first, "application/json", body.to_string())
                } else {
                    (200, "application/json", r#"{"data":[{"n":1}]}"#.to_string())
                }
            })
        };
        // A 422 fails by default...
        let (url, _) = serve_with(flaky(422, r#"{"e":1}"#), "/a").await;
        let src = HttpApiSource::new(&cfg(url.clone(), false, false)).unwrap();
        assert!(fetch(&src, None).await.is_err());
        // ...and is retried once listed.
        let (url, _) = serve_with(flaky(422, r#"{"e":1}"#), "/a").await;
        let mut c = cfg(url, false, false);
        c.retry.statuses = Some(vec![422]);
        let src = HttpApiSource::new(&c).unwrap();
        assert_eq!(fetch(&src, None).await.unwrap().0.len(), 1);
        // A 400 whose body names a transient error is retried too.
        let body = r#"{"errors":["Undefined property: stdClass::$data"]}"#;
        let (url, _) = serve_with(flaky(400, body), "/a").await;
        let mut c = cfg(url, false, false);
        c.retry.body_contains = vec![(400, vec!["Undefined property".into()])];
        let src = HttpApiSource::new(&c).unwrap();
        assert_eq!(fetch(&src, None).await.unwrap().0.len(), 1);
        // So is a 200 with the same error body, instead of failing on records_path.
        let (url, _) = serve_with(flaky(200, body), "/a").await;
        let mut c = cfg(url, false, false);
        c.retry.body_contains = vec![(200, vec!["Undefined property".into()])];
        let src = HttpApiSource::new(&c).unwrap();
        assert_eq!(fetch(&src, None).await.unwrap().0.len(), 1);
    }

    #[tokio::test]
    async fn a_block_page_pauses_without_using_attempts_and_fails_past_its_budget() {
        let block: std::sync::Arc<Responder> = std::sync::Arc::new(|n, _| {
            if n == 0 {
                (
                    403,
                    "text/html; charset=utf-8",
                    "<html>blocked</html>".to_string(),
                )
            } else {
                (200, "application/json", r#"{"data":[{"n":1}]}"#.to_string())
            }
        });
        let (url, _) = serve_with(block, "/a").await;
        let mut c = cfg(url, false, false);
        c.retry.attempts = 1;
        c.retry.block_page = Some(HttpBlockPage {
            status: 403,
            content_type: "text/html".into(),
            pause_secs: 1,
            pause_budget_secs: 5,
        });
        let src = HttpApiSource::new(&c).unwrap();
        let started = std::time::Instant::now();
        assert_eq!(fetch(&src, None).await.unwrap().0.len(), 1);
        assert!(started.elapsed() >= Duration::from_secs(1));

        // Blocked for good: fails once the budget is spent, naming it.
        let always: std::sync::Arc<Responder> =
            std::sync::Arc::new(|_, _| (403, "text/html", "<html>blocked</html>".to_string()));
        let (url, seen) = serve_with(always, "/a").await;
        let mut c2 = cfg(url, false, false);
        c2.retry = c.retry.clone();
        c2.retry.block_page.as_mut().unwrap().pause_budget_secs = 2;
        let src = HttpApiSource::new(&c2).unwrap();
        let msg = fetch(&src, None).await.err().unwrap().to_string();
        assert!(
            msg.contains("pause_budget_secs=2") && msg.contains("blocked"),
            "{msg}"
        );
        assert_eq!(seen.lock().unwrap().len(), 3);

        // A JSON 403 is a real answer, not a block page.
        let json403: std::sync::Arc<Responder> =
            std::sync::Arc::new(|_, _| (403, "application/json", r#"{"e":"no"}"#.to_string()));
        let (url, seen) = serve_with(json403, "/a").await;
        let mut c3 = cfg(url, false, false);
        c3.retry = c.retry.clone();
        let src = HttpApiSource::new(&c3).unwrap();
        assert!(fetch(&src, None).await.is_err());
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn auth_signs_each_request_with_its_path_and_date() {
        let heads = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log = heads.clone();
        let (url, _) = serve_with(
            std::sync::Arc::new(move |_, head: &str| {
                log.lock().unwrap().push(head.to_lowercase());
                (200, "application/json", r#"{"data":[{"n":1}]}"#.to_string())
            }),
            "/v2/x",
        )
        .await;
        let mut c = cfg(url, false, false);
        c.auth = Some(HttpAuth(std::sync::Arc::new(|method, pq, date| {
            Ok(vec![(
                "Authorization".into(),
                format!("sig {method} {pq} {}", date.len()),
            )])
        })));
        let src = HttpApiSource::new(&c).unwrap();
        fetch(&src, None).await.unwrap();
        let head = heads.lock().unwrap()[0].clone();
        assert!(
            head.contains("authorization: sig get /v2/x?from=2026-12-01&to=2026-12-21 29"),
            "{head}"
        );
        assert!(head.contains("\r\ndate: "), "{head}");

        // An auth that fails stops the read with its error.
        c.auth = Some(HttpAuth(std::sync::Arc::new(|_, _, _| {
            Err(EtlError::other("signing key missing"))
        })));
        let src = HttpApiSource::new(&c).unwrap();
        let msg = fetch(&src, None).await.err().unwrap().to_string();
        assert!(msg.contains("signing key missing"), "{msg}");
    }

    #[test]
    fn options_that_cannot_work_together_are_refused() {
        let url = "http://x/a?from={from}&to={to}".to_string();
        let mut c = cfg(url.clone(), true, false);
        c.paging = Some(HttpPaging::Offset {
            param: "o".into(),
            size_param: None,
            size: 10,
        });
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("choose one pagination"));

        let mut c = cfg(url.clone(), false, false);
        c.fan_out = Some(fan_out(&["1"]));
        assert!(c.validate().unwrap_err().to_string().contains("{id}"));

        let mut c = cfg(url.replace("/a", "/a/{id}"), false, false);
        c.fan_out = Some(HttpFanOut {
            as_column: Some("uid".into()),
            ..fan_out(&["1"])
        });
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("declared columns"));

        let mut c = cfg(url.replace("/a", "/a/{id}"), false, false);
        c.fan_out = Some(HttpFanOut {
            ids_query: Some("SELECT 1".into()),
            ..fan_out(&["1"])
        });
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("exactly one"));

        let mut c = cfg(url, false, false);
        c.window_days = Some(0);
        assert!(c.validate().is_err());
    }
}
