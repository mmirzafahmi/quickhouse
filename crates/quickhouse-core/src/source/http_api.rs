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

use crate::config::{HttpApiConfig, HttpFormat};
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

enum HttpClass {
    Transient,
    Permanent,
}

fn classify_http_status(code: reqwest::StatusCode) -> HttpClass {
    if code.as_u16() == 429 || code.is_server_error() {
        HttpClass::Transient
    } else {
        HttpClass::Permanent
    }
}

/// What [`HttpApiSource::fetch_records`] read for one window.
pub(crate) struct HttpFetch {
    pub(crate) records: Vec<Value>,
    /// Pages read, the repeated one a stuck paginator served included.
    pub(crate) pages: u64,
    /// Why the read may hold fewer records than the source has, worded for
    /// an `incomplete_export` warning. One entry per distinct cause.
    pub(crate) incomplete: Vec<String>,
}

pub(crate) struct HttpApiSource {
    client: reqwest::Client,
    url: String,
    method: reqwest::Method,
    body: Option<String>,
    format: HttpFormat,
    next_cursor_path: Option<String>,
    cursor_param: Option<String>,
    allow_missing_records_path: bool,
}

impl HttpApiSource {
    pub(crate) fn new(cfg: &HttpApiConfig) -> Result<Self> {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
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
            .gzip(true)
            .timeout(Duration::from_secs(300))
            .build()
            .map_err(|e| EtlError::other(format!("building HTTP client: {e}")))?;
        Ok(Self {
            client,
            url: cfg.url.clone(),
            method,
            body: cfg.body.clone(),
            format: cfg.format.clone(),
            next_cursor_path: cfg.next_cursor_path.clone(),
            cursor_param: cfg.cursor_param.clone(),
            allow_missing_records_path: cfg.allow_missing_records_path,
        })
    }

    /// One request (URL + optional body + optional cursor query param), with
    /// transient-retry/backoff; returns the raw response body.
    async fn send_bytes(
        &self,
        url: &str,
        body: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<Vec<u8>> {
        let max = crate::sink::MAX_INSERT_ATTEMPTS;
        let mut attempt = 1u32;
        loop {
            let mut req = self.client.request(self.method.clone(), url);
            if let (Some(param), Some(c)) = (&self.cursor_param, cursor) {
                req = req.query(&[(param.as_str(), c)]);
            }
            if let Some(b) = body {
                req = req.body(b.to_string());
            }
            match req.send().await {
                Ok(r) => {
                    let status = r.status();
                    if status.is_success() {
                        return r
                            .bytes()
                            .await
                            .map(|b| b.to_vec())
                            .map_err(|e| EtlError::other(format!("HTTP body read: {e}")));
                    }
                    let retry_after = r
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok());
                    let text = r.bytes().await.unwrap_or_default();
                    let head = crate::source::body_head(&text, 200);
                    match classify_http_status(status) {
                        HttpClass::Transient if attempt < max => {
                            let delay = retry_after
                                .map(Duration::from_secs)
                                .unwrap_or_else(|| crate::sink::backoff_delay(attempt));
                            tracing::warn!(
                                "HTTP {status} (attempt {attempt}/{max}); retrying in {delay:?}"
                            );
                            tokio::time::sleep(delay).await;
                            attempt += 1;
                        }
                        _ => return Err(EtlError::other(format!("HTTP {status}: {head}"))),
                    }
                }
                Err(e) if attempt < max && (e.is_timeout() || e.is_connect() || e.is_request()) => {
                    let delay = crate::sink::backoff_delay(attempt);
                    tracing::warn!(
                        "HTTP request error (attempt {attempt}/{max}): {e}; retrying in {delay:?}"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
                Err(e) => return Err(EtlError::other(format!("HTTP request failed: {e}"))),
            }
        }
    }

    /// Fetch every record for `[from, to]`, following the response cursor if one
    /// is configured (JSON only; CSV is a single request).
    ///
    /// A JSON page whose `records_path` doesn't resolve fails the read, unless
    /// `allow_missing_records_path` is set: it then counts as an empty page and
    /// is reported in [`HttpFetch::incomplete`]. Failing is what keeps an
    /// incremental run's window-end watermark from moving past a window the
    /// vendor answered with an error body (#66).
    ///
    /// Pagination stops when the cursor is absent, or when it repeats one
    /// already sent: a repeat can't advance the chain. A page byte-identical to
    /// an earlier one was served twice, and its records are not added again.
    /// Both are reported in [`HttpFetch::incomplete`], since a stuck paginator
    /// usually means pages were skipped.
    pub(crate) async fn fetch_records(
        &self,
        from: &str,
        to: &str,
        expected_headers: &[String],
    ) -> Result<HttpFetch> {
        use std::collections::HashSet;
        use std::hash::{Hash, Hasher};

        let url = substitute_dates(&self.url, from, to);
        let body = self.body.as_ref().map(|b| substitute_dates(b, from, to));
        let mut out = HttpFetch {
            records: Vec::new(),
            pages: 0,
            incomplete: Vec::new(),
        };
        let mut cursor: Option<String> = None;
        let mut sent_cursors: HashSet<String> = HashSet::new();
        let mut page_hashes: HashSet<u64> = HashSet::new();
        let mut missing_pages = 0u64;
        let mut missing_sample = String::new();
        loop {
            let bytes = self
                .send_bytes(&url, body.as_deref(), cursor.as_deref())
                .await?;
            out.pages += 1;
            match &self.format {
                HttpFormat::Csv => {
                    out.records
                        .extend(crate::source::appsflyer::csv_bytes_to_records(
                            &bytes,
                            expected_headers,
                            "HTTP",
                        )?);
                    break; // CSV: no cursor pagination
                }
                HttpFormat::Json { records_path } => {
                    let v: Value = serde_json::from_slice(&bytes)
                        .map_err(|e| EtlError::other(format!("HTTP JSON parse: {e}")))?;
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    bytes.hash(&mut h);
                    if !page_hashes.insert(h.finish()) {
                        out.incomplete.push(format!(
                            "HTTP API pagination for [{from}, {to}] stopped at page {}: the \
                             response was identical to an earlier page, so the cursor was not \
                             advancing. That page's records were not added again; the \
                             destination may hold fewer records than the source has.",
                            out.pages
                        ));
                        break;
                    }
                    match extract_records(&v, records_path.as_deref()) {
                        Some(recs) => out.records.extend(recs),
                        None if self.allow_missing_records_path => {
                            missing_pages += 1;
                            if missing_sample.is_empty() {
                                missing_sample = crate::source::body_head(&bytes, 200);
                            }
                        }
                        None => {
                            return Err(EtlError::other(format!(
                                "HTTP response for [{from}, {to}] has no records at \
                                 records_path '{}' (page {}): {}. An error body with a 200 \
                                 status looks like this; nothing was written for the window. \
                                 If the API leaves the key out when there are no records, set \
                                 allow_missing_records_path=True.",
                                records_path.as_deref().unwrap_or(""),
                                out.pages,
                                crate::source::body_head(&bytes, 200),
                            )))
                        }
                    }
                    // Follow the cursor if configured; stop when it's absent or
                    // repeats one already sent.
                    match (&self.next_cursor_path, &self.cursor_param) {
                        (Some(path), Some(_)) => match extract_cursor(&v, path) {
                            Some(next) if !sent_cursors.contains(&next) => {
                                sent_cursors.insert(next.clone());
                                cursor = Some(next);
                            }
                            Some(next) => {
                                out.incomplete.push(format!(
                                    "HTTP API pagination for [{from}, {to}] stopped after {} \
                                     page(s): the response's next cursor {next:?} was already \
                                     sent, so the cursor was not advancing. The destination may \
                                     hold fewer records than the source has.",
                                    out.pages
                                ));
                                break;
                            }
                            None => break,
                        },
                        _ => break,
                    }
                }
            }
        }
        if missing_pages > 0 {
            out.incomplete.push(format!(
                "HTTP API read for [{from}, {to}]: {missing_pages} of {} page(s) had nothing at \
                 records_path '{}' and were read as empty (allow_missing_records_path=True). \
                 If that was an error body rather than an empty answer, the window's records \
                 were lost. First such body: {missing_sample}",
                out.pages,
                match &self.format {
                    HttpFormat::Json { records_path } => records_path.as_deref().unwrap_or(""),
                    HttpFormat::Csv => "",
                },
            ));
        }
        for m in &out.incomplete {
            tracing::warn!("{m}");
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// Serve `bodies` in order, one per request (the last repeats), each a
    /// `200` JSON response. Returns the base URL and the request lines seen.
    async fn serve(
        bodies: Vec<&'static str>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            let mut n = 0usize;
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = vec![0u8; 4096];
                let read = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..read]);
                log.lock()
                    .unwrap()
                    .push(head.lines().next().unwrap_or("").to_string());
                let body = bodies[n.min(bodies.len() - 1)];
                n += 1;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}/a?from={{from}}&to={{to}}"), seen)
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
            state_id: None,
            columns: Vec::new(),
            from_date: None,
            to_date: None,
            lookback_days: 0,
        }
    }

    #[tokio::test]
    async fn a_200_error_body_fails_the_read_naming_the_path_and_body() {
        let (url, _) = serve(vec![
            r#"{"errors":["Undefined property: stdClass::$data"]}"#,
        ])
        .await;
        let src = HttpApiSource::new(&cfg(url, false, false)).unwrap();
        let err = src
            .fetch_records("2026-12-01", "2026-12-21", &[])
            .await
            .err()
            .unwrap();
        let msg = err.to_string();
        assert!(msg.contains("records_path 'data'"), "{msg}");
        assert!(msg.contains("Undefined property"), "{msg}");
        assert!(msg.contains("allow_missing_records_path"), "{msg}");
    }

    #[tokio::test]
    async fn allow_missing_records_path_reads_empty_and_reports_it() {
        let (url, _) = serve(vec![r#"{"errors":["nope"]}"#]).await;
        let src = HttpApiSource::new(&cfg(url, false, true)).unwrap();
        let fetch = src
            .fetch_records("2026-12-01", "2026-12-21", &[])
            .await
            .unwrap();
        assert!(fetch.records.is_empty());
        assert_eq!(fetch.incomplete.len(), 1);
        assert!(
            fetch.incomplete[0].contains("1 of 1 page(s)"),
            "{}",
            fetch.incomplete[0]
        );
        assert!(
            fetch.incomplete[0].contains("nope"),
            "{}",
            fetch.incomplete[0]
        );
    }

    #[tokio::test]
    async fn an_empty_array_is_an_empty_page_not_a_warning() {
        let (url, _) = serve(vec![r#"{"data":[]}"#]).await;
        let src = HttpApiSource::new(&cfg(url, false, false)).unwrap();
        let fetch = src
            .fetch_records("2026-12-01", "2026-12-21", &[])
            .await
            .unwrap();
        assert!(fetch.records.is_empty());
        assert!(fetch.incomplete.is_empty());
    }

    #[tokio::test]
    async fn a_page_served_twice_is_not_appended_again() {
        // The server ignores the cursor: every page is the same body, whose
        // next cursor never changes.
        let (url, seen) = serve(vec![r#"{"data":[{"id":1},{"id":2}],"next":"X"}"#]).await;
        let src = HttpApiSource::new(&cfg(url, true, false)).unwrap();
        let fetch = src
            .fetch_records("2026-12-01", "2026-12-21", &[])
            .await
            .unwrap();
        assert_eq!(
            fetch.records.len(),
            2,
            "the repeated page was appended again"
        );
        assert_eq!(fetch.pages, 2);
        assert_eq!(fetch.incomplete.len(), 1);
        assert!(fetch.incomplete[0].contains("identical to an earlier page"));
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
        let fetch = src
            .fetch_records("2026-12-01", "2026-12-21", &[])
            .await
            .unwrap();
        assert_eq!(fetch.records.len(), 3);
        assert_eq!(fetch.pages, 3);
        assert_eq!(fetch.incomplete.len(), 1);
        assert!(
            fetch.incomplete[0].contains("\"A\" was already sent"),
            "{}",
            fetch.incomplete[0]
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
        let fetch = src
            .fetch_records("2026-12-01", "2026-12-21", &[])
            .await
            .unwrap();
        assert_eq!(fetch.records.len(), 2);
        assert!(fetch.incomplete.is_empty());
    }
}
