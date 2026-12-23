//! Which HTTP redirects a client may follow.
//!
//! `reqwest` follows up to ten redirects by default. When one leads to another
//! host it drops `Authorization` and `Cookie`, but no other header, so
//! `X-ClickHouse-Key`, `X-CleverTap-Passcode` and an `HttpApi`'s own headers
//! (`X-Api-Key`) were sent to whatever host the `Location` named. Every client
//! that carries a credential in such a header is built with [`policy`].

use reqwest::redirect::Policy;
use reqwest::{Response, Url};

/// As many as `reqwest` follows by default.
const MAX_REDIRECTS: usize = 10;

/// Follow a redirect only while it stays on the origin the request was sent
/// to (see [`may_follow`]). Any other `3xx` is returned as the response, which
/// the caller reports with [`refused`].
pub(crate) fn policy() -> Policy {
    Policy::custom(|attempt| {
        if attempt.previous().len() > MAX_REDIRECTS {
            return attempt.error("too many redirects");
        }
        match attempt.previous().last() {
            Some(from) if may_follow(from, attempt.url()) => attempt.follow(),
            _ => attempt.stop(),
        }
    })
}

/// The same scheme, host and port; or the same host going from `http` to
/// `https` on their default ports, which is how a server asks for TLS.
fn may_follow(from: &Url, to: &Url) -> bool {
    let (from_port, to_port) = (from.port_or_known_default(), to.port_or_known_default());
    let same = from.scheme() == to.scheme() && from_port == to_port;
    let upgrade = from.scheme() == "http"
        && to.scheme() == "https"
        && from_port == Some(80)
        && to_port == Some(443);
    from.host_str() == to.host_str() && (same || upgrade)
}

/// What to say about a response that is a redirect nobody followed; `None`
/// for any other response. Names the target's origin only: the rest of a
/// `Location` can hold a signed query.
pub(crate) fn refused(resp: &Response) -> Option<String> {
    if !resp.status().is_redirection() {
        return None;
    }
    let location = resp.headers().get(reqwest::header::LOCATION)?;
    let to = resp.url().join(location.to_str().ok()?).ok()?;
    let why = if may_follow(resp.url(), &to) {
        "a streamed request body can't be sent twice"
    } else {
        "credentials go only to the server they were given for"
    };
    Some(format!(
        "the server redirected the request to {}, and quickhouse did not follow, because {why}. \
         If that is the right address, use it instead",
        to.origin().ascii_serialization()
    ))
}

/// Two local servers for the redirect tests of each source and sink.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Answer every request with `response` (status line and headers, without
    /// the blank line). Returns the base URL and each request's text.
    async fn serve(response: String) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let read = sock.read(&mut buf).await.unwrap_or(0);
                log.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..read]).to_string());
                let head = format!("{response}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), seen)
    }

    /// A server that redirects every request, with `status`, to a second one.
    /// Returns the first one's base URL and the requests the second received.
    pub(crate) async fn redirector(status: u16) -> (String, Arc<Mutex<Vec<String>>>) {
        let (other, reached) = serve("HTTP/1.1 200 OK".to_string()).await;
        let (base, _) = serve(format!(
            "HTTP/1.1 {status} X\r\nLocation: {other}/elsewhere?sig=signed"
        ))
        .await;
        (base, reached)
    }

    /// The transfer failed because of the redirect, says so without the
    /// `Location`'s query, and the second server got no request.
    pub(crate) fn assert_refused(err: &str, reached: &Mutex<Vec<String>>) {
        assert!(err.contains("did not follow"), "{err}");
        assert!(!err.contains("signed"), "{err}");
        let reached = reached.lock().unwrap();
        assert!(reached.is_empty(), "sent to another origin: {reached:?}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn follows(from: &str, to: &str) -> bool {
        may_follow(&Url::parse(from).unwrap(), &Url::parse(to).unwrap())
    }

    #[test]
    fn follows_within_an_origin_and_an_upgrade_to_https() {
        assert!(follows("https://a.example/x", "https://a.example/y?z=1"));
        assert!(follows("https://a.example/x", "https://a.example:443/y"));
        assert!(follows("http://a.example:8123/", "http://a.example:8123/y"));
        assert!(follows("http://a.example/x", "https://a.example/x"));
    }

    #[test]
    fn refuses_another_host_port_or_a_downgrade() {
        assert!(!follows("https://a.example/", "https://b.example/"));
        assert!(!follows("https://a.example/", "https://x.a.example/"));
        assert!(!follows("https://a.example/", "http://a.example/"));
        assert!(!follows("http://a.example:8123/", "http://a.example:9/"));
        assert!(!follows("http://a.example:8123/", "https://a.example/"));
        assert!(!follows("http://a.example/", "https://a.example:8443/"));
    }
}
