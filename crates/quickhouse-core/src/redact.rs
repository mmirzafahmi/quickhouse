//! Keeping secrets that sit in a URL out of errors, logs, reprs and state.
//!
//! A URL can hold a secret in its login (`https://user:secret@host`) or in a
//! query value (`?api_key=secret`). Which query values are secret can't be
//! told from their names, so all of them are treated as if they were. A
//! secret in the *path* can't be told from any other path, so [`mask_url`]
//! keeps the path; [`http_error`], whose text ends up in logs, does not.

use reqwest::Url;
use sha2::{Digest, Sha256};

const MASK: &str = "***";

/// The placeholders an `HttpApi` URL may hold, which say nothing secret.
const PLACEHOLDERS: [&str; 3] = ["{from}", "{to}", "{id}"];

/// `url` with its login, query values and fragment replaced by `***`. A query
/// value made only of placeholders (`{from}`) stays, and so do the parameter
/// names. Works on the text, since a template isn't always a valid URL.
pub fn mask_url(url: &str) -> String {
    let (rest, fragment) = match url.split_once('#') {
        Some((rest, _)) => (rest, "#***"),
        None => (url, ""),
    };
    let (base, query) = match rest.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (rest, None),
    };
    // A login with an unescaped `?` or `#` in its password: the `@` that ends
    // it is then past the point the URL was cut at.
    if !has_host(base) && url.contains('@') {
        return mask_login(url);
    }
    let mut out = mask_login(base);
    if let Some(query) = query {
        out.push('?');
        let parts: Vec<String> = query.split('&').map(mask_param).collect();
        out.push_str(&parts.join("&"));
    }
    out + fragment
}

/// Where the authority starts: after `scheme:` and its slashes, if any.
fn authority_start(url: &str) -> usize {
    let is_slash = |c: char| c == '/' || c == '\\';
    match url.split_once(':') {
        Some((scheme, rest))
            if rest.starts_with(is_slash)
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c)) =>
        {
            url.len() - rest.trim_start_matches(is_slash).len()
        }
        _ => 0,
    }
}

/// The authority of `url`: up to the first slash after the scheme.
fn authority(url: &str) -> &str {
    let rest = &url[authority_start(url)..];
    rest.split(['/', '\\']).next().unwrap_or(rest)
}

/// Whether the authority reads as a host with an optional port, with or
/// without a login before it. `user:pa` out of `user:pa/ss@host` doesn't.
fn has_host(url: &str) -> bool {
    let authority = authority(url);
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    match host.rsplit_once(':') {
        Some((_, port)) if !host.ends_with(']') => port.chars().all(|c| c.is_ascii_digit()),
        _ => true,
    }
}

fn mask_login(url: &str) -> String {
    let start = authority_start(url);
    let (head, rest) = url.split_at(start);
    let end = if has_host(url) {
        authority(url).rfind('@')
    } else {
        rest.rfind('@')
    };
    match end {
        Some(at) => format!("{head}{MASK}{}", &rest[at..]),
        None => url.to_string(),
    }
}

/// One `name=value` of a query. A part without `=` may be a bare token.
fn mask_param(part: &str) -> String {
    let only_placeholders = |v: &str| {
        PLACEHOLDERS
            .iter()
            .fold(v.to_string(), |v, p| v.replace(p, ""))
            .is_empty()
    };
    match part.split_once('=') {
        Some((_, value)) if only_placeholders(value) => part.to_string(),
        Some((name, _)) => format!("{name}={MASK}"),
        None if only_placeholders(part) => part.to_string(),
        None => MASK.to_string(),
    }
}

/// `url` as a key to save a cursor under: itself when it holds nothing
/// [`mask_url`] hides, else the masked URL and the start of the SHA-256 of the
/// whole one. Two URLs that differ only in a hidden value read different
/// data, so they must not share a cursor.
pub(crate) fn url_key(url: &str) -> String {
    let masked = mask_url(url);
    if masked == url {
        return masked;
    }
    let digest = Sha256::digest(url.as_bytes());
    let hash: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("{masked} sha256:{hash}")
}

/// `e`, naming only the server its request went to. `reqwest` puts the whole
/// URL in an error's text.
pub(crate) fn http_error(mut e: reqwest::Error) -> reqwest::Error {
    if let Some(url) = e.url_mut() {
        mask_to_origin(url);
    }
    e
}

fn mask_to_origin(url: &mut Url) {
    // These fail only for a URL that can't have a login.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    if !matches!(url.path(), "" | "/") {
        url.set_path(MASK);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::EtlError;

    #[test]
    fn mask_url_hides_the_login_query_values_and_fragment() {
        for (url, masked) in [
            // Nothing to hide.
            ("http://localhost:8123", "http://localhost:8123"),
            (
                "https://x.io/a/{id}?from={from}&to={to}",
                "https://x.io/a/{id}?from={from}&to={to}",
            ),
            ("https://x.io/@user/b?", "https://x.io/@user/b?"),
            ("http://[::1]:8123/", "http://[::1]:8123/"),
            // A query value, whatever its name is.
            (
                "https://x.io/a?api_key=s3cret&from={from}&n=5",
                "https://x.io/a?api_key=***&from={from}&n=***",
            ),
            ("https://x.io/a?at={from}T00", "https://x.io/a?at=***"),
            ("https://x.io/a?k=a=b==", "https://x.io/a?k=***"),
            ("https://x.io/a?s3cret", "https://x.io/a?***"),
            ("https://x.io/a#s3cret", "https://x.io/a#***"),
            ("https://x.io/a?k=v#s?x=1", "https://x.io/a?k=***#***"),
            // A login, however the URL is written.
            ("http://u:s3cret@h:8123/?a=b", "http://***@h:8123/?a=***"),
            ("http://u:s3c@ret@h/", "http://***@h/"),
            ("http:/u:s3cret@h/", "http:/***@h/"),
            ("u:s3cret@h:8123", "***@h:8123"),
            // An unescaped `/`, `?` or `#` in the password.
            ("http://u:s3/cret@h:8123/x", "http://***@h:8123/x"),
            ("http://u:s3?cret@h:8123", "http://***@h:8123"),
            ("http://u:s3#cret@h:8123", "http://***@h:8123"),
            ("", ""),
        ] {
            assert_eq!(mask_url(url), masked, "{url}");
        }
    }

    #[test]
    fn a_url_key_changes_only_for_a_url_with_something_to_hide() {
        let plain = "https://x.io/a?from={from}&to={to}";
        assert_eq!(url_key(plain), plain);

        let (a, b) = (
            url_key("https://x.io/a?key=one&from={from}"),
            url_key("https://x.io/a?key=two&from={from}"),
        );
        assert!(a.starts_with("https://x.io/a?key=***&from={from} sha256:"));
        assert!(!a.contains("one"));
        assert_ne!(a, b, "two accounts must not share a cursor");
        // The key is saved: another value here would lose every such cursor.
        assert_eq!(a, url_key("https://x.io/a?key=one&from={from}"));
        assert_eq!(
            url_key("https://x.io/?k=1"),
            "https://x.io/?k=*** sha256:b45300e1d690f26d"
        );
    }

    #[tokio::test]
    async fn an_http_error_names_the_server_and_nothing_else() {
        // Port 1 refuses the connection.
        for (url, shown) in [
            (
                "http://127.0.0.1:1/bot-s3cret/x?key=s3cret",
                "http://127.0.0.1:1/***",
            ),
            ("http://127.0.0.1:1/?key=s3cret", "http://127.0.0.1:1/"),
        ] {
            let e = reqwest::Client::new().get(url).send().await.unwrap_err();
            assert!(e.to_string().contains("s3cret"), "{e}");
            for text in [
                EtlError::from(reqwest::Client::new().get(url).send().await.unwrap_err())
                    .to_string(),
                http_error(e).to_string(),
            ] {
                assert!(!text.contains("s3cret"), "{text}");
                assert!(text.contains(&format!("({shown})")), "{text}");
            }
        }
    }
}
