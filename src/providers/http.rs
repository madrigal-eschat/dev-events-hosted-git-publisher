//! Polling transport shared by the hosted Git adapters.

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::header::{HOST, HeaderMap, LINK, RETRY_AFTER};
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use serde_json::Value;
use thiserror::Error;
use url::Url;

const MAX_PAGES: usize = 1_000;

#[derive(Debug, Error)]
pub enum Error {
    #[error("{context} (HTTP status {status:?})")]
    Retryable {
        context: &'static str,
        status: Option<StatusCode>,
        retry_after: Option<Duration>,
    },
    #[error("{context} (HTTP status {status:?})")]
    Permanent {
        context: &'static str,
        status: Option<StatusCode>,
    },
    #[error("{context}")]
    Configuration { context: &'static str },
}

impl Error {
    pub fn permanent(context: &'static str) -> Self {
        Self::Permanent {
            context,
            status: None,
        }
    }

    pub fn configuration(context: &'static str) -> Self {
        Self::Configuration { context }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Pagination {
    /// JSON arrays with a continuation in a Link header.
    Link,
    /// JSON arrays with Link, X-Next-Page, or X-Total-Pages headers.
    Gitlab,
    /// JSON arrays with page/per_page parameters. An empty page ends the walk
    /// when the server supplies no pagination headers.
    Page { per_page: u32 },
    /// JSON objects with the named array and an optional "next" URL.
    BodyNext { items: &'static str },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageEnd {
    Exhausted,
    Overlap,
}

#[derive(Debug)]
pub struct Pages<T> {
    pub items: Vec<T>,
    pub end: PageEnd,
}

#[derive(Clone)]
pub struct Http {
    client: Client,
    base: Url,
}

impl Http {
    pub fn new(base: Url, mut headers: HeaderMap, timeout: Duration) -> Result<Self, Error> {
        if !super::is_http_url(&base) || base.query().is_some() || unsafe_path(&base) {
            return Err(Error::configuration("invalid API base URL"));
        }
        if timeout.is_zero() || headers.contains_key(HOST) {
            return Err(Error::configuration("invalid HTTP client settings"));
        }
        for (_, value) in &mut headers {
            value.set_sensitive(true);
        }
        let client = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .user_agent(concat!(
                env!("CARGO_PKG_NAME"),
                "/",
                env!("CARGO_PKG_VERSION")
            ))
            .default_headers(headers)
            .build()
            .map_err(|_| Error::configuration("could not build HTTP client"))?;
        Ok(Self { client, base })
    }

    pub fn endpoint(&self, segments: &[&str]) -> Result<Url, Error> {
        if segments
            .iter()
            .any(|segment| matches!(*segment, "" | "." | ".."))
        {
            return Err(Error::configuration("invalid API endpoint segment"));
        }
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| Error::configuration("invalid API base path"))?
            .pop_if_empty()
            .extend(segments.iter().copied());
        self.check_target(&url)?;
        Ok(url)
    }

    pub async fn get<T: DeserializeOwned>(&self, url: Url) -> Result<T, Error> {
        self.fetch(url).await.map(|(_, body)| body)
    }

    /// The overlap predicate receives a complete, decoded page. It can end the
    /// walk when the adapter establishes its overlap with persisted history.
    pub async fn pages<T: DeserializeOwned>(
        &self,
        mut url: Url,
        pagination: Pagination,
        mut overlap: impl FnMut(&[T]) -> bool,
    ) -> Result<Pages<T>, Error> {
        if let Pagination::Page { per_page } = pagination {
            if per_page == 0 {
                return Err(Error::configuration("invalid page size"));
            }
            if !url.query_pairs().any(|(key, _)| key == "per_page") {
                url.query_pairs_mut()
                    .append_pair("per_page", &per_page.to_string());
            }
            if !url.query_pairs().any(|(key, _)| key == "page") {
                url.query_pairs_mut().append_pair("page", "1");
            }
        }

        let mut seen = HashSet::new();
        let mut items = Vec::new();
        for _ in 0..MAX_PAGES {
            seen.insert(cursor(&url));
            let (headers, body) = self.fetch::<Value>(url.clone()).await?;
            let (data, body_next) = match pagination {
                Pagination::BodyNext { items } => envelope(body, items)?,
                _ => (body, None),
            };
            let page: Vec<T> =
                serde_json::from_value(data).map_err(|_| Error::permanent("malformed API page"))?;
            let next = next_page(&url, &headers, body_next, pagination, page.is_empty())?;
            if let Some(next) = &next {
                self.check_target(next)?;
                if seen.contains(&cursor(next)) {
                    return Err(Error::permanent("repeated pagination cursor"));
                }
            }
            let has_overlap = overlap(&page);
            items.extend(page);
            match next {
                None => {
                    return Ok(Pages {
                        items,
                        end: PageEnd::Exhausted,
                    });
                }
                Some(_) if has_overlap => {
                    return Ok(Pages {
                        items,
                        end: PageEnd::Overlap,
                    });
                }
                Some(next) => url = next,
            }
        }
        Err(Error::permanent("pagination safety limit exceeded"))
    }

    async fn fetch<T: DeserializeOwned>(&self, url: Url) -> Result<(HeaderMap, T), Error> {
        self.check_target(&url)?;
        let response = self.client.get(url).send().await.map_err(request_error)?;
        let status = response.status();
        if !status.is_success() {
            return Err(status_error(status, response.headers()));
        }
        let headers = response.headers().clone();
        let bytes = response.bytes().await.map_err(request_error)?;
        let body = serde_json::from_slice(&bytes).map_err(|_| Error::Permanent {
            context: "malformed API response",
            status: Some(status),
        })?;
        Ok((headers, body))
    }

    fn check_target(&self, url: &Url) -> Result<(), Error> {
        let base_path = self
            .base
            .path()
            .strip_suffix('/')
            .unwrap_or(self.base.path());
        let path = url.path();
        let inside_base = path == base_path
            || path
                .strip_prefix(base_path)
                .is_some_and(|suffix| suffix.starts_with('/'));
        if !super::is_http_url(url)
            || url.origin() != self.base.origin()
            || !inside_base
            || unsafe_path(url)
        {
            return Err(Error::permanent("API target outside configured base"));
        }
        Ok(())
    }
}

fn unsafe_path(url: &Url) -> bool {
    // Encoded separators are legitimate in a GitLab project name. Reject dot
    // components even when a server interprets encoded separators as slashes.
    let decoded = url
        .path()
        .to_ascii_lowercase()
        .replace("%2e", ".")
        .replace("%2f", "/")
        .replace("%5c", "/");
    decoded
        .split('/')
        .any(|segment| matches!(segment, "." | ".."))
}

fn cursor(url: &Url) -> (String, Vec<(String, String)>) {
    // Ignore harmless reordering of distinct query keys.
    let mut query: Vec<_> = url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    query.sort_by(|left, right| left.0.cmp(&right.0));
    (url.path().to_owned(), query)
}

fn envelope(mut body: Value, items: &str) -> Result<(Value, Option<String>), Error> {
    let data = body
        .as_object_mut()
        .and_then(|object| object.remove(items))
        .ok_or_else(|| Error::permanent("malformed API page envelope"))?;
    let next = match body.get("next") {
        None | Some(Value::Null) => None,
        Some(Value::String(next)) if !next.trim().is_empty() => Some(next.clone()),
        _ => return Err(Error::permanent("malformed API continuation URL")),
    };
    Ok((data, next))
}

fn next_page(
    url: &Url,
    headers: &HeaderMap,
    body_next: Option<String>,
    pagination: Pagination,
    empty: bool,
) -> Result<Option<Url>, Error> {
    let join = |next: &str| {
        url.join(next)
            .map_err(|_| Error::permanent("malformed API continuation URL"))
    };
    if matches!(pagination, Pagination::BodyNext { .. }) {
        return body_next.as_deref().map(join).transpose();
    }
    if let Some(next) = link_next(headers)? {
        return join(&next).map(Some);
    }
    if matches!(pagination, Pagination::Gitlab | Pagination::Page { .. }) {
        return next_numbered_page(
            url,
            headers,
            matches!(pagination, Pagination::Page { .. }),
            empty,
        );
    }
    Ok(None)
}

fn next_numbered_page(
    url: &Url,
    headers: &HeaderMap,
    fallback: bool,
    empty: bool,
) -> Result<Option<Url>, Error> {
    let header = |name: &str| {
        headers
            .get(name)
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| Error::permanent("malformed pagination header"))
            })
            .transpose()
    };
    if let Some(next) = header("x-next-page")? {
        return if next.is_empty() {
            Ok(None)
        } else {
            Ok(Some(numbered_url(url, parse_page(next)?)))
        };
    }
    let total = header("x-total-pages")?
        .map(|value| {
            value
                .parse::<u32>()
                .map_err(|_| Error::permanent("malformed page count"))
        })
        .transpose()?;
    if total.is_none() && (!fallback || headers.contains_key(LINK) || empty) {
        return Ok(None);
    }
    let requested = url
        .query_pairs()
        .find(|(key, _)| key == "page")
        .map_or(Ok(1), |(_, value)| parse_page(&value))?;
    let current = header("x-page")?.map_or(Ok(requested), parse_page)?;
    if current != requested {
        return Err(Error::permanent(
            "response page does not match requested page",
        ));
    }
    if total.is_some_and(|last| current >= last) {
        return Ok(None);
    }
    let next = current
        .checked_add(1)
        .ok_or_else(|| Error::permanent("page number overflow"))?;
    Ok(Some(numbered_url(url, next)))
}

fn parse_page(value: &str) -> Result<u32, Error> {
    value
        .parse()
        .ok()
        .filter(|page| *page > 0)
        .ok_or_else(|| Error::permanent("malformed page number"))
}

fn numbered_url(url: &Url, page: u32) -> Url {
    let mut next = url.clone();
    next.query_pairs_mut()
        .clear()
        .extend_pairs(url.query_pairs().filter(|(key, _)| key != "page"))
        .append_pair("page", &page.to_string());
    next
}

fn link_next(headers: &HeaderMap) -> Result<Option<String>, Error> {
    let malformed = || Error::permanent("malformed Link pagination header");
    let mut next = None;
    for header in headers.get_all(LINK) {
        let header = header.to_str().map_err(|_| malformed())?;
        for entry in split_link_header(header, ',')? {
            let (reference, params) = entry
                .trim()
                .strip_prefix('<')
                .and_then(|entry| entry.split_once('>'))
                .ok_or_else(malformed)?;
            let params = params.trim();
            if params.is_empty() {
                continue;
            }
            let params = params.strip_prefix(';').ok_or_else(malformed)?;
            let relation_next = split_link_header(params, ';')?
                .into_iter()
                .filter_map(|param| param.trim().split_once('='))
                .find(|(key, _)| key.trim().eq_ignore_ascii_case("rel"))
                .is_some_and(|(_, value)| {
                    value
                        .trim()
                        .trim_matches('"')
                        .split_ascii_whitespace()
                        .any(|rel| rel.eq_ignore_ascii_case("next"))
                });
            if relation_next {
                if next.is_some() || reference.is_empty() {
                    return Err(malformed());
                }
                next = Some(reference.to_owned());
            }
        }
    }
    Ok(next)
}

fn split_link_header(header: &str, delimiter: char) -> Result<Vec<&str>, Error> {
    // Targets and quoted parameters can contain delimiters, and quoted
    // strings can contain escaped quotes.
    let mut quoted = false;
    let mut target = false;
    let mut escaped = false;
    let parts = header
        .split(|ch| {
            if escaped {
                escaped = false;
                return false;
            }
            match ch {
                '\\' if quoted => escaped = true,
                '"' if !target => quoted = !quoted,
                '<' if !quoted => target = true,
                '>' if !quoted => target = false,
                ch if ch == delimiter && !quoted && !target => return true,
                _ => {}
            }
            false
        })
        .collect();
    if quoted || target || escaped {
        return Err(Error::permanent("malformed Link pagination header"));
    }
    Ok(parts)
}

fn request_error(error: reqwest::Error) -> Error {
    if error.is_builder() {
        return Error::configuration("invalid HTTP request settings");
    }
    Error::Retryable {
        context: "API connection or response interrupted",
        status: None,
        retry_after: None,
    }
}

fn status_error(status: StatusCode, headers: &HeaderMap) -> Error {
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let limited_forbidden = status == StatusCode::FORBIDDEN
        && (headers.contains_key(RETRY_AFTER) || header("x-ratelimit-remaining") == Some("0"));
    if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS || limited_forbidden {
        Error::Retryable {
            context: "temporary API response",
            status: Some(status),
            retry_after: retry_delay(headers, SystemTime::now()),
        }
    } else {
        Error::Permanent {
            context: "API request rejected",
            status: Some(status),
        }
    }
}

fn retry_delay(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
    };
    let until = |deadline: SystemTime| deadline.duration_since(now).unwrap_or_default();
    if let Some(value) = header(RETRY_AFTER.as_str()) {
        if let Ok(seconds) = value.parse() {
            return Some(Duration::from_secs(seconds));
        }
        if let Ok(date) = httpdate::parse_http_date(value) {
            return Some(until(date));
        }
    }
    if let Some(date) =
        header("ratelimit-resettime").and_then(|value| httpdate::parse_http_date(value).ok())
    {
        return Some(until(date));
    }
    for name in ["x-ratelimit-reset", "ratelimit-reset"] {
        if let Some(deadline) = header(name)
            .and_then(|value| value.parse().ok())
            .and_then(|seconds| UNIX_EPOCH.checked_add(Duration::from_secs(seconds)))
        {
            return Some(until(deadline));
        }
    }
    None
}
