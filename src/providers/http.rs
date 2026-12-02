//! Polling transport shared by the hosted Git adapters.

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::header::{HOST, HeaderMap, LINK, RETRY_AFTER};
use reqwest::{Client, Response, StatusCode};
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
    /// Forgejo arrays with page/limit parameters and an optional total count.
    /// The timeline API represents an empty list as JSON null.
    Forgejo { limit: u32, nullable: bool },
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
    github_rate_limits: bool,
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
        Ok(Self {
            client,
            base,
            github_rate_limits: false,
        })
    }

    pub(super) fn with_github_rate_limits(mut self) -> Self {
        self.github_rate_limits = true;
        self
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
        let size = match pagination {
            Pagination::Page { per_page } => Some(("per_page", per_page)),
            Pagination::Forgejo { limit, .. } => Some(("limit", limit)),
            _ => None,
        };
        if let Some((parameter, size)) = size {
            if size == 0 {
                return Err(Error::configuration("invalid page size"));
            }
            if !url.query_pairs().any(|(key, _)| key == parameter) {
                url.query_pairs_mut()
                    .append_pair(parameter, &size.to_string());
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
                Pagination::Forgejo { nullable: true, .. } if body.is_null() => {
                    (Value::Array(Vec::new()), None)
                }
                _ => (body, None),
            };
            let page: Vec<T> =
                serde_json::from_value(data).map_err(|_| Error::permanent("malformed API page"))?;
            let mut next = next_page(&url, &headers, body_next, pagination, page.is_empty())?;
            if matches!(pagination, Pagination::Forgejo { .. })
                && let Some(total) = forgejo_total(&headers)?
            {
                let count = items.len() + page.len();
                if count >= total && !headers.contains_key(LINK) {
                    next = None;
                } else if count < total && next.is_none() {
                    return Err(Error::permanent("incomplete Forgejo API page"));
                }
            }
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
        let mut response = self.client.get(url).send().await.map_err(request_error)?;
        let status = response.status();
        if !status.is_success() {
            if self.github_rate_limits
                && let Some(error) = github_rate_limit(&mut response).await
            {
                return Err(error);
            }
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
    let link = link_next(headers)?.as_deref().map(join).transpose()?;
    if !matches!(
        pagination,
        Pagination::Gitlab | Pagination::Page { .. } | Pagination::Forgejo { .. }
    ) {
        return Ok(link);
    }

    let numbered = next_numbered_page(
        url,
        headers,
        matches!(
            pagination,
            Pagination::Page { .. } | Pagination::Forgejo { .. }
        ),
        empty,
    )?;
    if let Some(link) = link {
        if (headers.contains_key("x-next-page") || headers.contains_key("x-total-pages"))
            && numbered.as_ref().map(requested_page).transpose()? != Some(requested_page(&link)?)
        {
            return Err(Error::permanent("conflicting Link and numbered pagination"));
        }
        return Ok(Some(link));
    }
    Ok(numbered)
}

fn forgejo_total(headers: &HeaderMap) -> Result<Option<usize>, Error> {
    let mut values = headers.get_all("x-total-count").iter();
    let total = values
        .next()
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| Error::permanent("malformed Forgejo result count"))
        })
        .transpose()?;
    if values.next().is_some() {
        return Err(Error::permanent("duplicate Forgejo result count"));
    }
    Ok(total)
}

fn next_numbered_page(
    url: &Url,
    headers: &HeaderMap,
    fallback: bool,
    empty: bool,
) -> Result<Option<Url>, Error> {
    let header = |name: &str| {
        let mut values = headers.get_all(name).iter();
        let value = values
            .next()
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| Error::permanent("malformed pagination header"))
            })
            .transpose()?;
        if values.next().is_some() {
            return Err(Error::permanent("duplicate pagination header"));
        }
        Ok(value)
    };
    let next = header("x-next-page")?;
    let total = header("x-total-pages")?
        .map(|value| {
            value
                .parse::<u32>()
                .map_err(|_| Error::permanent("malformed page count"))
        })
        .transpose()?;
    let current = header("x-page")?;
    let fallback = fallback && !headers.contains_key(LINK) && !empty;
    if next.is_none() && total.is_none() && current.is_none() && !fallback {
        return Ok(None);
    }

    let requested = requested_page(url)?;
    let current = current.map_or(Ok(requested), parse_page)?;
    if current != requested {
        return Err(Error::permanent(
            "response page does not match requested page",
        ));
    }
    let successor = current.checked_add(1);
    let next_by_total = match total {
        Some(0) if empty && current == 1 => None,
        Some(last) if current > last => {
            return Err(Error::permanent("response page exceeds page count"));
        }
        Some(last) if current < last => successor,
        _ => None,
    };
    if let Some(next) = next {
        let reported = if next.is_empty() {
            None
        } else {
            Some(parse_page(next)?)
        };
        if (reported.is_some() && reported != successor)
            || (total.is_some() && reported != next_by_total)
        {
            return Err(Error::permanent("inconsistent next page header"));
        }
        return Ok(reported.map(|page| numbered_url(url, page)));
    }
    if total.is_some() || !fallback {
        return Ok(next_by_total.map(|page| numbered_url(url, page)));
    }
    let next = successor.ok_or_else(|| Error::permanent("page number overflow"))?;
    Ok(Some(numbered_url(url, next)))
}

fn requested_page(url: &Url) -> Result<u32, Error> {
    let mut pairs = url.query_pairs().filter(|(key, _)| key == "page");
    let page = pairs
        .next()
        .map_or(Ok(1), |(_, value)| parse_page(&value))?;
    if pairs.next().is_some() {
        return Err(Error::permanent("duplicate page number"));
    }
    Ok(page)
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
            let mut relation = None;
            for param in split_link_header(params, ';')? {
                let param = param.trim();
                let (key, value) = param.split_once('=').unwrap_or((param, ""));
                if key.trim().eq_ignore_ascii_case("rel") {
                    if relation.is_some() {
                        return Err(malformed());
                    }
                    relation = Some(has_next_relation(value.trim())?);
                }
            }
            let relation_next = relation.unwrap_or(false);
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

fn has_next_relation(value: &str) -> Result<bool, Error> {
    let malformed = || Error::permanent("malformed Link pagination header");
    let value = if let Some(quoted) = value.strip_prefix('"') {
        quoted.strip_suffix('"').ok_or_else(malformed)?
    } else {
        if value.contains(char::is_whitespace) {
            return Err(malformed());
        }
        value
    };
    let mut next = false;
    let mut relations = value.split_ascii_whitespace().peekable();
    if relations.peek().is_none() {
        return Err(malformed());
    }
    for relation in relations {
        let registered = relation.starts_with(|ch: char| ch.is_ascii_alphabetic())
            && relation
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'.' | b'-'));
        if !registered && Url::parse(relation).is_err() {
            return Err(malformed());
        }
        next |= relation.eq_ignore_ascii_case("next");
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

async fn github_rate_limit(response: &mut Response) -> Option<Error> {
    let status = response.status();
    if !matches!(
        status,
        StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
    ) {
        return None;
    }
    let headers = response.headers();
    let now = SystemTime::now();
    let primary = headers
        .get("x-ratelimit-remaining")
        .is_some_and(|value| value == "0");
    let retry = retry_after_header(headers, now)
        .or_else(|| primary.then(|| retry_delay(headers, now)).flatten());
    if !primary
        && retry.is_none()
        && status == StatusCode::FORBIDDEN
        && !github_secondary_limit_message(response).await
    {
        return None;
    }
    Some(Error::Retryable {
        context: "GitHub API rate limit exceeded",
        status: Some(status),
        retry_after: Some(retry.unwrap_or(Duration::from_secs(60))),
    })
}

async fn github_secondary_limit_message(response: &mut Response) -> bool {
    const LIMIT: usize = 4_096;
    let mut body = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        if chunk.len() > LIMIT - body.len() {
            return false;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice::<Value>(&body)
        .ok()
        .is_some_and(|value| {
            value["message"].as_str().is_some_and(|message| {
                message
                    .to_ascii_lowercase()
                    .contains("secondary rate limit")
            })
        })
}

fn status_error(status: StatusCode, headers: &HeaderMap) -> Error {
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let limited_forbidden = status == StatusCode::FORBIDDEN
        && (headers.contains_key(RETRY_AFTER) || header("x-ratelimit-remaining") == Some("0"));
    if status.is_server_error()
        || matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
        )
        || limited_forbidden
    {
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

fn retry_after_header(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let date = httpdate::parse_http_date(value).ok()?;
    Some(date.duration_since(now).unwrap_or_default())
}

fn retry_delay(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    if let Some(delay) = retry_after_header(headers, now) {
        return Some(delay);
    }
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
    };
    let until = |deadline: SystemTime| deadline.duration_since(now).unwrap_or_default();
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
