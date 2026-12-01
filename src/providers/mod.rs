pub mod github;
pub mod http;

#[cfg(test)]
mod http_tests;

use async_trait::async_trait;
use reqwest::header::HeaderMap;
use thiserror::Error;
use time::OffsetDateTime;
use url::Url;

use crate::domain::{PullObservation, PushObservation, RepoKey, RepoObservation, RepoState};

/// The canonical repository and its provider-specific polling route.
#[derive(Clone, Debug)]
pub struct Repo {
    key: RepoKey,
    web_url: Url,
    path: String,
}

impl Repo {
    pub fn new(key: RepoKey, web_url: Url, path: String) -> Result<Self, http::Error> {
        if !is_http_url(&web_url) || web_url.query().is_some() {
            return Err(http::Error::permanent("invalid canonical repository URL"));
        }
        if key.id.trim().is_empty() || key.instance.trim().is_empty() || path.trim().is_empty() {
            return Err(http::Error::permanent(
                "missing canonical repository identity or route",
            ));
        }
        Ok(Self { key, web_url, path })
    }

    pub fn key(&self) -> &RepoKey {
        &self.key
    }

    pub fn web_url(&self) -> &Url {
        &self.web_url
    }

    pub fn path(&self) -> &str {
        &self.path
    }
}

fn is_http_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
}

/// The refresh start time and the complete result of each independently read stream.
#[derive(Debug)]
pub struct Refresh {
    pub observed_at: OffsetDateTime,
    pub pushes: Result<PushObservation, http::Error>,
    pub pulls: Result<PullObservation, http::Error>,
}

impl Refresh {
    pub fn observation(&self) -> RepoObservation {
        RepoObservation {
            observed_at: self.observed_at,
            pushes: self.pushes.as_ref().ok().cloned(),
            pulls: self.pulls.as_ref().ok().cloned(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum HookError {
    #[error("webhook verification unavailable")]
    Unavailable,
    #[error("webhook authentication failed")]
    Unauthorized,
    #[error("malformed webhook")]
    Malformed,
}

#[async_trait]
pub trait Adapter: Send + Sync {
    async fn resolve(&self, path: &str) -> Result<Repo, http::Error>;

    async fn refresh(&self, repo: &Repo, previous: &RepoState) -> Refresh;

    /// Return the canonical provider repository ID after authenticating raw.
    fn verify_hook(&self, _headers: &HeaderMap, _raw: &[u8]) -> Result<String, HookError> {
        Err(HookError::Unavailable)
    }
}
