pub mod bitbucket;
pub mod codeberg;
pub mod github;
pub mod gitlab;
pub mod http;

mod hooks;

#[cfg(test)]
mod http_tests;

#[cfg(test)]
mod discovery_tests;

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
    namespace_path: Option<String>,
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
        Ok(Self {
            key,
            web_url,
            path,
            namespace_path: None,
        })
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

    /// The canonical namespace and repository name, when polling uses a numeric route.
    pub(crate) fn namespace_path(&self) -> Option<&str> {
        self.namespace_path.as_deref()
    }

    pub(crate) fn with_namespace_path(mut self, namespace_path: Option<String>) -> Self {
        self.namespace_path = namespace_path;
        self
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

    /// Return the canonical repositories from a complete namespace listing.
    async fn discover(&self, _namespace: &str) -> Result<Vec<Repo>, http::Error> {
        Err(http::Error::configuration(
            "repository discovery unsupported",
        ))
    }

    async fn refresh(&self, repo: &Repo, previous: &RepoState) -> Refresh;

    /// Authenticate raw and return the canonical target, if the event can wake a poll.
    fn verify_hook(&self, _headers: &HeaderMap, _raw: &[u8]) -> Result<Option<RepoKey>, HookError> {
        Err(HookError::Unavailable)
    }
}

fn pull_cutoff(prior: &RepoState) -> Option<OffsetDateTime> {
    prior
        .pulls
        .last_complete_at
        .or(prior.pulls.baseline)
        .and_then(|at| at.checked_sub(time::Duration::minutes(5)))
}

fn lifecycle_transition(
    id: String,
    number: &str,
    occurred_at: OffsetDateTime,
    action: crate::domain::PrAction,
    state: crate::domain::PrState,
    fields: &crate::domain::PrFields,
) -> crate::domain::PrTransition {
    use crate::domain::{ObservedPr, Pr, PrTransition};
    PrTransition {
        id,
        pr_id: number.to_owned(),
        occurred_at,
        action,
        observed: ObservedPr {
            pr: Pr {
                state,
                head: None,
                fields: fields.clone(),
            },
            revision: None,
        },
    }
}

fn ref_snapshot(
    entries: impl IntoIterator<Item = (String, String)>,
) -> Result<std::collections::BTreeMap<String, String>, http::Error> {
    let mut refs = std::collections::BTreeMap::new();
    for (name, sha) in entries {
        if name.ends_with('/') || sha.is_empty() {
            return Err(http::Error::permanent("malformed repository ref"));
        }
        if refs
            .insert(name, sha.clone())
            .is_some_and(|previous| previous != sha)
        {
            return Err(http::Error::permanent(
                "repository ref changed during pagination",
            ));
        }
    }
    Ok(refs)
}

fn feature_unavailable(error: &http::Error, allow_not_found: bool) -> bool {
    use http::Error;
    use reqwest::StatusCode;
    matches!(
        error,
        Error::Permanent {
            status: Some(StatusCode::METHOD_NOT_ALLOWED),
            ..
        } | Error::Retryable {
            status: Some(StatusCode::NOT_IMPLEMENTED),
            retry_after: None,
            ..
        }
    ) || (allow_not_found
        && matches!(
            error,
            Error::Permanent {
                status: Some(StatusCode::NOT_FOUND),
                ..
            }
        ))
}
