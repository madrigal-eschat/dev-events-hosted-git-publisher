//! Bitbucket Cloud repository ref and pull request polling.

use std::{collections::BTreeSet, time::Duration};

use async_trait::async_trait;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::Deserialize;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::Url;

use super::{
    Adapter, HookError, Refresh, Repo, hooks,
    http::{Error, Http, Pagination},
};
use crate::{
    config::{ProviderConfig, Secret},
    domain::{
        ObservedPr, Pr, PrAction, PrFields, PrState, Provider, PullObservation, PushObservation,
        RepoKey, RepoState,
    },
};

const VALUES: Pagination = Pagination::BodyNext { items: "values" };

pub struct Bitbucket {
    webhook_secret: Option<Secret>,
    instance: String,
    http: Http,
}

impl Bitbucket {
    fn canonical_repo(&self, repo: Repository, fallback_path: Option<&str>) -> Result<Repo, Error> {
        let path = repo
            .full_name
            .as_deref()
            .or(fallback_path)
            .ok_or_else(|| Error::permanent("missing Bitbucket canonical repository path"))?;
        self.endpoint(path, &[])?;
        let html = repo
            .links
            .html
            .ok_or_else(|| Error::permanent("missing Bitbucket repository URL"))?;
        let web_url = Url::parse(&html.href)
            .map_err(|_| Error::permanent("malformed Bitbucket repository URL"))?;
        Repo::new(
            RepoKey {
                provider: Provider::Bitbucket,
                instance: self.instance.clone(),
                id: repo.uuid,
            },
            web_url,
            path.to_owned(),
        )
    }

    pub fn new(config: &ProviderConfig) -> Result<Self, Error> {
        let mut headers = HeaderMap::new();
        if let Some(token) = &config.token {
            let header = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
                .map_err(|_| Error::configuration("invalid Bitbucket authorization header"))?;
            headers.insert(AUTHORIZATION, header);
        }
        Ok(Self {
            webhook_secret: config.webhook_secret.clone(),
            instance: config.key.clone(),
            http: Http::new(config.api_base.clone(), headers, Duration::from_secs(15))?,
        })
    }

    fn endpoint(&self, path: &str, suffix: &[&str]) -> Result<Url, Error> {
        let (workspace, slug) = path
            .split_once('/')
            .filter(|(_, slug)| !slug.contains('/'))
            .ok_or_else(|| {
                Error::configuration("Bitbucket repository path must be workspace/repo")
            })?;
        let mut segments = vec!["repositories", workspace, slug];
        segments.extend_from_slice(suffix);
        self.http.endpoint(&segments)
    }

    async fn pushes(&self, repo: &Repo) -> Result<PushObservation, Error> {
        let mut url = self.endpoint(repo.path(), &["refs"])?;
        url.query_pairs_mut().append_pair("pagelen", "100");
        let refs = self.http.pages::<Ref>(url, VALUES, |_| false).await?.items;
        super::ref_snapshot(refs.into_iter().map(Ref::into_entry)).map(PushObservation::Refs)
    }

    async fn pulls(&self, repo: &Repo, prior: &RepoState) -> Result<PullObservation, Error> {
        let baseline = prior.pulls.baseline;
        let mut url = self.endpoint(repo.path(), &["pullrequests"])?;
        url.query_pairs_mut()
            .append_pair("state", "OPEN")
            .append_pair("sort", "-updated_on")
            .append_pair("pagelen", "100");
        if baseline.is_some() {
            for state in ["MERGED", "DECLINED", "SUPERSEDED"] {
                url.query_pairs_mut().append_pair("state", state);
            }
        }
        if let Some(since) = super::pull_cutoff(prior) {
            let since = since
                .format(&Rfc3339)
                .map_err(|_| Error::permanent("invalid Bitbucket update cutoff"))?;
            url.query_pairs_mut()
                .append_pair("q", &format!(r#"state = "OPEN" OR updated_on >= {since}"#));
        }
        // The activity response has no stable update identity or explicit
        // lifecycle action. Keep state and source-head changes snapshot based.
        let pulls = self.http.pages::<Pull>(url, VALUES, |_| false).await?.items;
        let mut observation = PullObservation::default();
        let mut seen = BTreeSet::new();
        for pull in pulls {
            if !seen.insert(pull.id) {
                return Err(Error::permanent(
                    "Bitbucket pull request moved during pagination",
                ));
            }
            let id = pull.id.to_string();
            let tracked = prior.pulls.requests.contains_key(&id);
            let snapshot = pull.snapshot();
            if !tracked
                && baseline.is_some_and(|at| {
                    pull.updated_on <= at
                        || (snapshot.pr.state != PrState::Open && pull.created_on <= at)
                })
            {
                continue;
            }
            if !tracked
                && snapshot.pr.state != PrState::Open
                && baseline.is_some_and(|at| pull.created_on > at)
            {
                observation.transitions.push(super::lifecycle_transition(
                    format!("{id}:created"),
                    &id,
                    pull.created_on,
                    PrAction::Opened,
                    PrState::Open,
                    &snapshot.pr.fields,
                ));
            }
            observation.snapshot.insert(id, snapshot);
        }
        Ok(observation)
    }
}

#[async_trait]
impl Adapter for Bitbucket {
    fn verify_hook(
        &self,
        headers: &reqwest::header::HeaderMap,
        raw: &[u8],
    ) -> Result<Option<RepoKey>, HookError> {
        hooks::verify(
            Provider::Bitbucket,
            &self.instance,
            self.webhook_secret.as_ref(),
            headers,
            raw,
        )
    }

    async fn resolve(&self, path: &str) -> Result<Repo, Error> {
        let repo = self
            .http
            .get::<Repository>(self.endpoint(path, &[])?)
            .await?;
        self.canonical_repo(repo, Some(path))
    }

    async fn discover(&self, namespace: &str) -> Result<Vec<Repo>, Error> {
        if namespace.contains('/') {
            return Err(Error::configuration(
                "expected a single repository namespace slug",
            ));
        }
        let mut url = self.http.endpoint(&["repositories", namespace])?;
        url.query_pairs_mut().append_pair("pagelen", "100");
        let repos = self
            .http
            .pages::<Repository>(url, VALUES, |_| false)
            .await?
            .items;
        repos
            .into_iter()
            .map(|repo| self.canonical_repo(repo, None))
            .collect()
    }

    async fn refresh(&self, repo: &Repo, previous: &RepoState) -> Refresh {
        let observed_at = OffsetDateTime::now_utc();
        let (pushes, pulls) = tokio::join!(self.pushes(repo), self.pulls(repo, previous));
        Refresh {
            observed_at,
            pushes,
            pulls,
        }
    }
}

#[derive(Deserialize)]
struct Repository {
    uuid: String,
    full_name: Option<String>,
    links: HtmlLinks,
}

#[derive(Deserialize)]
struct HtmlLinks {
    html: Option<Link>,
}

#[derive(Deserialize)]
struct Link {
    href: String,
}

#[derive(Deserialize)]
struct Ref {
    #[serde(rename = "type")]
    kind: RefKind,
    name: String,
    target: Commit,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum RefKind {
    Branch,
    Tag,
}

impl Ref {
    fn into_entry(self) -> (String, String) {
        let namespace = match self.kind {
            RefKind::Branch => "heads",
            RefKind::Tag => "tags",
        };
        (format!("refs/{namespace}/{}", self.name), self.target.hash)
    }
}

#[derive(Deserialize)]
struct Commit {
    hash: String,
}

#[derive(Deserialize)]
struct Pull {
    id: u64,
    state: State,
    source: PullRef,
    destination: PullRef,
    #[serde(with = "time::serde::rfc3339")]
    created_on: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    updated_on: OffsetDateTime,
}

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum State {
    Open,
    Merged,
    Declined,
    Superseded,
}

impl Pull {
    fn snapshot(&self) -> ObservedPr {
        let state = match self.state {
            State::Open => PrState::Open,
            State::Merged => PrState::Merged,
            State::Declined | State::Superseded => PrState::Closed,
        };
        ObservedPr {
            pr: Pr {
                state,
                head: self
                    .source
                    .commit
                    .as_ref()
                    .map(|commit| commit.hash.clone()),
                fields: PrFields {
                    source_repo: self.source.repo_url(),
                    source_branch: self.source.branch_name(),
                    target_repo: self.destination.repo_url(),
                    target_branch: self.destination.branch_name(),
                },
            },
            revision: None,
        }
    }
}

#[derive(Deserialize)]
struct PullRef {
    branch: Option<Branch>,
    commit: Option<Commit>,
    repository: Option<PullRepository>,
}

impl PullRef {
    fn repo_url(&self) -> Option<String> {
        Some(
            self.repository
                .as_ref()?
                .links
                .as_ref()?
                .html
                .as_ref()?
                .href
                .clone(),
        )
    }

    fn branch_name(&self) -> Option<String> {
        Some(self.branch.as_ref()?.name.clone())
    }
}

#[derive(Deserialize)]
struct Branch {
    name: String,
}

#[derive(Deserialize)]
struct PullRepository {
    links: Option<HtmlLinks>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn distinguishes_same_name_branch_and_tag() {
        let refs: Vec<Ref> = serde_json::from_value(json!([
            {"type":"branch","name":"v1","target":{"hash":"branch"}},
            {"type":"tag","name":"v1","target":{"hash":"tag"}}
        ]))
        .unwrap();
        let snapshot = super::super::ref_snapshot(refs.into_iter().map(Ref::into_entry)).unwrap();
        assert_eq!(snapshot["refs/heads/v1"], "branch");
        assert_eq!(snapshot["refs/tags/v1"], "tag");
    }

    #[test]
    fn maps_superseded_and_uses_the_source_head() {
        let pull: Pull = serde_json::from_value(json!({
            "id":17, "state":"SUPERSEDED",
            "source":{"branch":{"name":"topic"},"commit":{"hash":"head"},"repository":null},
            "destination":{"commit":{"hash":"target"},"repository":{"links":{"html":{"href":"https://bitbucket.org/team/project"}}}},
            "merge_commit":{"hash":"merge"},
            "created_on":"2026-12-01T00:00:01Z","updated_on":"2026-12-01T00:00:02Z"
        })).unwrap();
        let snapshot = pull.snapshot().pr;
        assert_eq!(snapshot.state, PrState::Closed);
        assert_eq!(snapshot.head.as_deref(), Some("head"));
        assert_eq!(snapshot.fields.source_branch.as_deref(), Some("topic"));
        assert_eq!(snapshot.fields.source_repo, None);
        assert_eq!(
            snapshot.fields.target_repo.as_deref(),
            Some("https://bitbucket.org/team/project")
        );
    }
}
