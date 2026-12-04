//! GitLab project events and merge requests.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{
    StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde::{Deserialize, de::DeserializeOwned};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::Url;

use super::{
    Adapter, HookError, Refresh, Repo, hooks,
    http::{Error, Http, Pagination},
};
use crate::{
    config::{ProviderConfig, Secret},
    domain::{
        NativePush, NativePushes, ObservedPr, Pr, PrAction, PrFields, PrState, PrTransition,
        Provider, PullObservation, PushObservation, PushState, RepoKey, RepoState,
    },
};

pub struct Gitlab {
    webhook_secret: Option<Secret>,
    instance: String,
    http: Http,
    authenticated: bool,
}

impl Gitlab {
    fn canonical_repo(&self, project: Project) -> Result<Repo, Error> {
        let id = project.id.to_string();
        let web_url = Url::parse(&project.web_url)
            .map_err(|_| Error::permanent("malformed GitLab repository URL"))?;
        Repo::new(
            RepoKey {
                provider: Provider::Gitlab,
                instance: self.instance.clone(),
                id: id.clone(),
            },
            web_url,
            id,
        )
        .map(|repo| repo.with_namespace_path(project.path_with_namespace))
    }

    pub fn new(config: &ProviderConfig) -> Result<Self, Error> {
        let mut headers = HeaderMap::new();
        if let Some(token) = &config.token {
            headers.insert(
                "private-token",
                HeaderValue::from_str(token.expose())
                    .map_err(|_| Error::configuration("invalid GitLab private token header"))?,
            );
        }
        Ok(Self {
            webhook_secret: config.webhook_secret.clone(),
            instance: config.key.clone(),
            authenticated: config.token.is_some(),
            http: Http::new(config.api_base.clone(), headers, Duration::from_secs(15))?,
        })
    }

    fn endpoint(&self, project: &str, suffix: &[&str]) -> Result<Url, Error> {
        let mut segments = vec!["projects", project];
        segments.extend_from_slice(suffix);
        self.http.endpoint(&segments)
    }

    async fn all<T: DeserializeOwned>(&self, mut endpoint: Url) -> Result<Vec<T>, Error> {
        endpoint.query_pairs_mut().append_pair("per_page", "100");
        Ok(self
            .http
            .pages(endpoint, Pagination::Gitlab, |_| false)
            .await?
            .items)
    }

    async fn pushes(
        &self,
        repo: &Repo,
        prior: &RepoState,
        now: OffsetDateTime,
    ) -> Result<PushObservation, Error> {
        let mut url = self.endpoint(repo.path(), &["events"])?;
        let anchor_at = prior
            .push_history
            .anchor_at
            .or(prior.native_push_baseline)
            .unwrap_or(now);
        // GitLab exposes a date, so include the previous day to cover the
        // cursor day even on instances that treat the boundary as exclusive.
        let after = (anchor_at.date() - time::Duration::DAY).to_string();
        url.query_pairs_mut()
            .append_pair("after", &after)
            .append_pair("action", "pushed")
            .append_pair("sort", "desc")
            .append_pair("per_page", "100");
        let history = &prior.push_history;
        let mut read_page = false;
        let mut found_anchor = false;
        let pages = self
            .http
            .pages::<Activity>(url, Pagination::Gitlab, |page| {
                read_page = true;
                // GitLab can order the feed by ID. Older timestamps alone
                // don't establish overlap if the saved event hasn't appeared.
                for item in page {
                    if found_anchor && item.created_at < anchor_at {
                        return true;
                    }
                    found_anchor |= history.anchor.as_deref() == Some(&item.id.to_string());
                }
                false
            })
            .await;
        match pages {
            Ok(pages) => {
                let gap = history.anchor.is_some()
                    && !pages.items.iter().any(|item| {
                        item.created_at < anchor_at
                            || history.seen.contains(&item.id.to_string())
                            || history.anchor.as_deref() == Some(&item.id.to_string())
                    });
                let mut seen = BTreeSet::new();
                let mut records = pages
                    .items
                    .into_iter()
                    .rev()
                    .filter(|item| item.push_data.is_some() && seen.insert(item.id))
                    .map(|item| NativePush {
                        id: item.id.to_string(),
                        occurred_at: item.created_at,
                    })
                    .collect::<Vec<_>>();
                records.sort_by_key(|record| record.occurred_at);
                Ok(PushObservation::Native(NativePushes { records, gap }))
            }
            Err(error)
                if !read_page
                    && super::feature_unavailable(
                        &error,
                        prior.push != Some(PushState::Native),
                    ) =>
            {
                self.refs(repo).await
            }
            Err(error) => Err(error),
        }
    }

    async fn refs(&self, repo: &Repo) -> Result<PushObservation, Error> {
        let (branches, tags) = tokio::try_join!(
            self.all::<Branch>(self.endpoint(repo.path(), &["repository", "branches"])?),
            self.all::<Tag>(self.endpoint(repo.path(), &["repository", "tags"])?),
        )?;
        let entries = branches
            .into_iter()
            .map(|r| (format!("refs/heads/{}", r.name), r.commit.id))
            .chain(
                tags.into_iter()
                    .map(|r| (format!("refs/tags/{}", r.name), r.target)),
            );
        super::ref_snapshot(entries).map(PushObservation::Refs)
    }

    async fn project_url(
        &self,
        id: Option<u64>,
        repo: &Repo,
        urls: &mut BTreeMap<u64, Option<String>>,
    ) -> Result<Option<String>, Error> {
        let Some(id) = id else { return Ok(None) };
        if id.to_string() == repo.path() {
            return Ok(Some(repo.web_url().to_string()));
        }
        if let Some(url) = urls.get(&id) {
            return Ok(url.clone());
        }
        let url = match self
            .http
            .get::<Project>(self.endpoint(&id.to_string(), &[])?)
            .await
        {
            Ok(project) if project.id == id => Some(project.web_url),
            Ok(_) => return Err(Error::permanent("GitLab source project changed identity")),
            Err(Error::Permanent {
                status: Some(StatusCode::NOT_FOUND | StatusCode::FORBIDDEN),
                ..
            }) => None,
            Err(error) => return Err(error),
        };
        urls.insert(id, url.clone());
        Ok(url)
    }

    async fn pulls(&self, repo: &Repo, prior: &RepoState) -> Result<PullObservation, Error> {
        let baseline = prior.pulls.baseline;
        let since = super::pull_cutoff(prior);
        let pulls = if let Some(since) = since {
            // Refresh every open head. GitLab can replace the latest diff
            // without updating the merge request's updated_at.
            let (open, recent) = tokio::try_join!(
                self.merge_requests(repo, "opened", None),
                self.merge_requests(repo, "all", Some(since)),
            )?;
            let mut pulls = open;
            for (iid, pull) in recent {
                if pulls.get(&iid).is_none_or(|open| {
                    pull.updated_at > open.updated_at
                        || (pull.updated_at == open.updated_at
                            && matches!(pull.state.as_str(), "closed" | "merged"))
                }) {
                    pulls.insert(iid, pull);
                }
            }
            pulls
        } else {
            self.merge_requests(repo, "opened", None).await?
        };
        let mut result = PullObservation::default();
        let mut urls = BTreeMap::new();
        for pull in pulls.into_values() {
            let id = pull.iid.to_string();
            let tracked = prior.pulls.requests.contains_key(&id);
            if baseline.is_some_and(|at| !tracked && pull.updated_at <= at) {
                continue;
            }
            let state = pull.state()?;
            let fields = PrFields {
                source_repo: self
                    .project_url(pull.source_project_id, repo, &mut urls)
                    .await?,
                source_branch: pull.source_branch,
                target_repo: self
                    .project_url(pull.target_project_id, repo, &mut urls)
                    .await?,
                target_branch: pull.target_branch,
            };
            let mut transitions = if let Some(baseline) = baseline
                && self.authenticated
                && since.is_none_or(|at| pull.updated_at >= at)
            {
                self.transitions(repo, &id, baseline, pull.created_at, &fields)
                    .await?
            } else {
                Vec::new()
            };
            let stale = transitions.last().is_some_and(|event| {
                event.observed.pr.state != state
                    && pull.updated_at <= event.occurred_at
                    && state != PrState::Merged
            });
            let fresh_creation = baseline.is_some_and(|at| pull.created_at > at);
            if fresh_creation
                && !tracked
                && (state != PrState::Open || !transitions.is_empty())
                && !transitions
                    .iter()
                    .any(|event| event.action == PrAction::Opened)
            {
                transitions.insert(
                    0,
                    super::lifecycle_transition(
                        format!("{id}:created"),
                        &id,
                        pull.created_at,
                        PrAction::Opened,
                        PrState::Open,
                        &fields,
                    ),
                );
            }
            let terminal_at = match state {
                PrState::Open => None,
                PrState::Closed => pull.closed_at,
                PrState::Merged => pull.merged_at,
            };
            let historical_terminal = !tracked
                && baseline.is_some()
                && !fresh_creation
                && state != PrState::Open
                && transitions.is_empty()
                && baseline
                    .zip(terminal_at)
                    .is_none_or(|(at, terminal)| terminal <= at);
            if !stale && !historical_terminal {
                result.snapshot.insert(
                    id,
                    ObservedPr {
                        pr: Pr {
                            state,
                            head: pull.sha,
                            fields,
                        },
                        revision: None,
                    },
                );
            }
            result.transitions.extend(transitions);
        }
        Ok(result)
    }

    async fn merge_requests(
        &self,
        repo: &Repo,
        state: &str,
        since: Option<OffsetDateTime>,
    ) -> Result<BTreeMap<u64, MergeRequest>, Error> {
        let mut endpoint = self.endpoint(repo.path(), &["merge_requests"])?;
        endpoint
            .query_pairs_mut()
            .append_pair("scope", "all")
            .append_pair("state", state)
            .append_pair("order_by", "updated_at")
            .append_pair("sort", "desc");
        if let Some(since) = since {
            endpoint.query_pairs_mut().append_pair(
                "updated_after",
                &since
                    .format(&Rfc3339)
                    .map_err(|_| Error::permanent("invalid GitLab update cutoff"))?,
            );
        }
        let mut pulls = BTreeMap::new();
        for pull in self.all::<MergeRequest>(endpoint).await? {
            if pulls.insert(pull.iid, pull).is_some() {
                return Err(Error::permanent(
                    "GitLab merge request moved during pagination",
                ));
            }
        }
        Ok(pulls)
    }

    async fn transitions(
        &self,
        repo: &Repo,
        iid: &str,
        baseline: OffsetDateTime,
        created: OffsetDateTime,
        fields: &PrFields,
    ) -> Result<Vec<PrTransition>, Error> {
        let mut url = self.endpoint(
            repo.path(),
            &["merge_requests", iid, "resource_state_events"],
        )?;
        url.query_pairs_mut().append_pair("per_page", "100");
        let mut read_page = false;
        let history = self
            .http
            .pages::<StateEvent>(url, Pagination::Gitlab, |_| {
                read_page = true;
                false
            })
            .await;
        let events = match history {
            Ok(pages) => pages.items,
            Err(error) if !read_page && super::feature_unavailable(&error, true) => {
                return Ok(Vec::new());
            }
            Err(error) => return Err(error),
        };
        Ok(state_transitions(events, iid, baseline, created, fields))
    }
}

#[async_trait]
impl Adapter for Gitlab {
    fn verify_hook(
        &self,
        headers: &reqwest::header::HeaderMap,
        raw: &[u8],
    ) -> Result<Option<RepoKey>, HookError> {
        hooks::verify(
            Provider::Gitlab,
            &self.instance,
            self.webhook_secret.as_ref(),
            headers,
            raw,
        )
    }

    async fn resolve(&self, path: &str) -> Result<Repo, Error> {
        if !path.contains('/') || path.split('/').any(str::is_empty) {
            return Err(Error::configuration(
                "GitLab repository path must be namespace/project",
            ));
        }
        let project = self.http.get::<Project>(self.endpoint(path, &[])?).await?;
        self.canonical_repo(project)
    }

    async fn discover(&self, namespace: &str) -> Result<Vec<Repo>, Error> {
        if namespace.split('/').any(str::is_empty) {
            return Err(Error::configuration("expected a GitLab group path"));
        }
        let mut url = self.http.endpoint(&["groups", namespace, "projects"])?;
        url.query_pairs_mut()
            .append_pair("include_subgroups", "true")
            .append_pair("with_shared", "false");
        let projects = self.all::<Project>(url).await?;
        projects
            .into_iter()
            .map(|project| {
                if !project.path_with_namespace.as_deref().is_some_and(|path| {
                    path.contains('/') && path.split('/').all(|part| !part.trim().is_empty())
                }) {
                    return Err(Error::permanent(
                        "missing or malformed GitLab project namespace",
                    ));
                }
                self.canonical_repo(project)
            })
            .collect()
    }

    async fn refresh(&self, repo: &Repo, previous: &RepoState) -> Refresh {
        let observed_at = OffsetDateTime::now_utc();
        let (pushes, pulls) = tokio::join!(
            self.pushes(repo, previous, observed_at),
            self.pulls(repo, previous)
        );
        Refresh {
            observed_at,
            pushes,
            pulls,
        }
    }
}

#[derive(Deserialize)]
struct Project {
    id: u64,
    web_url: String,
    path_with_namespace: Option<String>,
}

#[derive(Deserialize)]
struct Activity {
    id: u64,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
    push_data: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Deserialize)]
struct Branch {
    name: String,
    commit: Commit,
}

#[derive(Deserialize)]
struct Commit {
    id: String,
}

#[derive(Deserialize)]
struct Tag {
    name: String,
    target: String,
}

#[derive(Deserialize)]
struct MergeRequest {
    iid: u64,
    state: String,
    sha: Option<String>,
    source_project_id: Option<u64>,
    target_project_id: Option<u64>,
    source_branch: Option<String>,
    target_branch: Option<String>,
    #[serde(rename = "web_url")]
    _web_url: String,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    updated_at: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    merged_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    closed_at: Option<OffsetDateTime>,
}

impl MergeRequest {
    fn state(&self) -> Result<PrState, Error> {
        match self.state.as_str() {
            "opened" | "locked" => Ok(PrState::Open),
            "merged" => Ok(PrState::Merged),
            "closed" => Ok(PrState::Closed),
            _ => Err(Error::permanent("unknown GitLab merge request state")),
        }
    }
}

#[derive(Deserialize)]
struct StateEvent {
    id: u64,
    state: String,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
}

fn state_transitions(
    mut events: Vec<StateEvent>,
    iid: &str,
    baseline: OffsetDateTime,
    created: OffsetDateTime,
    fields: &PrFields,
) -> Vec<PrTransition> {
    events.sort_by_key(|event| (event.created_at, event.id));
    let mut seen = BTreeSet::new();
    events
        .into_iter()
        .filter(|event| event.created_at > baseline && seen.insert(event.id))
        .filter_map(|event| {
            let (action, state) = match event.state.as_str() {
                "opened" if event.created_at <= created => (PrAction::Opened, PrState::Open),
                "opened" | "reopened" => (PrAction::Reopened, PrState::Open),
                "closed" => (PrAction::Closed, PrState::Closed),
                "merged" => (PrAction::Merged, PrState::Merged),
                _ => return None,
            };
            Some(super::lifecycle_transition(
                format!("{iid}:state:{}", event.id),
                iid,
                event.created_at,
                action,
                state,
                fields,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn maps_lifecycle_in_provider_order_without_inventing_a_head() {
        let events = serde_json::from_value(json!([
            {"id":9,"state":"opened","created_at":"2026-12-01T00:00:03Z"},
            {"id":8,"state":"closed","created_at":"2026-12-01T00:00:03Z"},
            {"id":7,"state":"opened","created_at":"2026-12-01T00:00:01Z"}
        ]))
        .unwrap();
        let fields = PrFields {
            source_branch: Some("topic".into()),
            ..PrFields::default()
        };
        let transitions = state_transitions(
            events,
            "4",
            OffsetDateTime::parse("2026-12-01T00:00:00Z", &Rfc3339).unwrap(),
            OffsetDateTime::parse("2026-12-01T00:00:01Z", &Rfc3339).unwrap(),
            &fields,
        );
        assert_eq!(
            transitions
                .iter()
                .map(|event| event.action)
                .collect::<Vec<_>>(),
            [PrAction::Opened, PrAction::Closed, PrAction::Reopened]
        );
        assert_eq!(transitions[1].id, "4:state:8");
        assert_eq!(transitions[1].observed.pr.fields, fields);
        assert_eq!(transitions[1].observed.pr.head, None);
    }

    #[test]
    fn gitlab_annotated_tag_uses_the_tag_object_sha() {
        let tag: Tag =
            serde_json::from_value(json!({"name":"v2", "target":"tag", "commit":{"id":"commit"}}))
                .unwrap();
        assert_eq!(tag.target, "tag");
    }
}
