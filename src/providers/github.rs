//! GitHub repository activity and pull request polling.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::{
    StatusCode,
    header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue},
};
use serde::Deserialize;
use time::OffsetDateTime;
use url::Url;

use crate::config::{ProviderConfig, Secret};
use crate::domain::{
    History, NativePush, NativePushes, ObservedPr, Pr, PrAction, PrFields, PrState, PrTransition,
    Provider, PullObservation, PushObservation, PushState, RepoKey, RepoState,
};

use super::{
    Adapter, HookError, Refresh, Repo, hooks,
    http::{Error, Http, PageEnd, Pages, Pagination},
};

// GitHub sorts pull requests by updated_at at second resolution. Overlap
// successful reads to cover equal timestamps and delayed API views.
const PULL_OVERLAP: time::Duration = time::Duration::minutes(5);

pub struct Github {
    webhook_secret: Option<Secret>,
    instance: String,
    http: Http,
}

impl Github {
    fn canonical_repo(
        &self,
        response: Repository,
        fallback_path: Option<&str>,
    ) -> Result<Repo, Error> {
        let canonical_path = response
            .full_name
            .as_deref()
            .or(fallback_path)
            .ok_or_else(|| Error::permanent("missing GitHub canonical repository path"))?;
        self.repo_endpoint(canonical_path, &[])?;
        let web_url = Url::parse(&response.html_url)
            .map_err(|_| Error::permanent("malformed GitHub repository URL"))?;
        Repo::new(
            RepoKey {
                provider: Provider::Github,
                instance: self.instance.clone(),
                id: response.id.to_string(),
            },
            web_url,
            canonical_path.to_owned(),
        )
    }

    pub fn new(config: &ProviderConfig) -> Result<Self, Error> {
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(
            "x-github-api-version",
            HeaderValue::from_static("2022-11-28"),
        );
        if let Some(token) = &config.token {
            let header = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
                .map_err(|_| Error::configuration("invalid GitHub authorization header"))?;
            headers.insert(AUTHORIZATION, header);
        }
        Ok(Self {
            webhook_secret: config.webhook_secret.clone(),
            instance: config.key.clone(),
            http: Http::new(config.api_base.clone(), headers, Duration::from_secs(15))?
                .with_github_rate_limits(),
        })
    }

    fn repo_endpoint(&self, path: &str, suffix: &[&str]) -> Result<Url, Error> {
        let (owner, name) = path
            .split_once('/')
            .filter(|(_, name)| !name.contains('/'))
            .ok_or_else(|| Error::configuration("GitHub repository path must be owner/repo"))?;
        let mut segments = vec!["repos", owner, name];
        segments.extend_from_slice(suffix);
        self.http.endpoint(&segments)
    }

    async fn pushes(&self, repo: &Repo, prior: &RepoState) -> Result<PushObservation, Error> {
        let mut activity = self.repo_endpoint(repo.path(), &["activity"])?;
        activity
            .query_pairs_mut()
            .append_pair("direction", "desc")
            .append_pair("per_page", "100");
        let history = &prior.push_history;
        let continuing = prior.push == Some(PushState::Native);
        let mut recovered_anchor = false;
        let mut read_page = false;
        let pages = self
            .http
            .pages(activity, Pagination::Link, |page: &[Activity]| {
                read_page = true;
                if !continuing {
                    return true;
                }
                recovered_anchor |= page
                    .iter()
                    .any(|item| history.anchor.as_deref() == Some(&item.id.to_string()));
                let through = history.anchor_at.or(prior.native_push_baseline);
                page.iter()
                    .any(|item| through.is_some_and(|at| item.pushed_at < at))
                    && (recovered_anchor || history.anchor.is_none())
            })
            .await;
        match pages {
            Ok(pages) => Ok(PushObservation::Native(native_pushes(pages, history))),
            Err(error) if !read_page && activity_unavailable(&error, continuing) => {
                // Complete reads verify that the repository contents are accessible.
                let (branches, tags) = tokio::join!(self.branches(repo), self.tags(repo),);
                let mut refs = branches?;
                refs.extend(tags?);
                Ok(PushObservation::Refs(refs))
            }
            Err(error) => Err(error),
        }
    }

    async fn branches(&self, repo: &Repo) -> Result<BTreeMap<String, String>, Error> {
        let mut endpoint = self.repo_endpoint(repo.path(), &["branches"])?;
        endpoint.query_pairs_mut().append_pair("per_page", "100");
        let pages = self
            .http
            .pages::<Branch>(endpoint, Pagination::Link, |_| false)
            .await?;
        ref_snapshot(
            pages
                .items
                .into_iter()
                .map(|branch| (format!("refs/heads/{}", branch.name), branch.commit.sha)),
        )
    }

    async fn tags(&self, repo: &Repo) -> Result<BTreeMap<String, String>, Error> {
        let mut endpoint = self.repo_endpoint(repo.path(), &["git", "matching-refs", "tags"])?;
        endpoint.query_pairs_mut().append_pair("per_page", "100");
        let pages = self
            .http
            .pages::<TagRef>(endpoint, Pagination::Link, |_| false)
            .await?;
        // The matching endpoint accepts a prefix. Keep only the tag namespace
        // and use the pointed-to object before annotated tags are dereferenced.
        ref_snapshot(
            pages
                .items
                .into_iter()
                .filter(|tag| tag.name.starts_with("refs/tags/"))
                .map(|tag| (tag.name, tag.object.sha)),
        )
    }

    async fn pulls(&self, repo: &Repo, prior: &RepoState) -> Result<PullObservation, Error> {
        let baseline = prior.pulls.baseline;
        let since = prior
            .pulls
            .last_complete_at
            .or(baseline)
            .and_then(|at| at.checked_sub(PULL_OVERLAP));
        let mut endpoint = self.repo_endpoint(repo.path(), &["pulls"])?;
        endpoint
            .query_pairs_mut()
            .append_pair("state", if baseline.is_none() { "open" } else { "all" })
            .append_pair("sort", "updated")
            .append_pair("direction", "desc")
            .append_pair("per_page", "100");
        let pages = self
            .http
            .pages::<Pull>(endpoint, Pagination::Link, |page| {
                since.is_some_and(|cutoff| {
                    page.last()
                        .and_then(|pull| pull.updated_at)
                        .is_some_and(|at| at < cutoff)
                        && page.iter().all(|pull| pull.updated_at.is_some())
                })
            })
            .await?;
        let mut observation = PullObservation::default();
        let mut seen = BTreeSet::new();
        for mut pull in pages.items {
            let number = pull.number.to_string();
            if !seen.insert(pull.number) {
                return Err(Error::permanent("GitHub pull moved during pagination"));
            }
            if since
                .zip(pull.updated_at)
                .is_some_and(|(since, updated)| updated < since)
            {
                continue;
            }

            // Older untracked requests were closed when the initial working
            // set was taken. Their first appearance must follow a new update.
            if !prior.pulls.requests.contains_key(&number)
                && baseline
                    .zip(pull.updated_at.or(pull.created_at))
                    .is_some_and(|(baseline, updated)| updated <= baseline)
            {
                continue;
            }

            let mut transitions = if baseline.is_some() {
                self.pull_timeline(repo, &number).await?
            } else {
                Vec::new()
            };

            if pull.needs_detail(&transitions) {
                pull = self
                    .http
                    .get(self.repo_endpoint(repo.path(), &["pulls", &number])?)
                    .await?;
                if number != pull.number.to_string() {
                    return Err(Error::permanent("GitHub pull details changed identity"));
                }
            }

            let snapshot = pull.snapshot()?;
            let stale = transitions.last().is_some_and(|event| {
                snapshot.pr.state != event.observed.pr.state
                    && pull
                        .updated_at
                        .is_none_or(|updated| updated <= event.occurred_at)
            }) || prior.pulls.requests.get(&number).is_some_and(|tracked| {
                pull.updated_at
                    .zip(pull.created_at)
                    .is_some_and(|(updated, created)| updated < created)
                    && tracked.observed.pr.state != snapshot.pr.state
            });
            let historical_terminal = !prior.pulls.requests.contains_key(&number)
                && baseline.is_some_and(|baseline| {
                    pull.historical_terminal(&snapshot, &transitions, baseline)
                });
            let include_snapshot = !stale && !historical_terminal;
            // The provider creation time can recover the opening of a PR
            // first seen after another lifecycle action, even without a timeline.
            if let Some(created_at) = pull.created_at
                && baseline.is_some_and(|baseline| created_at > baseline)
                && !prior.pulls.requests.contains_key(&number)
                && (transitions
                    .first()
                    .is_some_and(|event| event.occurred_at >= created_at)
                    || (include_snapshot && snapshot.pr.state != PrState::Open))
            {
                transitions.insert(
                    0,
                    transition(
                        format!("{number}:created"),
                        &number,
                        created_at,
                        PrAction::Opened,
                        PrState::Open,
                    ),
                );
            }
            if include_snapshot {
                observation.snapshot.insert(number, snapshot);
            }
            observation.transitions.extend(transitions);
        }
        Ok(observation)
    }

    async fn pull_timeline(&self, repo: &Repo, number: &str) -> Result<Vec<PrTransition>, Error> {
        let mut endpoint = self.repo_endpoint(repo.path(), &["issues", number, "timeline"])?;
        endpoint.query_pairs_mut().append_pair("per_page", "100");
        let mut read_page = false;
        let history = self
            .http
            .pages::<TimelineEvent>(endpoint, Pagination::Link, |_| {
                read_page = true;
                false
            })
            .await;
        match history {
            Ok(pages) => timeline(number, pages.items),
            Err(Error::Permanent {
                status: Some(StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED),
                ..
            }) if !read_page => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl Adapter for Github {
    fn verify_hook(
        &self,
        headers: &reqwest::header::HeaderMap,
        raw: &[u8],
    ) -> Result<Option<RepoKey>, HookError> {
        hooks::verify(
            Provider::Github,
            &self.instance,
            self.webhook_secret.as_ref(),
            headers,
            raw,
        )
    }

    async fn resolve(&self, path: &str) -> Result<Repo, Error> {
        let response: Repository = self.http.get(self.repo_endpoint(path, &[])?).await?;
        self.canonical_repo(response, Some(path))
    }

    async fn discover(&self, namespace: &str) -> Result<Vec<Repo>, Error> {
        if namespace.contains('/') {
            return Err(Error::configuration(
                "expected a single repository namespace slug",
            ));
        }
        let mut url = self.http.endpoint(&["orgs", namespace, "repos"])?;
        url.query_pairs_mut().append_pair("per_page", "100");
        let repos = self
            .http
            .pages::<Repository>(url, Pagination::Link, |_| false)
            .await?
            .items;
        repos
            .into_iter()
            .map(|repo| self.canonical_repo(repo, None))
            .collect()
    }

    async fn refresh(&self, repo: &Repo, previous: &RepoState) -> Refresh {
        let observed_at = OffsetDateTime::now_utc();
        let (pushes, pulls) = tokio::join!(self.pushes(repo, previous), self.pulls(repo, previous));
        Refresh {
            observed_at,
            pushes,
            pulls,
        }
    }
}

fn activity_unavailable(error: &Error, continuing: bool) -> bool {
    match error {
        Error::Permanent {
            status: Some(StatusCode::NOT_FOUND),
            ..
        } => !continuing,
        Error::Permanent {
            status: Some(StatusCode::METHOD_NOT_ALLOWED),
            ..
        }
        | Error::Retryable {
            status: Some(StatusCode::NOT_IMPLEMENTED),
            retry_after: None,
            ..
        } => true,
        _ => false,
    }
}

#[derive(Deserialize)]
struct Repository {
    id: u64,
    html_url: String,
    full_name: Option<String>,
}

#[derive(Deserialize)]
struct Activity {
    id: u64,
    #[serde(rename = "activity_type", alias = "push_type")]
    push_type: String,
    #[serde(
        rename = "timestamp",
        alias = "pushed_at",
        with = "time::serde::rfc3339"
    )]
    pushed_at: OffsetDateTime,
}

impl Activity {
    fn qualifies(&self) -> bool {
        matches!(
            self.push_type.as_str(),
            "normal"
                | "push"
                | "force_push"
                | "branch_creation"
                | "branch_deletion"
                | "pr_merge"
                | "merge_queue_merge"
        )
    }
}

fn native_pushes(pages: Pages<Activity>, history: &History) -> NativePushes {
    // The unfiltered query includes every activity type. An exhausted view
    // with no older item and no known ID cannot overlap the remembered anchor.
    let gap = pages.end == PageEnd::Exhausted
        && history.anchor.is_some()
        && history.anchor_at.is_some_and(|anchor| {
            pages.items.iter().all(|item| {
                let id = item.id.to_string();
                item.pushed_at >= anchor
                    && history.anchor.as_deref() != Some(id.as_str())
                    && !history.seen.contains(&id)
            })
        });
    let mut seen = BTreeSet::new();
    let mut records: Vec<_> = pages
        .items
        .into_iter()
        .filter(Activity::qualifies)
        .filter_map(|item| {
            let id = item.id.to_string();
            seen.insert(id.clone()).then_some(NativePush {
                id,
                occurred_at: item.pushed_at,
            })
        })
        .collect();
    records.reverse();
    records.sort_by_key(|item| item.occurred_at);
    NativePushes { records, gap }
}

#[derive(Deserialize)]
struct Branch {
    name: String,
    commit: GitObject,
}

#[derive(Deserialize)]
struct TagRef {
    #[serde(rename = "ref")]
    name: String,
    object: GitObject,
}

#[derive(Deserialize)]
struct GitObject {
    sha: String,
}

fn ref_snapshot(
    entries: impl IntoIterator<Item = (String, String)>,
) -> Result<BTreeMap<String, String>, Error> {
    let mut refs = BTreeMap::new();
    for (name, sha) in entries {
        if name.ends_with('/') || sha.is_empty() {
            return Err(Error::permanent("malformed GitHub ref"));
        }
        if refs
            .insert(name, sha.clone())
            .is_some_and(|previous| previous != sha)
        {
            return Err(Error::permanent("GitHub ref changed during pagination"));
        }
    }
    Ok(refs)
}

#[derive(Deserialize)]
struct Pull {
    number: u64,
    state: String,
    merged: Option<bool>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    merged_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    closed_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    created_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    updated_at: Option<OffsetDateTime>,
    head: PullRef,
    base: PullRef,
}

#[derive(Deserialize)]
struct PullRef {
    sha: Option<String>,
    #[serde(rename = "ref")]
    name: Option<String>,
    repo: Option<PullRepo>,
}

#[derive(Deserialize)]
struct PullRepo {
    html_url: Option<String>,
}

impl Pull {
    fn needs_detail(&self, transitions: &[PrTransition]) -> bool {
        (self.state == "closed" && self.merged.is_none() && self.merged_at.is_none())
            || transitions.last().is_some_and(|event| {
                self.current_state().ok() != Some(event.observed.pr.state)
                    && self
                        .updated_at
                        .is_none_or(|updated| updated <= event.occurred_at)
            })
    }

    fn current_state(&self) -> Result<PrState, Error> {
        match self.state.as_str() {
            "open" => Ok(PrState::Open),
            "closed" if self.merged == Some(true) || self.merged_at.is_some() => {
                Ok(PrState::Merged)
            }
            "closed" => Ok(PrState::Closed),
            _ => Err(Error::permanent("unknown GitHub pull state")),
        }
    }

    fn historical_terminal(
        &self,
        snapshot: &ObservedPr,
        transitions: &[PrTransition],
        baseline: OffsetDateTime,
    ) -> bool {
        // An old terminal PR may return in the updated window after a title,
        // label or comment changes. Require evidence that it became terminal
        // after the baseline. Ties at GitHub's timestamp precision are treated
        // as historical, consistent with native event reconciliation.
        let (action, occurred_at) = match snapshot.pr.state {
            PrState::Open => return false,
            PrState::Closed => (PrAction::Closed, self.closed_at),
            PrState::Merged => (PrAction::Merged, self.merged_at),
        };
        occurred_at
            .or(self.created_at)
            .is_none_or(|at| at <= baseline)
            && !transitions
                .iter()
                .any(|event| event.action == action && event.occurred_at > baseline)
    }

    fn snapshot(&self) -> Result<ObservedPr, Error> {
        Ok(ObservedPr {
            pr: Pr {
                state: self.current_state()?,
                head: self.head.sha.clone(),
                fields: PrFields {
                    source_repo: self
                        .head
                        .repo
                        .as_ref()
                        .and_then(|repo| repo.html_url.clone()),
                    source_branch: self.head.name.clone(),
                    target_repo: self
                        .base
                        .repo
                        .as_ref()
                        .and_then(|repo| repo.html_url.clone()),
                    target_branch: self.base.name.clone(),
                },
            },
            revision: None,
        })
    }
}

#[derive(Deserialize)]
struct TimelineEvent {
    event: String,
    id: Option<u64>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    created_at: Option<OffsetDateTime>,
}

fn timeline(number: &str, events: Vec<TimelineEvent>) -> Result<Vec<PrTransition>, Error> {
    let mut transitions = Vec::new();
    let mut seen = BTreeSet::new();
    for item in events {
        let (action, state) = match item.event.as_str() {
            "closed" => (PrAction::Closed, PrState::Closed),
            "reopened" => (PrAction::Reopened, PrState::Open),
            "merged" => (PrAction::Merged, PrState::Merged),
            _ => continue,
        };
        let (Some(id), Some(at)) = (item.id, item.created_at) else {
            return Err(Error::permanent(
                "missing GitHub lifecycle event identity or time",
            ));
        };
        if seen.insert(id) {
            transitions.push(transition(
                format!("{number}:timeline:{id}"),
                number,
                at,
                action,
                state,
            ));
        }
    }
    transitions.sort_by_key(|event| event.occurred_at);
    if let Some(merge) = transitions
        .iter()
        .position(|event| event.action == PrAction::Merged)
    {
        let merged_at = transitions[merge].occurred_at;
        let previous_close = merge.checked_sub(1).filter(|index| {
            let prior = &transitions[*index];
            prior.action == PrAction::Closed && prior.occurred_at == merged_at
        });
        transitions.truncate(merge + 1);
        if let Some(index) = previous_close {
            transitions.remove(index);
        }
    }
    Ok(transitions)
}

fn transition(
    id: String,
    number: &str,
    occurred_at: OffsetDateTime,
    action: PrAction,
    state: PrState,
) -> PrTransition {
    PrTransition {
        id,
        pr_id: number.to_owned(),
        occurred_at,
        action,
        observed: ObservedPr {
            pr: Pr {
                state,
                head: None,
                fields: PrFields::default(),
            },
            revision: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn activity_keeps_documented_push_records_in_chronological_order() {
        let at = "2026-01-01T00:00:00Z";
        let types = [
            "normal",
            "force_push",
            "branch_creation",
            "branch_deletion",
            "pr_merge",
            "merge_queue_merge",
            "unknown",
        ];
        let mut items: Vec<Activity> = types
            .iter()
            .enumerate()
            .map(|(id, kind)| {
                serde_json::from_value(json!({"id": id + 1, "pushed_at": at, "push_type": kind}))
                    .unwrap()
            })
            .collect();
        items.push(
            serde_json::from_value(json!({"id": 1, "pushed_at": at, "push_type": "normal"}))
                .unwrap(),
        );
        let native = native_pushes(
            Pages {
                items,
                end: PageEnd::Exhausted,
            },
            &History::default(),
        );
        assert_eq!(
            native
                .records
                .into_iter()
                .map(|record| record.id)
                .collect::<Vec<_>>(),
            ["6", "5", "4", "3", "2", "1"]
        );
        assert!(!native.gap);
    }

    #[tokio::test]
    async fn fallback_observes_annotated_tag_object_changes() {
        use crate::{domain::EventKind, reconcile::reconcile};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        Mock::given(path("/repos/owner/project/activity"))
            .respond_with(ResponseTemplate::new(405))
            .mount(&server)
            .await;
        Mock::given(path("/repos/owner/project/branches"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"name": "main", "commit": {"sha": "same-commit"}}
            ])))
            .mount(&server)
            .await;
        Mock::given(path("/repos/owner/project/tags"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"name": "v1", "commit": {"sha": "same-commit"}}
            ])))
            .mount(&server)
            .await;
        let moved = Arc::new(AtomicBool::new(false));
        let fixture_flag = moved.clone();
        Mock::given(path("/repos/owner/project/git/matching-refs/tags"))
            .respond_with(move |_: &wiremock::Request| {
                let object = if fixture_flag.load(Ordering::SeqCst) { "tag-object-2" } else { "tag-object-1" };
                ResponseTemplate::new(200).set_body_json(json!([
                    {"ref": "refs/tags/v1", "object": {"type": "tag", "sha": object}},
                    {"ref": "refs/tags-similar/unrelated", "object": {"type": "commit", "sha": "ignore"}}
                ]))
            }).mount(&server).await;
        let github = Github {
            webhook_secret: None,
            instance: "test".into(),
            http: Http::new(
                Url::parse(&server.uri()).unwrap(),
                HeaderMap::new(),
                Duration::from_secs(2),
            )
            .unwrap(),
        };
        let repo = Repo::new(
            RepoKey {
                provider: Provider::Github,
                instance: "test".into(),
                id: "42".into(),
            },
            Url::parse("https://github.example/owner/project").unwrap(),
            "owner/project".into(),
        )
        .unwrap();
        let prior = RepoState::default();
        let first = github.pushes(&repo, &prior).await.unwrap();
        let PushObservation::Refs(refs) = &first else {
            panic!("expected a ref snapshot")
        };
        assert_eq!(
            refs,
            &BTreeMap::from([
                ("refs/heads/main".into(), "same-commit".into()),
                ("refs/tags/v1".into(), "tag-object-1".into())
            ])
        );
        let observation = |pushes| crate::domain::RepoObservation {
            observed_at: OffsetDateTime::now_utc(),
            pushes: Some(pushes),
            pulls: None,
        };
        let baseline = reconcile(&prior, observation(first));
        assert!(baseline.events.is_empty());
        moved.store(true, Ordering::SeqCst);
        let second = github.pushes(&repo, &baseline.next_state).await.unwrap();
        let proposal = reconcile(&baseline.next_state, observation(second));
        assert_eq!(proposal.events.len(), 1);
        assert_eq!(proposal.events[0].kind, EventKind::Pushed);
    }

    #[tokio::test]
    async fn missing_continuation_does_not_switch_to_ref_snapshots() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{path, query_param},
        };

        let server = MockServer::start().await;
        Mock::given(path("/repos/owner/project/activity"))
            .and(query_param("per_page", "100"))
            .respond_with(ResponseTemplate::new(200)
                .insert_header("Link", "</repos/owner/project/activity?page=2>; rel=next")
                .set_body_json(json!([{"id": 2, "pushed_at": "2026-01-01T00:00:01Z", "push_type": "normal"}])))
            .mount(&server).await;
        Mock::given(path("/repos/owner/project/activity"))
            .and(query_param("page", "2"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        for suffix in ["branches", "git/matching-refs/tags"] {
            Mock::given(path(format!("/repos/owner/project/{suffix}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
                .mount(&server)
                .await;
        }

        let base = Url::parse(&server.uri()).unwrap();
        let github = Github {
            webhook_secret: None,
            instance: "test".into(),
            http: Http::new(base, HeaderMap::new(), Duration::from_secs(2)).unwrap(),
        };
        let repo = Repo::new(
            RepoKey {
                provider: Provider::Github,
                instance: "test".into(),
                id: "42".into(),
            },
            Url::parse("https://github.example/owner/project").unwrap(),
            "owner/project".into(),
        )
        .unwrap();
        let previous = RepoState {
            push: Some(PushState::Native),
            push_history: History {
                anchor: Some("1".into()),
                anchor_at: Some(OffsetDateTime::UNIX_EPOCH),
                ..History::default()
            },
            ..RepoState::default()
        };
        assert!(matches!(
            github.pushes(&repo, &previous).await,
            Err(Error::Permanent {
                status: Some(StatusCode::NOT_FOUND),
                ..
            })
        ));
        let observation = github.pushes(&repo, &RepoState::default()).await.unwrap();
        assert!(matches!(observation, PushObservation::Native(_)));
    }

    #[test]
    fn exhausted_activity_reports_a_gap_when_the_anchor_has_fallen_out_of_view() {
        let at = "2026-01-01T00:00:00Z";
        let history = History {
            anchor: Some("1".into()),
            anchor_at: Some(
                OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339).unwrap(),
            ),
            seen: BTreeSet::from(["1".into()]),
        };
        for (end, payload, expected) in [
            (PageEnd::Exhausted, json!([]), true),
            (
                PageEnd::Exhausted,
                json!([{"id": 2, "pushed_at": at, "push_type": "normal"}]),
                true,
            ),
            (
                PageEnd::Exhausted,
                json!([{"id": 2, "pushed_at": at, "push_type": "unknown"}]),
                true,
            ),
            (
                PageEnd::Exhausted,
                json!([{"id": 1, "pushed_at": at, "push_type": "normal"}]),
                false,
            ),
            (
                PageEnd::Exhausted,
                json!([{"id": 2, "pushed_at": "2025-12-31T23:59:59Z", "push_type": "unknown"}]),
                false,
            ),
            (
                PageEnd::Overlap,
                json!([{"id": 2, "pushed_at": at, "push_type": "normal"}]),
                false,
            ),
        ] {
            let items = serde_json::from_value(payload.clone()).unwrap();
            assert_eq!(
                native_pushes(Pages { items, end }, &history).gap,
                expected,
                "{end:?} {payload}"
            );
        }
    }

    #[tokio::test]
    async fn timeline_falls_back_only_when_the_first_page_is_unavailable() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{path, query_param},
        };

        let server = MockServer::start().await;
        let repo_route = "/repos/owner/project";
        let timeline_route = format!("{repo_route}/issues/1/timeline");
        Mock::given(path(repo_route))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": 42, "html_url": "https://github.example/owner/project"
            })))
            .mount(&server)
            .await;
        Mock::given(path(format!("{repo_route}/pulls")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"number": 1, "state": "open", "head": {"sha": "abc"}, "base": {}}
            ])))
            .mount(&server)
            .await;
        let first_page_available = Arc::new(AtomicBool::new(true));
        let fixture_flag = first_page_available.clone();
        let next = format!("<{timeline_route}?page=2>; rel=next");
        Mock::given(path(&timeline_route))
            .and(query_param("per_page", "100"))
            .respond_with(move |_: &wiremock::Request| {
                if fixture_flag.load(Ordering::SeqCst) {
                    ResponseTemplate::new(200)
                        .insert_header("Link", next.as_str())
                        .set_body_json(json!([]))
                } else {
                    ResponseTemplate::new(404)
                }
            })
            .mount(&server)
            .await;
        Mock::given(path(&timeline_route))
            .and(query_param("page", "2"))
            .respond_with(ResponseTemplate::new(405))
            .mount(&server)
            .await;

        let github = Github {
            webhook_secret: None,
            instance: "test".into(),
            http: Http::new(
                Url::parse(&server.uri()).unwrap(),
                HeaderMap::new(),
                Duration::from_secs(2),
            )
            .unwrap(),
        };
        let repo = github.resolve("owner/project").await.unwrap();
        let mut prior = RepoState::default();
        prior.pulls.baseline = Some(OffsetDateTime::UNIX_EPOCH);
        assert!(matches!(
            github.pulls(&repo, &prior).await,
            Err(Error::Permanent {
                status: Some(StatusCode::METHOD_NOT_ALLOWED),
                ..
            })
        ));
        first_page_available.store(false, Ordering::SeqCst);
        assert_eq!(github.pulls(&repo, &prior).await.unwrap().snapshot.len(), 1);
    }

    #[tokio::test]
    async fn untracked_terminal_snapshots_require_post_baseline_lifecycle_evidence() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        let old = "2026-01-01T00:00:00Z";
        let recent = "2026-01-01T00:05:00Z";
        Mock::given(path("/repos/owner/project/pulls"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"number": 1, "state": "closed", "merged": false, "created_at": old, "closed_at": old, "updated_at": recent, "head": {}, "base": {}},
                {"number": 2, "state": "closed", "created_at": old, "closed_at": old, "merged_at": old, "updated_at": recent, "head": {}, "base": {}},
                {"number": 3, "state": "closed", "merged": false, "created_at": old, "closed_at": recent, "updated_at": recent, "head": {}, "base": {}},
                {"number": 4, "state": "closed", "created_at": old, "merged_at": recent, "updated_at": recent, "head": {}, "base": {}},
                {"number": 5, "state": "closed", "merged": false, "updated_at": recent, "head": {}, "base": {}},
                {"number": 6, "state": "closed", "merged": false, "updated_at": recent, "head": {}, "base": {}}
            ])))
            .mount(&server).await;
        Mock::given(path("/repos/owner/project/issues/6/timeline"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"id": 100, "event": "closed", "created_at": recent}
            ])))
            .mount(&server)
            .await;
        let github = Github {
            webhook_secret: None,
            instance: "test".into(),
            http: Http::new(
                Url::parse(&server.uri()).unwrap(),
                HeaderMap::new(),
                Duration::from_secs(2),
            )
            .unwrap(),
        };
        let repo = Repo::new(
            RepoKey {
                provider: Provider::Github,
                instance: "test".into(),
                id: "42".into(),
            },
            Url::parse("https://github.example/owner/project").unwrap(),
            "owner/project".into(),
        )
        .unwrap();
        let mut prior = RepoState::default();
        prior.pulls.baseline = Some(
            OffsetDateTime::parse(
                "2026-01-01T00:02:00Z",
                &time::format_description::well_known::Rfc3339,
            )
            .unwrap(),
        );
        let observation = github.pulls(&repo, &prior).await.unwrap();
        assert_eq!(
            observation
                .snapshot
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["3", "4", "6"]
        );
    }

    #[tokio::test]
    async fn new_terminal_pull_emits_opened_before_terminal_when_timeline_is_unavailable() {
        use crate::{
            domain::{EventKind, RepoObservation},
            reconcile::reconcile,
        };
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        for (status, terminal, expected) in [
            (404, "closed_at", EventKind::Closed),
            (405, "merged_at", EventKind::Merged),
        ] {
            let server = MockServer::start().await;
            // Equal second-resolution timestamps are possible for rapid actions.
            let at = "2026-01-01T00:00:01Z";
            let pull = json!({
                "number": 1, "state": "closed", "merged": terminal == "merged_at",
                "created_at": at, "updated_at": at, (terminal): at,
                "head": {}, "base": {}
            });
            Mock::given(path("/repos/owner/project/pulls"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([pull])))
                .mount(&server)
                .await;
            Mock::given(path("/repos/owner/project/issues/1/timeline"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let github = Github {
                webhook_secret: None,
                instance: "test".into(),
                http: Http::new(
                    Url::parse(&server.uri()).unwrap(),
                    HeaderMap::new(),
                    Duration::from_secs(2),
                )
                .unwrap(),
            };
            let repo = Repo::new(
                RepoKey {
                    provider: Provider::Github,
                    instance: "test".into(),
                    id: "42".into(),
                },
                Url::parse("https://github.example/owner/project").unwrap(),
                "owner/project".into(),
            )
            .unwrap();
            let mut prior = RepoState::default();
            prior.pulls.baseline = Some(
                OffsetDateTime::parse(
                    "2026-01-01T00:00:00Z",
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap(),
            );
            let pulls = github.pulls(&repo, &prior).await.unwrap();
            let proposal = reconcile(
                &prior,
                RepoObservation {
                    observed_at: OffsetDateTime::now_utc(),
                    pushes: None,
                    pulls: Some(pulls),
                },
            );
            assert_eq!(
                proposal
                    .events
                    .iter()
                    .map(|event| event.kind)
                    .collect::<Vec<_>>(),
                [EventKind::Opened, expected],
            );
        }
    }

    #[tokio::test]
    async fn github_secondary_rate_limit_without_headers_observes_documented_minimum() {
        use crate::config::Config;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        for (route, status, message) in [
            ("limited", 403, "You have exceeded a secondary rate limit."),
            ("overloaded", 429, "Too many requests"),
            (
                "denied",
                403,
                "Resource not accessible by personal access token",
            ),
        ] {
            Mock::given(path(format!("/repos/test/{route}")))
                .respond_with(
                    ResponseTemplate::new(status).set_body_json(json!({"message": message})),
                )
                .mount(&server)
                .await;
        }
        let example = include_str!("../../config.example.toml")
            .replace("https://api.github.com/", &server.uri());
        let config = Config::parse(&example, |_| None).unwrap();
        let github = Github::new(&config.providers[0]).unwrap();
        for route in ["limited", "overloaded"] {
            let result = github.resolve(&format!("test/{route}")).await;
            assert!(
                matches!(result, Err(Error::Retryable { retry_after: Some(delay), .. }) if delay == Duration::from_secs(60))
            );
        }
        assert!(matches!(
            github.resolve("test/denied").await,
            Err(Error::Permanent {
                status: Some(StatusCode::FORBIDDEN),
                ..
            })
        ));
    }

    #[test]
    fn timeline_preserves_close_before_reopen_and_suppresses_merge_close() {
        let events = serde_json::from_value(json!([
            {"id": 1, "event": "closed", "created_at": "2026-01-01T00:00:00Z"},
            {"id": 2, "event": "reopened", "created_at": "2026-01-01T00:01:00Z"},
            {"id": 3, "event": "merged", "created_at": "2026-01-01T00:02:00Z"},
            {"id": 4, "event": "closed", "created_at": "2026-01-01T00:02:00Z"}
        ]))
        .unwrap();
        let transitions = timeline("1", events).unwrap();
        assert_eq!(
            transitions
                .iter()
                .map(|event| event.action)
                .collect::<Vec<_>>(),
            [PrAction::Closed, PrAction::Reopened, PrAction::Merged]
        );
        assert!(
            transitions
                .iter()
                .all(|event| event.observed.pr.head.is_none())
        );
    }
}
