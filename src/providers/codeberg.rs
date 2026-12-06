//! Codeberg polling using the Forgejo REST API.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use reqwest::{
    StatusCode,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
};
use serde::Deserialize;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::Mutex;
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

const FORGEJO: Pagination = Pagination::Forgejo {
    limit: 50,
    nullable: false,
};
const TIMELINE: Pagination = Pagination::Forgejo {
    limit: 50,
    nullable: true,
};

const CAPABILITY_TTL: Duration = Duration::from_secs(60);

pub struct Codeberg {
    webhook_secret: Option<Secret>,
    instance: String,
    http: Http,
    authenticated: bool,
    activity_access: Mutex<Option<(Instant, bool)>>,
    unavailable_feeds: Mutex<BTreeMap<String, Instant>>,
}

impl Codeberg {
    fn canonical_repo(&self, repo: Repository, fallback_path: Option<&str>) -> Result<Repo, Error> {
        let path = repo
            .full_name
            .as_deref()
            .or(fallback_path)
            .ok_or_else(|| Error::permanent("missing Codeberg canonical repository path"))?;
        self.endpoint(path, &[])?;
        let web_url = Url::parse(&repo.html_url)
            .map_err(|_| Error::permanent("malformed Codeberg repository URL"))?;
        Repo::new(
            RepoKey {
                provider: Provider::Codeberg,
                instance: self.instance.clone(),
                id: repo.id.to_string(),
            },
            web_url,
            path.to_owned(),
        )
    }

    pub fn new(config: &ProviderConfig) -> Result<Self, Error> {
        let mut headers = HeaderMap::new();
        if let Some(token) = &config.token {
            let header = HeaderValue::from_str(&format!("token {}", token.expose()))
                .map_err(|_| Error::configuration("invalid Codeberg authorization header"))?;
            headers.insert(AUTHORIZATION, header);
        }
        Ok(Self {
            webhook_secret: config.webhook_secret.clone(),
            instance: config.key.clone(),
            http: Http::new(config.api_base.clone(), headers, Duration::from_secs(15))?,
            authenticated: config.token.is_some(),
            activity_access: Mutex::new(None),
            unavailable_feeds: Mutex::new(BTreeMap::new()),
        })
    }

    fn endpoint(&self, path: &str, suffix: &[&str]) -> Result<Url, Error> {
        let (owner, slug) = path
            .split_once('/')
            .filter(|(_, slug)| !slug.contains('/'))
            .ok_or_else(|| Error::configuration("Codeberg repository path must be owner/repo"))?;
        let mut segments = vec!["repos", owner, slug];
        segments.extend_from_slice(suffix);
        self.http.endpoint(&segments)
    }

    async fn can_read_activity(&self) -> Result<bool, Error> {
        if !self.authenticated {
            return Ok(false);
        }
        let mut cached = self.activity_access.lock().await;
        if let Some((until, admin)) = *cached
            && Instant::now() < until
        {
            return Ok(admin);
        }
        let identity = self
            .http
            .get::<Identity>(self.http.endpoint(&["user"])?)
            .await;
        let admin = match identity {
            Ok(identity) => identity.is_admin,
            Err(error) if forbidden(&error) || super::feature_unavailable(&error, true) => false,
            Err(error) => return Err(error),
        };
        *cached = Some((Instant::now() + CAPABILITY_TTL, admin));
        Ok(admin)
    }

    async fn pushes(&self, repo: &Repo, prior: &RepoState) -> Result<PushObservation, Error> {
        let established_refs = matches!(prior.push, Some(PushState::Refs(_)));
        // Ordinary and anonymous views can omit other actors' activity from
        // successful replies, even on a repository the caller can read.
        match self.can_read_activity().await {
            Ok(true) => {}
            Ok(false) => return self.refs(repo).await,
            Err(error) if established_refs && retryable_without_throttle(&error) => {
                return self.refs(repo).await;
            }
            Err(error) => return Err(error),
        }
        if self
            .unavailable_feeds
            .lock()
            .await
            .get(&repo.key().id)
            .is_some_and(|until| Instant::now() < *until)
        {
            return self.refs(repo).await;
        }
        let endpoint = self.endpoint(repo.path(), &["activities", "feeds"])?;
        let history = &prior.push_history;
        let continuing = prior.push == Some(PushState::Native);
        let through = history.anchor_at.or(prior.native_push_baseline);
        let mut read_page = false;
        let mut recovered_anchor = false;
        // Forgejo's date parameter selects a single server-local day, so a
        // descending cursor walk also covers missed polls across midnight.
        let pages = self
            .http
            .pages(endpoint, FORGEJO, |page: &[Activity]| {
                read_page = true;
                if !continuing {
                    return true;
                }
                recovered_anchor |= page
                    .iter()
                    .any(|activity| history.anchor.as_deref() == Some(&activity.id.to_string()));
                page.iter()
                    .any(|activity| through.is_some_and(|at| activity.created < at))
                    && (recovered_anchor || history.anchor.is_none())
            })
            .await;
        match pages {
            Ok(pages) => {
                let gap = !recovered_anchor
                    && history.anchor.is_some()
                    && !pages.items.iter().any(|activity| {
                        through.is_some_and(|at| activity.created < at)
                            || history.seen.contains(&activity.id.to_string())
                    });
                Ok(PushObservation::Native(NativePushes {
                    records: push_records(pages.items)?,
                    gap,
                }))
            }
            Err(error)
                if !read_page
                    && (super::feature_unavailable(&error, !continuing) || forbidden(&error)) =>
            {
                self.unavailable_feeds
                    .lock()
                    .await
                    .insert(repo.key().id.clone(), Instant::now() + CAPABILITY_TTL);
                self.refs(repo).await
            }
            Err(error) if established_refs && retryable_without_throttle(&error) => {
                self.refs(repo).await
            }
            Err(error) => Err(error),
        }
    }

    async fn refs(&self, repo: &Repo) -> Result<PushObservation, Error> {
        let endpoint = self.endpoint(repo.path(), &["git", "refs"])?;
        let refs = match self.http.get::<Vec<Reference>>(endpoint).await {
            Ok(refs) => refs,
            // Forgejo represents a successful empty Git refs lookup as 404.
            // Verify the current repository before accepting an empty view.
            Err(
                error @ Error::Permanent {
                    status: Some(StatusCode::NOT_FOUND),
                    ..
                },
            ) => {
                let info: Repository = self.http.get(self.endpoint(repo.path(), &[])?).await?;
                if !info.empty || info.id.to_string() != repo.key().id {
                    return Err(error);
                }
                Vec::new()
            }
            Err(error) => return Err(error),
        };
        let entries = refs
            .into_iter()
            .filter(|reference| {
                reference.name.starts_with("refs/heads/")
                    || reference.name.starts_with("refs/tags/")
            })
            .map(|reference| (reference.name, reference.object.sha));
        super::ref_snapshot(entries).map(PushObservation::Refs)
    }

    async fn list(
        &self,
        repo: &Repo,
        state: &str,
        cutoff: Option<OffsetDateTime>,
    ) -> Result<BTreeMap<u64, Pull>, Error> {
        let mut endpoint = self.endpoint(repo.path(), &["pulls"])?;
        endpoint
            .query_pairs_mut()
            .append_pair("state", state)
            .append_pair("sort", "recentupdate");
        let pages = self
            .http
            .pages(endpoint, FORGEJO, |page: &[Pull]| {
                cutoff
                    .zip(page.last())
                    .is_some_and(|(at, last)| last.updated_at < at)
            })
            .await?;
        let mut pulls = BTreeMap::new();
        for pull in pages.items {
            if cutoff.is_some_and(|at| pull.updated_at < at) {
                continue;
            }
            if pulls.insert(pull.number, pull).is_some() {
                return Err(Error::permanent(
                    "Codeberg pull request moved during pagination",
                ));
            }
        }
        Ok(pulls)
    }

    async fn pulls(&self, repo: &Repo, prior: &RepoState) -> Result<PullObservation, Error> {
        let baseline = prior.pulls.baseline;
        let cutoff = super::pull_cutoff(prior);
        let pulls = if cutoff.is_some() {
            let (mut open, recent) = tokio::try_join!(
                self.list(repo, "open", None),
                self.list(repo, "all", cutoff),
            )?;
            for (id, pull) in recent {
                if open.get(&id).is_none_or(|old| {
                    pull.updated_at > old.updated_at
                        || (pull.updated_at == old.updated_at && pull.state == PullState::Closed)
                }) {
                    open.insert(id, pull);
                }
            }
            open
        } else {
            self.list(repo, "open", None).await?
        };
        let mut observation = PullObservation::default();
        for pull in pulls.into_values() {
            let id = pull.number.to_string();
            let tracked = prior.pulls.requests.contains_key(&id);
            if baseline.is_some_and(|at| !tracked && pull.updated_at <= at) {
                continue;
            }
            let snapshot = pull.snapshot();
            let state = snapshot.pr.state;
            let fields = &snapshot.pr.fields;
            let mut events = if let Some(since) = cutoff
                && pull.updated_at >= since
            {
                self.timeline(repo, &id, since, fields).await?
            } else {
                Vec::new()
            };
            let stale = events.last().is_some_and(|action| {
                action.observed.pr.state != state && pull.updated_at <= action.occurred_at
            });
            let fresh_creation = baseline.is_some_and(|at| pull.created_at > at);
            if !tracked && fresh_creation && (state != PrState::Open || !events.is_empty()) {
                events.insert(
                    0,
                    super::lifecycle_transition(
                        format!("{id}:created"),
                        &id,
                        pull.created_at,
                        PrAction::Opened,
                        PrState::Open,
                        fields,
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
                && !events
                    .iter()
                    .any(|action| baseline.is_some_and(|at| action.occurred_at > at))
                && baseline
                    .zip(terminal_at)
                    .is_none_or(|(at, terminal)| terminal <= at);
            if !historical_terminal && !stale {
                observation.snapshot.insert(id, snapshot);
            }
            observation.transitions.extend(events);
        }
        Ok(observation)
    }

    async fn timeline(
        &self,
        repo: &Repo,
        id: &str,
        since: OffsetDateTime,
        fields: &PrFields,
    ) -> Result<Vec<PrTransition>, Error> {
        let mut endpoint = self.endpoint(repo.path(), &["issues", id, "timeline"])?;
        endpoint.query_pairs_mut().append_pair(
            "since",
            &since
                .format(&Rfc3339)
                .map_err(|_| Error::permanent("invalid Codeberg update cutoff"))?,
        );
        let mut read_page = false;
        let pages = self
            .http
            .pages(endpoint, TIMELINE, |_: &[TimelineEvent]| {
                read_page = true;
                false
            })
            .await;
        match pages {
            Ok(pages) => lifecycle(pages.items, id, fields),
            Err(error)
                if !read_page
                    && (forbidden(&error) || super::feature_unavailable(&error, true)) =>
            {
                Ok(Vec::new())
            }
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl Adapter for Codeberg {
    fn verify_hook(
        &self,
        headers: &reqwest::header::HeaderMap,
        raw: &[u8],
    ) -> Result<Option<RepoKey>, HookError> {
        hooks::verify(
            Provider::Codeberg,
            &self.instance,
            self.webhook_secret.as_ref(),
            headers,
            raw,
        )
    }

    async fn resolve(&self, path: &str) -> Result<Repo, Error> {
        let repo: Repository = self.http.get(self.endpoint(path, &[])?).await?;
        self.canonical_repo(repo, Some(path))
    }

    async fn discover(&self, namespace: &str) -> Result<Vec<Repo>, Error> {
        if namespace.contains('/') {
            return Err(Error::configuration(
                "expected a single repository namespace slug",
            ));
        }
        let url = self.http.endpoint(&["orgs", namespace, "repos"])?;
        let repos = self
            .http
            .pages::<Repository>(url, FORGEJO, |_| false)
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

fn retryable_without_throttle(error: &Error) -> bool {
    matches!(
        error,
        Error::Retryable { status, retry_after: None, .. }
            if !matches!(status, Some(StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS))
    )
}

fn forbidden(error: &Error) -> bool {
    // The transport separately classifies rate-limited 403s as retryable.
    matches!(
        error,
        Error::Permanent {
            status: Some(StatusCode::FORBIDDEN),
            ..
        }
    )
}

#[derive(Deserialize)]
struct Identity {
    #[serde(default)]
    is_admin: bool,
}

#[derive(Deserialize)]
struct Repository {
    id: u64,
    full_name: Option<String>,
    html_url: String,
    #[serde(default)]
    empty: bool,
}

#[derive(Deserialize)]
struct Activity {
    id: u64,
    op_type: String,
    ref_name: Option<String>,
    content: Option<String>,
    #[serde(with = "time::serde::rfc3339")]
    created: OffsetDateTime,
}

fn push_records(mut activities: Vec<Activity>) -> Result<Vec<NativePush>, Error> {
    activities.sort_by_key(|activity| (activity.created, activity.id));
    let mut seen = BTreeSet::new();
    let mut records = Vec::new();
    for activity in activities {
        if !seen.insert(activity.id) {
            return Err(Error::permanent(
                "Codeberg activity moved during pagination",
            ));
        }
        let reference = activity.ref_name.as_deref().unwrap_or("");
        let is_push = match activity.op_type.as_str() {
            "commit_repo" if reference.starts_with("refs/heads/") => {
                match activity
                    .content
                    .as_deref()
                    .filter(|content| !content.is_empty())
                {
                    // A branch push can create both an empty CreateRef action
                    // and this structured PushCommits action on the same ref.
                    Some(content) => {
                        serde_json::from_str::<CommitPush>(content)
                            .map_err(|_| Error::permanent("malformed Codeberg push activity"))?;
                        true
                    }
                    None => false,
                }
            }
            "delete_branch" => reference.starts_with("refs/heads/"),
            "push_tag" | "delete_tag" => reference.starts_with("refs/tags/"),
            _ => false,
        };
        if is_push {
            records.push(NativePush {
                id: activity.id.to_string(),
                occurred_at: activity.created,
            });
        }
    }
    Ok(records)
}

#[derive(Deserialize)]
struct CommitPush {
    // The feed prepares this array even if no commits are displayed.
    #[serde(rename = "Commits")]
    _commits: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct Reference {
    #[serde(rename = "ref")]
    name: String,
    object: GitObject,
}

#[derive(Deserialize)]
struct GitObject {
    sha: String,
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum PullState {
    Open,
    Closed,
}

#[derive(Deserialize)]
struct Pull {
    number: u64,
    state: PullState,
    #[serde(default)]
    merged: bool,
    head: PullRef,
    base: PullRef,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    updated_at: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    closed_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    merged_at: Option<OffsetDateTime>,
}

impl Pull {
    fn snapshot(&self) -> ObservedPr {
        let state = match self.state {
            PullState::Open => PrState::Open,
            PullState::Closed if self.merged || self.merged_at.is_some() => PrState::Merged,
            PullState::Closed => PrState::Closed,
        };
        ObservedPr {
            pr: Pr {
                state,
                head: self.head.sha.clone().filter(|sha| !sha.is_empty()),
                fields: PrFields {
                    source_repo: self.head.repo_url(),
                    source_branch: self.head.name.clone(),
                    target_repo: self.base.repo_url(),
                    target_branch: self.base.name.clone(),
                },
            },
            revision: None,
        }
    }
}

#[derive(Deserialize)]
struct PullRef {
    #[serde(rename = "ref")]
    name: Option<String>,
    sha: Option<String>,
    repo: Option<PullRepo>,
}

impl PullRef {
    fn repo_url(&self) -> Option<String> {
        self.repo.as_ref()?.html_url.clone()
    }
}

#[derive(Deserialize)]
struct PullRepo {
    html_url: Option<String>,
}

#[derive(Deserialize)]
struct TimelineEvent {
    id: u64,
    #[serde(rename = "type")]
    kind: String,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
}

fn lifecycle(
    mut timeline: Vec<TimelineEvent>,
    id: &str,
    fields: &PrFields,
) -> Result<Vec<PrTransition>, Error> {
    timeline.sort_by_key(|event| (event.created_at, event.id));
    let mut seen = BTreeSet::new();
    let mut events = Vec::new();
    for event in timeline {
        if !seen.insert(event.id) {
            return Err(Error::permanent(
                "Codeberg timeline moved during pagination",
            ));
        }
        let (action, state) = match event.kind.as_str() {
            "close" => (PrAction::Closed, PrState::Closed),
            "reopen" => (PrAction::Reopened, PrState::Open),
            "merge_pull" => (PrAction::Merged, PrState::Merged),
            // pull_push lists commits and whether the update was forced.
            // It doesn't identify the resulting source head for every push.
            _ => continue,
        };
        events.push(super::lifecycle_transition(
            format!("{id}:timeline:{}", event.id),
            id,
            event.created_at,
            action,
            state,
            fields,
        ));
    }
    if let Some(index) = events
        .iter()
        .position(|event| event.action == PrAction::Merged)
    {
        let at = events[index].occurred_at;
        events.truncate(index + 1);
        events.retain(|event| event.action != PrAction::Closed || event.occurred_at != at);
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn maps_ref_activity_in_provider_order() {
        let events = serde_json::from_value(json!([
            {"id":9,"created":"2026-12-01T00:00:03Z","op_type":"delete_branch","ref_name":"refs/heads/old"},
            {"id":3,"created":"2026-12-01T00:00:03Z","op_type":"push_tag","ref_name":"refs/tags/v1"},
            {"id":2,"created":"2026-12-01T00:00:01Z","op_type":"comment_pull","ref_name":""},
            {"id":1,"created":"2026-12-01T00:00:01Z","op_type":"commit_repo","ref_name":"refs/heads/main","content":"{\"HeadCommit\":{\"Sha1\":\"abc\"},\"Commits\":[]}"},
            {"id":7,"created":"2026-12-01T00:00:01Z","op_type":"commit_repo","ref_name":"refs/heads/main","content":""},
            {"id":10,"created":"2026-12-01T00:00:04Z","op_type":"delete_tag","ref_name":"refs/tags/v1","content":"{\"Commits\":[],\"HeadCommit\":null}"}
        ])).unwrap();
        let pushes = push_records(events).unwrap();
        assert_eq!(
            pushes.into_iter().map(|event| event.id).collect::<Vec<_>>(),
            ["1", "3", "9", "10"]
        );
    }

    #[test]
    fn maps_close_reopen_and_merge_but_keeps_push_snapshots() {
        let timeline = serde_json::from_value(json!([
            {"id":3,"created_at":"2026-12-01T00:00:04Z","type":"pull_push","body":"{\"commit_ids\":[\"uncertain\"]}"},
            {"id":2,"created_at":"2026-12-01T00:00:03Z","type":"reopen"},
            {"id":1,"created_at":"2026-12-01T00:00:02Z","type":"close"},
            {"id":4,"created_at":"2026-12-01T00:00:05Z","type":"close"},
            {"id":5,"created_at":"2026-12-01T00:00:05Z","type":"merge_pull"}
        ])).unwrap();
        let actions = lifecycle(timeline, "13", &PrFields::default()).unwrap();
        assert_eq!(
            actions.iter().map(|event| event.action).collect::<Vec<_>>(),
            [PrAction::Closed, PrAction::Reopened, PrAction::Merged]
        );
        assert_eq!(actions[2].id, "13:timeline:5");
        assert!(actions.iter().all(|event| event.observed.pr.head.is_none()));
    }
}
