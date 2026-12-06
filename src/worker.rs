//! Runs one polling task per canonical repository.

use std::{
    cmp::Reverse,
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use thiserror::Error;
use time::OffsetDateTime;
use tokio::{
    sync::{Semaphore, mpsc, oneshot},
    task::{JoinError, JoinHandle, JoinSet},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    config::{Config, RepositoryConfig},
    domain::{Provider, RepoKey},
    events::{CloudEvent, InvalidRepositoryUrl},
    outbox,
    providers::{
        Adapter, Refresh, Repo, bitbucket::Bitbucket, codeberg::Codeberg, github::Github,
        gitlab::Gitlab, http,
    },
    reconcile::reconcile,
    store::{NewOutboxRow, Store, StoreError, StoredRepo},
};

const INITIAL_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("could not initialize provider {instance}: {source}")]
    Provider {
        instance: String,
        source: http::Error,
    },
    #[error("could not resolve repository {path} in provider {instance}: {source}")]
    Resolve {
        instance: String,
        path: String,
        source: http::Error,
    },
    #[error("canonical repository {id} is configured more than once in provider {instance}")]
    Duplicate { instance: String, id: String },
    #[error("provider {0} is unavailable")]
    Unsupported(String),
    #[error("worker task failed")]
    Task(#[from] JoinError),
    #[error("shutdown requested")]
    Shutdown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Wake {
    Queued,
    Unknown,
    Closed,
}

pub struct Running {
    pub(crate) registry: Arc<Registry>,
    supervisor: JoinHandle<Result<(), Error>>,
}

pub(crate) struct Registry {
    adapters: HashMap<String, Arc<dyn Adapter>>,
    wakers: RwLock<HashMap<RepoKey, mpsc::Sender<()>>>,
    shutdown: CancellationToken,
}

impl Registry {
    pub fn adapter(&self, instance: &str) -> Option<&Arc<dyn Adapter>> {
        self.adapters.get(instance)
    }

    pub fn wake(&self, key: &RepoKey) -> Wake {
        let wakers = self.wakers.read().unwrap();
        let Some(waker) = wakers.get(key) else {
            return Wake::Unknown;
        };
        if self.shutdown.is_cancelled() {
            return Wake::Closed;
        }
        match waker.try_send(()) {
            Ok(()) | Err(mpsc::error::TrySendError::Full(())) => Wake::Queued,
            Err(mpsc::error::TrySendError::Closed(())) => Wake::Closed,
        }
    }
}

impl Running {
    pub fn adapter(&self, instance: &str) -> Option<&Arc<dyn Adapter>> {
        self.registry.adapter(instance)
    }

    pub fn wake(&self, key: &RepoKey) -> Wake {
        self.registry.wake(key)
    }

    pub async fn wait(self) -> Result<(), Error> {
        self.supervisor.await?
    }
}

pub async fn start(config: Config, shutdown: CancellationToken) -> Result<Running, Error> {
    let store = Store::open(config.database).await?;
    let permits = Arc::new(Semaphore::new(config.max_concurrent_refreshes));
    let mut adapters = HashMap::new();
    let mut subscriptions = Vec::new();
    for provider in config.providers {
        let adapter: Arc<dyn Adapter> = match provider.kind {
            Provider::Github => {
                Arc::new(Github::new(&provider).map_err(|source| Error::Provider {
                    instance: provider.key.clone(),
                    source,
                })?)
            }
            Provider::Gitlab => {
                Arc::new(Gitlab::new(&provider).map_err(|source| Error::Provider {
                    instance: provider.key.clone(),
                    source,
                })?)
            }
            Provider::Bitbucket => {
                Arc::new(Bitbucket::new(&provider).map_err(|source| Error::Provider {
                    instance: provider.key.clone(),
                    source,
                })?)
            }
            Provider::Codeberg => {
                Arc::new(Codeberg::new(&provider).map_err(|source| Error::Provider {
                    instance: provider.key.clone(),
                    source,
                })?)
            }
        };
        let mut explicit = HashMap::new();
        let mut selectors = Vec::new();
        for repository in provider.repositories {
            if let Some(namespace) = repository.namespace() {
                selectors.push(Selector {
                    namespace: namespace.to_owned(),
                    repository,
                    members: Vec::new(),
                    retry: INITIAL_RETRY,
                });
                continue;
            }
            let repo = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(Error::Shutdown),
                result = adapter.resolve(&repository.path) => result.map_err(|source| Error::Resolve {
                    instance: provider.key.clone(),
                    path: repository.path.clone(),
                    source,
                })?,
            };
            let key = repo.key().clone();
            if explicit.insert(key.clone(), (repo, repository)).is_some() {
                return Err(Error::Duplicate {
                    instance: provider.key,
                    id: key.id,
                });
            }
        }
        selectors.sort_by_key(|selector| Reverse(selector.namespace.matches('/').count()));
        subscriptions.push(Subscriptions {
            adapter: adapter.clone(),
            interval: Duration::from_secs(provider.poll_interval_seconds),
            explicit,
            selectors,
            active: HashMap::new(),
        });
        adapters.insert(provider.key, adapter);
    }

    let registry = Arc::new(Registry {
        adapters,
        wakers: RwLock::default(),
        shutdown,
    });
    let resources = PollResources {
        topic: config.mqtt.topic.clone(),
        store: store.clone(),
        permits,
        registry: registry.clone(),
    };
    let mut initial = JoinSet::new();
    let mut discoveries = JoinSet::new();
    for (provider, subscription) in subscriptions.iter().enumerate() {
        for selector in 0..subscription.selectors.len() {
            subscription.discover(&mut initial, &resources, provider, selector, Duration::ZERO);
        }
    }
    while !initial.is_empty() {
        let result = tokio::select! {
            biased;
            _ = registry.shutdown.cancelled() => return Err(Error::Shutdown),
            result = initial.join_next() => result,
        };
        if let Some(result) = result {
            let (provider, selector, result) = result?;
            let subscription = &mut subscriptions[provider];
            let delay = subscription.complete_discovery(selector, result).0;
            subscription.discover(&mut discoveries, &resources, provider, selector, delay);
        }
    }

    let mut polls = JoinSet::new();
    for subscription in &mut subscriptions {
        subscription.reconcile(&mut polls, &resources).await;
    }
    let supervisor = tokio::spawn(async move {
        // Let complete observations finish committing before stopping the
        // publisher. Unacknowledged rows remain queued for the next startup.
        let publisher_shutdown = CancellationToken::new();
        let mut publisher =
            tokio::spawn(outbox::run(store, config.mqtt, publisher_shutdown.clone()));
        let stop = &resources.registry.shutdown;
        let mut failure = None;
        let mut publisher_finished = false;
        while !stop.is_cancelled() {
            tokio::select! {
                _ = stop.cancelled() => break,
                result = &mut publisher, if !publisher_finished => {
                    publisher_finished = true;
                    if let Err(error) = result {
                        failure.get_or_insert(error);
                    }
                    stop.cancel();
                }
                Some(result) = polls.join_next(), if !polls.is_empty() => {
                    if let Err(error) = result {
                        failure.get_or_insert(error);
                        stop.cancel();
                    }
                }
                Some(result) = discoveries.join_next(), if !discoveries.is_empty() => {
                    match result {
                        Ok((provider, selector, result)) => {
                            let subscription = &mut subscriptions[provider];
                            let (delay, changed) = subscription.complete_discovery(selector, result);
                            subscription.discover(&mut discoveries, &resources, provider, selector, delay);
                            if changed {
                                subscription.reconcile(&mut polls, &resources).await;
                            }
                        }
                        Err(error) => {
                            failure.get_or_insert(error);
                            stop.cancel();
                        }
                    }
                }
            }
        }
        discoveries.abort_all();
        while let Some(result) = polls.join_next().await {
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
        }
        publisher_shutdown.cancel();
        if !publisher_finished && let Err(error) = publisher.await {
            failure.get_or_insert(error);
        }
        failure.map_or(Ok(()), |error| Err(Error::Task(error)))
    });
    Ok(Running {
        registry,
        supervisor,
    })
}

struct PollResources {
    topic: crate::config::PublishTopic,
    store: Store,
    permits: Arc<Semaphore>,
    registry: Arc<Registry>,
}

type DiscoveryResult = (usize, usize, Result<Vec<Repo>, http::Error>);

struct Selector {
    namespace: String,
    repository: RepositoryConfig,
    members: Vec<Repo>,
    retry: Duration,
}

struct ActivePoll {
    repo: Repo,
    selector: Option<usize>,
    shutdown: CancellationToken,
    finished: oneshot::Receiver<()>,
}

struct Subscriptions {
    adapter: Arc<dyn Adapter>,
    interval: Duration,
    explicit: HashMap<RepoKey, (Repo, RepositoryConfig)>,
    selectors: Vec<Selector>,
    active: HashMap<RepoKey, ActivePoll>,
}

impl Subscriptions {
    fn discover(
        &self,
        tasks: &mut JoinSet<DiscoveryResult>,
        resources: &PollResources,
        provider: usize,
        selector: usize,
        delay: Duration,
    ) {
        let adapter = self.adapter.clone();
        let permits = resources.permits.clone();
        let namespace = self.selectors[selector].namespace.clone();
        let deadline = Instant::now().checked_add(delay);
        tasks.spawn(async move {
            wait_until(deadline).await;
            let _permit = permits
                .acquire()
                .await
                .expect("refresh semaphore is never closed");
            (provider, selector, adapter.discover(&namespace).await)
        });
    }

    fn complete_discovery(
        &mut self,
        selector: usize,
        result: Result<Vec<Repo>, http::Error>,
    ) -> (Duration, bool) {
        let selector = &mut self.selectors[selector];
        match result {
            Ok(members) => {
                selector.members = members;
                selector.retry = INITIAL_RETRY;
                (self.interval, true)
            }
            Err(error) => {
                tracing::warn!(namespace = %selector.namespace, %error, "repository discovery failed");
                let delay = selector.retry.max(retry_after(&error));
                selector.retry = (selector.retry * 2).min(MAX_RETRY);
                (delay, false)
            }
        }
    }

    async fn reconcile(&mut self, polls: &mut JoinSet<()>, resources: &PollResources) {
        let mut desired: HashMap<_, _> = self
            .explicit
            .iter()
            .map(|(key, (repo, config))| (key.clone(), (repo, config, None)))
            .collect();
        for (index, selector) in self.selectors.iter().enumerate() {
            for repo in &selector.members {
                let policy = wildcard_policy(&self.selectors, index, repo);
                let candidate = (repo, &self.selectors[policy].repository, Some(policy));
                desired
                    .entry(repo.key().clone())
                    .and_modify(|current| {
                        // Listings can disagree during a transfer. Keep the narrowest
                        // known wildcard policy until the listings agree.
                        if current.2.is_some_and(|previous| policy < previous) {
                            *current = candidate;
                        }
                    })
                    .or_insert(candidate);
            }
        }

        let retiring: Vec<_> = {
            let mut wakers = resources.registry.wakers.write().unwrap();
            self.active
                .extract_if(|key, active| {
                    if desired.get(key).is_some_and(|(repo, _, selector)| {
                        active.selector == *selector
                            && active.repo.path() == repo.path()
                            && active.repo.web_url() == repo.web_url()
                    }) {
                        desired.remove(key);
                        false
                    } else {
                        wakers.remove(key);
                        active.shutdown.cancel();
                        true
                    }
                })
                .map(|(_, active)| active.finished)
                .collect()
        };

        // A poll may be committing a complete observation after cancellation.
        for finished in retiring {
            let _ = finished.await;
        }
        if resources.registry.shutdown.is_cancelled() {
            return;
        }
        let mut wakers = resources.registry.wakers.write().unwrap();
        for (key, (repo, repository, selector)) in desired {
            let (sender, wake) = mpsc::channel(1);
            let (finished, completion) = oneshot::channel();
            let shutdown = resources.registry.shutdown.child_token();
            let poll = Poll {
                repo: repo.clone(),
                repository: repository.clone(),
                adapter: self.adapter.clone(),
                interval: self.interval,
                topic: resources.topic.clone(),
                store: resources.store.clone(),
                permits: resources.permits.clone(),
                shutdown: shutdown.clone(),
                wake,
            };
            polls.spawn(async move {
                poll.run().await;
                let _ = finished.send(());
            });
            wakers.insert(key.clone(), sender);
            self.active.insert(
                key,
                ActivePoll {
                    repo: repo.clone(),
                    selector,
                    shutdown,
                    finished: completion,
                },
            );
        }
    }
}

fn wildcard_policy(selectors: &[Selector], listing: usize, repo: &Repo) -> usize {
    let Some(path) = repo.namespace_path() else {
        return listing;
    };
    // A parent listing is enough to establish membership. Apply the policy
    // for the canonical subgroup even before its own listing sees the project.
    selectors[..listing]
        .iter()
        .position(|selector| {
            let namespace = &selector.namespace;
            path.get(..namespace.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(namespace))
                && path.as_bytes().get(namespace.len()) == Some(&b'/')
        })
        .unwrap_or(listing)
}

fn retry_after(error: &http::Error) -> Duration {
    match error {
        http::Error::Retryable { retry_after, .. } => retry_after.unwrap_or_default(),
        _ => Duration::ZERO,
    }
}

struct Poll {
    repo: Repo,
    repository: RepositoryConfig,
    adapter: Arc<dyn Adapter>,
    interval: Duration,
    topic: crate::config::PublishTopic,
    store: Store,
    permits: Arc<Semaphore>,
    shutdown: CancellationToken,
    wake: mpsc::Receiver<()>,
}

impl Poll {
    async fn run(mut self) {
        let mut retry = INITIAL_RETRY;
        loop {
            if self.shutdown.is_cancelled() {
                return;
            }
            let status = self.refresh().await;
            let (delay, allow_wake) = match status {
                Some(retry_after) => {
                    let delay = retry.max(retry_after);
                    retry = (retry * 2).min(MAX_RETRY);
                    (delay, false)
                }
                None => {
                    retry = INITIAL_RETRY;
                    (self.interval, true)
                }
            };
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => return,
                Some(()) = self.wake.recv(), if allow_wake => {},
                _ = wait(delay) => {},
            }
        }
    }

    async fn refresh(&mut self) -> Option<Duration> {
        let key = self.repo.key();
        let prior = match self.store.load(key).await {
            Ok(prior) => prior,
            Err(error) => {
                tracing::warn!(repo = ?key, %error, "repository state load failed");
                return Some(Duration::ZERO);
            }
        };
        let permit = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => return None,
            result = self.permits.acquire() => result.ok()?,
        };
        if self.shutdown.is_cancelled() {
            return None;
        }
        // A refresh also satisfies a wake queued while waiting for the permit
        // or a server's retry deadline.
        let _ = self.wake.try_recv();
        let refresh = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => return None,
            refresh = self.adapter.refresh(&self.repo, &prior.state) => refresh,
        };
        drop(permit);
        let mut retry_after = None;
        for (stream, error) in [
            ("push", refresh.pushes.as_ref().err()),
            ("pull", refresh.pulls.as_ref().err()),
        ] {
            if let Some(error) = error {
                tracing::warn!(repo = ?key, stream, %error, "repository stream refresh failed");
                let delay = self::retry_after(error);
                retry_after = Some(retry_after.unwrap_or(Duration::ZERO).max(delay));
            }
        }
        if let Err(error) = self.commit(prior, refresh).await {
            tracing::warn!(repo = ?key, %error, "repository commit failed");
            return Some(retry_after.unwrap_or_default());
        }
        retry_after
    }

    async fn commit(&self, prior: StoredRepo, refresh: Refresh) -> Result<(), CommitError> {
        let key = self.repo.key();
        let observation = refresh.observation();
        if observation.pushes.is_none() && observation.pulls.is_none() {
            return Ok(());
        }
        let proposal = reconcile(&prior.state, observation);
        for gap in proposal.gaps {
            tracing::warn!(repo = ?key, ?gap, "repository history gap");
        }
        if proposal.next_state != prior.state || !proposal.events.is_empty() {
            let mut rows = Vec::with_capacity(proposal.events.len());
            let created_at = OffsetDateTime::now_utc();
            for draft in proposal.events {
                let id = Uuid::new_v4();
                let event = CloudEvent::new(
                    id,
                    created_at,
                    key.provider,
                    self.repo.web_url(),
                    &self.repository,
                    draft.kind,
                    &draft.fields,
                )?;
                rows.push(NewOutboxRow {
                    event_id: id.to_string(),
                    topic: self.topic.for_host(
                        self.repo
                            .web_url()
                            .host_str()
                            .expect("resolved repository has a host"),
                    )?,
                    payload: serde_json::to_vec(&event)?,
                });
            }
            self.store
                .commit(key, prior.revision, &proposal.next_state, &rows)
                .await?;
        }
        Ok(())
    }
}

async fn wait(delay: Duration) {
    wait_until(Instant::now().checked_add(delay)).await;
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    } else {
        std::future::pending::<()>().await;
    }
}

#[derive(Debug, Error)]
enum CommitError {
    #[error(transparent)]
    MqttTopic(#[from] crate::config::ConfigError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    RepositoryUrl(#[from] InvalidRepositoryUrl),
    #[error("could not encode CloudEvent")]
    Encode(#[from] serde_json::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::RepoState;

    #[tokio::test]
    async fn empty_wildcard_starts_without_resolving_a_literal_repository() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        Mock::given(path("/orgs/test/repos"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .expect(1)
            .mount(&server)
            .await;
        let mut config = Config::parse(include_str!("../config.example.toml"), |_| None).unwrap();
        config.database = ":memory:".into();
        config.providers.truncate(1);
        let provider = &mut config.providers[0];
        provider.api_base = url::Url::parse(&server.uri()).unwrap();
        provider.repositories.truncate(1);
        provider.repositories[0].path = "test/*".into();

        let shutdown = CancellationToken::new();
        let running = start(config, shutdown.clone()).await.unwrap();
        shutdown.cancel();
        running.wait().await.unwrap();
    }

    #[tokio::test]
    async fn failed_initial_subgroup_discovery_keeps_members_from_a_complete_parent() {
        use serde_json::json;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        Mock::given(path("/groups/engineering/projects"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"id": 1, "web_url": "https://git.example/forge/Engineering/Platform/private", "path_with_namespace": "Engineering/Platform/private"},
                {"id": 2, "web_url": "https://git.example/forge/Engineering/Platform-tools/public", "path_with_namespace": "Engineering/Platform-tools/public"}
            ])))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/groups/engineering%2Fplatform/projects"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;

        let mut config = Config::parse(include_str!("../config.example.toml"), |_| None).unwrap();
        config.database = ":memory:".into();
        config.providers.truncate(1);
        let provider = &mut config.providers[0];
        provider.kind = Provider::Gitlab;
        provider.api_base = url::Url::parse(&server.uri()).unwrap();
        let mut broad = provider.repositories[0].clone();
        broad.path = "engineering/*".into();
        let mut nested = broad.clone();
        nested.path = "engineering/platform/*".into();
        nested.omit_subject = true;
        provider.repositories = vec![broad, nested];
        let key = |id: &str| RepoKey {
            provider: provider.kind,
            instance: provider.key.clone(),
            id: id.into(),
        };
        let (private, public) = (key("1"), key("2"));

        let shutdown = CancellationToken::new();
        let running = start(config, shutdown.clone()).await.unwrap();
        let routes = (running.wake(&private), running.wake(&public));
        shutdown.cancel();
        running.wait().await.unwrap();
        assert_eq!(routes, (Wake::Queued, Wake::Queued));
    }

    struct BlockedAdapter(tokio::sync::Notify);

    #[async_trait::async_trait]
    impl Adapter for BlockedAdapter {
        async fn resolve(&self, _: &str) -> Result<Repo, http::Error> {
            unreachable!("poll task already has a resolved repository")
        }

        async fn refresh(&self, _: &Repo, _: &RepoState) -> Refresh {
            self.0.notify_one();
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn explicit_and_canonical_subgroup_policies_override_a_parent_listing() {
        let config = Config::parse(include_str!("../config.example.toml"), |_| None).unwrap();
        let repository = config.providers[0].repositories[0].clone();
        let project = |id: &str, path: &str| {
            Repo::new(
                RepoKey {
                    provider: Provider::Gitlab,
                    instance: "test".into(),
                    id: id.into(),
                },
                url::Url::parse(&format!("https://git.example/forge/{path}")).unwrap(),
                id.into(),
            )
            .unwrap()
            .with_namespace_path(Some(path.into()))
        };
        let explicit = project("1", "Engineering/Platform/explicit");
        let nested = project("2", "Engineering/Platform/nested");
        let sibling = project("3", "Engineering/Platform-tools/sibling");
        let selector = |namespace: &str| Selector {
            namespace: namespace.into(),
            repository: repository.clone(),
            members: Vec::new(),
            retry: INITIAL_RETRY,
        };
        let mut subscriptions = Subscriptions {
            adapter: Arc::new(BlockedAdapter(tokio::sync::Notify::new())),
            interval: Duration::from_secs(30),
            explicit: HashMap::from([(
                explicit.key().clone(),
                (explicit.clone(), repository.clone()),
            )]),
            selectors: vec![
                selector("engineering/platform/inner"),
                selector("engineering/platform"),
                selector("engineering"),
            ],
            active: HashMap::new(),
        };
        subscriptions.complete_discovery(0, Ok(vec![]));
        subscriptions.complete_discovery(1, Ok(vec![]));
        subscriptions.complete_discovery(
            2,
            Ok(vec![explicit.clone(), nested.clone(), sibling.clone()]),
        );
        let shutdown = CancellationToken::new();
        let resources = PollResources {
            topic: config.mqtt.topic,
            store: Store::open(":memory:").await.unwrap(),
            permits: Arc::new(Semaphore::new(1)),
            registry: Arc::new(Registry {
                adapters: HashMap::new(),
                wakers: RwLock::default(),
                shutdown: shutdown.clone(),
            }),
        };
        let mut polls = JoinSet::new();
        subscriptions.reconcile(&mut polls, &resources).await;
        assert_eq!(subscriptions.active.len(), 3);
        assert_eq!(subscriptions.active[explicit.key()].selector, None);
        assert_eq!(subscriptions.active[nested.key()].selector, Some(1));
        assert_eq!(subscriptions.active[sibling.key()].selector, Some(2));

        let transferred = project("2", "Engineering/Platform/Inner/nested");
        subscriptions.complete_discovery(1, Ok(vec![nested.clone()]));
        subscriptions.complete_discovery(
            2,
            Ok(vec![explicit.clone(), transferred.clone(), sibling.clone()]),
        );
        subscriptions.reconcile(&mut polls, &resources).await;
        assert_eq!(subscriptions.active[nested.key()].selector, Some(0));
        assert_eq!(
            subscriptions.active[nested.key()].repo.web_url(),
            transferred.web_url()
        );

        shutdown.cancel();
        while let Some(result) = polls.join_next().await {
            result.unwrap();
        }
    }

    struct ThrottledAdapter {
        observed: mpsc::UnboundedSender<Instant>,
        finish_first: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl Adapter for ThrottledAdapter {
        async fn resolve(&self, _: &str) -> Result<Repo, http::Error> {
            unreachable!("poll task already has a resolved repository")
        }

        async fn refresh(&self, _: &Repo, _: &RepoState) -> Refresh {
            self.observed.send(Instant::now()).unwrap();
            self.finish_first.notified().await;
            let throttled = || http::Error::Retryable {
                context: "fixture rate limit",
                status: Some(reqwest::StatusCode::TOO_MANY_REQUESTS),
                retry_after: Some(Duration::from_secs(30)),
            };
            Refresh {
                observed_at: OffsetDateTime::now_utc(),
                pushes: Err(throttled()),
                pulls: Err(throttled()),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queued_wakes_respect_retry_after() {
        let config = Config::parse(include_str!("../config.example.toml"), |_| None).unwrap();
        let repo = Repo::new(
            RepoKey {
                provider: Provider::Github,
                instance: "test".into(),
                id: "42".into(),
            },
            url::Url::parse("https://github.example/test/project").unwrap(),
            "test/project".into(),
        )
        .unwrap();
        let (observed, mut starts) = mpsc::unbounded_channel();
        let adapter = Arc::new(ThrottledAdapter {
            observed,
            finish_first: tokio::sync::Notify::new(),
        });
        let shutdown = CancellationToken::new();
        let (sender, wake) = mpsc::channel(1);
        let task = tokio::spawn(
            Poll {
                repo,
                repository: config.providers[0].repositories[0].clone(),
                adapter: adapter.clone(),
                interval: Duration::from_secs(300),
                topic: config.mqtt.topic,
                store: Store::open(":memory:").await.unwrap(),
                permits: Arc::new(Semaphore::new(1)),
                shutdown: shutdown.clone(),
                wake,
            }
            .run(),
        );

        let first = starts.recv().await.unwrap();
        sender.try_send(()).unwrap();
        adapter.finish_first.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(29), starts.recv())
                .await
                .is_err()
        );
        assert!(matches!(
            sender.try_send(()),
            Err(mpsc::error::TrySendError::Full(()))
        ));
        let second = tokio::time::timeout(Duration::from_secs(2), starts.recv())
            .await
            .expect("retry deadline should trigger a refresh")
            .unwrap();
        assert!(second.duration_since(first) >= Duration::from_secs(30));
        // The retry already satisfied the wake and freed the slot for the next delivery.
        sender.try_send(()).unwrap();
        shutdown.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_cancels_blocked_network_refresh_without_committing() {
        use tokio::time::timeout;

        let config = Config::parse(include_str!("../config.example.toml"), |_| None).unwrap();
        let repository = config.providers[0].repositories[0].clone();
        let key = RepoKey {
            provider: Provider::Github,
            instance: "test".into(),
            id: "42".into(),
        };
        let repo = Repo::new(
            key.clone(),
            url::Url::parse("https://github.example/test/project").unwrap(),
            "test/project".into(),
        )
        .unwrap();
        let store = Store::open(":memory:").await.unwrap();
        let adapter = Arc::new(BlockedAdapter(tokio::sync::Notify::new()));
        let shutdown = CancellationToken::new();
        let (_sender, wake) = mpsc::channel(1);
        let task = tokio::spawn(
            Poll {
                repo,
                repository,
                adapter: adapter.clone(),
                interval: Duration::from_secs(300),
                topic: config.mqtt.topic,
                store: store.clone(),
                permits: Arc::new(Semaphore::new(1)),
                shutdown: shutdown.clone(),
                wake,
            }
            .run(),
        );

        timeout(Duration::from_secs(1), adapter.0.notified())
            .await
            .expect("the network refresh should have started");
        shutdown.cancel();
        timeout(Duration::from_secs(1), task)
            .await
            .expect("shutdown should cancel the blocked refresh")
            .unwrap();
        assert_eq!(store.load(&key).await.unwrap(), StoredRepo::default());
        assert!(store.first_pending().await.unwrap().is_none());
    }
}
