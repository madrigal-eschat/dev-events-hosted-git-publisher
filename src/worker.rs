//! Runs one polling task per canonical repository.

use std::{collections::HashMap, sync::Arc, time::Duration};

use thiserror::Error;
use time::OffsetDateTime;
use tokio::{
    sync::{Semaphore, mpsc},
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
    wakers: HashMap<RepoKey, mpsc::Sender<()>>,
    shutdown: CancellationToken,
}

impl Registry {
    pub fn adapter(&self, instance: &str) -> Option<&Arc<dyn Adapter>> {
        self.adapters.get(instance)
    }

    pub fn wake(&self, key: &RepoKey) -> Wake {
        let Some(waker) = self.wakers.get(key) else {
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
    let mut wakers = HashMap::new();
    let mut tasks = Vec::new();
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
        for repository in provider.repositories {
            let repo = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(Error::Shutdown),
                result = adapter.resolve(&repository.path) => result.map_err(|source| Error::Resolve {
                    instance: provider.key.clone(),
                    path: repository.path.clone(),
                    source,
                })?,
            };
            let (wake_sender, wake) = mpsc::channel(1);
            if wakers.insert(repo.key().clone(), wake_sender).is_some() {
                return Err(Error::Duplicate {
                    instance: provider.key,
                    id: repo.key().id.clone(),
                });
            }
            tasks.push(Poll {
                repo,
                repository,
                wake,
                adapter: adapter.clone(),
                interval: Duration::from_secs(provider.poll_interval_seconds),
                topic: config.mqtt.topic.clone(),
                shutdown: shutdown.clone(),
                store: store.clone(),
                permits: permits.clone(),
            });
        }
        adapters.insert(provider.key, adapter);
    }
    let stop = shutdown.clone();
    let supervisor = tokio::spawn(async move {
        // Let complete observations finish committing before stopping the
        // publisher. Unacknowledged rows remain queued for the next startup.
        let publisher_shutdown = CancellationToken::new();
        let mut publisher =
            tokio::spawn(outbox::run(store, config.mqtt, publisher_shutdown.clone()));
        let mut polls = JoinSet::new();
        for task in tasks {
            polls.spawn(task.run());
        }
        let mut failure = None;
        let mut publisher_finished = false;
        while !polls.is_empty() {
            tokio::select! {
                result = &mut publisher, if !publisher_finished => {
                    publisher_finished = true;
                    if let Err(error) = result {
                        failure.get_or_insert(error);
                    }
                    stop.cancel();
                }
                result = polls.join_next() => {
                    if let Some(Err(error)) = result {
                        failure.get_or_insert(error);
                        stop.cancel();
                    }
                }
            }
        }
        publisher_shutdown.cancel();
        if !publisher_finished && let Err(error) = publisher.await {
            failure.get_or_insert(error);
        }
        failure.map_or(Ok(()), |error| Err(Error::Task(error)))
    });
    Ok(Running {
        registry: Arc::new(Registry {
            adapters,
            wakers,
            shutdown,
        }),
        supervisor,
    })
}

struct Poll {
    repo: Repo,
    repository: RepositoryConfig,
    adapter: Arc<dyn Adapter>,
    interval: Duration,
    topic: String,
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
                let delay = match error {
                    http::Error::Retryable { retry_after, .. } => retry_after.unwrap_or_default(),
                    _ => Duration::ZERO,
                };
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
                    topic: self.topic.clone(),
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
    if let Some(deadline) = Instant::now().checked_add(delay) {
        sleep_until(deadline).await;
    } else {
        std::future::pending::<()>().await;
    }
}

#[derive(Debug, Error)]
enum CommitError {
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
