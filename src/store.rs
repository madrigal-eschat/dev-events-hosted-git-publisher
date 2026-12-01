//! Durable reconciliation state and the ordered publish queue.

use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use thiserror::Error;
use tokio::sync::Notify;

use crate::domain::{RepoKey, RepoState};

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("SQLite operation failed")]
    Sqlite(#[from] rusqlite::Error),
    #[error("repository state could not be serialized or decoded")]
    Json(#[from] serde_json::Error),
    #[error("database worker failed")]
    Worker(#[from] tokio::task::JoinError),
    #[error("database connection mutex was poisoned")]
    Poisoned,
    #[error("unsupported database schema version {0}")]
    SchemaVersion(i64),
    #[error("stale repository revision (expected {expected}, actual {actual})")]
    Stale { expected: i64, actual: i64 },
    #[error("repository revision overflow")]
    RevisionOverflow,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoredRepo {
    pub revision: i64,
    pub state: RepoState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewOutboxRow {
    pub event_id: String,
    pub topic: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct PendingRow {
    pub sequence: i64,
    pub event_id: String,
    pub topic: String,
    pub payload: Vec<u8>,
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    pending: Arc<Notify>,
}

impl Store {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref().to_owned();
        let connection = tokio::task::spawn_blocking(move || {
            let mut connection = Connection::open(path)?;
            connection.busy_timeout(Duration::from_secs(5))?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let version = transaction.query_row("PRAGMA user_version", [], |row| row.get(0))?;
            match version {
                0 => transaction.execute_batch(
                    "CREATE TABLE repo_state (
                        provider TEXT NOT NULL,
                        instance TEXT NOT NULL,
                        repo_id TEXT NOT NULL,
                        revision INTEGER NOT NULL,
                        state_json TEXT NOT NULL,
                        PRIMARY KEY (provider, instance, repo_id)
                    );
                    CREATE TABLE outbox (
                        sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                        event_id TEXT NOT NULL UNIQUE,
                        topic TEXT NOT NULL,
                        payload BLOB NOT NULL
                    );
                    PRAGMA user_version = 1;",
                )?,
                1 => {}
                _ => return Err(StoreError::SchemaVersion(version)),
            }
            transaction.commit()?;
            Ok(connection)
        })
        .await??;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            pending: Arc::new(Notify::new()),
        })
    }

    pub async fn load(&self, key: &RepoKey) -> Result<StoredRepo, StoreError> {
        let key = key.clone();
        self.with_connection(move |connection| {
            let row = connection
                .query_row(
                    "SELECT revision, state_json FROM repo_state
                     WHERE provider = ?1 AND instance = ?2 AND repo_id = ?3",
                    params![key.provider.as_str(), key.instance, key.id],
                    |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?;
            match row {
                Some((revision, json)) => Ok(StoredRepo {
                    revision,
                    state: serde_json::from_str(&json)?,
                }),
                None => Ok(StoredRepo::default()),
            }
        })
        .await
    }

    pub async fn commit(
        &self,
        key: &RepoKey,
        expected_revision: i64,
        next_state: &RepoState,
        rows: &[NewOutboxRow],
    ) -> Result<i64, StoreError> {
        let key = key.clone();
        let next_state = next_state.clone();
        let rows = rows.to_vec();
        let pending = Arc::clone(&self.pending);
        self.with_connection(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let actual = transaction
                .query_row(
                    "SELECT revision FROM repo_state
                     WHERE provider = ?1 AND instance = ?2 AND repo_id = ?3",
                    params![key.provider.as_str(), key.instance, key.id],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            if expected_revision != actual {
                return Err(StoreError::Stale {
                    expected: expected_revision,
                    actual,
                });
            }
            let revision = actual.checked_add(1).ok_or(StoreError::RevisionOverflow)?;
            transaction.execute(
                "INSERT INTO repo_state (provider, instance, repo_id, revision, state_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (provider, instance, repo_id)
                 DO UPDATE SET revision = excluded.revision, state_json = excluded.state_json",
                params![
                    key.provider.as_str(),
                    key.instance,
                    key.id,
                    revision,
                    serde_json::to_string(&next_state)?
                ],
            )?;
            for row in &rows {
                transaction.execute(
                    "INSERT INTO outbox (event_id, topic, payload) VALUES (?1, ?2, ?3)",
                    params![row.event_id, row.topic, row.payload],
                )?;
            }
            transaction.commit()?;
            if !rows.is_empty() {
                pending.notify_one();
            }
            Ok(revision)
        })
        .await
    }

    pub async fn first_pending(&self) -> Result<Option<PendingRow>, StoreError> {
        self.with_connection(|connection| {
            Ok(connection
                .query_row(
                    "SELECT sequence, event_id, topic, payload FROM outbox
                     ORDER BY sequence LIMIT 1",
                    [],
                    |row| {
                        Ok(PendingRow {
                            sequence: row.get(0)?,
                            event_id: row.get(1)?,
                            topic: row.get(2)?,
                            payload: row.get(3)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    pub async fn mark_delivered(&self, sequence: i64, event_id: &str) -> Result<bool, StoreError> {
        let event_id = event_id.to_owned();
        self.with_connection(move |connection| {
            Ok(connection.execute(
                "DELETE FROM outbox WHERE sequence = ?1 AND event_id = ?2",
                params![sequence, event_id],
            )? == 1)
        })
        .await
    }

    pub(crate) async fn wait_for_pending(&self) {
        self.pending.notified().await;
    }

    async fn with_connection<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut connection = connection.lock().map_err(|_| StoreError::Poisoned)?;
            operation(&mut connection)
        })
        .await?
    }
}
