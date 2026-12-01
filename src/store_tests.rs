use crate::{
    domain::{Provider, PushState, RepoKey, RepoState},
    store::{NewOutboxRow, Store, StoreError},
};

fn key() -> RepoKey {
    RepoKey {
        provider: Provider::Github,
        instance: "public".into(),
        id: "42".into(),
    }
}

fn row(event_id: &str) -> NewOutboxRow {
    NewOutboxRow {
        event_id: event_id.into(),
        topic: "events".into(),
        payload: b"{ \"value\": 1 }\n".to_vec(),
    }
}

fn state() -> RepoState {
    RepoState {
        push: Some(PushState::Native),
        ..RepoState::default()
    }
}

#[tokio::test]
async fn restart_preserves_state_order_and_exact_payload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let store = Store::open(&path).await.unwrap();
    assert_eq!(store.load(&key()).await.unwrap().revision, 0);
    store
        .commit(&key(), 0, &state(), &[row("one"), row("two")])
        .await
        .unwrap();
    drop(store);

    let store = Store::open(&path).await.unwrap();
    let loaded = store.load(&key()).await.unwrap();
    assert_eq!(loaded.revision, 1);
    assert_eq!(loaded.state, state());
    let first = store.first_pending().await.unwrap().unwrap();
    assert_eq!(first.event_id, "one");
    assert_eq!(first.topic, "events");
    assert_eq!(first.payload, row("one").payload);
    assert!(!store.mark_delivered(first.sequence, "two").await.unwrap());
    assert!(store.mark_delivered(first.sequence, "one").await.unwrap());
    assert_eq!(
        store.first_pending().await.unwrap().unwrap().event_id,
        "two"
    );
}

#[tokio::test]
async fn stale_revision_leaves_state_and_outbox_alone() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("state.sqlite")).await.unwrap();
    store.commit(&key(), 0, &state(), &[]).await.unwrap();
    let result = store
        .commit(&key(), 0, &RepoState::default(), &[row("stale")])
        .await;
    assert!(matches!(
        result,
        Err(StoreError::Stale {
            expected: 0,
            actual: 1
        })
    ));
    assert_eq!(store.load(&key()).await.unwrap().state, state());
    assert!(store.first_pending().await.unwrap().is_none());
}

#[tokio::test]
async fn duplicate_event_rolls_back_state_and_new_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("state.sqlite")).await.unwrap();
    store
        .commit(&key(), 0, &state(), &[row("one")])
        .await
        .unwrap();
    let first = store.first_pending().await.unwrap().unwrap();
    let result = store
        .commit(&key(), 1, &RepoState::default(), &[row("two"), row("one")])
        .await;
    assert!(matches!(result, Err(StoreError::Sqlite(_))));
    let loaded = store.load(&key()).await.unwrap();
    assert_eq!(loaded.revision, 1);
    assert_eq!(loaded.state, state());
    store.mark_delivered(first.sequence, "one").await.unwrap();
    assert!(store.first_pending().await.unwrap().is_none());
}
