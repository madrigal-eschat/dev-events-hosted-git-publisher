use std::time::Duration;

use rumqttc::{Event, Outgoing, Packet, PubAck};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{
    config::MqttConfig,
    domain::{Provider, RepoKey, RepoState},
    outbox::{PublishAck, run},
    store::{NewOutboxRow, Store},
};

#[test]
fn only_ack_for_observed_outgoing_publish_completes_delivery() {
    let mut tracker = PublishAck::default();
    let ack = |id| Event::Incoming(Packet::PubAck(PubAck::new(id)));
    assert!(!tracker.observe(ack(7)));
    assert!(!tracker.observe(Event::Outgoing(Outgoing::Publish(0))));
    assert!(!tracker.observe(ack(0)));
    assert!(!tracker.observe(Event::Outgoing(Outgoing::Publish(7))));
    assert!(!tracker.observe(ack(8)));
    assert!(tracker.observe(ack(7)));
}

#[tokio::test]
async fn restart_retries_identical_bytes_after_unrelated_ack_and_disconnect() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox.sqlite");
    let (store, row, listener, config) = queued_event(&path).await;

    timeout(Duration::from_secs(10), async {
        let shutdown = CancellationToken::new();
        let publisher = tokio::spawn(run(store.clone(), config.clone(), shutdown.clone()));
        let (mut stream, packet_id) = read_publish(&listener, &row).await;
        send_ack(&mut stream, packet_id + 1).await;
        drop(stream);

        let (_stream, _) = read_publish(&listener, &row).await;
        shutdown.cancel();
        publisher.await.unwrap();
        assert_eq!(
            store.first_pending().await.unwrap().unwrap().payload,
            row.payload
        );
        drop(store);

        let store = Store::open(&path).await.unwrap();
        let shutdown = CancellationToken::new();
        let publisher = tokio::spawn(run(store.clone(), config, shutdown.clone()));
        let (mut stream, packet_id) = read_publish(&listener, &row).await;
        send_ack(&mut stream, packet_id).await;
        wait_until_delivered(&store).await;
        shutdown.cancel();
        publisher.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_delivery_delete_keeps_event_available_for_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox.sqlite");
    let (store, row, listener, config) = queued_event(&path).await;
    let fault = rusqlite::Connection::open(&path).unwrap();
    fault
        .execute_batch(
            "CREATE TRIGGER fail_delete BEFORE DELETE ON outbox
         BEGIN SELECT RAISE(ABORT, 'delivery storage unavailable'); END;",
        )
        .unwrap();

    timeout(Duration::from_secs(10), async {
        let shutdown = CancellationToken::new();
        let publisher = tokio::spawn(run(store.clone(), config, shutdown.clone()));
        let (mut stream, packet_id) = read_publish(&listener, &row).await;
        send_ack(&mut stream, packet_id).await;
        let (mut stream, packet_id) = read_publish(&listener, &row).await;
        fault.execute_batch("DROP TRIGGER fail_delete").unwrap();
        send_ack(&mut stream, packet_id).await;
        wait_until_delivered(&store).await;
        shutdown.cancel();
        publisher.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn delayed_ack_cannot_deliver_the_next_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox.sqlite");
    let (store, first, listener, config) = queued_event(&path).await;
    let second = NewOutboxRow {
        event_id: "second".into(),
        payload: br#"{ "id": "second" }"#.to_vec(),
        topic: first.topic.clone(),
    };
    store
        .commit(
            &key(),
            1,
            &RepoState::default(),
            std::slice::from_ref(&second),
        )
        .await
        .unwrap();

    timeout(Duration::from_secs(10), async {
        let shutdown = CancellationToken::new();
        let publisher = tokio::spawn(run(store.clone(), config, shutdown.clone()));
        let (mut stream, first_id) = read_publish(&listener, &first).await;
        send_ack(&mut stream, first_id).await;
        let second_id = read_publish_packet(&mut stream, &second).await;
        assert_ne!(first_id, second_id);
        send_ack(&mut stream, first_id).await;

        let (mut retry, retry_id) = read_publish(&listener, &second).await;
        assert_eq!(
            store.first_pending().await.unwrap().unwrap().event_id,
            second.event_id
        );
        send_ack(&mut retry, retry_id).await;
        wait_until_delivered(&store).await;
        shutdown.cancel();
        publisher.await.unwrap();
    })
    .await
    .unwrap();
}

async fn send_ack(stream: &mut TcpStream, id: u16) {
    let [high, low] = id.to_be_bytes();
    stream.write_all(&[0x40, 2, high, low]).await.unwrap();
}

fn key() -> RepoKey {
    RepoKey {
        provider: Provider::Github,
        instance: "public".into(),
        id: "42".into(),
    }
}

async fn wait_until_delivered(store: &Store) {
    while store.first_pending().await.unwrap().is_some() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn queued_event(path: &std::path::Path) -> (Store, NewOutboxRow, TcpListener, MqttConfig) {
    let store = Store::open(path).await.unwrap();
    let row = NewOutboxRow {
        event_id: "first".into(),
        topic: "persisted".into(),
        payload: format!(
            r#"{{ "id": "first", "data": "{}" }}"#,
            "x".repeat(12 * 1024)
        )
        .into_bytes(),
    };
    store
        .commit(&key(), 0, &RepoState::default(), std::slice::from_ref(&row))
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = MqttConfig {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        topic: crate::config::PublishTopic::Exact("different-configured-topic".into()),
        client_id: "outbox-test".into(),
        credentials: None,
    };

    (store, row, listener, config)
}

async fn read_publish(listener: &TcpListener, row: &NewOutboxRow) -> (TcpStream, u16) {
    let (mut stream, _) = listener.accept().await.unwrap();
    assert_eq!(stream.read_u8().await.unwrap(), 0x10); // CONNECT
    let mut connect = vec![0; usize::from(stream.read_u8().await.unwrap())];
    stream.read_exact(&mut connect).await.unwrap();
    assert_eq!(connect[7] & 2, 2); // Clean Session
    stream.write_all(&[0x20, 2, 0, 0]).await.unwrap(); // successful CONNACK

    let id = read_publish_packet(&mut stream, row).await;
    (stream, id)
}

async fn read_publish_packet(stream: &mut TcpStream, row: &NewOutboxRow) -> u16 {
    assert_eq!(stream.read_u8().await.unwrap(), 0x32); // PUBLISH, QoS 1, no retain
    let mut remaining = 0;
    for shift in (0..28).step_by(7) {
        let byte = stream.read_u8().await.unwrap();
        remaining |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
    }
    let mut publish = vec![0; remaining];
    stream.read_exact(&mut publish).await.unwrap();
    let topic_end = 2 + usize::from(u16::from_be_bytes([publish[0], publish[1]]));
    assert_eq!(&publish[2..topic_end], row.topic.as_bytes());
    assert_eq!(&publish[topic_end + 2..], row.payload);
    u16::from_be_bytes([publish[topic_end], publish[topic_end + 1]])
}
