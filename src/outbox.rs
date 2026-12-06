//! Publishes the durable outbox in sequence using MQTT QoS 1.

use std::time::Duration;

use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Outgoing, Packet, QoS};
use thiserror::Error;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    config::MqttConfig,
    store::{PendingRow, Store, StoreError},
};

const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);
const IDLE_POLL: Duration = Duration::from_secs(5);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(30);
// MQTT 3.1.1 allows a 268,435,455-byte Remaining Length plus five header bytes.
const MAX_OUTGOING_PACKET: usize = 268_435_460;

/// Run one publisher per database. Unacknowledged rows stay queued on shutdown.
pub async fn run(store: Store, config: MqttConfig, shutdown: CancellationToken) {
    let mut session = None;
    let mut retry = FIRST_RETRY;

    while !shutdown.is_cancelled() {
        match store.first_pending().await {
            Ok(Some(row)) => {
                let session = session.get_or_insert_with(|| Session::new(&config));
                let result = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return,
                    result = timeout(PUBLISH_TIMEOUT, session.publish(&row)) => result,
                };
                match result {
                    Ok(Ok(())) => match store.mark_delivered(row.sequence, &row.event_id).await {
                        Ok(_) => {
                            retry = FIRST_RETRY;
                            continue;
                        }
                        Err(error) => log_storage_failure(&error),
                    },
                    Ok(Err(error)) => tracing::warn!(%error, "MQTT publish failed"),
                    Err(_) => tracing::warn!("MQTT acknowledgement deadline elapsed"),
                }
            }
            Ok(None) => {
                session = None;
                retry = FIRST_RETRY;
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = store.wait_for_pending() => {},
                    _ = sleep(IDLE_POLL) => {},
                }
                continue;
            }
            Err(error) => log_storage_failure(&error),
        }

        // Dropping the event loop discards its retransmission state. The next
        // clean session reads the oldest remaining row from SQLite.
        session = None;
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = sleep(retry) => {},
        }
        retry = (retry * 2).min(MAX_RETRY);
    }
}

fn log_storage_failure(error: &StoreError) {
    tracing::warn!(?error, "outbox storage operation failed");
}

struct Session {
    client: AsyncClient,
    events: EventLoop,
}

impl Session {
    fn new(config: &MqttConfig) -> Self {
        let mut options = MqttOptions::new(&config.client_id, &config.host, config.port);
        let max_incoming_packet = options.max_packet_size();
        options
            .set_clean_session(true)
            // rumqttc also uses this setting as the packet ID range.
            // The publish loop waits for each ACK before queueing another row.
            .set_inflight(u16::MAX)
            .set_max_packet_size(max_incoming_packet, MAX_OUTGOING_PACKET);
        if let Some(credentials) = &config.credentials {
            options.set_credentials(credentials.username.expose(), credentials.password.expose());
        }
        let (client, events) = AsyncClient::new(options, 1);
        Self { client, events }
    }

    async fn publish(&mut self, row: &PendingRow) -> Result<(), PublishError> {
        self.client
            .publish(&row.topic, QoS::AtLeastOnce, false, row.payload.clone())
            .await?;
        let mut tracker = PublishAck::default();
        while !tracker.observe(self.events.poll().await.map_err(Box::new)?) {}
        Ok(())
    }
}

#[derive(Debug, Error)]
enum PublishError {
    #[error("could not enqueue MQTT PUBLISH")]
    Queue(#[from] rumqttc::ClientError),
    #[error("MQTT connection failed: {0}")]
    Connection(#[from] Box<rumqttc::ConnectionError>),
}

#[derive(Default)]
pub(crate) struct PublishAck(Option<u16>);

impl PublishAck {
    pub(crate) fn observe(&mut self, event: Event) -> bool {
        match event {
            Event::Outgoing(Outgoing::Publish(id)) if id != 0 => {
                self.0 = Some(id);
                false
            }
            Event::Incoming(Packet::PubAck(ack)) if self.0 == Some(ack.pkid) => {
                self.0 = None;
                true
            }
            _ => false,
        }
    }
}
