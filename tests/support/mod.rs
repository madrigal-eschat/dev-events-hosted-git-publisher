use std::{
    io::Write,
    net::{Ipv4Addr, TcpListener},
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Packet, QoS};
use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};

const DEADLINE: Duration = Duration::from_secs(10);

pub struct Process(Child);

impl Process {
    pub fn spawn(command: &mut Command) -> Self {
        Self(
            command
                .spawn()
                .unwrap_or_else(|error| panic!("could not start {command:?}: {error}")),
        )
    }

    #[allow(dead_code)]
    pub async fn output_on_exit(mut self) -> std::process::Output {
        timeout(DEADLINE, async {
            while self.0.try_wait().unwrap().is_none() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("process did not exit");
        let stderr = std::io::read_to_string(self.0.stderr.take().unwrap()).unwrap();
        std::process::Output {
            status: self.0.wait().unwrap(),
            stdout: Vec::new(),
            stderr: stderr.into_bytes(),
        }
    }

    pub async fn terminate(&mut self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        timeout(DEADLINE, async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    assert!(status.success(), "publisher exited with {status}");
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("publisher did not shut down");
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub async fn mqtt_broker(directory: &TempDir) -> (Process, u16) {
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    (start_broker(directory, port).await, port)
}

pub async fn start_broker(directory: &TempDir, port: u16) -> Process {
    let log = directory.path().join("mosquitto.log");
    // Mosquitto 2.x opens a loopback-only listener when started without a config.
    let mut broker = Process::spawn(
        Command::new("mosquitto")
            .args(["-p", &port.to_string()])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap()),
    );
    let ready = timeout(DEADLINE, async {
        loop {
            if let Some(status) = broker.0.try_wait().unwrap() {
                return Err(status);
            }
            if TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                .await
                .is_ok()
            {
                return Ok(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        matches!(ready, Ok(Ok(()))),
        "Mosquitto did not start on port {port}: {ready:?}\n{}",
        std::fs::read_to_string(log).unwrap_or_default()
    );
    broker
}

pub struct Subscriber {
    _client: AsyncClient,
    events: EventLoop,
    topic: String,
}

impl Subscriber {
    pub async fn connect(port: u16, topic: &str) -> Self {
        let (client, mut events) =
            AsyncClient::new(MqttOptions::new("e2e-subscriber", "127.0.0.1", port), 10);
        client.subscribe(topic, QoS::AtLeastOnce).await.unwrap();
        timeout(DEADLINE, async {
            loop {
                if let Event::Incoming(Packet::SubAck(ack)) = events.poll().await.unwrap() {
                    assert_eq!(
                        ack.return_codes,
                        [rumqttc::SubscribeReasonCode::Success(QoS::AtLeastOnce)]
                    );
                    break;
                }
            }
        })
        .await
        .expect("MQTT subscriber did not become ready");
        Self {
            _client: client,
            events,
            topic: topic.to_owned(),
        }
    }

    pub async fn receive(&mut self) -> Value {
        timeout(DEADLINE, self.next())
            .await
            .expect("no MQTT event received")
    }

    pub async fn expect_quiet(&mut self, duration: Duration) {
        let message = timeout(duration, self.next()).await;
        assert!(message.is_err(), "unexpected MQTT event: {message:?}");
    }

    #[allow(dead_code)]
    pub async fn receive_bytes(&mut self) -> Vec<u8> {
        timeout(DEADLINE, self.next_bytes())
            .await
            .expect("no MQTT event received")
    }

    async fn next(&mut self) -> Value {
        serde_json::from_slice(&self.next_bytes().await).unwrap()
    }

    async fn next_bytes(&mut self) -> Vec<u8> {
        loop {
            if let Event::Incoming(Packet::Publish(message)) = self.events.poll().await.unwrap() {
                assert_eq!(message.topic, self.topic);
                assert_eq!(message.qos, QoS::AtLeastOnce);
                assert!(!message.retain);
                return message.payload.to_vec();
            }
        }
    }
}

pub async fn wait_for_baseline(path: &Path, provider: &str, repo: &str, strategy: &str) {
    timeout(DEADLINE, async {
        loop {
            let state = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .and_then(|db| db.query_row(
                    "SELECT state_json FROM repo_state WHERE provider=?1 AND instance='test' AND repo_id=?2",
                    [provider, repo],
                    |row| row.get::<_, String>(0),
                ));
            if let Ok(state) = state {
                let state: Value = serde_json::from_str(&state).unwrap();
                let push = state["push"].as_str().unwrap_or("refs");
                if !state["push"].is_null() && !state["pulls"]["baseline"].is_null() {
                    assert_eq!(push, strategy);
                    return;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("publisher did not commit its first baseline");
}

pub fn validate_contract(events: &[Value]) {
    let mut node = Command::new("node")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "-e",
            r#"
const ajv = new (require("ajv"))({ allErrors: true });
require("ajv-formats")(ajv);
const validate = ajv.compile(require("./schemas/devevents.schema.json"));
for (const event of JSON.parse(require("fs").readFileSync(0, "utf8"))) {
    if (!validate(event)) throw new Error(JSON.stringify(validate.errors));
}
"#,
        ])
        .stdin(Stdio::piped())
        .spawn()
        .expect("Node is required for locked Ajv schema validation");
    serde_json::to_writer(node.stdin.as_mut().unwrap(), events).unwrap();
    node.stdin.take().unwrap().flush().unwrap();
    assert!(node.wait().unwrap().success());
}
