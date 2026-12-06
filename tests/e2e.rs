#![cfg(unix)]

mod support;

use std::{
    collections::BTreeSet,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::{Value, json};
use tempfile::tempdir;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{header, method, path, query_param},
};

use support::{Process, Subscriber, mqtt_broker, validate_contract, wait_for_baseline};

const REPO: &str = "https://github.example/upstream/project";
const TOPIC: &str = "devevents/github-e2e";
const OLD: &str = "2020-01-01T00:00:00Z";

#[tokio::test]
async fn github_polling() {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let disabled_bind = occupied.local_addr().unwrap();
    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, &format!("{TOPIC}/github.example")).await;
    let server = MockServer::start().await;
    let stage = Arc::new(AtomicUsize::new(0));
    github_fixture(&server, stage.clone()).await;

    let database = directory.path().join("publisher.sqlite");
    let config = directory.path().join("publisher.toml");
    std::fs::write(
        &config,
        format!(
            r#"
database = {database:?}
max_concurrent_refreshes = 1
[mqtt]
host = "127.0.0.1"
port = {port}
topic_prefix = "{TOPIC}"
client_id = "github-e2e"
[http]
enabled = false
bind = "{disabled_bind}"
[[providers]]
key = "test"
kind = "github"
api_base = "{}/"
poll_interval_seconds = 1
token_env = "GITHUB_E2E_TOKEN"
[[providers.repositories]]
path = "alias/project"
"#,
            server.uri()
        ),
    )
    .unwrap();
    let mut publisher = Process::spawn(
        Command::new(env!("CARGO_BIN_EXE_dev-events-hosted-git-publisher"))
            .arg("--config")
            .arg(config)
            .env("GITHUB_E2E_TOKEN", "example-token"),
    );

    wait_for_baseline(&database, "github", "42", "native").await;
    subscriber.expect_quiet(Duration::from_millis(1200)).await;

    stage.store(1, Ordering::SeqCst);
    let opened = subscriber.receive().await;
    assert_eq!(opened["type"], "devevents.vcs.pullrequest.opened");
    assert_eq!(
        opened["data"],
        json!({
            "source_repo": "https://github.example/contributor/project",
            "source_branch": "feature",
            "target_repo": REPO,
            "target_branch": "main",
        })
    );

    stage.store(2, Ordering::SeqCst);
    let mut events = vec![opened];
    for _ in 0..4 {
        events.push(subscriber.receive().await);
    }
    let types: BTreeSet<_> = events
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        [
            "devevents.vcs.pushed",
            "devevents.vcs.pullrequest.opened",
            "devevents.vcs.pullrequest.updated",
            "devevents.vcs.pullrequest.merged",
            "devevents.vcs.pullrequest.closed",
        ]
        .into()
    );
    let mut ids = BTreeSet::new();
    for event in &events {
        assert_eq!(event["source"], "service/github/github.example");
        assert_eq!(event["subject"], REPO);
        assert!(ids.insert(event["id"].as_str().unwrap()));
    }
    validate_contract(&events);
    subscriber.expect_quiet(Duration::from_millis(1300)).await;
    publisher.terminate().await;
}

async fn github_fixture(server: &MockServer, stage: Arc<AtomicUsize>) {
    Mock::given(method("GET"))
        .and(path("/repos/alias/project"))
        .and(header("authorization", "Bearer example-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": 42, "full_name": "upstream/project", "html_url": REPO
        })))
        .expect(1)
        .mount(server)
        .await;

    let activity_stage = stage.clone();
    Mock::given(method("GET"))
        .and(path("/repos/upstream/project/activity"))
        .and(query_param("direction", "desc"))
        .and(query_param("per_page", "100"))
        .respond_with(move |_: &Request| {
            let older = json!({"id": 80, "activity_type": "push", "timestamp": OLD});
            if activity_stage.load(Ordering::SeqCst) == 2 {
                ResponseTemplate::new(200).set_body_json(json!([
                    {"id": 81, "activity_type": "force_push", "timestamp": now()},
                    older
                ]))
            } else {
                ResponseTemplate::new(200).set_body_json(json!([older]))
            }
        })
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/repos/upstream/project/pulls"))
        .and(query_param("state", "open"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            pull(1, "open", "a", OLD),
            pull(3, "open", "a", OLD)
        ])))
        .expect(1)
        .mount(server)
        .await;

    let pull_stage = stage.clone();
    Mock::given(method("GET"))
        .and(path("/repos/upstream/project/pulls"))
        .and(query_param("state", "all"))
        .and(query_param("sort", "updated"))
        .and(query_param("direction", "desc"))
        .respond_with(move |_: &Request| {
            let stage = pull_stage.load(Ordering::SeqCst);
            let updated = now();
            let mut pulls = match stage {
                0 => Vec::new(),
                1 => vec![pull(2, "open", "a", &updated)],
                _ => vec![
                    pull(1, "open", "b", &updated),
                    pull(3, "closed", "a", &updated),
                    pull(2, "closed", "a", &updated),
                ],
            };
            // The replica includes an old, untracked open request. Neither
            // this item nor the continuation should produce a historical event.
            pulls.push(pull(4, "open", "a", OLD));
            ResponseTemplate::new(200)
                .set_body_json(pulls)
                .insert_header("Link", "</repos/upstream/project/pulls?page=2>; rel=next")
        })
        .mount(server)
        .await;
    Mock::given(path("/repos/upstream/project/pulls"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(server)
        .await;

    for (number, action) in [(1, None), (2, Some("merged")), (3, Some("closed"))] {
        let timeline_stage = stage.clone();
        Mock::given(method("GET"))
            .and(path(format!(
                "/repos/upstream/project/issues/{number}/timeline"
            )))
            .respond_with(move |_: &Request| {
                let mut events = Vec::new();
                if timeline_stage.load(Ordering::SeqCst) == 2
                    && let Some(action) = action
                {
                    let at = now();
                    events.push(json!({"id": number * 100, "event": action, "created_at": at}));
                    if action == "merged" {
                        events.push(
                            json!({"id": number * 100 + 1, "event": "closed", "created_at": at}),
                        );
                    }
                }
                ResponseTemplate::new(200).set_body_json(events)
            })
            .mount(server)
            .await;
    }
    for number in [2, 3] {
        let mut detail = pull(number, "closed", "a", OLD);
        detail["merged"] = json!(number == 2);
        Mock::given(method("GET"))
            .and(path(format!("/repos/upstream/project/pulls/{number}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(detail))
            .mount(server)
            .await;
    }
}

fn pull(number: u64, state: &str, head: &str, updated_at: &str) -> Value {
    json!({
        "number": number,
        "state": state,
        "updated_at": updated_at,
        "head": {"sha": head, "ref": "feature", "repo": {"html_url": "https://github.example/contributor/project"}},
        "base": {"ref": "main", "repo": {"html_url": REPO}}
    })
}

fn now() -> String {
    OffsetDateTime::now_utc().format(&Rfc3339).unwrap()
}

#[path = "fixtures/bitbucket.rs"]
mod bitbucket;

async fn run_provider_scenario(
    server: &MockServer,
    stage: Arc<AtomicUsize>,
    provider: &str,
    repository: (&str, &str),
    expected: (&str, &str, &str),
) {
    let (path, id) = repository;
    let (push_strategy, subject, source) = expected;
    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let database = directory.path().join("publisher.sqlite");
    let config = directory.path().join("publisher.toml");
    std::fs::write(
        &config,
        format!(
            r#"
database = {database:?}
max_concurrent_refreshes = 1
[mqtt]
host = "127.0.0.1"
port = {port}
topic = "{TOPIC}"
client_id = "provider-e2e"
[http]
enabled = false
bind = "127.0.0.1:1"
[[providers]]
key = "test"
kind = "{provider}"
api_base = "{}/"
poll_interval_seconds = 1
token_env = "PROVIDER_E2E_TOKEN"
[[providers.repositories]]
path = "{path}"
"#,
            server.uri()
        ),
    )
    .unwrap();
    let mut publisher = Process::spawn(
        Command::new(env!("CARGO_BIN_EXE_dev-events-hosted-git-publisher"))
            .arg("--config")
            .arg(config)
            .env("PROVIDER_E2E_TOKEN", "fixture-token"),
    );
    wait_for_baseline(&database, provider, id, push_strategy).await;
    subscriber.expect_quiet(Duration::from_millis(200)).await;
    stage.store(1, Ordering::SeqCst);
    let mut events = vec![subscriber.receive().await];
    assert_eq!(events[0]["type"], "devevents.vcs.pullrequest.opened");
    stage.store(2, Ordering::SeqCst);
    for _ in 0..3 {
        events.push(subscriber.receive().await);
    }
    subscriber.expect_quiet(Duration::from_millis(1200)).await;
    stage.store(3, Ordering::SeqCst);
    events.push(subscriber.receive().await);
    assert_eq!(events.last().unwrap()["type"], "devevents.vcs.pushed");
    let types: BTreeSet<_> = events
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        [
            "devevents.vcs.pushed",
            "devevents.vcs.pullrequest.opened",
            "devevents.vcs.pullrequest.updated",
            "devevents.vcs.pullrequest.merged",
            "devevents.vcs.pullrequest.closed"
        ]
        .into()
    );
    for event in &events {
        assert_eq!(event["subject"], subject);
        assert_eq!(event["source"], source);
    }
    validate_contract(&events);
    subscriber.expect_quiet(Duration::from_millis(1200)).await;
    publisher.terminate().await;
}

#[path = "fixtures/codeberg.rs"]
mod codeberg;

#[tokio::test]
async fn github_webhooks_wake_and_coalesce_while_polling() {
    use reqwest::StatusCode;
    use tokio::time::{sleep, timeout};

    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let server = MockServer::start().await;
    github_fixture(&server, Arc::new(AtomicUsize::new(0))).await;

    let other_server = MockServer::start().await;
    let other_polls = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/repos/alias/project"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": 42, "full_name": "upstream/project",
            "html_url": "https://other.example/upstream/project"
        })))
        .mount(&other_server)
        .await;
    Mock::given(path("/repos/upstream/project/activity"))
        .respond_with({
            let other_polls = other_polls.clone();
            move |_: &Request| {
                other_polls.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(200).set_body_json(json!([]))
            }
        })
        .mount(&other_server)
        .await;
    Mock::given(path("/repos/upstream/project/pulls"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&other_server)
        .await;

    let polls = Arc::new(AtomicUsize::new(0));
    let observed = polls.clone();
    // Replace the activity route so we can delay the initial poll and count
    // every refresh without using MQTT silence as a proxy for API traffic.
    Mock::given(method("GET"))
        .and(path("/repos/upstream/project/activity"))
        .respond_with(move |_: &Request| {
            let count = observed.fetch_add(1, Ordering::SeqCst);
            let older = json!({"id": 80, "activity_type": "push", "timestamp": OLD});
            if count == 0 {
                ResponseTemplate::new(200)
                    .set_body_json(json!([older]))
                    .set_delay(Duration::from_secs(3))
            } else {
                ResponseTemplate::new(200).set_body_json(json!([
                    {"id": 81, "activity_type": "push", "timestamp": now()},
                    older
                ]))
            }
        })
        .with_priority(1)
        .mount(&server)
        .await;
    let bind = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let database = directory.path().join("publisher.sqlite");
    let config = directory.path().join("publisher.toml");
    std::fs::write(
        &config,
        format!(
            r#"
database = {database:?}
max_concurrent_refreshes = 1
[mqtt]
host = "127.0.0.1"
port = {port}
topic = "{TOPIC}"
client_id = "github-webhooks-e2e"
[http]
enabled = true
bind = "{bind}"
[[providers]]
key = "test"
kind = "github"
api_base = "{}/"
poll_interval_seconds = 4
token_env = "GITHUB_E2E_TOKEN"
webhook_secret_env = "GITHUB_E2E_SECRET"
[[providers.repositories]]
path = "alias/project"
[[providers]]
key = "other"
kind = "github"
api_base = "{}/"
poll_interval_seconds = 60
webhook_secret_env = "GITHUB_E2E_SECRET"
[[providers.repositories]]
path = "alias/project"
"#,
            server.uri(),
            other_server.uri()
        ),
    )
    .unwrap();
    let mut publisher = Process::spawn(
        Command::new(env!("CARGO_BIN_EXE_dev-events-hosted-git-publisher"))
            .arg("--config")
            .arg(config)
            .env("GITHUB_E2E_TOKEN", "example-token")
            .env("GITHUB_E2E_SECRET", "example-secret"),
    );

    timeout(Duration::from_secs(2), async {
        while polls.load(Ordering::SeqCst) == 0
            || tokio::net::TcpStream::connect(bind).await.is_err()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("webhook listener and the first poll should start");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let send = |instance, event, signature, body: &'static str| {
        client
            .post(format!("http://{bind}/webhooks/{instance}"))
            .header("x-github-event", event)
            .header("x-hub-signature-256", signature)
            .body(body)
            .send()
    };
    let body = r#"{"repository":{"id":42}}"#;
    let signature = "sha256=2098dadba521742fcdd73e5c3d2ca46070a83d30110b6afc9dfbbae438030e51";
    assert_eq!(
        send("missing", "push", signature, body)
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send("test", "ping", signature, body)
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    for _ in 0..5 {
        assert_eq!(
            send("test", "push", signature, body)
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );
    }
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    let event = timeout(Duration::from_secs(4), subscriber.receive())
        .await
        .expect("the follow-up poll should publish before the ordinary interval");
    assert_eq!(event["type"], "devevents.vcs.pushed");
    validate_contract(&[event]);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert!(other_polls.load(Ordering::SeqCst) <= 1);

    assert_eq!(
        send("test", "push", "sha256=bad", body)
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(
            "test",
            "push",
            "sha256=0f9b8fec2b6c457b567b189c791c1d3f8ece5db30240436ddf9768c9b51ad2e3",
            r#"{"repository":{"id":99}}"#,
        )
        .await
        .unwrap()
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(
            "test",
            "push",
            "sha256=0c458db81cf5582d0af2e27ba010743e6dcacb6c5c34b62a5c76754e38584753",
            "{"
        )
        .await
        .unwrap()
        .status(),
        StatusCode::BAD_REQUEST
    );
    let oversized = client
        .post(format!("http://{bind}/webhooks/test"))
        .header("x-github-event", "push")
        .header("x-hub-signature-256", signature)
        .body(vec![b' '; 2 * 1024 * 1024 + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    timeout(Duration::from_secs(5), async {
        while polls.load(Ordering::SeqCst) < 3 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ordinary polling should still run without webhooks");
    assert_eq!(other_polls.load(Ordering::SeqCst), 1);
    publisher.terminate().await;
}

#[path = "fixtures/continuity.rs"]
mod continuity;

#[path = "fixtures/wildcard.rs"]
mod wildcard;
