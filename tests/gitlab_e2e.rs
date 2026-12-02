#![cfg(unix)]

mod support;

use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::tempdir;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{header, path, query_param},
};

const WEB: &str = "https://gitlab.example/group/sub/project";
const OLD: &str = "2020-01-01T00:00:00Z";

#[tokio::test]
async fn gitlab_polling() {
    let server = MockServer::start().await;
    let stage = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/projects/group%2Fsub%2Fproject"))
        .and(header("private-token", "fixture-token"))
        .respond_with(ok(json!({"id":42,"web_url":WEB})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events"))
        .and(query_param("page", "2"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| {
                if stage.load(Ordering::SeqCst) == 2 {
                    ResponseTemplate::new(500)
                } else {
                    ok(json!([{"id":1,"created_at": OLD,"push_data":{"ref_count":0}}]))
                }
            }
        })
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events")).and(query_param("sort", "desc"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| {
                let items = if stage.load(Ordering::SeqCst) >= 2 {
                    json!([{"id":2,"created_at": now(),"push_data":{"ref_count":4,"commit_count":0}}])
                } else { json!([]) };
                ok(items).insert_header("x-next-page","2")
            }
        }).mount(&server).await;
    Mock::given(path("/projects/42/merge_requests"))
        .and(query_param("scope", "all"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| {
                let s = stage.load(Ordering::SeqCst);
                let mut pulls = vec![
                    pull(1, "opened", if s >= 2 { "b" } else { "a" }),
                    pull(3, if s >= 2 { "closed" } else { "opened" }, "a"),
                ];
                if s >= 1 {
                    pulls.push(pull(2, if s >= 2 { "merged" } else { "opened" }, "a"));
                }
                ok(json!(pulls))
            }
        })
        .mount(&server)
        .await;
    for iid in 1..=3 {
        Mock::given(path(format!(
            "/projects/42/merge_requests/{iid}/resource_state_events"
        )))
        .respond_with(ok(json!([])))
        .mount(&server)
        .await;
    }

    let directory = tempdir().unwrap();
    let (_broker, port) = support::mqtt_broker(&directory).await;
    let mut subscriber = support::Subscriber::connect(port, "gitlab/events").await;
    let config = directory.path().join("publisher.toml");
    let database = directory.path().join("publisher.sqlite");
    std::fs::write(
        &config,
        format!(
            r#"
database = {database:?}
max_concurrent_refreshes = 1
[mqtt]
host = "127.0.0.1"
port = {port}
topic = "gitlab/events"
client_id = "gitlab-e2e"
[http]
enabled = false
bind = "127.0.0.1:1"
[[providers]]
key = "test"
kind = "gitlab"
api_base = "{}/"
poll_interval_seconds = 1
token_env = "PROVIDER_E2E_TOKEN"
[[providers.repositories]]
path = "group/sub/project"
"#,
            server.uri()
        ),
    )
    .unwrap();
    let mut publisher = support::Process::spawn(
        Command::new(env!("CARGO_BIN_EXE_dev-events-hosted-git-publisher"))
            .arg("--config")
            .arg(config)
            .env("PROVIDER_E2E_TOKEN", "fixture-token"),
    );
    support::wait_for_baseline(&database, "gitlab", "42", "native").await;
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
        assert_eq!(event["subject"], WEB);
        assert_eq!(event["source"], "service/gitlab/gitlab.example");
    }
    support::validate_contract(&events);
    subscriber.expect_quiet(Duration::from_millis(1200)).await;
    publisher.terminate().await;
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

fn now() -> String {
    OffsetDateTime::now_utc().format(&Rfc3339).unwrap()
}

fn pull(iid: u64, state: &str, sha: &str) -> Value {
    json!({"iid":iid,"state":state,"sha":sha,"source_project_id":42,"target_project_id":42,
        "source_branch":"feature","target_branch":"main","web_url":format!("{WEB}/-/merge_requests/{iid}"),
        "created_at":if iid == 2 {now()} else {OLD.into()},"updated_at":now()})
}
