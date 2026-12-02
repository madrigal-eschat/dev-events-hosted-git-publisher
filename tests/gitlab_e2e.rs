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
    let failed_pages = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/projects/group%2Fsub%2Fproject"))
        .and(header("private-token", "fixture-token"))
        .respond_with(ok(json!({"id":42,"web_url":WEB})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events"))
        .and(query_param("page", "3"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events"))
        .and(query_param("page", "2"))
        .and(query_param("action", "pushed"))
        .respond_with({
            let stage = stage.clone();
            let failed_pages = failed_pages.clone();
            move |_: &Request| {
                let anchor = json!({"id":1,"created_at": OLD,"push_data":{"action":"removed","ref_type":"branch"}});
                match stage.load(Ordering::SeqCst) {
                    2 => {
                        failed_pages.fetch_add(1, Ordering::SeqCst);
                        ResponseTemplate::new(500)
                    }
                    3 => ok(json!([anchor, {
                        "id": 0, "created_at": "2019-12-31T23:59:00Z",
                        "push_data": {"action":"created","ref_type":"branch"}
                    }])).insert_header("x-next-page", "3"),
                    _ => ok(json!([anchor])),
                }
            }
        })
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events")).and(query_param("sort", "desc")).and(query_param("action", "pushed"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| {
                let items = if stage.load(Ordering::SeqCst) >= 2 {
                    json!([
                        {"id":3,"created_at":"2019-12-31T23:59:30Z","push_data":{"action":"created","ref_type":"branch"}},
                        {"id":2,"created_at": now(),"push_data":{"ref_count":4,"commit_count":0}}
                    ])
                } else { json!([]) };
                ok(items).insert_header("x-next-page","2")
            }
        }).mount(&server).await;
    Mock::given(path("/projects/42/merge_requests"))
        .and(query_param("scope", "all"))
        .respond_with({
            let stage = stage.clone();
            move |request: &Request| {
                let s = stage.load(Ordering::SeqCst);
                let all = request
                    .url
                    .query_pairs()
                    .any(|(key, value)| key == "state" && value == "all");
                let mut pulls = vec![
                    pull(1, "opened", if s >= 2 { "b" } else { "a" }),
                    pull(3, if s >= 2 { "closed" } else { "opened" }, "a"),
                ];
                if s >= 1 {
                    pulls.push(pull(2, if s >= 2 { "merged" } else { "opened" }, "a"));
                }
                pulls.retain(|pull| {
                    if all {
                        pull["iid"] != 1
                    } else {
                        pull["state"] == "opened"
                    }
                });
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
    let read_history = || {
        let connection = rusqlite::Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let state: String = connection
            .query_row("SELECT state_json FROM repo_state", [], |row| row.get(0))
            .unwrap();
        serde_json::from_str::<Value>(&state).unwrap()["push_history"].clone()
    };
    let baseline_history = read_history();
    assert_eq!(baseline_history["anchor"], "1");
    stage.store(2, Ordering::SeqCst);
    for _ in 0..3 {
        events.push(subscriber.receive().await);
    }
    subscriber.expect_quiet(Duration::from_millis(1200)).await;
    assert!(failed_pages.load(Ordering::SeqCst) > 0);
    assert_eq!(read_history(), baseline_history);
    stage.store(3, Ordering::SeqCst);
    events.push(subscriber.receive().await);
    assert_eq!(events.last().unwrap()["type"], "devevents.vcs.pushed");
    assert_eq!(read_history()["anchor"], "2");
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
        "created_at":if iid == 2 {now()} else {OLD.into()},"updated_at":if iid == 1 {OLD.into()} else {now()}})
}

async fn refresh_lifecycle(token: bool) -> Vec<dev_events_hosted_git_publisher::domain::EventKind> {
    use dev_events_hosted_git_publisher::{
        domain::RepoState, providers::Adapter, reconcile::reconcile,
    };
    let server = MockServer::start().await;
    let baseline = OffsetDateTime::now_utc() - time::Duration::minutes(1);
    let created = (baseline + time::Duration::seconds(1))
        .format(&Rfc3339)
        .unwrap();
    let closed = (baseline + time::Duration::seconds(2))
        .format(&Rfc3339)
        .unwrap();
    let reopened = (baseline + time::Duration::seconds(3))
        .format(&Rfc3339)
        .unwrap();
    let mut item = pull(4, if token { "opened" } else { "closed" }, "head");
    item["created_at"] = json!(if token { created.as_str() } else { OLD });
    item["closed_at"] = json!(&closed);
    Mock::given(path("/projects/group%2Fsub%2Fproject"))
        .respond_with(ok(json!({"id":42,"web_url":WEB})))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events"))
        .respond_with(ok(json!([])))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/merge_requests"))
        .and(query_param("state", "all"))
        .respond_with(ok(json!([item.clone()])))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/merge_requests"))
        .and(query_param("state", "opened"))
        .respond_with(ok(if token { json!([item]) } else { json!([]) }))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/merge_requests/4/resource_state_events"))
        .respond_with(if token {
            ok(json!([
                {"id":13,"state":"closed","created_at":closed},
                {"id":14,"state":"reopened","created_at":reopened}
            ]))
        } else {
            ResponseTemplate::new(401)
        })
        .expect(usize::from(token) as u64)
        .mount(&server)
        .await;

    let gitlab = gitlab_adapter(&server, token);
    let repo = gitlab.resolve("group/sub/project").await.unwrap();
    let mut prior = RepoState::default();
    prior.pulls.baseline = Some(baseline);
    let refresh = gitlab.refresh(&repo, &prior).await;
    assert!(refresh.pulls.is_ok(), "{:?}", refresh.pulls);
    reconcile(&prior, refresh.observation())
        .events
        .into_iter()
        .map(|event| event.kind)
        .collect()
}

#[tokio::test]
async fn gitlab_recovers_open_close_reopen_between_refreshes() {
    use dev_events_hosted_git_publisher::domain::EventKind;
    assert_eq!(
        refresh_lifecycle(true).await,
        [EventKind::Opened, EventKind::Closed, EventKind::Opened]
    );
}

#[tokio::test]
async fn gitlab_tokenless_closed_at_recovers_close_without_requiring_history() {
    use dev_events_hosted_git_publisher::domain::EventKind;
    assert_eq!(refresh_lifecycle(false).await, [EventKind::Closed]);
}

fn gitlab_adapter(
    server: &MockServer,
    token: bool,
) -> dev_events_hosted_git_publisher::providers::gitlab::Gitlab {
    use dev_events_hosted_git_publisher::{config::Config, providers::gitlab::Gitlab};
    let config = include_str!("../config.example.toml")
        .replace("kind = \"github\"", "kind = \"gitlab\"")
        .replace("https://api.github.com/", &server.uri())
        .replace("github/rest-api-description", "group/sub/project");
    let config = if token {
        config.replace("# token_env", "token_env")
    } else {
        config
    };
    let config = Config::parse(&config, |_| Some("fixture-token".into())).unwrap();
    Gitlab::new(&config.providers[0]).unwrap()
}

#[tokio::test]
async fn gitlab_prefers_open_head_but_keeps_terminal_state_on_timestamp_ties() {
    use dev_events_hosted_git_publisher::{
        domain::{PrState, RepoState},
        providers::Adapter,
    };
    let server = MockServer::start().await;
    let baseline = OffsetDateTime::now_utc() - time::Duration::minutes(1);
    let timestamp = now();
    let make = |iid, state, head| {
        let mut item = pull(iid, state, head);
        item["updated_at"] = json!(&timestamp);
        item["created_at"] = json!(&timestamp);
        item
    };
    Mock::given(path("/projects/group%2Fsub%2Fproject"))
        .respond_with(ok(json!({"id":42,"web_url":WEB})))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/events"))
        .respond_with(ok(json!([])))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/merge_requests"))
        .and(query_param("state", "all"))
        .respond_with(ok(json!([
            make(4, "opened", "stale"),
            make(5, "closed", "final")
        ])))
        .mount(&server)
        .await;
    Mock::given(path("/projects/42/merge_requests"))
        .and(query_param("state", "opened"))
        .respond_with(ok(json!([
            make(4, "opened", "current"),
            make(5, "opened", "stale")
        ])))
        .mount(&server)
        .await;

    let gitlab = gitlab_adapter(&server, false);
    let repo = gitlab.resolve("group/sub/project").await.unwrap();
    let mut prior = RepoState::default();
    prior.pulls.baseline = Some(baseline);
    let snapshots = gitlab.refresh(&repo, &prior).await.pulls.unwrap().snapshot;
    assert_eq!(snapshots["4"].pr.head.as_deref(), Some("current"));
    assert_eq!(snapshots["5"].pr.state, PrState::Closed);
}
