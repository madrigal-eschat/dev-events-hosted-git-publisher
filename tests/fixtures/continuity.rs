use super::*;
use std::{path::Path, process::Stdio};

use rusqlite::{Connection, OpenFlags};
use tokio::time::{sleep, timeout};

const BRANCHES: &str = "/repos/team/project/branches";
const ACTIVITY: &str = "/repos/team/project/activity";
const BITBUCKET_REFS: &str = "/repositories/team/project/refs";

struct Fixture {
    server: MockServer,
    stage: Arc<AtomicUsize>,
    limited: Arc<AtomicUsize>,
    push_reads: Arc<AtomicUsize>,
    transient: Arc<AtomicUsize>,
    subject: String,
}

impl Fixture {
    async fn new(provider: &str, host: &str) -> Self {
        let server = MockServer::start().await;
        let subject = format!("https://{host}/team/project");
        let (resolve, push, pulls, empty, metadata) = match provider {
            "github" => (
                "/repos/team/project",
                ACTIVITY,
                "/repos/team/project/pulls",
                json!([]),
                json!({"id":42,"full_name":"team/project","html_url":subject}),
            ),
            "gitlab" => (
                "/projects/team%2Fproject",
                "/projects/42/events",
                "/projects/42/merge_requests",
                json!([]),
                json!({"id":42,"web_url":subject}),
            ),
            "codeberg" => (
                "/repos/team/project",
                "/repos/team/project/activities/feeds",
                "/repos/team/project/pulls",
                json!([]),
                json!({"id":42,"full_name":"team/project","html_url":subject}),
            ),
            "bitbucket" => (
                "/repositories/team/project",
                BITBUCKET_REFS,
                "/repositories/team/project/pullrequests",
                json!({"values":[]}),
                json!({"uuid":"42","full_name":"team/project","links":{"html":{"href":subject}}}),
            ),
            _ => unreachable!(),
        };
        Mock::given(path(resolve))
            .respond_with(ok(metadata.clone()))
            .mount(&server)
            .await;
        if provider == "github" {
            Mock::given(path("/repos/alias/project"))
                .respond_with(ok(metadata))
                .mount(&server)
                .await;
            Mock::given(path("/repos/team/project/git/matching-refs/tags"))
                .respond_with(ok(json!([])))
                .mount(&server)
                .await;
        }
        if provider == "codeberg" {
            Mock::given(path("/user"))
                .respond_with(ok(json!({"is_admin":true})))
                .mount(&server)
                .await;
        }
        let stage = Arc::new(AtomicUsize::new(0));
        let limited = Arc::new(AtomicUsize::new(0));
        let push_reads = Arc::new(AtomicUsize::new(0));
        let transient = Arc::new(AtomicUsize::new(0));
        let mut push_request = Mock::given(path(push));
        if provider == "gitlab" {
            push_request = push_request.and(header("private-token", "fixture-token"));
        }
        push_request.respond_with({
            let stage = stage.clone();
            let limited = limited.clone();
            let push_reads = push_reads.clone();
            let transient = transient.clone();
            let provider = provider.to_owned();
            let timestamps_by_stage = std::sync::Mutex::new(std::collections::BTreeMap::new());
            move |_: &Request| {
                let s = stage.load(Ordering::SeqCst);
                if s == 8 {
                    transient.fetch_add(1, Ordering::SeqCst);
                    return ResponseTemplate::new(503).set_delay(Duration::from_secs(1));
                }
                if s == 9 {
                    limited.fetch_add(1, Ordering::SeqCst);
                    return ResponseTemplate::new(429)
                        .insert_header("Retry-After", "30")
                        .set_delay(Duration::from_secs(2));
                }
                if matches!(provider.as_str(), "github" | "gitlab") && matches!(s, 3 | 4) {
                    return ResponseTemplate::new(405);
                }
                let old = match provider.as_str() {
                    "github" => json!({"id":1,"activity_type":"push","timestamp":OLD}),
                    "gitlab" => json!({"id":1,"created_at":OLD,"push_data":{"action":"pushed","ref_type":"branch"}}),
                    _ => json!({"id":1,"created":OLD,"op_type":"commit_repo","ref_name":"refs/heads/main","content":"{\"HeadCommit\":{\"Sha1\":\"base\"},\"Commits\":[]}"}),
                };
                push_reads.fetch_add(1, Ordering::SeqCst);
                if provider == "bitbucket" {
                    return ok(json!({"values":[{"type":"branch","name":"main","target":{"hash":format!("head-{s}")}}]}));
                }
                let mut entries = vec![old.clone()];
                if s != 0 {
                    let mut new = old;
                    new["id"] = json!(s + 1);
                    let timestamp_key = match provider.as_str() {
                        "github" => "timestamp",
                        "gitlab" => "created_at",
                        _ => "created",
                    };
                    let mut timestamps = timestamps_by_stage.lock().unwrap();
                    new[timestamp_key] = json!(timestamps.entry(s).or_insert_with(now));
                    if s == 2 && let Some(previous) = timestamps.get(&1) {
                        let mut overlapping = new.clone();
                        overlapping["id"] = json!(2);
                        overlapping[timestamp_key] = json!(previous);
                        entries.insert(0, overlapping);
                    }
                    entries.insert(0, new);
                }
                let result = ok(json!(entries));
                if provider == "codeberg" {
                    result.insert_header("x-total-count", if s == 0 { "1" } else { "2" })
                } else {
                    result
                }
            }
        }).mount(&server).await;
        Mock::given(path(pulls))
            .respond_with(ok(empty).insert_header("x-total-count", "0"))
            .mount(&server)
            .await;
        Self {
            server,
            stage,
            limited,
            push_reads,
            transient,
            subject,
        }
    }

    fn config(&self, kind: &str, instance: &str) -> String {
        format!(
            r#"
[[providers]]
key = "{instance}"
kind = "{kind}"
api_base = "{}/"
poll_interval_seconds = 1
token_env = "PROVIDER_E2E_TOKEN"
[[providers.repositories]]
path = "team/project"
"#,
            self.server.uri()
        )
    }

    fn set(&self, stage: usize) {
        self.stage.store(stage, Ordering::SeqCst);
    }
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

fn write_config(config: &Path, database: &Path, port: u16, providers: &str) {
    std::fs::write(
        config,
        format!(
            r#"
database = {database:?}
max_concurrent_refreshes = 5
[mqtt]
host = "127.0.0.1"
port = {port}
topic = "{TOPIC}"
client_id = "continuity-e2e"
[http]
enabled = false
bind = "127.0.0.1:1"

{providers}
"#
        ),
    )
    .unwrap();
}

fn command(config: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dev-events-hosted-git-publisher"));
    command
        .arg("--config")
        .arg(config)
        .env("PROVIDER_E2E_TOKEN", "fixture-token");
    command
}

fn db(path: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
}

async fn until<T>(description: &str, mut poll: impl FnMut() -> Option<T>) -> T {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(result) = poll() {
                break result;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"))
}

fn state(database: &Path, kind: &str, instance: &str) -> Option<Value> {
    let state: String = db(database)
        .ok()?
        .query_row(
            "SELECT state_json FROM repo_state WHERE provider=?1 AND instance=?2 AND repo_id='42'",
            [kind, instance],
            |row| row.get(0),
        )
        .ok()?;
    Some(serde_json::from_str(&state).unwrap())
}

async fn baseline(database: &Path, kind: &str, instance: &str, strategy: &str) {
    until("repository baseline", || {
        let current = state(database, kind, instance)?;
        let push = &current["push"];
        (if strategy == "native" {
            push == "native"
        } else {
            push["refs"].is_object()
        } && !current["pulls"]["baseline"].is_null())
        .then_some(())
    })
    .await;
}

#[tokio::test]
async fn duplicate_canonical_alias_fails_at_startup() {
    let fixture = Fixture::new("github", "duplicate.example").await;
    let directory = tempdir().unwrap();
    let config = directory.path().join("publisher.toml");
    let providers = format!(
        "{}\n[[providers.repositories]]\npath = \"alias/project\"\n",
        fixture.config("github", "duplicate")
    );
    write_config(
        &config,
        &directory.path().join("publisher.sqlite"),
        1883,
        &providers,
    );
    let output = Process::spawn(command(&config).stderr(Stdio::piped()))
        .output_on_exit()
        .await;
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error
            .contains("canonical repository 42 is configured more than once in provider duplicate"),
        "{error}"
    );
}

#[tokio::test]
async fn all_providers_and_two_github_instances_poll_independently() {
    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let config = directory.path().join("publisher.toml");
    let database = directory.path().join("publisher.sqlite");
    let mut providers = String::new();
    let mut fixtures = Vec::new();
    for (kind, instance, host) in [
        ("github", "east", "github-east.example"),
        ("github", "west", "github-west.example"),
        ("gitlab", "gitlab", "gitlab.example"),
        ("codeberg", "codeberg", "codeberg.example"),
        ("bitbucket", "bitbucket", "bitbucket.example"),
    ] {
        let fixture = Fixture::new(kind, host).await;
        if kind == "github" {
            Mock::given(path("/repos/team/project/pulls"))
                .and(query_param("state", "all"))
                .respond_with({
                    let stage = fixture.stage.clone();
                    let subject = fixture.subject.clone();
                    let host = host.to_owned();
                    let timestamp = std::sync::OnceLock::new();
                    move |_: &Request| {
                        if stage.load(Ordering::SeqCst) == 0 {
                            return ok(json!([]));
                        }
                        let mut request = pull(1, "open", "head", timestamp.get_or_init(now));
                        request["head"]["ref"] = json!(host);
                        request["base"]["repo"]["html_url"] = json!(subject);
                        ok(json!([request]))
                    }
                })
                .with_priority(1)
                .mount(&fixture.server)
                .await;
            Mock::given(path("/repos/team/project/issues/1/timeline"))
                .respond_with(ok(json!([])))
                .mount(&fixture.server)
                .await;
        }
        providers.push_str(&fixture.config(kind, instance));
        fixtures.push((kind, instance, host, fixture));
    }
    write_config(&config, &database, port, &providers);
    let mut publisher = Process::spawn(&mut command(&config));
    for (kind, instance, _, _) in &fixtures {
        baseline(
            &database,
            kind,
            instance,
            if *kind == "bitbucket" {
                "refs"
            } else {
                "native"
            },
        )
        .await;
    }
    let mut events = Vec::new();
    for (_, _, _, fixture) in &fixtures {
        fixture.set(1);
    }
    let mut subjects = BTreeSet::new();
    let mut pull_sources = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for _ in 0..fixtures.len() + 2 {
        let event = subscriber.receive().await;
        let subject = event["subject"].as_str().unwrap().to_owned();
        let (kind, _, host, _) = fixtures
            .iter()
            .find(|(_, _, _, fixture)| fixture.subject == subject)
            .unwrap();
        assert_eq!(event["source"], format!("service/{kind}/{host}"));
        match event["type"].as_str().unwrap() {
            "devevents.vcs.pushed" => assert!(subjects.insert(subject)),
            "devevents.vcs.pullrequest.opened" => {
                assert_eq!(event["data"]["target_repo"], subject);
                assert_eq!(event["data"]["source_branch"], *host);
                assert!(pull_sources.insert(*host));
            }
            kind => panic!("unexpected event type {kind}"),
        }
        assert!(ids.insert(event["id"].as_str().unwrap().to_owned()));
        events.push(event);
    }

    assert_eq!(subjects.len(), fixtures.len());
    assert_eq!(
        pull_sources,
        ["github-east.example", "github-west.example"].into()
    );

    let failing = &fixtures[0].3;
    let healthy = &fixtures[1].3;
    let prior = state(&database, "github", "east").unwrap();
    failing.set(9);
    until("rate-limited response", || {
        (failing.limited.load(Ordering::SeqCst) > 0).then_some(())
    })
    .await;
    let failed_refresh_started = state(&database, "github", "east").unwrap();
    until("rate-limited refresh to finish and enter backoff", || {
        let current = state(&database, "github", "east")?;
        (current["pulls"]["last_complete_at"]
            != failed_refresh_started["pulls"]["last_complete_at"])
            .then_some(())
    })
    .await;
    healthy.set(2);
    let event = subscriber.receive().await;
    assert_eq!(event["subject"], healthy.subject);
    assert_eq!(
        state(&database, "github", "east").unwrap()["push_history"],
        prior["push_history"]
    );
    events.push(event);
    validate_contract(&events);
    subscriber.expect_quiet(Duration::from_millis(1200)).await;
    assert_eq!(failing.limited.load(Ordering::SeqCst), 1);
    publisher.terminate().await;
}

#[tokio::test]
async fn github_restriction_switches_to_a_silent_refs_baseline() {
    confirmed_restriction("github", BRANCHES, "sha").await;
}

#[tokio::test]
async fn gitlab_restriction_switches_to_a_silent_refs_baseline() {
    confirmed_restriction("gitlab", "/projects/42/repository/branches", "id").await;
}

async fn confirmed_restriction(kind: &str, branches: &'static str, commit_field: &'static str) {
    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let fixture = Fixture::new(kind, "fallback.example").await;
    Mock::given(path(branches))
        .respond_with({
            let stage = fixture.stage.clone();
            move |_: &Request| {
                ok(json!([{
                    "name":"main","commit":{commit_field:format!("head-{}", stage.load(Ordering::SeqCst))}
                }]))
            }
        })
        .mount(&fixture.server)
        .await;
    if kind == "gitlab" {
        Mock::given(path("/projects/42/repository/tags"))
            .and(header("private-token", "fixture-token"))
            .respond_with(ok(json!([])))
            .mount(&fixture.server)
            .await;
    }
    let config = directory.path().join("publisher.toml");
    let database = directory.path().join("publisher.sqlite");
    write_config(&config, &database, port, &fixture.config(kind, "test"));
    let mut publisher = Process::spawn(&mut command(&config));
    baseline(&database, kind, "test", "native").await;
    let initial = state(&database, kind, "test").unwrap();
    fixture.set(8);
    until("transient failure response", || {
        (fixture.transient.load(Ordering::SeqCst) > 0).then_some(())
    })
    .await;
    let transient_in_progress = state(&database, kind, "test").unwrap();
    let current = until("transient failure refresh to finish", || {
        let current = state(&database, kind, "test")?;
        (current["pulls"]["last_complete_at"] != transient_in_progress["pulls"]["last_complete_at"])
            .then_some(current)
    })
    .await;
    subscriber.expect_quiet(Duration::from_millis(250)).await;
    assert_eq!(current["push"], "native");
    assert_eq!(current["push_history"], initial["push_history"]);

    fixture.set(3);
    baseline(&database, kind, "test", "refs").await;
    assert_eq!(
        state(&database, kind, "test").unwrap()["push"]["refs"]["refs/heads/main"],
        "head-3"
    );
    subscriber.expect_quiet(Duration::from_millis(250)).await;
    fixture.set(4);
    let event = subscriber.receive().await;
    assert_eq!(event["type"], "devevents.vcs.pushed");
    assert_eq!(event["subject"], fixture.subject);
    validate_contract(&[event]);
    subscriber.expect_quiet(Duration::from_millis(1200)).await;
    publisher.terminate().await;
}

#[tokio::test]
async fn broker_and_publisher_restart_preserve_pending_bytes_and_catch_up() {
    let directory = tempdir().unwrap();
    let (mut broker, port) = mqtt_broker(&directory).await;
    let github = Fixture::new("github", "restart.example").await;
    let bitbucket = Fixture::new("bitbucket", "snapshot.example").await;
    let config = directory.path().join("publisher.toml");
    let database = directory.path().join("publisher.sqlite");
    write_config(
        &config,
        &database,
        port,
        &format!(
            "{}{}",
            github.config("github", "test"),
            bitbucket.config("bitbucket", "snapshot")
        ),
    );
    let mut publisher = Process::spawn(&mut command(&config));
    baseline(&database, "github", "test", "native").await;
    baseline(&database, "bitbucket", "snapshot", "refs").await;
    broker.terminate().await;
    github.set(1);
    let (id, topic, bytes): (String, String, Vec<u8>) = until("persisted MQTT event", || {
        db(&database)
            .ok()?
            .query_row("SELECT event_id, topic, payload FROM outbox", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .ok()
    })
    .await;
    let pending: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(pending["id"], id);
    assert_eq!(topic, TOPIC);
    assert!(OffsetDateTime::parse(pending["time"].as_str().unwrap(), &Rfc3339).is_ok());

    publisher.terminate().await;
    github.set(2);
    bitbucket.set(1);
    let _broker = support::start_broker(&directory, port).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let mut publisher = Process::spawn(&mut command(&config));
    assert_eq!(subscriber.receive_bytes().await, bytes);
    let mut subjects = BTreeSet::new();
    let mut events = vec![pending];
    for _ in 0..2 {
        let event = subscriber.receive().await;
        assert_eq!(event["type"], "devevents.vcs.pushed");
        assert_ne!(event["id"], id);
        assert!(subjects.insert(event["subject"].as_str().unwrap().to_owned()));
        events.push(event);
    }
    assert_eq!(
        subjects,
        [github.subject.clone(), bitbucket.subject.clone()].into()
    );
    until("outbox ACK and deletion", || {
        let remaining = db(&database)
            .ok()?
            .query_row("SELECT count(*) FROM outbox", [], |row| {
                row.get::<_, i64>(0)
            })
            .ok()?;
        (remaining == 0).then_some(())
    })
    .await;
    for (provider, instance, fixture) in [
        ("github", "test", &github),
        ("bitbucket", "snapshot", &bitbucket),
    ] {
        let first_complete =
            state(&database, provider, instance).unwrap()["pulls"]["last_complete_at"].clone();
        let first_reads = fixture.push_reads.load(Ordering::SeqCst);
        until(
            "another completed overlapping refresh after restart",
            || {
                let current = state(&database, provider, instance)?;
                (current["pulls"]["last_complete_at"] != first_complete
                    && fixture.push_reads.load(Ordering::SeqCst) > first_reads)
                    .then_some(())
            },
        )
        .await;
    }
    validate_contract(&events);
    subscriber.expect_quiet(Duration::from_millis(1400)).await;
    publisher.terminate().await;
}

#[tokio::test]
async fn pull_request_privacy_opt_outs_preserve_the_mqtt_schema() {
    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let server = MockServer::start().await;
    let stage = Arc::new(AtomicUsize::new(0));
    github_fixture(&server, stage.clone()).await;
    let config = directory.path().join("publisher.toml");
    let database = directory.path().join("publisher.sqlite");
    let providers = format!(
        r#"
[[providers]]
key = "test"
kind = "github"
api_base = "{}/"
poll_interval_seconds = 1
token_env = "GITHUB_E2E_TOKEN"
[[providers.repositories]]
path = "alias/project"
omit_subject = true
omit_pr_fields = ["source_repo", "source_branch", "target_repo"]
"#,
        server.uri()
    );
    write_config(&config, &database, port, &providers);
    let mut publisher = Process::spawn(command(&config).env("GITHUB_E2E_TOKEN", "example-token"));
    baseline(&database, "github", "test", "native").await;
    stage.store(1, Ordering::SeqCst);
    let event = subscriber.receive().await;
    assert_eq!(event["type"], "devevents.vcs.pullrequest.opened");
    assert!(!event.as_object().unwrap().contains_key("subject"));
    assert_eq!(event["data"], json!({"target_branch":"main"}));
    validate_contract(&[event]);
    publisher.terminate().await;
}
