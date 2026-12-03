use super::*;

const WEB: &str = "https://codeberg.example/team/project";

#[tokio::test]
async fn codeberg_polling() {
    let server = MockServer::start().await;
    let stage = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/repos/alias/project"))
        .and(header("authorization", "token fixture-token"))
        .respond_with(ok(
            json!({"id":42,"full_name":"team/project","html_url":WEB}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/user"))
        .and(header("authorization", "token fixture-token"))
        .respond_with(ok(json!({"is_admin":true})))
        .expect(1)
        .mount(&server)
        .await;
    let feeds = "/repos/team/project/activities/feeds";
    Mock::given(path(feeds))
        .and(query_param("page", "2"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| {
                if stage.load(Ordering::SeqCst) == 2 {
                    ResponseTemplate::new(500)
                } else {
                    ok(json!([activity(
                        20,
                        "commit_repo",
                        "refs/heads/main",
                        "2019-01-01T00:00:00Z"
                    )]))
                    .insert_header("x-total-count", "3")
                }
            }
        })
        .mount(&server)
        .await;
    Mock::given(path(feeds))
        .and(query_param("page", "1"))
        .and(query_param("limit", "50"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| {
                let mut activities = vec![activity(21, "commit_repo", "refs/heads/main", OLD)];
                if stage.load(Ordering::SeqCst) >= 2 {
                    activities.insert(0, activity(22, "push_tag", "refs/tags/v1", &now()));
                } else {
                    activities.insert(0, activity(23, "comment_pull", "", OLD));
                }
                ok(json!(activities))
                    .insert_header("x-total-count", "3")
                    .insert_header("Link", format!("<{feeds}?page=2&limit=50>; rel=next"))
            }
        })
        .mount(&server)
        .await;

    Mock::given(path("/repos/team/project/pulls"))
        .and(query_param("sort", "recentupdate"))
        .respond_with({
            let stage = stage.clone();
            move |request: &Request| {
                let s = stage.load(Ordering::SeqCst);
                let mut pulls = vec![
                    pull(1, "open", false, if s >= 2 { "b" } else { "a" }),
                    pull(3, if s >= 2 { "closed" } else { "open" }, false, "a"),
                ];
                if s >= 1 {
                    pulls.push(pull(2, if s >= 2 { "closed" } else { "open" }, s >= 2, "a"));
                }
                if request
                    .url
                    .query_pairs()
                    .any(|(name, value)| name == "state" && value == "open")
                {
                    pulls.retain(|pull| pull["state"] == "open");
                }
                let count = pulls.len().to_string();
                ok(json!(pulls)).insert_header("x-total-count", count)
            }
        })
        .mount(&server)
        .await;
    for (id, kind) in [(1, None), (2, Some("merge_pull")), (3, Some("close"))] {
        Mock::given(path(format!("/repos/team/project/issues/{id}/timeline")))
            .respond_with({
                let stage = stage.clone();
                move |request: &Request| {
                    assert!(request.url.query_pairs().any(|(key, _)| key == "since"));
                    if let Some(kind) = kind
                        && stage.load(Ordering::SeqCst) >= 2
                    {
                        ok(json!([{"id": id * 100, "type": kind, "created_at":now()}]))
                            .insert_header("x-total-count", "1")
                    } else {
                        ok(Value::Null).insert_header("x-total-count", "0")
                    }
                }
            })
            .mount(&server)
            .await;
    }
    run_provider_scenario(
        &server,
        stage,
        "codeberg",
        ("alias/project", "42"),
        ("native", WEB, "service/codeberg/codeberg.example"),
    )
    .await;
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

fn activity(id: u64, action: &str, reference: &str, created: &str) -> Value {
    let content = if action == "commit_repo" {
        r#"{"HeadCommit":{"Sha1":"abc"},"Commits":[]}"#
    } else {
        ""
    };
    json!({"id":id,"op_type":action,"ref_name":reference,"created":created,"content":content})
}

fn pull(number: u64, state: &str, merged: bool, sha: &str) -> Value {
    json!({"number":number,"state":state,"merged":merged,"merge_commit_sha":"merge",
        "head":{"ref":"topic","sha":sha,"repo":{"html_url":"https://codeberg.example/fork/project"}},
        "base":{"ref":"main","sha":"unrelated","repo":{"html_url":WEB}},
        "html_url":format!("{WEB}/pulls/{number}"),
        "created_at":if number == 2 {now()} else {OLD.into()},"updated_at":now()})
}

fn codeberg_adapter(
    server: &MockServer,
    authenticated: bool,
) -> dev_events_hosted_git_publisher::providers::codeberg::Codeberg {
    use dev_events_hosted_git_publisher::{config::Config, providers::codeberg::Codeberg};
    let config = include_str!("../../config.example.toml")
        .replace("kind = \"github\"", "kind = \"codeberg\"")
        .replace("https://api.github.com/", &server.uri())
        .replace("github/rest-api-description", "team/project");
    let config = if authenticated {
        config.replace("# token_env", "token_env")
    } else {
        config
    };
    let config = Config::parse(&config, |_| Some("fixture-token".into())).unwrap();
    Codeberg::new(&config.providers[0]).unwrap()
}

async fn mock_repository_and_refs(server: &MockServer, ref_reads: u64) {
    Mock::given(path("/repos/team/project"))
        .respond_with(ok(
            json!({"id":42,"full_name":"team/project","html_url":WEB}),
        ))
        .mount(server)
        .await;
    Mock::given(path("/repos/team/project/git/refs"))
        .respond_with(ok(json!([
            {"ref":"refs/heads/main","object":{"sha":"head","type":"commit"}},
            {"ref":"refs/tags/v1","object":{"sha":"tag-object","type":"tag"}},
            {"ref":"refs/notes/review","object":{"sha":"note","type":"commit"}}
        ])))
        .expect(ref_reads)
        .mount(server)
        .await;
}

#[tokio::test]
async fn codeberg_uses_refs_without_confirmed_activity_visibility() {
    use dev_events_hosted_git_publisher::{
        domain::{PushObservation, PushState, RepoState},
        providers::Adapter,
        reconcile::reconcile,
    };

    for authenticated in [false, true] {
        let server = MockServer::start().await;
        mock_repository_and_refs(&server, 2).await;
        Mock::given(path("/user"))
            .respond_with(ok(json!({"is_admin":false})))
            .expect(u64::from(authenticated))
            .mount(&server)
            .await;
        Mock::given(path("/repos/team/project/activities/feeds"))
            .respond_with(ok(json!([])))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(path("/repos/team/project/pulls"))
            .respond_with(ok(json!([])))
            .mount(&server)
            .await;

        let adapter = codeberg_adapter(&server, authenticated);
        let repo = adapter.resolve("team/project").await.unwrap();
        let default = RepoState::default();
        let refresh = adapter.refresh(&repo, &default).await;
        let Ok(PushObservation::Refs(refs)) = &refresh.pushes else {
            panic!("expected a complete ref snapshot: {:?}", refresh.pushes);
        };
        assert_eq!(
            refs,
            &[
                ("refs/heads/main".into(), "head".into()),
                ("refs/tags/v1".into(), "tag-object".into())
            ]
            .into()
        );
        let prior = reconcile(&default, refresh.observation()).next_state;
        assert!(matches!(prior.push, Some(PushState::Refs(_))));
        assert!(matches!(
            adapter.refresh(&repo, &prior).await.pushes,
            Ok(PushObservation::Refs(_))
        ));
    }
}

#[tokio::test]
async fn codeberg_established_refs_survive_optional_feed_failure() {
    use dev_events_hosted_git_publisher::{
        domain::{PushObservation, PushState, RepoState},
        providers::Adapter,
    };

    let server = MockServer::start().await;
    mock_repository_and_refs(&server, 1).await;
    Mock::given(path("/user"))
        .respond_with(ok(json!({"is_admin":true})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/repos/team/project/activities/feeds"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/repos/team/project/pulls"))
        .respond_with(ok(json!([])))
        .mount(&server)
        .await;

    let adapter = codeberg_adapter(&server, true);
    let repo = adapter.resolve("team/project").await.unwrap();
    let prior = RepoState {
        push: Some(PushState::Refs(Default::default())),
        ..RepoState::default()
    };
    assert!(matches!(
        adapter.refresh(&repo, &prior).await.pushes,
        Ok(PushObservation::Refs(_))
    ));
}

#[tokio::test]
async fn codeberg_timeline_permission_failure_only_falls_back_on_the_first_page() {
    use dev_events_hosted_git_publisher::{domain::RepoState, providers::Adapter};

    let server = MockServer::start().await;
    mock_repository_and_refs(&server, 3).await;
    Mock::given(path("/user"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/repos/team/project/pulls"))
        .respond_with(move |_: &Request| {
            ok(json!([pull(4, "open", false, "b")])).insert_header("x-total-count", "1")
        })
        .mount(&server)
        .await;
    let stage = Arc::new(AtomicUsize::new(0));
    let timeline = "/repos/team/project/issues/4/timeline";
    Mock::given(path(timeline))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path(timeline))
        .and(query_param("page", "1"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| match stage.load(Ordering::SeqCst) {
                0 => ResponseTemplate::new(403),
                1 => ResponseTemplate::new(403).insert_header("Retry-After", "3"),
                _ => ok(json!([{"id":300,"type":"comment","created_at":now()}]))
                    .insert_header("x-total-count", "2"),
            }
        })
        .mount(&server)
        .await;

    let adapter = codeberg_adapter(&server, true);
    let repo = adapter.resolve("team/project").await.unwrap();
    let mut prior = RepoState::default();
    prior.pulls.baseline = Some(OffsetDateTime::now_utc() - time::Duration::minutes(1));
    let pulls = adapter.refresh(&repo, &prior).await.pulls.unwrap();
    assert_eq!(pulls.snapshot["4"].pr.head.as_deref(), Some("b"));
    for n in [1, 2] {
        stage.store(n, Ordering::SeqCst);
        assert!(adapter.refresh(&repo, &prior).await.pulls.is_err());
    }
}

#[tokio::test]
async fn codeberg_established_refs_propagate_probe_throttling() {
    use dev_events_hosted_git_publisher::{
        domain::{PushState, RepoState},
        providers::{Adapter, http::Error},
    };

    for (probe, status, retry_after) in [
        ("/user", 429, None),
        ("/repos/team/project/activities/feeds", 503, Some("25")),
    ] {
        let server = MockServer::start().await;
        mock_repository_and_refs(&server, 0).await;
        if probe != "/user" {
            Mock::given(path("/user"))
                .respond_with(ok(json!({"is_admin": true})))
                .mount(&server)
                .await;
        }
        let mut throttled = ResponseTemplate::new(status);
        if let Some(delay) = retry_after {
            throttled = throttled.insert_header("Retry-After", delay);
        }
        Mock::given(path(probe))
            .respond_with(throttled)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/repos/team/project/pulls"))
            .respond_with(ok(json!([])))
            .mount(&server)
            .await;

        let adapter = codeberg_adapter(&server, true);
        let repo = adapter.resolve("team/project").await.unwrap();
        let prior = RepoState {
            push: Some(PushState::Refs(Default::default())),
            ..RepoState::default()
        };
        let refresh = adapter.refresh(&repo, &prior).await;
        assert!(refresh.pulls.is_ok());
        let Err(Error::Retryable {
            status: Some(actual),
            retry_after: delay,
            ..
        }) = refresh.pushes
        else {
            panic!("expected throttling error, got {:?}", refresh.pushes);
        };
        assert_eq!(actual.as_u16(), status);
        assert_eq!(delay, retry_after.map(|_| Duration::from_secs(25)));
    }
}
