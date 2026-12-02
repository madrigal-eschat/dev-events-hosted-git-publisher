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
    json!({"id":id,"op_type":action,"ref_name":reference,"created":created})
}

fn pull(number: u64, state: &str, merged: bool, sha: &str) -> Value {
    json!({"number":number,"state":state,"merged":merged,"merge_commit_sha":"merge",
        "head":{"ref":"topic","sha":sha,"repo":{"html_url":"https://codeberg.example/fork/project"}},
        "base":{"ref":"main","sha":"unrelated","repo":{"html_url":WEB}},
        "html_url":format!("{WEB}/pulls/{number}"),
        "created_at":if number == 2 {now()} else {OLD.into()},"updated_at":now()})
}

#[tokio::test]
async fn codeberg_uses_complete_refs_only_when_activity_is_unavailable() {
    use dev_events_hosted_git_publisher::{
        config::Config,
        domain::{PushObservation, PushState, RepoState},
        providers::{Adapter, codeberg::Codeberg},
        reconcile::reconcile,
    };

    let server = MockServer::start().await;
    let calls = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/repos/team/project"))
        .respond_with(ok(
            json!({"id":42,"full_name":"team/project","html_url":WEB}),
        ))
        .mount(&server)
        .await;
    Mock::given(path("/repos/team/project/activities/feeds"))
        .respond_with({
            let calls = calls.clone();
            move |_: &Request| {
                ResponseTemplate::new(if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    404
                } else {
                    503
                })
            }
        })
        .mount(&server)
        .await;
    Mock::given(path("/repos/team/project/git/refs"))
        .respond_with(ok(json!([
            {"ref":"refs/heads/main","object":{"sha":"head","type":"commit"}},
            {"ref":"refs/tags/v1","object":{"sha":"tag-object","type":"tag"}},
            {"ref":"refs/notes/review","object":{"sha":"note","type":"commit"}}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/repos/team/project/pulls"))
        .respond_with(ok(json!([])))
        .mount(&server)
        .await;

    let config = include_str!("../../config.example.toml")
        .replace("kind = \"github\"", "kind = \"codeberg\"")
        .replace("https://api.github.com/", &server.uri())
        .replace("github/rest-api-description", "team/project");
    let config = Config::parse(&config, |_| None).unwrap();
    let adapter = Codeberg::new(&config.providers[0]).unwrap();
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
    let failed = adapter.refresh(&repo, &prior).await;
    assert!(failed.pushes.is_err());
    let later = reconcile(&prior, failed.observation()).next_state;
    assert_eq!(later.push, prior.push);
}
