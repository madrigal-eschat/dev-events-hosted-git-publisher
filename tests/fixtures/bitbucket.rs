use super::*;

const WEB: &str = "https://bitbucket.example/team/project";
const ID: &str = "{379ef2fa-52d3-4b29-970f-472d3eaa7084}";

#[tokio::test]
async fn bitbucket_polling() {
    let server = MockServer::start().await;
    let stage = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/repositories/alias/project"))
        .and(header("authorization", "Bearer fixture-token"))
        .respond_with(ok(
            json!({"uuid":ID,"full_name":"team/project","links":{"html":{"href":WEB}}}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let refs = "/repositories/team/project/refs";
    Mock::given(path(refs)).and(query_param("page", "2"))
        .respond_with({
            let stage = stage.clone();
            move |_: &Request| match stage.load(Ordering::SeqCst) {
                2 => ResponseTemplate::new(500),
                n => ok(json!({"values":[{"type":"tag","name":"v1","target":{"hash": if n > 2 {"new"} else {"old"}}}]})),
            }
        }).mount(&server).await;
    Mock::given(path(refs))
        .respond_with(ok(json!({"values":[{"type":"branch","name":"main","target":{"hash":"base"}}],"next":format!("{}{}?page=2",server.uri(),refs)})))
        .mount(&server).await;
    Mock::given(path("/repositories/team/project/pullrequests"))
        .respond_with({
            let stage = stage.clone();
            move |request: &Request| {
                let s = stage.load(Ordering::SeqCst);
                let states: Vec<_> = request
                    .url
                    .query_pairs()
                    .filter(|(name, _)| name == "state")
                    .map(|(_, value)| value)
                    .collect();
                assert!(states.iter().any(|state| state == "OPEN"));
                if s > 0 {
                    assert!(states.iter().any(|state| state == "MERGED"));
                    assert!(states.iter().any(|state| state == "DECLINED"));
                }
                let mut pulls = vec![
                    pull(1, "OPEN", if s >= 2 { "b" } else { "a" }),
                    pull(3, if s >= 2 { "DECLINED" } else { "OPEN" }, "a"),
                ];
                if s >= 1 {
                    pulls.push(pull(2, if s >= 2 { "MERGED" } else { "OPEN" }, "a"));
                }
                ok(json!({"values":pulls}))
            }
        })
        .mount(&server)
        .await;
    run_provider_scenario(
        &server,
        stage,
        "bitbucket",
        ("alias/project", ID),
        ("refs", WEB, "service/bitbucket/bitbucket.example"),
    )
    .await;
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

fn pull(id: u64, state: &str, sha: &str) -> Value {
    json!({"id":id,"state":state,
        "source":{"branch":{"name":"topic"},"commit":{"hash":sha},"repository":{"links":{"html":{"href":"https://bitbucket.example/fork/project"}}}},
        "destination":{"branch":{"name":"main"},"commit":{"hash":"unrelated"},"repository":{"links":{"html":{"href":WEB}}}},
        "links":{"html":{"href":format!("{WEB}/pull-requests/{id}")}},
        "created_on":if id == 2 {now()} else {OLD.into()},"updated_on":now()})
}
