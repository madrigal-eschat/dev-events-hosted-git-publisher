use super::*;
use reqwest::StatusCode;
use tokio::time::{sleep, timeout};

const SUBJECT: &str = "https://github.example/my-org/project";

#[derive(Clone, Copy)]
#[repr(usize)]
enum Listing {
    Empty,
    Discovered,
    Failed,
    Removed,
}

#[tokio::test]
async fn github_wildcard_updates_polling_and_webhook_membership() {
    let directory = tempdir().unwrap();
    let (_broker, port) = mqtt_broker(&directory).await;
    let mut subscriber = Subscriber::connect(port, TOPIC).await;
    let server = MockServer::start().await;
    let listing = Arc::new(AtomicUsize::new(Listing::Empty as usize));
    let empty_reads = Arc::new(AtomicUsize::new(0));
    let failed_reads = Arc::new(AtomicUsize::new(0));
    Mock::given(method("GET"))
        .and(path("/orgs/my-org/repos"))
        .and(header("authorization", "Bearer example-token"))
        .respond_with({
            let listing = listing.clone();
            let empty_reads = empty_reads.clone();
            let failed_reads = failed_reads.clone();
            move |_: &Request| match listing.load(Ordering::SeqCst) {
                stage if stage == Listing::Empty as usize => {
                    empty_reads.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(200).set_body_json(json!([]))
                }
                stage if stage == Listing::Discovered as usize => ResponseTemplate::new(200)
                    .set_body_json(json!([
                        {"id": 42, "full_name": "my-org/project", "html_url": SUBJECT}
                    ])),
                stage if stage == Listing::Failed as usize => {
                    failed_reads.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(500)
                }
                _ => ResponseTemplate::new(200).set_body_json(json!([])),
            }
        })
        .mount(&server)
        .await;

    let pushes = Arc::new(AtomicUsize::new(0));
    let activity_reads = Arc::new(AtomicUsize::new(0));
    let timestamps = Arc::new([(); 3].map(|_| std::sync::OnceLock::new()));
    Mock::given(method("GET"))
        .and(path("/repos/my-org/project/activity"))
        .respond_with({
            let pushes = pushes.clone();
            let activity_reads = activity_reads.clone();
            let baseline_timestamp = now();
            let timestamps = timestamps.clone();
            move |_: &Request| {
                activity_reads.fetch_add(1, Ordering::SeqCst);
                let mut activity = vec![json!({
                    "id": 80, "activity_type": "push", "timestamp": baseline_timestamp
                })];
                for (index, timestamp) in timestamps
                    .iter()
                    .take(pushes.load(Ordering::SeqCst))
                    .enumerate()
                {
                    activity.insert(
                        0,
                        json!({
                            "id": 81 + index, "activity_type": "push",
                            "timestamp": timestamp.get().unwrap()
                        }),
                    );
                }
                ResponseTemplate::new(200).set_body_json(activity)
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/my-org/project/pulls"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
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
client_id = "github-wildcard-e2e"
[http]
enabled = true
bind = "{bind}"
[[providers]]
key = "test"
kind = "github"
api_base = "{}/"
poll_interval_seconds = 1
token_env = "GITHUB_E2E_TOKEN"
webhook_secret_env = "GITHUB_E2E_SECRET"
[[providers.repositories]]
path = "my-org/*"
"#,
            server.uri()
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

    timeout(Duration::from_secs(10), async {
        while empty_reads.load(Ordering::SeqCst) < 2
            || tokio::net::TcpStream::connect(bind).await.is_err()
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the publisher should keep refreshing an initially empty organization");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let webhook_url = format!("http://{bind}/webhooks/test");
    let send_push = || async {
        client
            .post(&webhook_url)
            .header("x-github-event", "push")
            .header(
                "x-hub-signature-256",
                "sha256=2098dadba521742fcdd73e5c3d2ca46070a83d30110b6afc9dfbbae438030e51",
            )
            .body(r#"{"repository":{"id":42}}"#)
            .send()
            .await
            .unwrap()
            .status()
    };
    assert_eq!(send_push().await, StatusCode::NOT_FOUND);

    listing.store(Listing::Discovered as usize, Ordering::SeqCst);
    wait_for_baseline(&database, "github", "42", "native").await;
    assert_eq!(send_push().await, StatusCode::ACCEPTED);
    subscriber.expect_quiet(Duration::from_millis(250)).await;

    timestamps[0].set(now()).unwrap();
    pushes.store(1, Ordering::SeqCst);
    let first = subscriber.receive().await;

    listing.store(Listing::Failed as usize, Ordering::SeqCst);
    timeout(Duration::from_secs(10), async {
        while failed_reads.load(Ordering::SeqCst) < 2 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a failed listing should be retried");
    timestamps[1].set(now()).unwrap();
    pushes.store(2, Ordering::SeqCst);
    assert_eq!(send_push().await, StatusCode::ACCEPTED);
    let second = subscriber.receive().await;
    assert_ne!(first["id"], second["id"]);
    for event in [&first, &second] {
        assert_eq!(event["type"], "devevents.vcs.pushed");
        assert_eq!(event["subject"], SUBJECT);
        assert_eq!(event["source"], "service/github/github.example");
    }

    listing.store(Listing::Removed as usize, Ordering::SeqCst);
    timeout(Duration::from_secs(10), async {
        loop {
            let status = send_push().await;
            if status == StatusCode::NOT_FOUND {
                break;
            }
            assert_eq!(status, StatusCode::ACCEPTED);
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a successful empty listing should remove the webhook route");
    timestamps[2].set(now()).unwrap();
    pushes.store(3, Ordering::SeqCst);
    let reads_after_removal = activity_reads.load(Ordering::SeqCst);
    subscriber.expect_quiet(Duration::from_millis(1300)).await;
    assert_eq!(
        activity_reads.load(Ordering::SeqCst),
        reads_after_removal,
        "polling should stop after removal"
    );

    listing.store(Listing::Discovered as usize, Ordering::SeqCst);
    let third = subscriber.receive().await;
    assert_eq!(third["type"], "devevents.vcs.pushed");
    assert_eq!(third["subject"], SUBJECT);
    assert_ne!(third["id"], first["id"]);
    assert_ne!(third["id"], second["id"]);
    assert_eq!(send_push().await, StatusCode::ACCEPTED);
    validate_contract(&[first, second, third]);
    subscriber.expect_quiet(Duration::from_millis(250)).await;
    publisher.terminate().await;
}
