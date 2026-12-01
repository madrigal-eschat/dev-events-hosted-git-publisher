use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue};
use url::Url;
use wiremock::matchers::{header, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::http::{Error, Http, PageEnd, Pagination};

fn client(server: &MockServer) -> Http {
    let mut headers = HeaderMap::new();
    headers.insert("authorization", HeaderValue::from_static("Bearer secret"));
    Http::new(
        Url::parse(&format!("{}/api/", server.uri())).unwrap(),
        headers,
        Duration::from_secs(5),
    )
    .unwrap()
}

#[tokio::test]
async fn walks_link_pages_with_encoded_segments() {
    let server = MockServer::start().await;
    Mock::given(path("/api/projects/group%2Fsubgroup%2Frepo/events"))
        .and(header("authorization", "Bearer secret"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json([1])
                .insert_header("link", "<?page=2>; rel=next"),
        )
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/projects/group%2Fsubgroup%2Frepo/events"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json([2]))
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    let url = http
        .endpoint(&["projects", "group/subgroup/repo", "events"])
        .unwrap();
    let pages = http
        .pages::<u32>(url, Pagination::Link, |_| false)
        .await
        .unwrap();
    assert_eq!(pages.items, [1, 2]);
    assert_eq!(pages.end, PageEnd::Exhausted);
}

#[tokio::test]
async fn a_failed_second_page_returns_the_retry_error() {
    let server = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json([1])
                .insert_header("x-next-page", "2"),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/events"))
        .and(query_param("page", "2"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "17")
                .set_body_string("secret error response"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let http = client(&server);
    let result = http
        .pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::Gitlab,
            |_| false,
        )
        .await;
    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::Retryable { retry_after: Some(delay), .. } if delay == Duration::from_secs(17))
    );
    assert!(!format!("{error:?} {error}").contains("secret"));
}

#[tokio::test]
async fn repeated_next_is_incomplete() {
    let server = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"values": [1], "next": "/api/events"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let http = client(&server);
    assert!(
        http.pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::BodyNext { items: "values" },
            |_| false
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn no_request_leaves_the_api_base() {
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    for next in [
        format!("{}/api/events", other.uri()),
        "/api-elsewhere/events".into(),
    ] {
        Mock::given(path("/api/events"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json([1])
                    .insert_header("link", format!("<{next}>; rel=next").as_str()),
            )
            .expect(1)
            .mount(&server)
            .await;
        let http = client(&server);
        assert!(
            http.pages::<u32>(
                http.endpoint(&["events"]).unwrap(),
                Pagination::Link,
                |_| false
            )
            .await
            .is_err()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        server.reset().await;
    }
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn numbered_pages_continue_past_short_pages_and_finish_on_empty_page() {
    let server = MockServer::start().await;
    for (number, body) in [("1", vec![1]), ("2", vec![2]), ("3", vec![])] {
        Mock::given(path("/api/events"))
            .and(query_param("page", number))
            .and(query_param("per_page", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
    }
    let http = client(&server);
    let pages = http
        .pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::Page { per_page: 100 },
            |_| false,
        )
        .await
        .unwrap();
    assert_eq!(pages.items, [1, 2]);
    assert_eq!(pages.end, PageEnd::Exhausted);
}

#[tokio::test]
async fn overlap_stops_before_fetching_a_continuation() {
    let server = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"values": [1, 2], "next": "?page=2"})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    let pages = http
        .pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::BodyNext { items: "values" },
            |page| page.contains(&2),
        )
        .await
        .unwrap();
    assert_eq!(pages.items, [1, 2]);
    assert_eq!(pages.end, PageEnd::Overlap);
}

#[tokio::test]
async fn rejects_redirects_without_following_them() {
    let server = MockServer::start().await;
    let redirected = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("location", redirected.uri().as_str()),
        )
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    let error = http
        .get::<Vec<u32>>(http.endpoint(&["events"]).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Permanent { status: Some(status), .. } if status == 302));
    assert!(redirected.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn uses_http_dates_and_epoch_rate_limits() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let server = MockServer::start().await;
    let future = SystemTime::now() + Duration::from_secs(60);

    Mock::given(path("/api/primary"))
        .respond_with(
            ResponseTemplate::new(403)
                .insert_header("x-ratelimit-remaining", "0")
                .insert_header(
                    "x-ratelimit-reset",
                    future
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        .to_string()
                        .as_str(),
                ),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/secondary"))
        .respond_with(
            ResponseTemplate::new(503)
                .insert_header("retry-after", httpdate::fmt_http_date(future).as_str()),
        )
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    for endpoint in ["primary", "secondary"] {
        let error = http
            .get::<Vec<u32>>(http.endpoint(&[endpoint]).unwrap())
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::Retryable { retry_after: Some(delay), .. }
            if (Duration::from_secs(55)..=Duration::from_secs(60)).contains(&delay))
        );
    }
}

#[tokio::test]
async fn malformed_second_page_returns_an_error() {
    let server = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"values": [1], "next": "?page=2"})),
        )
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/events"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"invalid": []})))
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    let error = http
        .pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::BodyNext { items: "values" },
            |_| false,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Permanent { .. }));
}

#[tokio::test]
async fn uses_explicit_page_count_headers() {
    let server = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json([1])
                .insert_header("x-page", "1")
                .insert_header("x-total-pages", "2"),
        )
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/events"))
        .and(query_param("page", "2"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json([2])
                .insert_header("x-page", "2")
                .insert_header("x-total-pages", "2"),
        )
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    let pages = http
        .pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::Gitlab,
            |_| false,
        )
        .await
        .unwrap();
    assert_eq!(pages.items, [1, 2]);
    assert_eq!(pages.end, PageEnd::Exhausted);
}

#[tokio::test]
async fn link_title_does_not_supply_a_continuation_relation() {
    let server = MockServer::start().await;
    Mock::given(path("/api/events"))
        .respond_with(ResponseTemplate::new(200).set_body_json([1]).insert_header(
            "link",
            r#"<?page=2>; rel=prev; title="For example; rel=next""#,
        ))
        .expect(1)
        .mount(&server)
        .await;

    let http = client(&server);
    let pages = http
        .pages::<u32>(
            http.endpoint(&["events"]).unwrap(),
            Pagination::Link,
            |_| false,
        )
        .await
        .unwrap();
    assert_eq!(pages.items, [1]);
    assert_eq!(pages.end, PageEnd::Exhausted);
}

#[tokio::test]
async fn rejects_inconsistent_numbered_page_headers_before_requesting_another_page() {
    let server = MockServer::start().await;
    for (requested, current, next, total) in [
        ("1", "1", "3", "3"),
        ("3", "3", "2", "4"),
        ("1", "2", "3", "3"),
        ("1", "1", "2", "1"),
        ("1", "1", "", "2"),
        ("2", "2", "", "1"),
    ] {
        Mock::given(path("/api/events"))
            .and(query_param("page", requested))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json([1])
                    .insert_header("x-page", current)
                    .insert_header("x-next-page", next)
                    .insert_header("x-total-pages", total),
            )
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        let http = client(&server);
        let mut url = http.endpoint(&["events"]).unwrap();
        url.query_pairs_mut().append_pair("page", requested);
        let result = http.pages::<u32>(url, Pagination::Gitlab, |_| false).await;
        assert!(matches!(result, Err(Error::Permanent { .. })));
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            1,
            "requested={requested}, current={current}, next={next}, total={total}",
        );
        server.reset().await;
    }
}

#[tokio::test]
async fn malformed_link_relation_does_not_signal_history_exhaustion() {
    let server = MockServer::start().await;
    for relation in ["rel", "rel=", r#"rel="""#, r#"rel=" ""#, "rel==next"] {
        Mock::given(path("/api/events"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json([1])
                    .insert_header("link", format!("<?page=2>; {relation}").as_str()),
            )
            .expect(1)
            .mount(&server)
            .await;
        let http = client(&server);
        let url = http.endpoint(&["events"]).unwrap();
        let result = http.pages::<u32>(url, Pagination::Link, |_| false).await;
        assert!(
            matches!(result, Err(Error::Permanent { .. })),
            "accepted invalid relation {relation}",
        );
        server.reset().await;
    }
}
