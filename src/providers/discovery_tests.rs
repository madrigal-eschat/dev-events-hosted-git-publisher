use serde_json::{Value, json};
use url::Url;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::config::ProviderConfig;
use crate::domain::Provider;

use super::{Adapter, bitbucket::Bitbucket, codeberg::Codeberg, github::Github, gitlab::Gitlab};

struct Listing {
    provider: Provider,
    namespace: &'static str,
    endpoint: &'static str,
    route: &'static str,
    id: &'static str,
    first: ResponseTemplate,
    second: Value,
    first_page: (&'static str, &'static str),
    next_page: (&'static str, &'static str),
}

impl Listing {
    async fn check(self, second_status: u16) {
        let server = MockServer::start().await;
        let config = ProviderConfig {
            key: "test-instance".into(),
            kind: self.provider,
            api_base: Url::parse(&format!("{}/api/", server.uri())).unwrap(),
            poll_interval_seconds: 60,
            token: None,
            webhook_secret: None,
            repositories: vec![],
        };
        let adapter: Box<dyn Adapter> = match self.provider {
            Provider::Github => Box::new(Github::new(&config).unwrap()),
            Provider::Gitlab => Box::new(Gitlab::new(&config).unwrap()),
            Provider::Bitbucket => Box::new(Bitbucket::new(&config).unwrap()),
            Provider::Codeberg => Box::new(Codeberg::new(&config).unwrap()),
        };
        let mut initial = Mock::given(method("GET"))
            .and(path(self.endpoint))
            .and(query_param(self.first_page.0, self.first_page.1));
        let mut continuation = Mock::given(method("GET"))
            .and(path(self.endpoint))
            .and(query_param(self.next_page.0, self.next_page.1));
        if self.provider == Provider::Gitlab {
            initial = initial
                .and(query_param("include_subgroups", "true"))
                .and(query_param("with_shared", "false"));
            continuation = continuation
                .and(query_param("include_subgroups", "true"))
                .and(query_param("with_shared", "false"));
        }
        initial
            .respond_with(self.first)
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        let mut second_response = ResponseTemplate::new(second_status).set_body_json(self.second);
        if self.provider == Provider::Codeberg {
            second_response = second_response.insert_header("x-total-count", "2");
        }
        continuation
            .respond_with(second_response)
            .expect(1)
            .mount(&server)
            .await;

        let result = adapter.discover(self.namespace).await;
        if second_status == 429 {
            assert!(matches!(
                result,
                Err(super::http::Error::Retryable {
                    status: Some(reqwest::StatusCode::TOO_MANY_REQUESTS),
                    ..
                })
            ));
            return;
        }
        let repos = result.unwrap();
        assert_eq!(repos.len(), 2);
        let second = &repos[1];
        assert_eq!(second.key().provider, self.provider);
        assert_eq!(second.key().instance, "test-instance");
        assert_eq!(second.key().id, self.id);
        assert_eq!(second.path(), self.route);
        assert_eq!(second.web_url().as_str(), "https://forge.example/Org/Two");
    }
}

fn repository(id: u64, name: &str) -> Value {
    json!({"id": id, "full_name": format!("Org/{name}"), "html_url": format!("https://forge.example/Org/{name}")})
}

fn github_listing() -> Listing {
    Listing {
        provider: Provider::Github,
        namespace: "org",
        endpoint: "/api/orgs/org/repos",
        route: "Org/Two",
        id: "2",
        first: ResponseTemplate::new(200)
            .set_body_json(json!([repository(1, "One")]))
            .insert_header("link", "<?page=2>; rel=next"),
        second: json!([repository(2, "Two")]),
        first_page: ("per_page", "100"),
        next_page: ("page", "2"),
    }
}

#[tokio::test]
async fn github_discovers_organisation_repositories() {
    github_listing().check(200).await;
}

#[tokio::test]
async fn discovery_returns_error_when_a_continuation_fails() {
    github_listing().check(429).await;
}

#[tokio::test]
async fn gitlab_discovers_nested_group_projects() {
    Listing {
        provider: Provider::Gitlab,
        namespace: "parent/child",
        endpoint: "/api/groups/parent%2Fchild/projects",
        route: "2",
        id: "2",
        first: ResponseTemplate::new(200)
            .set_body_json(json!([{"id": 1, "web_url": "https://forge.example/Org/One", "path_with_namespace": "Org/One"}]))
            .insert_header("x-next-page", "2"),
        second: json!([{"id": 2, "web_url": "https://forge.example/Org/Two", "path_with_namespace": "Org/Two"}]),
        first_page: ("per_page", "100"),
        next_page: ("page", "2"),
    }
    .check(200)
    .await;
}

#[tokio::test]
async fn bitbucket_discovers_workspace_repositories() {
    Listing {
        provider: Provider::Bitbucket,
        namespace: "org",
        endpoint: "/api/repositories/org",
        route: "Org/Two",
        id: "{2}",
        first: ResponseTemplate::new(200).set_body_json(json!({
            "values": [{"uuid": "{1}", "full_name": "Org/One", "links": {"html": {"href": "https://forge.example/Org/One"}}}],
            "next": "?page=2"
        })),
        second: json!({
            "values": [{"uuid": "{2}", "full_name": "Org/Two", "links": {"html": {"href": "https://forge.example/Org/Two"}}}]
        }),
        first_page: ("pagelen", "100"),
        next_page: ("page", "2"),
    }.check(200).await;
}

#[tokio::test]
async fn codeberg_discovers_organisation_repositories() {
    Listing {
        provider: Provider::Codeberg,
        namespace: "org",
        endpoint: "/api/orgs/org/repos",
        route: "Org/Two",
        id: "2",
        first: ResponseTemplate::new(200)
            .set_body_json(json!([repository(1, "One")]))
            .insert_header("x-total-count", "2"),
        second: json!([repository(2, "Two")]),
        first_page: ("page", "1"),
        next_page: ("page", "2"),
    }
    .check(200)
    .await;
}
