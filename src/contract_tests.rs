use crate::{
    config::{Config, PrField, RepositoryConfig},
    domain::{EventKind, PrFields, Provider},
    events::CloudEvent,
};
use serde_json::json;
use time::OffsetDateTime;
use url::Url;
use uuid::Uuid;

const EXAMPLE: &str = include_str!("../config.example.toml");

#[test]
fn loads_example_without_secrets() {
    let config = Config::parse(EXAMPLE, |_| None).unwrap();
    assert_eq!(config.max_concurrent_refreshes, 4);
    assert_eq!(
        config.mqtt.topic.for_host("github.com").unwrap(),
        "dev-events/github.com"
    );
    assert!(!config.http.enabled);
    assert_eq!(config.providers[0].kind, Provider::Github);
    assert_eq!(
        config.providers[0].repositories[0].path,
        "github/rest-api-description"
    );
}

#[test]
fn rejects_invalid_configuration() {
    for (from, to) in [
        (
            "max_concurrent_refreshes = 4",
            "max_concurrent_refreshes = 0",
        ),
        ("port = 1883", "port = 0"),
        ("poll_interval_seconds = 300", "poll_interval_seconds = 0"),
        ("github-public", "github/public"),
        (
            "https://api.github.com/",
            "https://user:password@api.github.com/",
        ),
        ("https://api.github.com/", "https://api.github.com/?x#y"),
        ("https://api.github.com/", "https://@api.github.com/"),
        ("https://api.github.com/", "https:api.github.com"),
        ("https://api.github.com/", "ftp://api.github.com/"),
        ("github/rest-api-description", " "),
        ("omit_pr_fields = []", "omit_pr_fields = ['title']"),
        ("omit_pr_fields = []", "typo = true"),
        (
            "omit_subject = false",
            "subject = 'https://example.com'\nomit_subject = true",
        ),
        ("omit_subject = false", "subject = 'file:///test'"),
        (
            "topic_prefix = \"dev-events\"",
            "topic_prefix = 'dev-events/#'",
        ),
        (
            "topic_prefix = \"dev-events\"",
            "topic_prefix = 'dev+events'",
        ),
        ("port = 1883", "port = 1883\nusername_env = 'TEST_USER'"),
    ] {
        let bad = EXAMPLE.replace(from, to);
        assert_ne!(EXAMPLE, bad, "{from}");
        assert!(
            Config::parse(&bad, |_| Some("test".into())).is_err(),
            "{to}"
        );
    }
    let topic = "é".repeat(32768);
    let oversized = EXAMPLE.replace(
        "topic_prefix = \"dev-events\"",
        &format!("topic_prefix = '{topic}'"),
    );
    assert!(Config::parse(&oversized, |_| None).is_err());
    let nul = EXAMPLE.replace(
        "topic_prefix = \"dev-events\"",
        r#"topic_prefix = "dev\u0000events""#,
    );
    assert!(Config::parse(&nul, |_| None).is_err());
    let (root, provider) = EXAMPLE.split_once("[[providers]]").unwrap();
    assert!(Config::parse(root, |_| None).is_err());
    let no_repo = EXAMPLE.split_once("[[providers.repositories]]").unwrap().0;
    assert!(Config::parse(no_repo, |_| None).is_err());
    let duplicate = format!("{EXAMPLE}\n[[providers]]{provider}");
    assert!(Config::parse(&duplicate, |_| None).is_err());
}

#[test]
fn resolves_secrets_by_environment_name_and_redacts_debug() {
    let input = EXAMPLE.replace(
        "poll_interval_seconds = 300",
        "poll_interval_seconds = 300\ntoken_env = 'PUBLISHER_TOKEN'",
    );
    let config = Config::parse(&input, |name| {
        assert_eq!(name, "PUBLISHER_TOKEN");
        Some("private-value".into())
    })
    .unwrap();
    assert_eq!(
        config.providers[0].token.as_ref().unwrap().expose(),
        "private-value"
    );
    assert!(!format!("{config:?}").contains("private-value"));
    assert!(Config::parse(&input, |_| None).is_err());
}

#[test]
fn encodes_subject_and_push_payload() {
    let config = Config::parse(EXAMPLE, |_| None).unwrap();
    let mut repo = config
        .providers
        .into_iter()
        .next()
        .unwrap()
        .repositories
        .remove(0);
    let url = Url::parse("https://git.example:8443/upstream/project").unwrap();
    let fields = PrFields {
        source_branch: Some("private".into()),
        ..PrFields::default()
    };
    let id = Uuid::nil();
    let event = |repo: &RepositoryConfig| {
        serde_json::to_value(
            CloudEvent::new(
                id,
                OffsetDateTime::UNIX_EPOCH,
                Provider::Github,
                &url,
                repo,
                EventKind::Pushed,
                &fields,
            )
            .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(
        event(&repo),
        json!({
            "specversion": "1.0",
            "id": id.to_string(),
            "type": "devevents.vcs.pushed",
            "sourcetype": "service",
            "source": "service/github/git.example",
            "subject": url.as_str(),
            "time": "1970-01-01T00:00:00Z",
            "data": {},
        })
    );
    repo.subject = Some(Url::parse("https://example.com/hidden").unwrap());
    assert_eq!(event(&repo)["subject"], "https://example.com/hidden");
    repo.subject = None;
    repo.omit_subject = true;
    assert!(event(&repo).get("subject").is_none());
}

#[test]
fn redacts_each_optional_field_and_emits_all_pr_types() {
    let config = Config::parse(EXAMPLE, |_| None).unwrap();
    let mut repo = config
        .providers
        .into_iter()
        .next()
        .unwrap()
        .repositories
        .remove(0);
    let url = Url::parse("https://git.example/upstream/project").unwrap();
    let fields = PrFields {
        source_repo: Some("https://git.example/fork/project".into()),
        source_branch: Some("feature".into()),
        target_repo: Some(url.to_string()),
        target_branch: Some("main".into()),
    };
    let encode = |repo: &RepositoryConfig, kind, fields: &PrFields| {
        serde_json::to_value(
            CloudEvent::new(
                Uuid::nil(),
                OffsetDateTime::UNIX_EPOCH,
                Provider::Gitlab,
                &url,
                repo,
                kind,
                fields,
            )
            .unwrap(),
        )
        .unwrap()
    };
    for (kind, suffix) in [
        (EventKind::Opened, "opened"),
        (EventKind::Updated, "updated"),
        (EventKind::Merged, "merged"),
        (EventKind::Closed, "closed"),
    ] {
        let event = encode(&repo, kind, &fields);
        assert_eq!(event["type"], format!("devevents.vcs.pullrequest.{suffix}"));
        assert_eq!(event["data"].as_object().unwrap().len(), 4);
    }
    let omissions = [
        (PrField::SourceRepo, "source_repo"),
        (PrField::SourceBranch, "source_branch"),
        (PrField::TargetRepo, "target_repo"),
        (PrField::TargetBranch, "target_branch"),
    ];
    for (field, key) in omissions {
        repo.omit_pr_fields = [field].into();
        let event = encode(&repo, EventKind::Opened, &fields);
        assert_eq!(event["data"].as_object().unwrap().len(), 3);
        assert!(event["data"].get(key).is_none());
    }
    repo.omit_pr_fields = omissions.into_iter().map(|(field, _)| field).collect();
    assert_eq!(encode(&repo, EventKind::Opened, &fields)["data"], json!({}));
    repo.omit_pr_fields.clear();
    assert_eq!(
        encode(&repo, EventKind::Opened, &PrFields::default())["data"],
        json!({})
    );
}

#[test]
fn rejects_non_web_repository_urls() {
    let config = Config::parse(EXAMPLE, |_| None).unwrap();
    let repo = &config.providers[0].repositories[0];
    for invalid in ["file:///project", "ftp://git.example/project"] {
        let url = Url::parse(invalid).unwrap();
        let fields = PrFields::default();
        let event = CloudEvent::new(
            Uuid::nil(),
            OffsetDateTime::UNIX_EPOCH,
            Provider::Github,
            &url,
            repo,
            EventKind::Pushed,
            &fields,
        );
        assert!(matches!(event, Err(crate::events::InvalidRepositoryUrl)));
    }
}

#[test]
fn toml_diagnostics_do_not_include_values() {
    for replacement in [
        "port = 1883\npassword = 'private-value'",
        "port = 'private-value'",
    ] {
        let input = EXAMPLE.replace("port = 1883", replacement);
        let error = Config::parse(&input, |_| None).unwrap_err();
        assert!(!error.to_string().contains("private-value"));
        assert!(!format!("{error:?}").contains("private-value"));
        assert!(error.to_string().contains("line "));
    }
}

#[test]
fn repository_paths_require_nonempty_components() {
    for path in ["org//repo", "/org/repo", "org/repo/", "org/ /repo"] {
        let input = EXAMPLE.replace("github/rest-api-description", path);
        assert!(Config::parse(&input, |_| None).is_err(), "{path}");
    }
    let input = EXAMPLE.replace("github/rest-api-description", "org/group/repo");
    let config = Config::parse(&input, |_| None).unwrap();
    assert_eq!(config.providers[0].repositories[0].path, "org/group/repo");
}

#[test]
fn wildcard_requires_one_final_star_and_a_valid_namespace() {
    for path in [
        "*",
        "owner/re*",
        "owner/*/repo",
        "owner/group/*",
        "owner/./*",
    ] {
        let input = EXAMPLE.replace("github/rest-api-description", path);
        assert!(Config::parse(&input, |_| None).is_err(), "{path}");
    }
    let input = EXAMPLE.replace("github/rest-api-description", "owner/*");
    assert!(Config::parse(&input, |_| None).is_ok());
    let duplicate = format!("{input}\n[[providers.repositories]]\npath = \"OWNER/*\"");
    assert!(Config::parse(&duplicate, |_| None).is_err());
    let gitlab = input
        .replace("kind = \"github\"", "kind = \"gitlab\"")
        .replace("owner/*", "owner/group/*");
    assert!(Config::parse(&gitlab, |_| None).is_ok());
}

#[test]
fn mqtt_topic_prefix_routes_by_canonical_service_host() {
    let config = Config::parse(
        &EXAMPLE.replace(
            "topic_prefix = \"dev-events\"",
            "topic_prefix = \"dev-events/team/\"",
        ),
        |_| None,
    )
    .unwrap();
    for (url, expected) in [
        (
            "https://gitlab.example.org:9443/group/repo",
            "dev-events/team/gitlab.example.org",
        ),
        ("https://github.com/org/repo", "dev-events/team/github.com"),
    ] {
        let url = Url::parse(url).unwrap();
        assert_eq!(
            config.mqtt.topic.for_host(url.host_str().unwrap()).unwrap(),
            expected
        );
    }
    let both = EXAMPLE.replace(
        "topic_prefix = \"dev-events\"",
        "topic = \"dev-events\"\ntopic_prefix = \"dev-events\"",
    );
    assert!(Config::parse(&both, |_| None).is_err());
    let legacy = EXAMPLE.replace("topic_prefix = \"dev-events\"", "topic = \"dev-events\"");
    let legacy = Config::parse(&legacy, |_| None).unwrap();
    assert_eq!(
        legacy.mqtt.topic.for_host("gitlab.example.org").unwrap(),
        "dev-events"
    );
    let missing = EXAMPLE.replace("topic_prefix = \"dev-events\"", "");
    assert!(Config::parse(&missing, |_| None).is_err());
}
