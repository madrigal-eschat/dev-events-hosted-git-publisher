//! Provider webhook authentication and canonical target extraction.

use hmac::{Hmac, Mac};
use reqwest::header::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{
    config::Secret,
    domain::{Provider, RepoKey},
};

use super::HookError;

pub(super) fn verify(
    provider: Provider,
    instance: &str,
    secret: Option<&Secret>,
    headers: &HeaderMap,
    raw: &[u8],
) -> Result<Option<RepoKey>, HookError> {
    let secret = secret.ok_or(HookError::Unavailable)?.expose();
    let event_header = match provider {
        Provider::Github => {
            verify_hmac(headers, "x-hub-signature-256", "sha256=", secret, raw)?;
            "x-github-event"
        }
        Provider::Gitlab => {
            let token = single_header(headers, "x-gitlab-token").ok_or(HookError::Unauthorized)?;
            let expected = Sha256::digest(secret.as_bytes());
            let actual = Sha256::digest(token.as_bytes());
            if !bool::from(expected.ct_eq(&actual)) {
                return Err(HookError::Unauthorized);
            }
            "x-gitlab-event"
        }
        Provider::Bitbucket => {
            verify_hmac(headers, "x-hub-signature", "sha256=", secret, raw)?;
            "x-event-key"
        }
        Provider::Codeberg => {
            verify_hmac(headers, "x-forgejo-signature", "", secret, raw)?;
            "x-forgejo-event"
        }
    };
    let event = single_header(headers, event_header).ok_or(HookError::Malformed)?;
    let paths: &[&str] = match (provider, event) {
        (Provider::Github | Provider::Codeberg, "push" | "create" | "delete") => {
            &["/repository/id"]
        }
        (Provider::Github | Provider::Codeberg, "pull_request") => &["/pull_request/base/repo/id"],
        (Provider::Gitlab, "Push Hook" | "Tag Push Hook") => &["/project/id"],
        (Provider::Gitlab, "Merge Request Hook") => &["/object_attributes/target_project_id"],
        (Provider::Bitbucket, "repo:push") => &["/repository/uuid"],
        (
            Provider::Bitbucket,
            "pullrequest:created"
            | "pullrequest:updated"
            | "pullrequest:fulfilled"
            | "pullrequest:rejected",
        ) => &[
            "/pullrequest/destination/repository/uuid",
            "/repository/uuid",
        ],
        _ => return Ok(None),
    };
    let payload: Value = serde_json::from_slice(raw).map_err(|_| HookError::Malformed)?;
    let target = paths
        .iter()
        .find_map(|path| payload.pointer(path))
        .ok_or(HookError::Malformed)?;
    let id = match provider {
        Provider::Bitbucket => target
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .map(str::to_owned),
        _ => target.as_u64().map(|id| id.to_string()),
    }
    .ok_or(HookError::Malformed)?;
    Ok(Some(RepoKey {
        provider,
        instance: instance.to_owned(),
        id,
    }))
}

fn single_header<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn verify_hmac(
    headers: &HeaderMap,
    header: &'static str,
    prefix: &str,
    secret: &str,
    raw: &[u8],
) -> Result<(), HookError> {
    let encoded = single_header(headers, header)
        .and_then(|value| value.strip_prefix(prefix))
        .ok_or(HookError::Unauthorized)?;
    let mut signature = [0; 32];
    hex::decode_to_slice(encoded, &mut signature).map_err(|_| HookError::Unauthorized)?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(raw);
    mac.verify_slice(&signature)
        .map_err(|_| HookError::Unauthorized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        providers::{
            Adapter, bitbucket::Bitbucket, codeberg::Codeberg, github::Github, gitlab::Gitlab,
        },
    };

    const SECRET: &str = "test-secret";
    const UUID: &str = "{69eac397-ace9-40d7-96d2-a3ac4a2a03fd}";

    fn adapter(provider: Provider, with_secret: bool) -> Box<dyn Adapter> {
        let config = Config::parse(
            &include_str!("../../config.example.toml")
                .replace("# webhook_secret_env", "webhook_secret_env"),
            |_| Some(SECRET.into()),
        )
        .unwrap();
        let mut instance = config.providers[0].clone();
        instance.kind = provider;
        instance.key = "fixture".into();
        if !with_secret {
            instance.webhook_secret = None;
        }
        match provider {
            Provider::Github => Box::new(Github::new(&instance).unwrap()),
            Provider::Gitlab => Box::new(Gitlab::new(&instance).unwrap()),
            Provider::Bitbucket => Box::new(Bitbucket::new(&instance).unwrap()),
            Provider::Codeberg => Box::new(Codeberg::new(&instance).unwrap()),
        }
    }

    struct Delivery {
        event_header: &'static str,
        auth_header: &'static str,
        prefix: &'static str,
    }

    impl Delivery {
        fn new(provider: Provider) -> Self {
            let (event_header, auth_header, prefix) = match provider {
                Provider::Github => ("x-github-event", "x-hub-signature-256", "sha256="),
                Provider::Gitlab => ("x-gitlab-event", "x-gitlab-token", ""),
                Provider::Bitbucket => ("x-event-key", "x-hub-signature", "sha256="),
                Provider::Codeberg => ("x-forgejo-event", "x-forgejo-signature", ""),
            };
            Self {
                event_header,
                auth_header,
                prefix,
            }
        }

        fn headers(&self, event: &str, secret: &str, raw: &[u8]) -> HeaderMap {
            let auth = if self.auth_header == "x-gitlab-token" {
                secret.to_owned()
            } else {
                let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
                mac.update(raw);
                format!(
                    "{}{}",
                    self.prefix,
                    hex::encode(mac.finalize().into_bytes())
                )
            };
            let mut headers = HeaderMap::new();
            headers.insert(self.event_header, event.parse().unwrap());
            headers.insert(self.auth_header, auth.parse().unwrap());
            headers
        }
    }

    #[test]
    fn verifies_signatures_before_parsing_and_routes_by_destination_id() {
        let cases = [
            (
                Provider::Github,
                "push",
                r#"{"repository":{"id":42}}"#,
                "42",
            ),
            (
                Provider::Github,
                "pull_request",
                r#"{"repository":{"id":99},"pull_request":{"head":{"repo":{"id":99}},"base":{"repo":{"id":42}}}}"#,
                "42",
            ),
            (
                Provider::Gitlab,
                "Push Hook",
                r#"{"project":{"id":42}}"#,
                "42",
            ),
            (
                Provider::Gitlab,
                "Tag Push Hook",
                r#"{"project":{"id":42}}"#,
                "42",
            ),
            (
                Provider::Gitlab,
                "Merge Request Hook",
                r#"{"project":{"id":99},"object_attributes":{"source_project_id":99,"target_project_id":42}}"#,
                "42",
            ),
            (
                Provider::Bitbucket,
                "repo:push",
                r#"{"repository":{"uuid":"{69eac397-ace9-40d7-96d2-a3ac4a2a03fd}"}}"#,
                UUID,
            ),
            (
                Provider::Bitbucket,
                "pullrequest:created",
                r#"{"repository":{"uuid":"{9a4dc262-ad15-411c-8c05-9a7cce9640a2}"},"pullrequest":{"destination":{"repository":{"uuid":"{69eac397-ace9-40d7-96d2-a3ac4a2a03fd}"}}}}"#,
                UUID,
            ),
            (
                Provider::Codeberg,
                "push",
                r#"{"repository":{"id":42}}"#,
                "42",
            ),
            (
                Provider::Codeberg,
                "pull_request",
                r#"{"repository":{"id":99},"pull_request":{"head":{"repo":{"id":99}},"base":{"repo":{"id":42}}}}"#,
                "42",
            ),
        ];
        for (provider, event, raw, id) in cases {
            let raw = raw.as_bytes();
            let delivery = Delivery::new(provider);
            let headers = delivery.headers(event, SECRET, raw);
            let adapter = adapter(provider, true);
            assert_eq!(
                adapter.verify_hook(&headers, raw),
                Ok(Some(RepoKey {
                    provider,
                    instance: "fixture".into(),
                    id: id.into()
                })),
                "{provider:?} {event}"
            );
            let bad = delivery.headers(event, "wrong", raw);
            assert_eq!(adapter.verify_hook(&bad, raw), Err(HookError::Unauthorized));
            let mutated = [raw, b" "].concat();
            if provider != Provider::Gitlab {
                assert_eq!(
                    adapter.verify_hook(&headers, &mutated),
                    Err(HookError::Unauthorized)
                );
                assert_eq!(
                    adapter.verify_hook(&headers, b"{"),
                    Err(HookError::Unauthorized)
                );
            } else {
                assert_eq!(
                    adapter.verify_hook(&headers, &mutated),
                    adapter.verify_hook(&headers, raw)
                );
            }
            let malformed = delivery.headers(event, SECRET, b"{");
            assert_eq!(
                adapter.verify_hook(&malformed, b"{"),
                Err(HookError::Malformed)
            );
            let no_target = delivery.headers(event, SECRET, b"{}");
            assert_eq!(
                adapter.verify_hook(&no_target, b"{}"),
                Err(HookError::Malformed)
            );
        }
    }

    #[test]
    fn routes_reference_create_and_delete_hooks() {
        let raw = br#"{"ref_type":"tag","ref":"v1","repository":{"id":42}}"#;
        for provider in [Provider::Github, Provider::Codeberg] {
            let delivery = Delivery::new(provider);
            let adapter = adapter(provider, true);
            for event in ["create", "delete"] {
                let headers = delivery.headers(event, SECRET, raw);
                assert_eq!(
                    adapter.verify_hook(&headers, raw).unwrap().unwrap().id,
                    "42"
                );
            }
        }
    }

    #[test]
    fn falls_back_to_bitbucket_repository_when_destination_uuid_is_omitted() {
        let provider = Provider::Bitbucket;
        let raw = br#"{"repository":{"uuid":"{69eac397-ace9-40d7-96d2-a3ac4a2a03fd}"},"pullrequest":{"destination":{"repository":{"full_name":"target/project"}}}}"#;
        let delivery = Delivery::new(provider);
        let headers = delivery.headers("pullrequest:updated", SECRET, raw);
        assert_eq!(
            adapter(provider, true)
                .verify_hook(&headers, raw)
                .unwrap()
                .unwrap()
                .id,
            UUID
        );
    }

    #[test]
    fn authenticates_unsupported_events_and_requires_a_configured_secret() {
        for provider in [
            Provider::Github,
            Provider::Gitlab,
            Provider::Bitbucket,
            Provider::Codeberg,
        ] {
            let delivery = Delivery::new(provider);
            let raw = b"{}";
            let headers = delivery.headers("unknown", SECRET, raw);
            assert_eq!(adapter(provider, true).verify_hook(&headers, raw), Ok(None));
            assert_eq!(
                adapter(provider, false).verify_hook(&headers, raw),
                Err(HookError::Unavailable)
            );

            let mut duplicate = headers.clone();
            duplicate.append(delivery.auth_header, headers[delivery.auth_header].clone());
            assert_eq!(
                adapter(provider, true).verify_hook(&duplicate, raw),
                Err(HookError::Unauthorized)
            );
            duplicate.remove(delivery.auth_header);
            assert_eq!(
                adapter(provider, true).verify_hook(&duplicate, raw),
                Err(HookError::Unauthorized)
            );
        }
    }
}
