use std::{cell::Cell, collections::BTreeSet, fmt, net::SocketAddr, path::PathBuf};

use serde::Deserialize;
use thiserror::Error;
use url::{SyntaxViolation, Url};

use crate::domain::Provider;

#[derive(Clone, Debug)]
pub struct Config {
    pub database: PathBuf,
    pub max_concurrent_refreshes: usize,
    pub mqtt: MqttConfig,
    pub http: HttpConfig,
    pub providers: Vec<ProviderConfig>,
}

#[derive(Clone, Debug)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    pub topic: PublishTopic,
    pub client_id: String,
    pub credentials: Option<MqttCredentials>,
}

#[derive(Clone, Debug)]
pub enum PublishTopic {
    Exact(String),
    ServiceHost(String),
}

impl PublishTopic {
    pub fn for_host(&self, host: &str) -> Result<String, ConfigError> {
        match self {
            Self::Exact(topic) => Ok(topic.clone()),
            Self::ServiceHost(prefix) => {
                let topic = format!("{prefix}/{host}");
                validate_mqtt_topic(&topic)?;
                Ok(topic)
            }
        }
    }
}

fn validate_mqtt_topic(topic: &str) -> Result<(), ConfigError> {
    if topic.is_empty() || topic.len() > usize::from(u16::MAX) || topic.contains(['#', '+', '\0']) {
        return Err(invalid(
            "MQTT topic must be nonempty, at most 65535 bytes, and contain no wildcards or NUL",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct MqttCredentials {
    pub username: Secret,
    pub password: Secret,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    pub enabled: bool,
    pub bind: SocketAddr,
}

#[derive(Clone, Debug)]
pub struct ProviderConfig {
    pub key: String,
    pub kind: Provider,
    pub api_base: Url,
    pub poll_interval_seconds: u64,
    pub token: Option<Secret>,
    pub webhook_secret: Option<Secret>,
    pub repositories: Vec<RepositoryConfig>,
}

#[derive(Clone, Debug)]
pub struct RepositoryConfig {
    pub path: String,
    pub subject: Option<Url>,
    pub omit_subject: bool,
    pub omit_pr_fields: BTreeSet<PrField>,
}

impl RepositoryConfig {
    pub fn namespace(&self) -> Option<&str> {
        self.path.strip_suffix("/*")
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum PrField {
    SourceRepo,
    SourceBranch,
    TargetRepo,
    TargetBranch,
}

#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[redacted]")
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid TOML configuration at line {line}, column {column}")]
    TomlAt { line: usize, column: usize },
    #[error("invalid TOML configuration")]
    Toml,
    #[error("{0}")]
    Invalid(String),
}

impl Config {
    pub fn parse(
        input: &str,
        lookup_env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let raw: RawConfig = toml::from_str(input).map_err(|error| {
            let Some(span) = error.span() else {
                return ConfigError::Toml;
            };
            let mut line = 1;
            let mut column = 1;
            for (_, ch) in input
                .char_indices()
                .take_while(|(offset, _)| *offset < span.start)
            {
                if ch == '\n' {
                    line += 1;
                    column = 1;
                } else {
                    column += 1;
                }
            }
            ConfigError::TomlAt { line, column }
        })?;
        if raw.database.as_os_str().is_empty() {
            return Err(invalid("database must be a nonempty path"));
        }
        if raw.max_concurrent_refreshes == 0 {
            return Err(invalid("max_concurrent_refreshes must be positive"));
        }
        if raw.providers.is_empty() {
            return Err(invalid("at least one provider is required"));
        }
        let mqtt = raw.mqtt.validate(&lookup_env)?;
        let mut keys = BTreeSet::new();
        let mut providers = Vec::with_capacity(raw.providers.len());
        for provider in raw.providers {
            let provider = provider.validate(&lookup_env)?;
            if !keys.insert(provider.key.clone()) {
                return Err(invalid(format!("duplicate provider key {}", provider.key)));
            }
            providers.push(provider);
        }
        Ok(Self {
            database: raw.database,
            max_concurrent_refreshes: raw.max_concurrent_refreshes,
            mqtt,
            http: raw.http,
            providers,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    database: PathBuf,
    max_concurrent_refreshes: usize,
    mqtt: RawMqtt,
    http: HttpConfig,
    #[serde(default)]
    providers: Vec<RawProvider>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMqtt {
    host: String,
    port: u16,
    topic: Option<String>,
    topic_prefix: Option<String>,
    client_id: String,
    username_env: Option<String>,
    password_env: Option<String>,
}

impl RawMqtt {
    fn validate(
        self,
        lookup_env: &impl Fn(&str) -> Option<String>,
    ) -> Result<MqttConfig, ConfigError> {
        if self.host.trim().is_empty() || self.client_id.trim().is_empty() || self.port == 0 {
            return Err(invalid(
                "MQTT requires a host, client ID, and positive port",
            ));
        }
        let topic = match (self.topic, self.topic_prefix) {
            (Some(topic), None) => {
                validate_mqtt_topic(&topic)?;
                PublishTopic::Exact(topic)
            }
            (None, Some(prefix)) => {
                let prefix = prefix.trim_end_matches('/');
                validate_mqtt_topic(prefix)?;
                if prefix.len() > usize::from(u16::MAX) - 2 {
                    return Err(invalid(
                        "MQTT topic prefix must leave room for the service hostname",
                    ));
                }
                PublishTopic::ServiceHost(prefix.to_owned())
            }
            _ => {
                return Err(invalid(
                    "configure exactly one of mqtt.topic_prefix or mqtt.topic",
                ));
            }
        };
        let credentials = match (self.username_env, self.password_env) {
            (None, None) => None,
            (Some(username), Some(password)) => Some(MqttCredentials {
                username: resolve_secret(&username, lookup_env)?,
                password: resolve_secret(&password, lookup_env)?,
            }),
            _ => {
                return Err(invalid(
                    "MQTT username_env and password_env must be configured together",
                ));
            }
        };
        Ok(MqttConfig {
            host: self.host,
            port: self.port,
            topic,
            client_id: self.client_id,
            credentials,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawProvider {
    key: String,
    kind: Provider,
    api_base: String,
    poll_interval_seconds: u64,
    token_env: Option<String>,
    webhook_secret_env: Option<String>,
    #[serde(default)]
    repositories: Vec<RawRepository>,
}

impl RawProvider {
    fn validate(
        self,
        lookup_env: &impl Fn(&str) -> Option<String>,
    ) -> Result<ProviderConfig, ConfigError> {
        if self.key.is_empty()
            || !self
                .key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(invalid(
                "provider key must contain only ASCII letters, digits, hyphens and underscores",
            ));
        }
        if self.poll_interval_seconds == 0 {
            return Err(invalid(format!(
                "provider {} requires a positive polling interval",
                self.key
            )));
        }
        if self.repositories.is_empty() {
            return Err(invalid(format!(
                "provider {} requires at least one repository",
                self.key
            )));
        }
        let api_base = http_url(&self.api_base, "api_base")?;
        if api_base.query().is_some() || api_base.fragment().is_some() {
            return Err(invalid("api_base cannot contain a query or a fragment"));
        }
        let repositories: Vec<RepositoryConfig> = self
            .repositories
            .into_iter()
            .map(RawRepository::validate)
            .collect::<Result<_, _>>()?;
        let mut namespaces = BTreeSet::new();
        for repository in &repositories {
            if !repository.path.contains('*') {
                continue;
            }
            let namespace = repository
                .namespace()
                .filter(|name| {
                    !name.contains('*')
                        && (self.kind == Provider::Gitlab || !name.contains('/'))
                        && name.split('/').all(|part| !matches!(part, "." | ".."))
                })
                .ok_or_else(|| invalid("wildcard must be a final /* after a provider namespace"))?;
            if !namespaces.insert(namespace.to_ascii_lowercase()) {
                return Err(invalid("duplicate repository wildcard within a provider"));
            }
        }
        let token = self
            .token_env
            .as_deref()
            .map(|name| resolve_secret(name, lookup_env))
            .transpose()?;
        let webhook_secret = self
            .webhook_secret_env
            .as_deref()
            .map(|name| resolve_secret(name, lookup_env))
            .transpose()?;
        Ok(ProviderConfig {
            key: self.key,
            kind: self.kind,
            api_base,
            poll_interval_seconds: self.poll_interval_seconds,
            token,
            webhook_secret,
            repositories,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRepository {
    path: String,
    subject: Option<String>,
    #[serde(default)]
    omit_subject: bool,
    #[serde(default)]
    omit_pr_fields: BTreeSet<PrField>,
}

impl RawRepository {
    fn validate(self) -> Result<RepositoryConfig, ConfigError> {
        if self
            .path
            .split('/')
            .any(|segment| segment.trim().is_empty())
        {
            return Err(invalid("repository path components must be nonempty"));
        }
        if self.omit_subject && self.subject.is_some() {
            return Err(invalid("subject and omit_subject are mutually exclusive"));
        }
        let subject = self
            .subject
            .as_deref()
            .map(|value| http_url(value, "subject"))
            .transpose()?;
        Ok(RepositoryConfig {
            path: self.path,
            subject,
            omit_subject: self.omit_subject,
            omit_pr_fields: self.omit_pr_fields,
        })
    }
}

fn http_url(value: &str, field: &str) -> Result<Url, ConfigError> {
    let userinfo = Cell::new(false);
    let malformed = Cell::new(false);
    let url = Url::options()
        .syntax_violation_callback(Some(&|violation| {
            if violation == SyntaxViolation::EmbeddedCredentials {
                userinfo.set(true);
            } else {
                malformed.set(true);
            }
        }))
        .parse(value);
    if field == "api_base" && userinfo.get() {
        return Err(invalid("api_base cannot contain userinfo"));
    }
    url.ok()
        .filter(|url| {
            !malformed.get() && matches!(url.scheme(), "http" | "https") && url.has_host()
        })
        .ok_or_else(|| invalid(format!("{field} must be an HTTP(S) URL with a host")))
}

fn resolve_secret(
    name: &str,
    lookup_env: &impl Fn(&str) -> Option<String>,
) -> Result<Secret, ConfigError> {
    lookup_env(name)
        .filter(|value| !value.is_empty())
        .map(Secret)
        .ok_or_else(|| invalid(format!("environment variable {name:?} is missing or empty")))
}

fn invalid(message: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(message.into())
}
