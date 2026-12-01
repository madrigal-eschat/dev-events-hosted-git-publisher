use serde::Serialize;
use thiserror::Error;
use time::{OffsetDateTime, UtcOffset};
use url::Url;
use uuid::Uuid;

use crate::{
    config::{PrField, RepositoryConfig},
    domain::{EventKind, PrFields, Provider},
};

#[derive(Debug, Serialize)]
pub struct CloudEvent<'a> {
    specversion: &'static str,
    id: Uuid,
    #[serde(rename = "type")]
    event_type: &'static str,
    source: String,
    sourcetype: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    subject: Option<&'a str>,
    #[serde(with = "time::serde::rfc3339")]
    time: OffsetDateTime,
    data: PrData<'a>,
}

#[derive(Debug, Error)]
#[error("repository web URL must be an HTTP(S) URL with a host")]
pub struct InvalidRepositoryUrl;

impl<'a> CloudEvent<'a> {
    pub fn new(
        id: Uuid,
        time: OffsetDateTime,
        provider: Provider,
        web_url: &'a Url,
        repo: &'a RepositoryConfig,
        kind: EventKind,
        fields: &'a PrFields,
    ) -> Result<Self, InvalidRepositoryUrl> {
        let host = web_url
            .host_str()
            .filter(|_| matches!(web_url.scheme(), "http" | "https"))
            .ok_or(InvalidRepositoryUrl)?;
        let source = format!("service/{}/{host}", provider.as_str());
        let subject =
            (!repo.omit_subject).then(|| repo.subject.as_ref().unwrap_or(web_url).as_str());
        let data = if kind == EventKind::Pushed {
            PrData::default()
        } else {
            let enabled = |field, value: &'a Option<String>| {
                if repo.omit_pr_fields.contains(&field) {
                    None
                } else {
                    value.as_deref()
                }
            };
            PrData {
                source_repo: enabled(PrField::SourceRepo, &fields.source_repo),
                source_branch: enabled(PrField::SourceBranch, &fields.source_branch),
                target_repo: enabled(PrField::TargetRepo, &fields.target_repo),
                target_branch: enabled(PrField::TargetBranch, &fields.target_branch),
            }
        };
        Ok(Self {
            specversion: "1.0",
            id,
            event_type: kind.event_type(),
            source,
            sourcetype: "service",
            subject,
            time: time.to_offset(UtcOffset::UTC),
            data,
        })
    }
}

#[derive(Debug, Default, Serialize)]
struct PrData<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    source_repo: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_branch: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_repo: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_branch: Option<&'a str>,
}
