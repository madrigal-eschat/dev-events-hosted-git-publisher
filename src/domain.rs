use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Provider {
    Github,
    Gitlab,
    Bitbucket,
    Codeberg,
}

impl Provider {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Github => "github",
            Self::Gitlab => "gitlab",
            Self::Bitbucket => "bitbucket",
            Self::Codeberg => "codeberg",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct RepoKey {
    pub provider: Provider,
    pub instance: String,
    pub id: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PrState {
    Open,
    Closed,
    Merged,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Pushed,
    Opened,
    Updated,
    Merged,
    Closed,
}

impl EventKind {
    pub const fn event_type(self) -> &'static str {
        match self {
            Self::Pushed => "devevents.vcs.pushed",
            Self::Opened => "devevents.vcs.pullrequest.opened",
            Self::Updated => "devevents.vcs.pullrequest.updated",
            Self::Merged => "devevents.vcs.pullrequest.merged",
            Self::Closed => "devevents.vcs.pullrequest.closed",
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PrFields {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_repo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_repo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_branch: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Pr {
    pub state: PrState,
    pub head: Option<String>,
    pub fields: PrFields,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct History {
    pub anchor: Option<String>,
    pub anchor_at: Option<OffsetDateTime>,
    pub seen: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PushState {
    Native,
    Refs(BTreeMap<String, String>),
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct RepoState {
    pub push: Option<PushState>,
    pub push_history: History,
    pub native_push_baseline: Option<OffsetDateTime>,
    pub pulls: PullState,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PullState {
    pub baseline: Option<OffsetDateTime>,
    #[serde(default)]
    pub last_complete_at: Option<OffsetDateTime>,
    pub history: History,
    pub requests: BTreeMap<String, TrackedPr>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TrackedPr {
    pub observed: ObservedPr,
    pub observed_at: OffsetDateTime,
    pub changed_at: OffsetDateTime,
    pub seen_revisions: BTreeSet<String>,
    pub inferred: Vec<InferredTransition>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InferredTransition {
    pub kind: EventKind,
    pub head: Option<String>,
    pub revision: Option<String>,
    pub after: OffsetDateTime,
    pub through: OffsetDateTime,
}

/// Each stream is present only when the adapter can commit its complete read.
#[derive(Clone, Debug)]
pub struct RepoObservation {
    /// Time at which the adapter started the read, before fetching either stream.
    /// History timestamps at or before this time on an initial read or strategy
    /// change are treated as baseline activity. Coarse timestamps or clock
    /// skew can make events near that boundary indistinguishable.
    pub observed_at: OffsetDateTime,
    pub pushes: Option<PushObservation>,
    pub pulls: Option<PullObservation>,
}

#[derive(Clone, Debug)]
pub enum PushObservation {
    Native(NativePushes),
    Refs(BTreeMap<String, String>),
}

#[derive(Clone, Debug, Default)]
pub struct NativePushes {
    /// One record per native push, including pushes that touch multiple refs.
    /// For equal timestamps, supply records in provider order, oldest first.
    pub records: Vec<NativePush>,
    /// The adapter established that the previous cursor fell outside available history.
    pub gap: bool,
}

#[derive(Clone, Debug)]
pub struct NativePush {
    pub id: String,
    pub occurred_at: OffsetDateTime,
}

#[derive(Clone, Debug, Default)]
pub struct PullObservation {
    /// Current state, fetched after history or checked against provider freshness
    /// or revision information. Omit a request when its snapshot is known stale
    /// and its current state cannot be resolved. Missing entries preserve state.
    pub snapshot: BTreeMap<String, ObservedPr>,
    /// Reliable actions only. Adapters leave unsupported actions to snapshot reconciliation.
    /// For equal timestamps, supply records in provider order, oldest first.
    pub transitions: Vec<PrTransition>,
    /// The adapter established that the previous cursor fell outside available history.
    pub gap: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ObservedPr {
    pub pr: Pr,
    /// Optional identity shared by an action and its corresponding snapshot revision.
    /// Supply an identity unique to the logical state and head revision, including
    /// across repeated head SHAs. Use `None` when the only evidence is a head SHA
    /// or a coarse update timestamp.
    pub revision: Option<String>,
}

#[derive(Clone, Debug)]
pub struct PrTransition {
    pub id: String,
    pub pr_id: String,
    pub occurred_at: OffsetDateTime,
    pub action: PrAction,
    pub observed: ObservedPr,
}

/// A normalized provider action with reliable event-time state and head evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrAction {
    Opened,
    Reopened,
    Updated,
    Merged,
    Closed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventDraft {
    pub kind: EventKind,
    pub fields: PrFields,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryGap {
    Push,
    Pull,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Proposal {
    pub next_state: RepoState,
    pub events: Vec<EventDraft>,
    pub gaps: Vec<HistoryGap>,
}
