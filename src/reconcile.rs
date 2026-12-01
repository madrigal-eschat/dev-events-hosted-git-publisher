use std::collections::{BTreeMap, BTreeSet};

use time::OffsetDateTime;

use crate::domain::{
    EventDraft, EventKind, History, HistoryGap, InferredTransition, ObservedPr, PrAction, PrFields,
    PrState, PrTransition, Proposal, PullObservation, PushObservation, PushState, RepoObservation,
    RepoState, TrackedPr,
};

pub fn reconcile(prior: &RepoState, observation: RepoObservation) -> Proposal {
    let mut proposal = Proposal {
        next_state: prior.clone(),
        ..Proposal::default()
    };
    if let Some(pushes) = observation.pushes {
        reconcile_pushes(&mut proposal, pushes, observation.observed_at);
    }
    if let Some(pulls) = observation.pulls {
        reconcile_pulls(&mut proposal, pulls, observation.observed_at);
    }
    proposal
}

fn record_history(
    history: &mut History,
    id: &str,
    occurred_at: OffsetDateTime,
    seeding: bool,
) -> bool {
    let unseen = history.seen.insert(id.to_owned());
    if (seeding || unseen) && history.anchor_at.is_none_or(|at| occurred_at >= at) {
        history.anchor = Some(id.to_owned());
        history.anchor_at = Some(occurred_at);
    }
    unseen
}

fn reconcile_pushes(proposal: &mut Proposal, observation: PushObservation, now: OffsetDateTime) {
    let state = &mut proposal.next_state;
    let count = match observation {
        PushObservation::Native(mut native) => {
            let continuing = state.push == Some(PushState::Native);
            if !continuing {
                state.native_push_baseline = Some(now);
                state.push_history.anchor = None;
                state.push_history.anchor_at = None;
            } else if native.gap {
                proposal.gaps.push(HistoryGap::Push);
            }
            native.records.sort_by_key(|record| record.occurred_at);
            let mut count = 0;
            for record in native.records {
                let unseen = record_history(
                    &mut state.push_history,
                    &record.id,
                    record.occurred_at,
                    !continuing,
                );
                if continuing
                    && unseen
                    && state
                        .native_push_baseline
                        .is_none_or(|at| record.occurred_at > at)
                {
                    count += 1;
                }
            }
            state.push = Some(PushState::Native);
            count
        }
        PushObservation::Refs(refs) => {
            let count = match &state.push {
                Some(PushState::Refs(previous)) => changed_refs(previous, &refs),
                _ => 0,
            };
            state.push = Some(PushState::Refs(refs));
            count
        }
    };
    proposal.events.extend((0..count).map(|_| EventDraft {
        kind: EventKind::Pushed,
        fields: PrFields::default(),
    }));
}

fn changed_refs(previous: &BTreeMap<String, String>, current: &BTreeMap<String, String>) -> usize {
    let removed_or_moved = previous
        .iter()
        .filter(|(name, target)| current.get(*name) != Some(*target))
        .count();
    let created = current
        .keys()
        .filter(|name| !previous.contains_key(*name))
        .count();
    removed_or_moved + created
}

fn reconcile_pulls(proposal: &mut Proposal, mut observation: PullObservation, now: OffsetDateTime) {
    let pulls = &mut proposal.next_state.pulls;
    let seed = pulls.baseline.is_none();
    let baseline = *pulls.baseline.get_or_insert(now);
    if observation.gap && !seed {
        proposal.gaps.push(HistoryGap::Pull);
    }

    observation
        .transitions
        .sort_by_key(|record| record.occurred_at);
    let merged_revisions = observation
        .transitions
        .iter()
        .filter_map(|record| {
            let revision = record.observed.revision.as_deref()?;
            (record.action == PrAction::Merged)
                .then_some((record.pr_id.clone(), revision.to_owned()))
        })
        .collect::<BTreeSet<_>>();

    let unseen: Vec<_> = observation
        .transitions
        .into_iter()
        .filter(|record| {
            if !record_history(&mut pulls.history, &record.id, record.occurred_at, false) {
                return false;
            }
            let shared_merge = record.action == PrAction::Closed
                && record.observed.revision.as_ref().is_some_and(|revision| {
                    merged_revisions.contains(&(record.pr_id.clone(), revision.clone()))
                });
            !shared_merge && (seed || record.occurred_at > baseline)
        })
        .collect();

    let already_emitted = match_inferred(&mut pulls.requests, &unseen);
    for record in unseen {
        if already_emitted.contains(&record.id) {
            if let Some(tracked) = pulls.requests.get_mut(&record.pr_id) {
                tracked.seen_revisions.extend(record.observed.revision);
            }
        } else {
            apply_transition(&mut pulls.requests, &mut proposal.events, record, seed);
        }
    }

    for (id, snapshot) in observation.snapshot {
        let kind = snapshot_event(&mut pulls.requests, id, snapshot, baseline, now, seed);
        proposal.events.extend(kind);
    }
}

fn action_kind(action: PrAction) -> EventKind {
    match action {
        PrAction::Opened | PrAction::Reopened => EventKind::Opened,
        PrAction::Updated => EventKind::Updated,
        PrAction::Merged => EventKind::Merged,
        PrAction::Closed => EventKind::Closed,
    }
}

fn apply_transition(
    requests: &mut BTreeMap<String, TrackedPr>,
    events: &mut Vec<EventDraft>,
    record: PrTransition,
    seed: bool,
) {
    let kind = action_kind(record.action);
    if let Some(tracked) = requests.get_mut(&record.pr_id) {
        if record
            .observed
            .revision
            .as_ref()
            .is_some_and(|revision| tracked.seen_revisions.contains(revision))
        {
            return;
        }

        let fields = record.observed.pr.fields.clone();
        if record.occurred_at >= tracked.observed_at {
            if tracked.observed.pr.state == PrState::Merged {
                return;
            }
            tracked.observe(record.observed, record.occurred_at);
        } else {
            tracked.seen_revisions.extend(record.observed.revision);
        }
        if !seed {
            events.push(EventDraft { kind, fields });
        }
    } else {
        if !seed {
            events.push(EventDraft {
                kind,
                fields: record.observed.pr.fields.clone(),
            });
        }
        requests.insert(
            record.pr_id,
            TrackedPr::new(record.observed, record.occurred_at),
        );
    }
}

fn match_inferred(
    requests: &mut BTreeMap<String, TrackedPr>,
    records: &[PrTransition],
) -> BTreeSet<String> {
    let mut matched = BTreeSet::new();
    // Reserve exact matches first. For ambiguous repeats, the latest action is
    // the best match for the state reported at the end of the interval.
    for exact in [true, false] {
        for native in records.iter().rev() {
            if matched.contains(&native.id) {
                continue;
            }
            let Some(tracked) = requests.get_mut(&native.pr_id) else {
                continue;
            };
            let kind = action_kind(native.action);
            let index = tracked.inferred.iter().position(|prior| {
                if exact {
                    prior.kind == kind
                        && prior.revision.is_some()
                        && prior.revision == native.observed.revision
                } else {
                    compatible(prior, native, kind)
                }
            });
            if let Some(index) = index {
                tracked.inferred.remove(index);
                matched.insert(native.id.clone());
            }
        }
    }
    matched
}

fn compatible(prior: &InferredTransition, native: &PrTransition, kind: EventKind) -> bool {
    let head = &native.observed.pr.head;
    prior.kind == kind
        && (prior.revision.is_none() || native.observed.revision.is_none())
        && prior.after < native.occurred_at
        && native.occurred_at <= prior.through
        && match kind {
            EventKind::Updated => prior.head == *head && head.is_some(),
            _ => prior.head.is_none() || head.is_none() || prior.head == *head,
        }
}

fn snapshot_event(
    requests: &mut BTreeMap<String, TrackedPr>,
    id: String,
    snapshot: ObservedPr,
    baseline: OffsetDateTime,
    now: OffsetDateTime,
    seed: bool,
) -> Option<EventDraft> {
    let fields = snapshot.pr.fields.clone();
    let kind = if let Some(tracked) = requests.get_mut(&id) {
        if tracked.is_stale(&snapshot) {
            return None;
        }
        let kind = compare_prs(&tracked.observed, &snapshot);
        tracked.infer(kind, &snapshot, tracked.observed_at, now, seed);
        tracked.observe(snapshot, now);
        kind
    } else {
        let kind = Some(match snapshot.pr.state {
            PrState::Open => EventKind::Opened,
            PrState::Closed => EventKind::Closed,
            PrState::Merged => EventKind::Merged,
        });
        let mut tracked = TrackedPr::new(snapshot.clone(), now);
        tracked.infer(kind, &snapshot, baseline, now, seed);
        requests.insert(id, tracked);
        kind
    };
    kind.filter(|_| !seed)
        .map(|kind| EventDraft { kind, fields })
}

fn compare_prs(prior: &ObservedPr, current: &ObservedPr) -> Option<EventKind> {
    match (prior.pr.state, current.pr.state) {
        (PrState::Merged, _) => None,
        (_, PrState::Merged) => Some(EventKind::Merged),
        (PrState::Open, PrState::Closed) => Some(EventKind::Closed),
        (PrState::Closed, PrState::Open) => Some(EventKind::Opened),
        (PrState::Open, PrState::Open) if matches!((&prior.pr.head, &current.pr.head), (Some(old), Some(new)) if old != new) => {
            Some(EventKind::Updated)
        }
        _ => None,
    }
}

impl TrackedPr {
    fn new(observed: ObservedPr, observed_at: OffsetDateTime) -> Self {
        let seen_revisions = observed.revision.iter().cloned().collect();
        Self {
            observed,
            observed_at,
            seen_revisions,
            inferred: Vec::new(),
        }
    }

    fn infer(
        &mut self,
        kind: Option<EventKind>,
        snapshot: &ObservedPr,
        after: OffsetDateTime,
        through: OffsetDateTime,
        seed: bool,
    ) {
        if let Some(kind) = kind.filter(|_| !seed) {
            self.inferred.push(InferredTransition {
                kind,
                head: snapshot.pr.head.clone(),
                revision: snapshot.revision.clone(),
                after,
                through,
            });
        }
    }

    fn observe(&mut self, mut observed: ObservedPr, now: OffsetDateTime) {
        if observed.pr.head.is_none() {
            observed.pr.head.clone_from(&self.observed.pr.head);
        }
        self.seen_revisions
            .extend(observed.revision.iter().cloned());
        self.observed = observed;
        self.observed_at = now;
    }

    fn is_stale(&self, snapshot: &ObservedPr) -> bool {
        let merged =
            self.observed.pr.state == PrState::Merged && snapshot.pr.state != PrState::Merged;
        let old_revision = snapshot.revision.as_ref().is_some_and(|revision| {
            self.seen_revisions.contains(revision)
                && (self.observed.revision.as_ref() != Some(revision)
                    || compare_prs(&self.observed, snapshot).is_some())
        });
        merged || old_revision
    }
}
