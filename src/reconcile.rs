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
    rebasing: bool,
) -> bool {
    let unseen = history.seen.insert(id.to_owned());
    if (rebasing || unseen) && history.anchor_at.is_none_or(|at| occurred_at >= at) {
        history.anchor = Some(id.to_owned());
        history.anchor_at = Some(occurred_at);
    }
    unseen
}

fn clear_anchor(history: &mut History) {
    history.anchor = None;
    history.anchor_at = None;
}

fn reconcile_pushes(proposal: &mut Proposal, observation: PushObservation, now: OffsetDateTime) {
    let state = &mut proposal.next_state;
    let count = match observation {
        PushObservation::Native(mut native) => {
            let continuing = state.push == Some(PushState::Native);
            let rebasing = !continuing || native.gap || state.push_history.anchor.is_none();
            if rebasing {
                clear_anchor(&mut state.push_history);
            }
            if !continuing {
                state.native_push_baseline = Some(now);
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
                    rebasing,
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
    pulls.last_complete_at = Some(
        pulls
            .last_complete_at
            .map_or(now, |previous| previous.max(now)),
    );
    if observation.gap {
        clear_anchor(&mut pulls.history);
        if !seed {
            proposal.gaps.push(HistoryGap::Pull);
        }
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

    let rebasing = observation.gap || pulls.history.anchor.is_none();
    let unseen: Vec<_> = observation
        .transitions
        .into_iter()
        .filter(|record| {
            if !record_history(&mut pulls.history, &record.id, record.occurred_at, rebasing) {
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
    let mut latest = BTreeMap::new();
    for record in &unseen {
        if already_emitted.contains(&record.id) {
            if let Some(tracked) = pulls.requests.get_mut(&record.pr_id) {
                tracked
                    .seen_revisions
                    .extend(record.observed.revision.iter().cloned());
            }
            latest.remove(&record.pr_id);
        } else if apply_transition(&mut pulls.requests, record) && !seed {
            latest.insert(&record.pr_id, record);
            proposal.events.push(EventDraft {
                kind: action_kind(record.action),
                fields: record.observed.pr.fields.clone(),
            });
        } else {
            latest.remove(&record.pr_id);
        }
    }

    for (id, mut snapshot) in observation.snapshot {
        if let Some(native) = latest.get(&id)
            && let Some(tracked) = pulls.requests.get_mut(&id)
            && compare_prs(&tracked.observed, &snapshot) == Some(action_kind(native.action))
            && confirms_snapshot(native, &snapshot)
        {
            snapshot.revision = snapshot
                .revision
                .or_else(|| native.observed.revision.clone());
            let changed_at = tracked.changed_at.max(native.occurred_at);
            tracked.observe(snapshot, now);
            tracked.changed_at = changed_at;
            continue;
        }
        let kind = snapshot_event(&mut pulls.requests, id, snapshot, baseline, now, seed);
        proposal.events.extend(kind);
    }
}

fn confirms_snapshot(native: &PrTransition, snapshot: &ObservedPr) -> bool {
    let evidence = &native.observed;
    evidence.pr.state == snapshot.pr.state
        && (evidence.revision.is_none()
            || snapshot.revision.is_none()
            || evidence.revision == snapshot.revision)
        && compatible_heads(
            action_kind(native.action),
            &evidence.pr.head,
            &snapshot.pr.head,
        )
}

fn action_kind(action: PrAction) -> EventKind {
    match action {
        PrAction::Opened | PrAction::Reopened => EventKind::Opened,
        PrAction::Updated => EventKind::Updated,
        PrAction::Merged => EventKind::Merged,
        PrAction::Closed => EventKind::Closed,
    }
}

fn apply_transition(requests: &mut BTreeMap<String, TrackedPr>, record: &PrTransition) -> bool {
    if let Some(tracked) = requests.get_mut(&record.pr_id) {
        if record
            .observed
            .revision
            .as_ref()
            .is_some_and(|revision| tracked.seen_revisions.contains(revision))
        {
            return false;
        }

        let merge = record.action == PrAction::Merged;
        if merge || record.occurred_at >= tracked.observed_at {
            if tracked.observed.pr.state == PrState::Merged {
                return false;
            }
            let observed_at = tracked.observed_at.max(record.occurred_at);
            let changed_at = tracked.changed_at.max(record.occurred_at);
            tracked.observe(record.observed.clone(), observed_at);
            if merge {
                tracked.changed_at = changed_at;
            }
        } else {
            tracked
                .seen_revisions
                .extend(record.observed.revision.iter().cloned());
        }
    } else {
        requests.insert(
            record.pr_id.clone(),
            TrackedPr::new(record.observed.clone(), record.occurred_at),
        );
    }
    true
}

fn match_inferred(
    requests: &mut BTreeMap<String, TrackedPr>,
    records: &[PrTransition],
) -> BTreeSet<String> {
    let mut by_request = BTreeMap::<_, Vec<_>>::new();
    for native in records {
        by_request.entry(&native.pr_id).or_default().push(native);
    }
    let mut matched = BTreeSet::new();
    for (id, records) in by_request {
        if let Some(tracked) = requests.get_mut(id) {
            match_request_history(&mut tracked.inferred, &records, &mut matched);
        }
    }
    matched
}

fn match_request_history(
    inferred: &mut Vec<InferredTransition>,
    records: &[&PrTransition],
    matched: &mut BTreeSet<String>,
) {
    let mut exact = BTreeSet::new();
    let mut assignments = vec![None; inferred.len()];
    let mut lower_bounds = Vec::with_capacity(inferred.len());
    for (index, prior) in inferred.iter().enumerate() {
        let predecessor = index
            .checked_sub(1)
            .filter(|previous| inferred[*previous].through == prior.after);
        lower_bounds.push(predecessor.map_or(prior.after, |previous| lower_bounds[previous]));
        if let Some(revision) = &prior.revision
            && let Some(record) = records.iter().position(|native| {
                !exact.contains(&native.id)
                    && action_kind(native.action) == prior.kind
                    && native.observed.revision.as_ref() == Some(revision)
            })
        {
            exact.insert(records[record].id.clone());
            assignments[index] = Some(record);
        }
    }

    // Work backwards so repeated actions are matched to the latest compatible
    // snapshot while leaving earlier records available for its predecessors.
    let mut through = records.len();
    for (index, prior) in inferred.iter().enumerate().rev() {
        if assignments[index].is_none() {
            assignments[index] = records[..through].iter().rposition(|native| {
                !exact.contains(&native.id)
                    && native.occurred_at > lower_bounds[index]
                    && native.occurred_at <= prior.through
                    && compatible(prior, native)
            });
        }
        if let Some(record) = assignments[index] {
            through = through.min(record);
        }
    }

    let mut index = 0;
    let mut predecessor = None;
    inferred.retain_mut(|prior| {
        let next = assignments[index].map(|record| records[record]);
        index += 1;
        let inclusive = if let Some((through, occurred_at)) = predecessor
            && through == prior.after
            && occurred_at <= prior.after
        {
            prior.after = occurred_at;
            true
        } else {
            false
        };
        if let Some(record) = next
            && (exact.contains(&record.id)
                || record.occurred_at > prior.after
                || (inclusive && record.occurred_at == prior.after))
        {
            predecessor = Some((prior.through, record.occurred_at));
            matched.insert(record.id.clone());
            false
        } else {
            predecessor = None;
            true
        }
    });
}

fn compatible(prior: &InferredTransition, native: &PrTransition) -> bool {
    let head = &native.observed.pr.head;
    prior.kind == action_kind(native.action)
        && (prior.revision.is_none() || native.observed.revision.is_none())
        && compatible_heads(prior.kind, &prior.head, head)
}

fn compatible_heads(kind: EventKind, first: &Option<String>, second: &Option<String>) -> bool {
    match kind {
        EventKind::Updated => first == second && second.is_some(),
        _ => first.is_none() || second.is_none() || first == second,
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
        tracked.infer(kind, &snapshot, tracked.changed_at, now, seed);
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
            changed_at: observed_at,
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
        if compare_prs(&self.observed, &observed).is_some() {
            self.changed_at = now;
        }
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
