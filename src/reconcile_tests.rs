use std::collections::BTreeMap;

use time::OffsetDateTime;

use crate::{domain::*, reconcile::reconcile};

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(seconds).unwrap()
}

fn poll(
    prior: &RepoState,
    seconds: i64,
    pushes: Option<PushObservation>,
    pulls: Option<PullObservation>,
) -> Proposal {
    reconcile(
        prior,
        RepoObservation {
            observed_at: at(seconds),
            pushes,
            pulls,
        },
    )
}

fn native(records: &[(&str, i64)], gap: bool) -> Option<PushObservation> {
    Some(PushObservation::Native(NativePushes {
        records: records
            .iter()
            .map(|(id, time)| NativePush {
                id: (*id).to_owned(),
                occurred_at: at(*time),
            })
            .collect(),
        gap,
    }))
}

fn refs(entries: &[(&str, &str)]) -> Option<PushObservation> {
    Some(PushObservation::Refs(
        entries
            .iter()
            .map(|(name, head)| ((*name).to_owned(), (*head).to_owned()))
            .collect(),
    ))
}

fn kinds(proposal: &Proposal) -> Vec<EventKind> {
    proposal.events.iter().map(|event| event.kind).collect()
}

#[test]
fn native_pushes_seed_silently_then_deduplicate_overlapping_and_delayed_history() {
    let seed = poll(
        &RepoState::default(),
        10,
        native(&[("first", 8), ("anchor", 9)], false),
        None,
    );
    assert!(seed.events.is_empty());

    let batch = poll(
        &seed.next_state,
        20,
        native(
            &[("new", 17), ("anchor", 9), ("early", 13), ("new", 17)],
            false,
        ),
        None,
    );
    assert_eq!(kinds(&batch), [EventKind::Pushed, EventKind::Pushed]);
    assert_eq!(batch.next_state.push_history.anchor.as_deref(), Some("new"));

    let delayed = poll(
        &batch.next_state,
        23,
        native(
            &[("anchor", 9), ("prior unseen", 7), ("delayed", 14)],
            false,
        ),
        None,
    );
    assert_eq!(kinds(&delayed), [EventKind::Pushed]);
    assert_eq!(
        delayed.next_state.push_history.anchor.as_deref(),
        Some("new")
    );
    assert!(delayed.gaps.is_empty());
}

#[test]
fn failed_pushes_preserve_history_and_a_proven_gap_is_reported() {
    let seed = poll(
        &RepoState::default(),
        10,
        native(&[("anchor", 9)], false),
        None,
    );
    let failed = poll(&seed.next_state, 12, None, Some(PullObservation::default()));
    assert_eq!(failed.next_state.push_history, seed.next_state.push_history);
    assert_eq!(failed.next_state.push, seed.next_state.push);

    let gap = poll(
        &failed.next_state,
        20,
        native(&[("after-gap", 19)], true),
        None,
    );
    assert_eq!(gap.gaps, [HistoryGap::Push]);
    assert_eq!(kinds(&gap), [EventKind::Pushed]);
}

#[test]
fn switching_strategies_seeds_silently_and_keeps_native_deduplication() {
    let seed = poll(
        &RepoState::default(),
        10,
        native(&[("old", 9)], false),
        None,
    );
    let refs_seed = poll(&seed.next_state, 20, refs(&[("main", "a")]), None);
    assert!(refs_seed.events.is_empty());
    let native_seed = poll(
        &refs_seed.next_state,
        30,
        native(&[("different", 27)], false),
        None,
    );
    assert!(native_seed.events.is_empty());
    let replay = poll(
        &native_seed.next_state,
        40,
        native(&[("old", 34)], false),
        None,
    );
    assert!(replay.events.is_empty());
}

#[test]
fn ref_differencing_emits_each_creation_deletion_and_move_including_repeat_targets() {
    let seed = poll(
        &RepoState::default(),
        10,
        refs(&[("main", "a"), ("tag", "z")]),
        None,
    );
    assert!(seed.events.is_empty());
    let first = poll(
        &seed.next_state,
        20,
        refs(&[("main", "b"), ("other", "x")]),
        None,
    );
    assert_eq!(kinds(&first), vec![EventKind::Pushed; 3]);
    let back = poll(
        &first.next_state,
        30,
        refs(&[("main", "a"), ("other", "x")]),
        None,
    );
    assert_eq!(kinds(&back), [EventKind::Pushed]);
    let repeat = poll(
        &back.next_state,
        40,
        refs(&[("main", "b"), ("other", "x")]),
        None,
    );
    assert_eq!(kinds(&repeat), [EventKind::Pushed]);
    assert!(
        poll(
            &repeat.next_state,
            50,
            refs(&[("main", "b"), ("other", "x")]),
            None
        )
        .events
        .is_empty()
    );
}

fn pr(state: PrState, head: Option<&str>, revision: Option<&str>) -> ObservedPr {
    ObservedPr {
        pr: Pr {
            state,
            head: head.map(str::to_owned),
            fields: PrFields::default(),
        },
        revision: revision.map(str::to_owned),
    }
}

fn pulls(entry: Option<ObservedPr>, transitions: Vec<PrTransition>) -> Option<PullObservation> {
    Some(PullObservation {
        snapshot: BTreeMap::from_iter(entry.map(|pr| ("42".to_owned(), pr))),
        transitions,
        gap: false,
    })
}

fn action(id: &str, seconds: i64, action: PrAction, observed: ObservedPr) -> PrTransition {
    PrTransition {
        id: id.to_owned(),
        pr_id: "42".to_owned(),
        occurred_at: at(seconds),
        action,
        observed,
    }
}

#[test]
fn snapshot_lifecycle_preserves_missing_observations_and_ignores_metadata() {
    let a = pr(PrState::Open, Some("a"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(a.clone()), vec![]),
    );
    assert!(seed.events.is_empty());
    let mut metadata = pr(PrState::Open, None, None);
    metadata.pr.fields.target_branch = Some("main".to_owned());
    let edit = poll(&seed.next_state, 20, None, pulls(Some(metadata), vec![]));
    assert!(edit.events.is_empty());
    let absent = poll(&edit.next_state, 30, None, pulls(None, vec![]));
    let unchanged = poll(&absent.next_state, 40, None, pulls(Some(a), vec![]));
    assert!(unchanged.events.is_empty());
    let b = pr(PrState::Open, Some("b"), None);
    let updated = poll(
        &unchanged.next_state,
        50,
        None,
        pulls(Some(b.clone()), vec![]),
    );
    assert_eq!(kinds(&updated), [EventKind::Updated]);
    let closed = poll(
        &updated.next_state,
        60,
        None,
        pulls(Some(pr(PrState::Closed, None, None)), vec![]),
    );
    assert_eq!(kinds(&closed), [EventKind::Closed]);
    let reopened = poll(&closed.next_state, 70, None, pulls(Some(b), vec![]));
    assert_eq!(kinds(&reopened), [EventKind::Opened]);
    let merged = poll(
        &reopened.next_state,
        80,
        None,
        pulls(Some(pr(PrState::Merged, Some("c"), None)), vec![]),
    );
    assert_eq!(kinds(&merged), [EventKind::Merged]);
}

#[test]
fn newly_observed_terminal_pr_emits_only_its_terminal_action() {
    let seed = poll(&RepoState::default(), 10, None, pulls(None, vec![]));
    let merged = poll(
        &seed.next_state,
        20,
        None,
        pulls(Some(pr(PrState::Merged, None, None)), vec![]),
    );
    assert_eq!(kinds(&merged), [EventKind::Merged]);
    let closed = poll(
        &seed.next_state,
        20,
        None,
        pulls(Some(pr(PrState::Closed, None, None)), vec![]),
    );
    assert_eq!(kinds(&closed), [EventKind::Closed]);
}

#[test]
fn native_history_replays_close_and_reopen_in_time_order_despite_identical_snapshot() {
    let open = pr(PrState::Open, Some("a"), None);
    let closed = pr(PrState::Closed, Some("a"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(open.clone()), vec![]),
    );
    let records = vec![
        action("reopen", 14, PrAction::Reopened, open.clone()),
        action("close", 13, PrAction::Closed, closed),
    ];
    let first = poll(
        &seed.next_state,
        20,
        None,
        pulls(Some(open.clone()), records.clone()),
    );
    assert_eq!(kinds(&first), [EventKind::Closed, EventKind::Opened]);
    let replay = poll(&first.next_state, 30, None, pulls(Some(open), records));
    assert!(replay.events.is_empty());
}

#[test]
fn late_native_record_matches_snapshot_once_and_later_close_is_a_new_event() {
    for revision in [None, Some("close revision")] {
        let open = pr(PrState::Open, Some("a"), None);
        let closed = pr(PrState::Closed, None, revision);
        let seed = poll(
            &RepoState::default(),
            10,
            None,
            pulls(Some(open.clone()), vec![]),
        );
        let inferred = poll(
            &seed.next_state,
            20,
            None,
            pulls(Some(closed.clone()), vec![]),
        );
        assert_eq!(kinds(&inferred), [EventKind::Closed]);
        let later_close = pr(PrState::Closed, Some("a"), None);
        let late = poll(
            &inferred.next_state,
            40,
            None,
            pulls(
                Some(later_close.clone()),
                vec![
                    action(
                        "old",
                        17,
                        PrAction::Closed,
                        pr(PrState::Closed, Some("a"), revision),
                    ),
                    action("reopen", 25, PrAction::Reopened, open),
                    action("new", 35, PrAction::Closed, later_close),
                ],
            ),
        );
        assert_eq!(kinds(&late), [EventKind::Opened, EventKind::Closed]);
    }
}

#[test]
fn newer_native_merge_wins_over_previously_observed_close_revision() {
    let open = pr(PrState::Open, Some("a"), Some("open"));
    let original = pr(PrState::Closed, Some("a"), Some("closed"));
    let seed = poll(&RepoState::default(), 10, None, pulls(Some(open), vec![]));
    let closed = poll(
        &seed.next_state,
        20,
        None,
        pulls(Some(original.clone()), vec![]),
    );
    let merged = poll(
        &closed.next_state,
        30,
        None,
        pulls(
            Some(original.clone()),
            vec![action(
                "merge",
                24,
                PrAction::Merged,
                pr(PrState::Merged, None, Some("merged")),
            )],
        ),
    );
    assert_eq!(kinds(&merged), [EventKind::Merged]);
    assert!(
        poll(&merged.next_state, 40, None, pulls(Some(original), vec![]))
            .events
            .is_empty()
    );
}

#[test]
fn pull_gap_is_independent_of_failed_push_and_failed_pull_does_not_advance_history() {
    let seed = poll(
        &RepoState::default(),
        10,
        refs(&[("main", "a")]),
        pulls(None, vec![]),
    );
    let failed = poll(&seed.next_state, 20, refs(&[("main", "b")]), None);
    assert_eq!(kinds(&failed), [EventKind::Pushed]);
    assert_eq!(failed.next_state.pulls, seed.next_state.pulls);
    let gap = poll(
        &failed.next_state,
        30,
        None,
        Some(PullObservation {
            gap: true,
            ..PullObservation::default()
        }),
    );
    assert_eq!(gap.gaps, [HistoryGap::Pull]);
    assert_eq!(gap.next_state.push, failed.next_state.push);
}

#[test]
fn reentering_native_mode_reseeds_anchor_even_when_all_ids_are_known() {
    let seed = poll(
        &RepoState::default(),
        10,
        native(&[("old", 9)], false),
        None,
    );
    let refs_seed = poll(&seed.next_state, 20, refs(&[]), None);
    let native_seed = poll(
        &refs_seed.next_state,
        30,
        native(&[("old", 9)], false),
        None,
    );
    assert_eq!(
        native_seed.next_state.push_history.anchor.as_deref(),
        Some("old")
    );
    assert!(native_seed.events.is_empty());
}

#[test]
fn merge_takes_precedence_over_close_for_the_same_revision() {
    let seed = poll(&RepoState::default(), 10, None, pulls(None, vec![]));
    let merged = pr(PrState::Merged, None, Some("same"));
    let first = poll(
        &seed.next_state,
        20,
        None,
        pulls(
            Some(merged.clone()),
            vec![
                action(
                    "close",
                    15,
                    PrAction::Closed,
                    pr(PrState::Closed, None, Some("same")),
                ),
                action("merge", 15, PrAction::Merged, merged),
            ],
        ),
    );
    assert_eq!(kinds(&first), [EventKind::Merged]);
}

#[test]
fn native_actions_with_equal_timestamps_follow_provider_order() {
    let open = pr(PrState::Open, Some("a"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(open.clone()), vec![]),
    );
    let first = poll(
        &seed.next_state,
        20,
        None,
        pulls(
            Some(open.clone()),
            vec![
                action(
                    "z",
                    15,
                    PrAction::Closed,
                    pr(PrState::Closed, Some("a"), None),
                ),
                action("a", 15, PrAction::Reopened, open),
            ],
        ),
    );
    assert_eq!(kinds(&first), [EventKind::Closed, EventKind::Opened]);
}

#[test]
fn late_native_repeats_match_the_final_compatible_action_in_the_snapshot_interval() {
    let open = pr(PrState::Open, Some("a"), None);
    let closed = pr(PrState::Closed, Some("a"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(open.clone()), vec![]),
    );
    let inferred = poll(
        &seed.next_state,
        20,
        None,
        pulls(Some(closed.clone()), vec![]),
    );
    let late = poll(
        &inferred.next_state,
        30,
        None,
        pulls(
            Some(closed.clone()),
            vec![
                action("first-close", 13, PrAction::Closed, closed.clone()),
                action("reopen", 14, PrAction::Reopened, open),
                action("second-close", 15, PrAction::Closed, closed),
            ],
        ),
    );
    assert_eq!(kinds(&late), [EventKind::Closed, EventKind::Opened]);
}

#[test]
fn proven_push_gap_rebases_to_seen_history_or_clears_an_empty_anchor() {
    let seed = poll(
        &RepoState::default(),
        10,
        native(&[("available", 7), ("lost", 8)], false),
        None,
    );
    for (available, expected) in [
        (vec![("available", 7)], Some(("available", at(7)))),
        (vec![], None),
    ] {
        let gap = poll(&seed.next_state, 20, native(&available, true), None);
        let history = &gap.next_state.push_history;
        assert_eq!(history.anchor.as_deref().zip(history.anchor_at), expected);
        assert_eq!(history.seen, seed.next_state.push_history.seen);
        assert_eq!(
            gap.next_state.native_push_baseline,
            seed.next_state.native_push_baseline
        );
        assert!(gap.events.is_empty());
    }
}

#[test]
fn proven_pull_gap_rebases_to_seen_history_or_clears_an_empty_anchor() {
    let open = pr(PrState::Open, Some("a"), None);
    let older = action("available", 7, PrAction::Opened, open.clone());
    let newer = action("lost", 8, PrAction::Updated, open.clone());
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(open), vec![older.clone(), newer]),
    );
    for (transitions, expected) in [(vec![older], Some(("available", at(7)))), (vec![], None)] {
        let gap = poll(
            &seed.next_state,
            20,
            None,
            Some(PullObservation {
                gap: true,
                transitions,
                ..PullObservation::default()
            }),
        );
        let history = &gap.next_state.pulls.history;
        assert_eq!(history.anchor.as_deref().zip(history.anchor_at), expected);
        assert_eq!(history.seen, seed.next_state.pulls.history.seen);
        assert_eq!(
            gap.next_state.pulls.baseline,
            seed.next_state.pulls.baseline
        );
        assert!(gap.events.is_empty());
    }
}

#[test]
fn delayed_native_close_reconciles_current_snapshot_once_and_allows_reopen() {
    for revision in [None, Some("close")] {
        let open = pr(PrState::Open, Some("a"), None);
        let closed = pr(PrState::Closed, Some("a"), revision);
        let seed = poll(
            &RepoState::default(),
            10,
            None,
            pulls(Some(open.clone()), vec![]),
        );
        let interim = poll(
            &seed.next_state,
            20,
            None,
            pulls(Some(open.clone()), vec![]),
        );
        let late = poll(
            &interim.next_state,
            30,
            None,
            pulls(
                Some(closed.clone()),
                vec![action("late-close", 15, PrAction::Closed, closed.clone())],
            ),
        );
        assert_eq!(kinds(&late), [EventKind::Closed]);
        assert_eq!(
            late.next_state.pulls.requests["42"].observed.pr.state,
            PrState::Closed
        );
        let repeated = poll(&late.next_state, 40, None, pulls(Some(closed), vec![]));
        assert!(repeated.events.is_empty());
        let reopened = poll(&repeated.next_state, 50, None, pulls(Some(open), vec![]));
        assert_eq!(kinds(&reopened), [EventKind::Opened]);
    }
}

#[test]
fn delayed_history_uses_last_state_change_for_snapshot_match() {
    let open = pr(PrState::Open, Some("a"), None);
    let closed = pr(PrState::Closed, Some("a"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(open.clone()), vec![]),
    );
    let interim = poll(
        &seed.next_state,
        20,
        None,
        pulls(Some(open.clone()), vec![]),
    );
    let inferred = poll(
        &interim.next_state,
        30,
        None,
        pulls(Some(closed.clone()), vec![]),
    );
    assert_eq!(kinds(&inferred), [EventKind::Closed]);
    let late = poll(
        &inferred.next_state,
        40,
        None,
        pulls(
            Some(closed.clone()),
            vec![
                action("late-close", 15, PrAction::Closed, closed.clone()),
                action("real-reopen", 34, PrAction::Reopened, open),
                action("real-close", 36, PrAction::Closed, closed),
            ],
        ),
    );
    assert_eq!(kinds(&late), [EventKind::Opened, EventKind::Closed]);
}

#[test]
fn delayed_native_head_changes_match_a_chain_of_inferred_updates() {
    let a = pr(PrState::Open, Some("a"), None);
    let b = pr(PrState::Open, Some("b"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(a.clone()), vec![]),
    );
    let first = poll(&seed.next_state, 20, None, pulls(Some(b.clone()), vec![]));
    assert_eq!(kinds(&first), [EventKind::Updated]);
    let second = poll(&first.next_state, 30, None, pulls(Some(a.clone()), vec![]));
    assert_eq!(kinds(&second), [EventKind::Updated]);
    let delayed = poll(
        &second.next_state,
        40,
        None,
        pulls(
            Some(b.clone()),
            vec![
                action("to-b", 12, PrAction::Updated, b.clone()),
                action(
                    "back-to-a",
                    15,
                    PrAction::Updated,
                    pr(PrState::Open, Some("a"), None),
                ),
                action("later-to-b", 35, PrAction::Updated, b),
            ],
        ),
    );
    // The last transition is genuine. The previously inferred updates are deduplicated.
    assert_eq!(kinds(&delayed), [EventKind::Updated]);
}

#[test]
fn previously_seen_records_restore_anchors_after_an_empty_gap() {
    let record = action("action", 8, PrAction::Opened, pr(PrState::Open, None, None));
    let seed = poll(
        &RepoState::default(),
        10,
        native(&[("push", 9)], false),
        pulls(None, vec![record.clone()]),
    );
    let gap = poll(
        &seed.next_state,
        20,
        native(&[], true),
        Some(PullObservation {
            gap: true,
            ..PullObservation::default()
        }),
    );
    let restored = poll(
        &gap.next_state,
        30,
        native(&[("push", 9)], false),
        pulls(None, vec![record]),
    );
    assert!(restored.events.is_empty());
    assert_eq!(
        restored.next_state.push_history.anchor.as_deref(),
        Some("push")
    );
    assert_eq!(
        restored.next_state.pulls.history.anchor.as_deref(),
        Some("action")
    );
}

#[test]
fn delayed_native_chain_matches_equal_timestamps_in_provider_order() {
    let a = pr(PrState::Open, Some("a"), None);
    let b = pr(PrState::Open, Some("b"), None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(a.clone()), vec![]),
    );
    let first = poll(&seed.next_state, 20, None, pulls(Some(b.clone()), vec![]));
    let second = poll(&first.next_state, 30, None, pulls(Some(a.clone()), vec![]));
    let delayed = poll(
        &second.next_state,
        40,
        None,
        pulls(
            Some(a.clone()),
            vec![
                action("z-to-b", 15, PrAction::Updated, b),
                action("a-back-to-a", 15, PrAction::Updated, a),
            ],
        ),
    );
    assert!(delayed.events.is_empty());
}

#[test]
fn delayed_merge_is_terminal_even_when_the_snapshot_omits_the_pull_request() {
    let open = pr(PrState::Open, Some("a"), None);
    let merged = pr(PrState::Merged, None, None);
    let seed = poll(
        &RepoState::default(),
        10,
        None,
        pulls(Some(open.clone()), vec![]),
    );
    let interim = poll(&seed.next_state, 20, None, pulls(Some(open), vec![]));
    let late = poll(
        &interim.next_state,
        30,
        None,
        pulls(
            None,
            vec![action("merge", 15, PrAction::Merged, merged.clone())],
        ),
    );
    assert_eq!(kinds(&late), [EventKind::Merged]);
    let tracked = &late.next_state.pulls.requests["42"];
    assert_eq!(tracked.observed.pr.state, PrState::Merged);
    assert_eq!(tracked.observed_at, at(20));
    let confirmed = poll(&late.next_state, 40, None, pulls(Some(merged), vec![]));
    assert!(confirmed.events.is_empty());
}
