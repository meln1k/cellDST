use celld_logic::*;

fn config() -> Config {
    Config {
        max_resident: 2,
        max_activations: 2,
        max_evictions: 1,
        max_releases: 1,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease: false,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 1_000,
        idle_evict_ms: None,
        pressure: pressure::PressureConfig::default(),
    }
}

/// The op of the one effect of `effects` that `pick` matches.
fn op(effects: &[Effect], pick: impl Fn(&Effect) -> Option<OpId>) -> OpId {
    (effects.iter().find_map(pick)).unwrap_or_else(|| panic!("no such effect: {effects:?}"))
}

/// A request claims cell `c` over the record `found`, the claim comes back
/// ambiguous, its client gives up, and the owner read shows the claim
/// applied: the cell parks dormant at the claimed epoch, unrestored. Then
/// the node drains. Returns the drain's effects and how many release walks
/// kept an unrestored claim's record.
fn drain_after_unrestored_claim(found: Option<OwnerRecord>) -> (Vec<Effect>, u64) {
    let mut state = State::new("holder", config());
    let read_op = |effect: &Effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    };
    let request = Event::RequestAt {
        request: 1,
        cell: "c".into(),
        now_mono_ms: 100,
    };
    let effects = on_event(&mut state, request);
    let result = Ok(found);
    let read = op(&effects, read_op);
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: read,
            now_ms: 100,
            result,
        },
    );
    let (cas, epoch) = (effects.iter())
        .find_map(|effect| match effect {
            Effect::CasOwner { op, epoch, .. } => Some((*op, *epoch)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no claim: {effects:?}"));
    let result = Err(Failure::Ambiguous);
    let effects = on_event(&mut state, Event::OwnerCasCompleted { op: cas, result });
    let reconcile = op(&effects, read_op);
    on_event(&mut state, Event::Cancel { request: 1 });
    let applied = OwnerRecord {
        node: Some("holder".into()),
        epoch,
        etag: "claimed".into(),
    };
    let result = Ok(Some(applied));
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: reconcile,
            now_ms: 200,
            result,
        },
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Restore { .. })),
        "with no demand left the claim must park, not restore: {effects:?}"
    );
    let effects = on_event(&mut state, Event::ReleaseAll);
    let kept = (state.probes())
        .find(|(probe, _)| *probe == Probe::DormantKeptUnrestored)
        .map_or(0, |(_, times)| times);
    (effects, kept)
}

fn releases_c(effects: &[Effect]) -> bool {
    (effects.iter())
        .any(|effect| matches!(effect, Effect::ReleaseOwner { cell, .. } if cell == "c"))
}

#[test]
fn a_drain_keeps_a_cell_whose_claim_here_never_restored() {
    // This node owned c at epoch 3, and its claim of epoch 4 landed without
    // a restore. The restore is what folds the tail epoch 3 may have left in
    // this node's log, so a peer that adopted a released record would
    // restore from the bucket alone and lose those writes.
    let mine = OwnerRecord {
        node: Some("holder".into()),
        epoch: 3,
        etag: "e3".into(),
    };
    let (effects, kept) = drain_after_unrestored_claim(Some(mine));
    assert!(!releases_c(&effects), "the drain released c: {effects:?}");
    assert!(kept > 0, "the drain kept c without taking the branch");

    // A first claim has no earlier epoch here, so nothing is left unfolded
    // and the drain releases the record for a successor.
    let (effects, kept) = drain_after_unrestored_claim(None);
    assert!(releases_c(&effects), "the drain kept c: {effects:?}");
    assert_eq!(kept, 0);
}
