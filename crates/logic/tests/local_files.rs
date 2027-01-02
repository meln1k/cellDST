//! What a restarted node does with the live databases its predecessor left
//! (denoland/celld#290): it discards those of cells that moved on, and
//! keeps those a resume reuses or of cells it still owns.

mod common;

use celld_logic::*;

const NODE: &str = "n0";

fn discards(effects: &[Effect]) -> Vec<(CellId, Epoch)> {
    (effects.iter())
        .filter_map(|effect| match effect {
            Effect::DiscardLocal { cell, epoch } => Some((cell.clone(), *epoch)),
            _ => None,
        })
        .collect()
}

fn op_of(effects: &[Effect], cell: &str, pick: fn(&Effect) -> Option<(&str, OpId)>) -> OpId {
    (effects.iter())
        .filter_map(pick)
        .find_map(|(of, op)| (of == cell).then_some(op))
        .unwrap_or_else(|| panic!("no operation for {cell} in {effects:?}"))
}

fn read_op(effect: &Effect) -> Option<(&str, OpId)> {
    match effect {
        Effect::ReadOwner { op, cell } => Some((cell, *op)),
        _ => None,
    }
}

fn cas_op(effect: &Effect) -> Option<(&str, OpId)> {
    match effect {
        Effect::CasOwner { op, cell, .. } => Some((cell, *op)),
        _ => None,
    }
}

fn owner(node: &str, epoch: Epoch) -> Result<Option<OwnerRecord>, Failure> {
    Ok(Some(OwnerRecord {
        node: Some(node.into()),
        epoch,
        etag: format!("{node}-{epoch}"),
    }))
}

fn owner_read(
    state: &mut State,
    op: OpId,
    result: Result<Option<OwnerRecord>, Failure>,
) -> Vec<Effect> {
    on_event(
        state,
        Event::OwnerRead {
            op,
            now_ms: 10,
            result,
        },
    )
}

/// A process on `NODE` that holds its first node lease. With `resume`, its
/// predecessor left a clean reload certificate for generation `g0`, which
/// the lease it replaces names. Returns the effects of the lease landing.
fn leased(resume: bool) -> (State, Vec<Effect>) {
    let config = Config {
        max_activations: 8,
        max_resident: 8,
        ..common::leased::config(true)
    };
    let mut state = State::new(NODE, config);
    let spec = NodeLeaseSpec {
        addr: NODE.into(),
        peer_protocol: 1,
        generation: "g1".into(),
        resume_generation: resume.then(|| "g0".into()),
        ttl_ms: 10_000,
    };
    let effects = on_event(
        &mut state,
        Event::StartNodeLease {
            now_ms: 1,
            now_mono_ms: 1,
            spec,
        },
    );
    let read = (effects.iter())
        .find_map(|effect| match effect {
            Effect::ReadSelfNodeLease { op } => Some(*op),
            _ => None,
        })
        .expect("lease read");
    let predecessor = NodeLeaseRecord {
        node: NODE.into(),
        addr: NODE.into(),
        expires_ms: 5_000,
        peer_protocol: 1,
        generation: "g0".into(),
        log_state: None,
        etag: "lease-0".into(),
    };
    let effects = on_event(
        &mut state,
        Event::SelfNodeLeaseRead {
            op: read,
            now_ms: 1,
            now_mono_ms: 1,
            result: Ok(Some(predecessor)),
        },
    );
    let cas = (effects.iter())
        .find_map(|effect| match effect {
            Effect::CasNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("lease write");
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op: cas,
            now_mono_ms: 1,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "lease-1".into(),
            }),
            stamped_log_state: None,
        },
    );
    assert!(effects.contains(&Effect::ReadLocalCells), "{effects:?}");
    (state, effects)
}

fn live(id: &str, epoch: Epoch) -> LocalCell {
    LocalCell {
        id: id.into(),
        epoch,
        live: true,
    }
}

/// A resume claim whose write is ambiguous reads its record back naming
/// this node one epoch above the database it resumes. The restore it then
/// issues reuses that database, so nothing may discard it first.
#[test]
fn a_reconciled_resume_keeps_the_database_it_reuses() {
    let (mut state, _) = leased(true);
    let effects = on_event(
        &mut state,
        Event::LocalCellsRead {
            result: Ok(vec![live("c", 1)]),
        },
    );
    let read = op_of(&effects, "c", read_op);
    let effects = owner_read(&mut state, read, owner(NODE, 1));
    let cas = op_of(&effects, "c", cas_op);
    let effects = on_event(
        &mut state,
        Event::OwnerCasCompleted {
            op: cas,
            result: Err(Failure::Ambiguous),
        },
    );
    let reread = op_of(&effects, "c", read_op);
    let effects = owner_read(&mut state, reread, owner(NODE, 2));
    assert_eq!(discards(&effects), [], "{effects:?}");
    assert!(
        effects.iter().any(|effect| matches!(effect,
            Effect::Restore { cell, spec, .. } if cell == "c" && spec.epoch == 2 && spec.resume_local)),
        "{effects:?}"
    );
}

/// A restarted process that is not resuming discards the file of a cell
/// whose record names another node, even when a request made the cell
/// known before the scan came back, and keeps the file of a cell it still
/// owns: a later restart finds the cell by it.
#[test]
fn a_restart_discards_only_the_files_of_cells_that_moved() {
    let (mut state, _) = leased(false);
    // A request for `early` arrives before the scan: it reads the record,
    // which names n1, and routes there.
    let effects = on_event(
        &mut state,
        Event::Request {
            request: 1,
            cell: "early".into(),
        },
    );
    let early = op_of(&effects, "early", read_op);
    // A request for `routed` reads its record before the scan comes back.
    let effects = on_event(
        &mut state,
        Event::Request {
            request: 2,
            cell: "routed".into(),
        },
    );
    let routed = op_of(&effects, "routed", read_op);
    let effects = owner_read(&mut state, routed, owner("n1", 6));
    let lease = (effects.iter())
        .find_map(|effect| match effect {
            Effect::ReadNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("a read of n1's lease");
    let n1 = NodeLeaseRecord {
        node: "n1".into(),
        addr: "n1".into(),
        expires_ms: 60_000,
        peer_protocol: 1,
        generation: "g".into(),
        log_state: None,
        etag: "lease-n1".into(),
    };
    let mut effects = on_event(
        &mut state,
        Event::NodeLeaseRead {
            op: lease,
            now_ms: 10,
            result: Ok(Some(n1)),
        },
    );
    assert!(
        matches!(state.phase("routed"), Some(Phase::Remote { epoch: 6, .. })),
        "{:?}",
        state.phase("routed")
    );
    effects.extend(on_event(
        &mut state,
        Event::LocalCellsRead {
            result: Ok(vec![
                live("early", 3),
                live("kept", 2),
                live("moved", 4),
                live("routed", 6),
            ]),
        },
    ));
    let (kept, moved) = (
        op_of(&effects, "kept", read_op),
        op_of(&effects, "moved", read_op),
    );
    effects.extend(owner_read(&mut state, early, owner("n1", 5)));
    effects.extend(owner_read(&mut state, kept, owner(NODE, 2)));
    effects.extend(owner_read(&mut state, moved, owner("n1", 5)));
    let mut discarded = discards(&effects);
    discarded.sort();
    assert_eq!(
        discarded,
        [
            ("early".into(), 3),
            ("moved".into(), 4),
            ("routed".into(), 6)
        ],
        "{effects:?}"
    );
}
