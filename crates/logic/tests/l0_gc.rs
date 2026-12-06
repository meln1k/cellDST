use celld_logic::l0_gc::{plan, ListedL1, Mark, Pass, Waits};

fn l1(min: u64, max: u64, age_ms: u64) -> ListedL1 {
    ListedL1 { min, max, age_ms }
}

const WAITS: Waits = Waits {
    tick_ms: 30_000,
    retry_ms: 300_000,
    settled_ms: 3_600_000,
};

/// A paged epoch from txid 10: its marker stays, a merged L0 across two
/// settled L1 objects goes, and an L1 still in its grace keeps its L0
/// objects, holds the watermark below it, and says when it settles.
#[test]
fn keeps_the_marker_and_what_no_settled_l1_spans() {
    let l0 = [(10, 10), (11, 19), (20, 25), (26, 30), (31, 40), (41, 41)];
    // (41, 41) is the newest and stays whatever covers it.
    let l1 = [l1(10, 22, 300_000), l1(23, 30, 300_000), l1(31, 40, 10_000)];
    let plan = plan(&l0, &l1, 10, 60_000, 40);
    assert_eq!(plan.delete, [1, 2, 3]);
    assert_eq!(plan.through, 30);
    assert_eq!(plan.settles_in_ms, Some(50_000));
}

/// An epoch that opens at txid 1 has no marker, so its first L0 object
/// goes, but its newest stays though an L1 covers it: a replica that
/// forgets its position finds it again in the L0 listing. Every covered
/// object goes in one pass, listed in any order.
#[test]
fn keeps_the_newest_l0_object_when_compaction_reached_the_tip() {
    let plan = plan(&[(3, 3), (1, 1), (2, 2)], &[l1(1, 3, 60_000)], 1, 60_000, 3);
    assert_eq!(plan.delete, [1, 2]);
    assert_eq!(plan.through, 3);
    assert_eq!(plan.settles_in_ms, None);
}

/// A pass that deletes nothing and waits for nothing, here because the
/// listing shows no L1 yet though compaction folded through 9, decides the epoch through the fold, so
/// it waits for the next fold or the hourly recheck instead of relisting
/// every tick. A pass that waits for an L1 keeps its watermark below it.
#[test]
fn an_idle_pass_decides_through_the_fold() {
    let idle = plan(&[(1, 4), (5, 9)], &[], 1, 60_000, 9);
    assert_eq!((idle.delete.len(), idle.through), (0, 9));
    let (wait, mark) = Mark::default().after(&Pass::Planned(idle), WAITS);
    assert_eq!(wait, 0);
    assert_eq!(mark.due_after(9, WAITS), WAITS.settled_ms);
    assert_eq!(mark.due_after(10, WAITS), 0);

    let waiting = plan(&[(1, 4), (5, 9)], &[l1(1, 4, 0)], 1, 60_000, 9);
    assert_eq!((waiting.through, waiting.settles_in_ms), (0, Some(60_000)));
    let (wait, mark) = Mark::default().after(&Pass::Planned(waiting), WAITS);
    assert_eq!((wait, mark.through), (60_000, 0));
}

/// Failed passes in a row back off: the next tick, then 1, 3, 7 and 15
/// ticks more, and no further; the watermark stays. A success resets the
/// count, and a pass that lost ownership waits the retry.
#[test]
fn failed_passes_back_off_and_a_success_resets() {
    let mut mark = Mark {
        through: 7,
        failures: 0,
    };
    let mut waits = Vec::new();
    for _ in 0..6 {
        let (wait, next) = mark.after(&Pass::Failed, WAITS);
        waits.push(wait / WAITS.tick_ms);
        mark = next;
    }
    assert_eq!(waits, [0, 1, 3, 7, 15, 15]);
    assert_eq!((mark.through, mark.failures), (7, 6));
    assert_eq!(mark.after(&Pass::NotOwned, WAITS), (WAITS.retry_ms, mark));
    let done = plan(&[], &[], 1, 0, 8);
    let (_, reset) = mark.after(&Pass::Planned(done), WAITS);
    assert_eq!((reset.through, reset.failures), (8, 0));
}
