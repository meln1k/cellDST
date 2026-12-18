use super::*;
use futures_util::StreamExt as _;
use std::time::Duration;

/// The production timer queue yields entries in deadline order, then in
/// insertion order within one deadline, skips removed entries, and ends
/// when it is empty.
#[test]
fn delay_queue_yields_in_deadline_then_insertion_order() {
    test_runtime().block_on(async {
        let started = mono_ms();
        let mut queue = DelayQueue::new();
        queue.insert("late", Duration::from_millis(60));
        queue.insert("first", Duration::from_millis(20));
        queue.insert("second", Duration::from_millis(20));
        let removed = queue.insert("removed", Duration::from_millis(40));
        assert_eq!(queue.remove(&removed).into_inner(), "removed");
        assert_eq!(queue.len(), 3);

        let mut order = Vec::new();
        while let Some(expired) = queue.next().await {
            order.push((expired.into_inner(), mono_ms() - started));
        }
        let names: Vec<_> = order.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, ["first", "second", "late"]);
        assert!(order[0].1 >= 20, "fired early: {order:?}");
        assert!(order[2].1 >= 60, "fired early: {order:?}");
        assert!(queue.is_empty());
    });
}
