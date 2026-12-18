use celld_logic::cron::{next_after, parse};

/// The last minute boundary an `i64` millisecond timestamp can hold.
const LAST_MINUTE_MS: i64 = i64::MAX / 60_000 * 60_000;

#[test]
fn next_after_returns_none_past_the_last_representable_minute() {
    let every_minute = parse("* * * * *").unwrap();
    let daily = parse("0 0 * * *").unwrap();

    // The last occurrence that fits is still found, and is strictly after.
    assert_eq!(
        next_after(&every_minute, LAST_MINUTE_MS - 1),
        Some(LAST_MINUTE_MS)
    );
    // Past it nothing fits: no occurrence, rather than a wrapped timestamp
    // before `after_ms` that an alarm would treat as already due.
    assert_eq!(next_after(&every_minute, LAST_MINUTE_MS), None);
    assert_eq!(next_after(&every_minute, i64::MAX), None);
    assert_eq!(next_after(&daily, LAST_MINUTE_MS - 1), None);
}
