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
    // Past it nothing fits: no occurrence, rather than a wrapped negative
    // timestamp before `after_ms`.
    assert_eq!(next_after(&every_minute, LAST_MINUTE_MS), None);
    assert_eq!(next_after(&daily, LAST_MINUTE_MS - 1), None);
    // A sparse expression walks years of days near the top of the range
    // before its next match, and must not overflow on the way.
    for expression in ["* * * * *", "0 0 * * *", "0 0 29 2 *"] {
        let cron = parse(expression).unwrap();
        assert_eq!(next_after(&cron, i64::MAX), None, "{expression}");
    }
}

/// `L-<n>W` fires once a month, on the weekday (Monday to Friday) of the
/// month nearest the day `n` before its last, and not at all in a month
/// shorter than `n + 1` days; `LW` on the weekday nearest the last day.
/// This is the day Cloudflare fires on: the pinned dates are what saffron's
/// `next_after` returns.
#[test]
fn last_offset_weekday_fires_once_on_the_nearest_weekday() {
    for (expression, after, next) in [
        // August 29, 2026 is a Saturday: Friday the 28th, and not Monday
        // the 31st before September 28.
        ("0 0 L-2W * *", 1_785_542_400_000, 1_787_875_200_000),
        ("0 0 L-2W * *", 1_787_875_200_000, 1_790_553_600_000),
        // April 27, 2025 is a Sunday: Monday the 28th.
        ("0 0 L-3W * *", 1_743_465_600_000, 1_745_798_400_000),
        // August 1, 2026 is a Saturday: Monday the 3rd, inside the month.
        ("0 0 L-30W * *", 1_785_456_000_000, 1_785_715_200_000),
        // November 2026 has 30 days, so no day; not Monday the 2nd but
        // December 1.
        ("0 0 L-30W * *", 1_793_491_200_000, 1_796_083_200_000),
    ] {
        let cron = parse(expression).unwrap();
        assert_eq!(
            next_after(&cron, after),
            Some(next),
            "{expression} after {after}"
        );
    }

    // Cloudflare's offsets run from 1: `LW` is not spelled `L-0W`.
    for expression in ["0 0 L-0W * *", "0 0 L-0 * *"] {
        assert!(parse(expression).is_err(), "{expression}");
    }

    // `LW`, which resolves its day the same way, is offset 0.
    for offset in 0..=30 {
        let expression = match offset {
            0 => "0 0 LW * *".to_string(),
            _ => format!("0 0 L-{offset}W * *"),
        };
        assert_fires_on_nearest_weekday(&expression, |last| last - offset);
    }
}

/// `<d>W` fires once a month, on the weekday (Monday to Friday) of the month
/// nearest day `d`, and not at all in a month without day `d`. The pinned
/// dates are what saffron's `next_after` returns.
#[test]
fn closest_weekday_fires_once_and_never_past_the_month_end() {
    for (expression, after, next) in [
        // April 30, 2027 is a Friday and April has no 31st: not that Friday
        // but Monday, May 31.
        ("0 0 31W * *", 1_806_537_600_000, 1_811_721_600_000),
        // February 2031 has 28 days and the 28th is a Friday: no day, and
        // not that Friday but Friday, March 28, before Saturday the 29th.
        ("0 0 29W * *", 1_927_670_400_000, 1_932_422_400_000),
        // February 2036 has 29 days and the 29th is a Friday: no day, and
        // not that Friday but Monday, March 31, after Sunday the 30th.
        ("0 0 30W * *", 2_085_436_800_000, 2_090_534_400_000),
        // May 1, 2027 is a Saturday: Monday the 3rd, inside the month.
        ("0 0 1W * *", 1_809_043_200_000, 1_809_302_400_000),
    ] {
        let cron = parse(expression).unwrap();
        assert_eq!(
            next_after(&cron, after),
            Some(next),
            "{expression} after {after}"
        );
    }

    for target in 1..=31 {
        assert_fires_on_nearest_weekday(&format!("0 0 {target}W * *"), |_| target);
    }
}

/// Walks `expression`, which fires at midnight, over one whole 400-year
/// Gregorian cycle, which meets every month length and starting weekday. It
/// must fire once in each month on the weekday (Monday to Friday) nearest
/// the day `target(last)` names, where `last` is the month's last day, and
/// not at all in a month without that day.
fn assert_fires_on_nearest_weekday(expression: &str, target: impl Fn(i64) -> i64) {
    const DAY_MS: i64 = 86_400_000;
    let cron = parse(expression).unwrap();
    let (mut first_of_month, mut expected) = (0i64, Vec::new());
    for year in 1970..2370 {
        for month in 1..=12 {
            let last = days_in_month(year, month);
            let target = target(last);
            // 1970-01-01, day 0, was a Thursday; Sunday is 0.
            let weekday = |day: i64| (first_of_month + day - 1 + 4).rem_euclid(7);
            if (1..=last).contains(&target) {
                let nearest = (1..=last)
                    .filter(|&day| (1..=5).contains(&weekday(day)))
                    .min_by_key(|&day| (day - target).abs())
                    .unwrap();
                expected.push((first_of_month + nearest - 1) * DAY_MS);
            }
            first_of_month += last;
        }
    }
    let end = first_of_month * DAY_MS;
    let mut fired = Vec::new();
    let mut after = -1;
    while let Some(at) = next_after(&cron, after).filter(|&at| at < end) {
        fired.push(at);
        after = at;
    }
    assert_eq!(fired, expected, "{expression}");
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        _ => 28,
    }
}
