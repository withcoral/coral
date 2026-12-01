// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use coral_db::UnixNanos;

use super::read_time;

/// A time reads only in its one form, to the nanosecond.
#[test]
fn reads_a_time() {
    let cases = [
        ("2026-11-25T10:15:42Z", Some(1_795_601_742_000_000_000)),
        ("2026-11-25T10:15:42.5Z", Some(1_795_601_742_500_000_000)),
        (
            "2026-11-25T10:15:42.123456789Z",
            Some(1_795_601_742_123_456_789),
        ),
        ("1970-01-01T00:00:00Z", Some(0)),
        ("2026-11-25T10:15:42", None),
        ("2026-11-25T10:15:42+00:00", None),
        ("2026-11-25T10:15:42.Z", None),
        ("2026-11-25T10:15:42.1234567890Z", None),
        ("2026-11-25T10:15:42.-1Z", None),
        ("2026-11-25 10:15:42Z", None),
        ("2026-11-25T10:15:60Z", None),
        ("2026-11-25T24:00:00Z", None),
        ("2026-02-29T10:15:42Z", None),
        ("+026-11-25T10:15:42Z", None),
        ("02026-11-25T10:15:42Z", None),
        ("2026-1-25T10:15:42Z", None),
        ("", None),
    ];
    for (value, expected) in cases {
        assert_eq!(read_time(value), expected.map(UnixNanos::new), "{value}");
    }
}
