//! Helpers for `jiff::Timestamp`.

use jiff::Timestamp;
use serde::Serializer;

/// Drops everything below microseconds, the precision of the DB.
pub(crate) fn trunc_to_micros(timestamp: Timestamp) -> Timestamp {
    Timestamp::from_microsecond(timestamp.as_microsecond()).expect("truncation stays in range")
}

/// Serializes a timestamp with 0, 3, 6 or 9 fractional digits, as few as it needs. Jiff's own
/// format drops all trailing zeros, so the number of digits would vary from value to value.
pub(crate) fn serialize<S: Serializer>(
    timestamp: &Timestamp,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let digits = match timestamp.subsec_nanosecond() {
        0 => 0,
        ns if ns % 1_000_000 == 0 => 3,
        ns if ns % 1_000 == 0 => 6,
        _ => 9,
    };
    serializer.collect_str(&format_args!("{timestamp:.digits$}"))
}

/// Like `serialize`, for optional timestamps.
pub(crate) fn serialize_opt<S: Serializer>(
    timestamp: &Option<Timestamp>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match timestamp {
        Some(timestamp) => serialize(timestamp, serializer),
        None => serializer.serialize_none(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_whole_groups_of_digits() {
        for (input, expected) in [
            ("2026-10-23T09:57:10Z", "2026-10-23T09:57:10Z"),
            ("2026-10-23T09:57:10.5Z", "2026-10-23T09:57:10.500Z"),
            ("2026-10-23T09:57:10.01298Z", "2026-10-23T09:57:10.012980Z"),
            ("2026-10-23T09:57:10.012982Z", "2026-10-23T09:57:10.012982Z"),
            (
                "2026-10-23T09:57:10.01837564Z",
                "2026-10-23T09:57:10.018375640Z",
            ),
        ] {
            let timestamp: Timestamp = input.parse().unwrap();
            let json = serialize(&timestamp, serde_json::value::Serializer).unwrap();
            assert_eq!(json, expected);
            let json = serialize_opt(&Some(timestamp), serde_json::value::Serializer).unwrap();
            assert_eq!(json, expected);
        }
    }

    #[test]
    fn truncates_to_micros() {
        let timestamp: Timestamp = "2026-10-23T09:57:10.012982999Z".parse().unwrap();
        assert_eq!(
            trunc_to_micros(timestamp).to_string(),
            "2026-10-23T09:57:10.012982Z"
        );
    }
}
