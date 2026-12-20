use crate::range::{ByteRange, parse_ranges, resolve_range};

// TEST:(unit): Parses inclusive explicit byte ranges.
#[test]
fn parses_closed_range_with_inclusive_end() {
    assert_eq!(
        parse_ranges(b"bytes=3-8"),
        Some(vec![ByteRange::Closed { start: 3, end: 8 }])
    );
}

// TEST:(unit): Ignores malformed or unsupported range forms.
#[test]
fn ignores_malformed_and_non_single_range_fields() {
    let cases: [&[u8]; 2] = [b"items=0-2", b"bytes=8-3"];
    for header in cases {
        assert_eq!(parse_ranges(header), None, "accepted {header:?}");
    }
}

// TEST:(unit): Rejects overflowing range offsets.
#[test]
fn ignores_range_offsets_that_overflow() {
    assert_eq!(parse_ranges(b"bytes=18446744073709551616-20"), None);
}

// TEST:(unit): Parses open-ended and suffix range forms.
#[test]
fn parses_open_ended_and_suffix_ranges() {
    assert_eq!(
        parse_ranges(b"bytes=5-"),
        Some(vec![ByteRange::From { start: 5 }])
    );
    assert_eq!(
        parse_ranges(b"bytes=-3"),
        Some(vec![ByteRange::Suffix { length: 3 }])
    );
}

// TEST:(unit): Resolves range forms against artifact length.
#[test]
fn resolves_open_ended_and_suffix_ranges() {
    assert_eq!(
        resolve_range(ByteRange::From { start: 5 }, 10),
        Some(ByteRange::Closed { start: 5, end: 9 })
    );
    assert_eq!(
        resolve_range(ByteRange::Suffix { length: 3 }, 10),
        Some(ByteRange::Closed { start: 7, end: 9 })
    );
    assert_eq!(
        resolve_range(ByteRange::Suffix { length: 50 }, 10),
        Some(ByteRange::Closed { start: 0, end: 9 })
    );
}

// TEST:(unit): Empty artifacts cannot satisfy byte ranges.
#[test]
fn empty_artifact_has_no_satisfiable_range() {
    assert_eq!(resolve_range(ByteRange::From { start: 0 }, 0), None);
    assert_eq!(resolve_range(ByteRange::Suffix { length: 3 }, 0), None);
}

// TEST:(unit): Parses multiple ranges with bounded range count.
#[test]
fn parses_multiple_ranges_and_rejects_excessive_count() {
    assert_eq!(
        parse_ranges(b"bytes=0-2, 5-7"),
        Some(vec![
            ByteRange::Closed { start: 0, end: 2 },
            ByteRange::Closed { start: 5, end: 7 },
        ])
    );
    assert_eq!(
        parse_ranges(b"bytes=0-1,2-3,4-5,6-7,8-9,10-11,12-13,14-15,16-17"),
        None
    );
}
