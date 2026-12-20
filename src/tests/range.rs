use crate::range::{ByteRange, parse_closed_range};

// TEST:(unit): Parses inclusive explicit byte ranges.
#[test]
fn parses_closed_range_with_inclusive_end() {
    assert_eq!(
        parse_closed_range(b"bytes=3-8"),
        Some(ByteRange { start: 3, end: 8 })
    );
}

// TEST:(unit): Ignores malformed or unsupported range forms.
#[test]
fn ignores_malformed_and_non_single_range_fields() {
    for header in [
        b"bytes=4-".as_slice(),
        b"bytes=-4",
        b"items=0-2",
        b"bytes=0-1,3-4",
        b"bytes=8-3",
    ] {
        assert_eq!(parse_closed_range(header), None, "accepted {header:?}");
    }
}

// TEST:(unit): Rejects overflowing range offsets.
#[test]
fn ignores_range_offsets_that_overflow() {
    assert_eq!(parse_closed_range(b"bytes=18446744073709551616-20"), None);
}
