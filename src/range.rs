#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ByteRange {
    pub(crate) start: u64,
    pub(crate) end: u64,
}

pub(crate) fn parse_closed_range(header: &[u8]) -> Option<ByteRange> {
    let header = header.trim_ascii();
    if !header
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"bytes="))
    {
        return None;
    }
    let range = header.get(6..)?;
    if range.contains(&b',') {
        return None;
    }
    let separator = range.iter().position(|byte| *byte == b'-')?;
    let (start, end_with_separator) = range.split_at(separator);
    let end = &end_with_separator[1..];
    let parse_offset = |offset: &[u8]| {
        (!offset.is_empty() && offset.iter().all(u8::is_ascii_digit))
            .then(|| std::str::from_utf8(offset).ok()?.parse::<u64>().ok())?
    };
    let start = parse_offset(start)?;
    let end = parse_offset(end)?;
    (start <= end).then_some(ByteRange { start, end })
}

pub(crate) fn satisfiable_range(range: ByteRange, size: u64) -> Option<ByteRange> {
    if size == 0 || range.start >= size {
        return None;
    }
    Some(ByteRange {
        start: range.start,
        end: range.end.min(size - 1),
    })
}
