#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ByteRange {
    Closed { start: u64, end: u64 },
    From { start: u64 },
    Suffix { length: u64 },
}

const MAX_RANGES: usize = 8;

pub(crate) fn parse_ranges(header: &[u8]) -> Option<Vec<ByteRange>> {
    let header = header.trim_ascii();
    if !header
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"bytes="))
    {
        return None;
    }
    let range_set = header.get(6..)?;
    let members: Vec<&[u8]> = range_set.split(|byte| *byte == b',').collect();
    if members.is_empty() || members.len() > MAX_RANGES {
        return None;
    }
    members.into_iter().map(parse_range_member).collect()
}

fn parse_range_member(member: &[u8]) -> Option<ByteRange> {
    let range = member.trim_ascii();
    let separator = range.iter().position(|byte| *byte == b'-')?;
    let (start, end_with_separator) = range.split_at(separator);
    let end = &end_with_separator[1..];
    let parse_offset = |offset: &[u8]| {
        (!offset.is_empty() && offset.iter().all(u8::is_ascii_digit))
            .then(|| std::str::from_utf8(offset).ok()?.parse::<u64>().ok())?
    };
    if start.is_empty() {
        return Some(ByteRange::Suffix {
            length: parse_offset(end)?,
        });
    }
    let start = parse_offset(start)?;
    if end.is_empty() {
        return Some(ByteRange::From { start });
    }
    let end = parse_offset(end)?;
    (start <= end).then_some(ByteRange::Closed { start, end })
}

pub(crate) fn resolve_range(range: ByteRange, size: u64) -> Option<ByteRange> {
    if size == 0 {
        return None;
    }
    let last = size - 1;
    match range {
        ByteRange::Closed { start, end } if start <= last => Some(ByteRange::Closed {
            start,
            end: end.min(last),
        }),
        ByteRange::From { start } if start <= last => Some(ByteRange::Closed { start, end: last }),
        ByteRange::Suffix { length } if length > 0 => Some(ByteRange::Closed {
            start: size.saturating_sub(length),
            end: last,
        }),
        _ => None,
    }
}
