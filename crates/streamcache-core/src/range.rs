use serde::{Deserialize, Serialize};

use crate::error::RangeError;

/// Inclusive byte range `[start, end]` where `start <= end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    /// Construct a validated inclusive byte range.
    pub fn new(start: u64, end: u64) -> Result<Self, RangeError> {
        if start > end {
            return Err(RangeError::Malformed);
        }
        Ok(Self { start, end })
    }

    /// Length in bytes (saturating if `start == 0 && end == u64::MAX`).
    pub fn len(&self) -> u64 {
        (self.end - self.start).saturating_add(1)
    }

    /// Inclusive ranges are always non-empty; kept for clippy completeness.
    pub fn is_empty(&self) -> bool {
        false
    }

    /// Returns `true` if `self` completely contains `other`.
    pub fn contains(&self, other: &ByteRange) -> bool {
        self.start <= other.start && self.end >= other.end
    }

    /// Returns the intersection of two ranges, if any.
    pub fn intersect(&self, other: &ByteRange) -> Option<ByteRange> {
        let start = self.start.max(other.start);
        let end = self.end.min(other.end);
        if start <= end {
            Some(ByteRange { start, end })
        } else {
            None
        }
    }

    /// Format as an HTTP `Range` header value (`bytes=start-end`).
    pub fn to_http_range_header(&self) -> String {
        format!("bytes={}-{}", self.start, self.end)
    }
}

/// Parsed HTTP `Range` specification supporting open-ended and suffix ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeSpec {
    /// `bytes=start-end` (closed) or `bytes=start-` (open-ended when `end` is `None`).
    From { start: u64, end: Option<u64> },
    /// `bytes=-suffix` (last `suffix` bytes).
    Suffix(u64),
}

impl RangeSpec {
    /// Parse an HTTP `Range` header value (e.g. `bytes=0-499`, `bytes=500-`, `bytes=-500`).
    pub fn parse(header: &str) -> Result<Self, RangeError> {
        let trimmed = header.trim();
        let rest = trimmed
            .strip_prefix("bytes=")
            .or_else(|| {
                let prefix = trimmed.get(..6)?;
                if prefix.eq_ignore_ascii_case("bytes=") {
                    trimmed.get(6..)
                } else {
                    None
                }
            })
            .ok_or(RangeError::Malformed)?
            .trim();

        if rest.is_empty() {
            return Err(RangeError::Malformed);
        }
        if rest.contains(',') {
            return Err(RangeError::MultipleRangesUnsupported);
        }

        let (start_str, end_str) = rest.split_once('-').ok_or(RangeError::Malformed)?;
        let start_str = start_str.trim();
        let end_str = end_str.trim();

        if start_str.is_empty() {
            // Suffix range: bytes=-N
            if end_str.is_empty() {
                return Err(RangeError::Malformed);
            }
            let suffix: u64 = end_str.parse().map_err(|_| RangeError::Malformed)?;
            if suffix == 0 {
                return Err(RangeError::Malformed);
            }
            return Ok(RangeSpec::Suffix(suffix));
        }

        let start: u64 = start_str.parse().map_err(|_| RangeError::Malformed)?;
        if end_str.is_empty() {
            return Ok(RangeSpec::From { start, end: None });
        }

        let end: u64 = end_str.parse().map_err(|_| RangeError::Malformed)?;
        if end < start {
            return Err(RangeError::Malformed);
        }
        Ok(RangeSpec::From {
            start,
            end: Some(end),
        })
    }

    /// Resolve this range against a known `total` resource size.
    pub fn resolve(&self, total: u64) -> Result<ByteRange, RangeError> {
        if total == 0 {
            return Err(RangeError::Unsatisfiable { total: 0 });
        }
        let last = total - 1;
        match *self {
            RangeSpec::From { start, end } => {
                if start >= total {
                    return Err(RangeError::Unsatisfiable { total });
                }
                let resolved_end = end.map(|e| e.min(last)).unwrap_or(last);
                if resolved_end < start {
                    return Err(RangeError::Unsatisfiable { total });
                }
                Ok(ByteRange {
                    start,
                    end: resolved_end,
                })
            }
            RangeSpec::Suffix(n) => {
                if n == 0 {
                    return Err(RangeError::Unsatisfiable { total });
                }
                let start = total.saturating_sub(n);
                Ok(ByteRange { start, end: last })
            }
        }
    }

    /// Format as an HTTP `Range` header value.
    pub fn to_http_range_header(&self) -> String {
        match *self {
            RangeSpec::From {
                start,
                end: Some(end),
            } => format!("bytes={start}-{end}"),
            RangeSpec::From { start, end: None } => format!("bytes={start}-"),
            RangeSpec::Suffix(n) => format!("bytes=-{n}"),
        }
    }
}

/// Requested range representation that avoids `u64::MAX` sentinel overflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestedRange {
    /// Full resource from byte 0 to EOF.
    Full,
    /// Open-ended or closed range starting at `start`.
    From { start: u64, end: Option<u64> },
    /// Suffix range (`bytes=-N`).
    Suffix(u64),
}

impl RequestedRange {
    pub fn from_spec(spec: Option<RangeSpec>) -> Self {
        match spec {
            None => Self::Full,
            Some(RangeSpec::From { start, end }) => Self::From { start, end },
            Some(RangeSpec::Suffix(n)) => Self::Suffix(n),
        }
    }

    /// Resolve to a concrete `ByteRange` when `total` is known.
    /// Returns `Ok(None)` only for `Full` on a 0-byte resource.
    pub fn resolve(&self, total: u64) -> Result<Option<ByteRange>, RangeError> {
        match *self {
            Self::Full => {
                if total == 0 {
                    Ok(None)
                } else {
                    Ok(Some(ByteRange {
                        start: 0,
                        end: total - 1,
                    }))
                }
            }
            Self::From { start, end } => RangeSpec::From { start, end }.resolve(total).map(Some),
            Self::Suffix(n) => RangeSpec::Suffix(n).resolve(total).map(Some),
        }
    }

    pub fn is_partial(&self) -> bool {
        !matches!(self, Self::Full)
    }
}

/// Parsed HTTP `Content-Range` header (`bytes start-end/total` or `bytes start-end/*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentRange {
    pub range: ByteRange,
    pub total: Option<u64>,
}

impl ContentRange {
    pub fn parse(header: &str) -> Result<Self, RangeError> {
        let trimmed = header.trim();
        let rest = trimmed
            .strip_prefix("bytes ")
            .or_else(|| {
                let prefix = trimmed.get(..6)?;
                if prefix.eq_ignore_ascii_case("bytes ") {
                    trimmed.get(6..)
                } else {
                    None
                }
            })
            .ok_or(RangeError::Malformed)?
            .trim();

        let (span, total_str) = rest.split_once('/').ok_or(RangeError::Malformed)?;
        let (start_str, end_str) = span.trim().split_once('-').ok_or(RangeError::Malformed)?;
        let start: u64 = start_str
            .trim()
            .parse()
            .map_err(|_| RangeError::Malformed)?;
        let end: u64 = end_str.trim().parse().map_err(|_| RangeError::Malformed)?;
        let range = ByteRange::new(start, end)?;

        let total_str = total_str.trim();
        let total = if total_str == "*" {
            None
        } else {
            let t: u64 = total_str.parse().map_err(|_| RangeError::Malformed)?;
            if end >= t {
                return Err(RangeError::Malformed);
            }
            Some(t)
        };

        Ok(Self { range, total })
    }

    pub fn to_header_value(&self) -> String {
        match self.total {
            Some(total) => format!("bytes {}-{}/{}", self.range.start, self.range.end, total),
            None => format!("bytes {}-{}/*", self.range.start, self.range.end),
        }
    }
}

/// Sorted, non-overlapping, adjacent-merged set of inclusive byte ranges.
/// Single source of truth for all cache interval algebra.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeSet(Vec<ByteRange>);

impl RangeSet {
    pub fn new() -> Self {
        Self(Vec::new())
    }

    pub fn as_slice(&self) -> &[ByteRange] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Insert a range, merging overlapping and directly adjacent intervals.
    pub fn insert(&mut self, incoming: ByteRange) {
        let mut new_start = incoming.start;
        let mut new_end = incoming.end;
        let mut out = Vec::with_capacity(self.0.len() + 1);
        let mut inserted = false;

        for r in &self.0 {
            if r.end.saturating_add(1) < new_start {
                out.push(*r);
            } else if new_end.saturating_add(1) < r.start {
                if !inserted {
                    out.push(ByteRange {
                        start: new_start,
                        end: new_end,
                    });
                    inserted = true;
                }
                out.push(*r);
            } else {
                new_start = new_start.min(r.start);
                new_end = new_end.max(r.end);
            }
        }

        if !inserted {
            out.push(ByteRange {
                start: new_start,
                end: new_end,
            });
        }
        self.0 = out;
    }

    /// Returns the uncached gaps within `want` in ascending offset order.
    pub fn subtract(&self, want: ByteRange) -> Result<Vec<ByteRange>, RangeError> {
        if want.start > want.end {
            return Err(RangeError::Malformed);
        }
        let mut gaps = Vec::new();
        let mut cursor = want.start;

        for r in &self.0 {
            if r.end < cursor {
                continue;
            }
            if r.start > want.end {
                break;
            }
            if r.start > cursor {
                gaps.push(ByteRange {
                    start: cursor,
                    end: r.start - 1,
                });
            }
            if r.end >= want.end {
                return Ok(gaps);
            }
            cursor = r.end.saturating_add(1);
        }

        if cursor <= want.end {
            gaps.push(ByteRange {
                start: cursor,
                end: want.end,
            });
        }
        Ok(gaps)
    }

    /// Total number of cached bytes across all disjoint intervals.
    pub fn cached_len(&self) -> u64 {
        self.0
            .iter()
            .map(|r| r.len())
            .fold(0u64, u64::saturating_add)
    }

    /// Returns `true` if `r` is completely covered by cached ranges.
    pub fn covers(&self, r: ByteRange) -> bool {
        self.0.iter().any(|existing| existing.contains(&r))
    }

    /// Clamp all intervals to `[0, total - 1]`, discarding out-of-bounds intervals.
    pub fn normalize_total(&mut self, total: u64) -> Result<(), RangeError> {
        if total == 0 {
            self.0.clear();
            return Ok(());
        }
        let max_end = total - 1;
        let mut normalized = Vec::with_capacity(self.0.len());
        for r in &self.0 {
            if r.start > max_end {
                continue;
            }
            normalized.push(ByteRange {
                start: r.start,
                end: r.end.min(max_end),
            });
        }
        self.0 = normalized;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn parse_range_variants() {
        assert_eq!(
            RangeSpec::parse("bytes=0-499"),
            Ok(RangeSpec::From {
                start: 0,
                end: Some(499)
            })
        );
        assert_eq!(
            RangeSpec::parse("bytes=500-"),
            Ok(RangeSpec::From {
                start: 500,
                end: None
            })
        );
        assert_eq!(RangeSpec::parse("bytes=-500"), Ok(RangeSpec::Suffix(500)));
        assert_eq!(
            RangeSpec::parse("bytes=0-0"),
            Ok(RangeSpec::From {
                start: 0,
                end: Some(0)
            })
        );
        assert_eq!(
            RangeSpec::parse("  BYTES= 10 - 20 "),
            Ok(RangeSpec::From {
                start: 10,
                end: Some(20)
            })
        );
        assert_eq!(
            RangeSpec::parse("bytes=0-10, 20-30"),
            Err(RangeError::MultipleRangesUnsupported)
        );
        assert_eq!(RangeSpec::parse("items=0-10"), Err(RangeError::Malformed));
        assert_eq!(RangeSpec::parse("bytes=10-5"), Err(RangeError::Malformed));
        assert_eq!(RangeSpec::parse("bytes=-0"), Err(RangeError::Malformed));
        assert_eq!(RangeSpec::parse("bytes=-"), Err(RangeError::Malformed));
        assert_eq!(
            RangeSpec::parse("bytes=99999999999999999999999999-"),
            Err(RangeError::Malformed)
        );
    }

    #[test]
    fn range_set_insert_subtract_normalize() {
        let mut set = RangeSet::new();
        set.insert(ByteRange { start: 10, end: 19 });
        set.insert(ByteRange { start: 20, end: 29 }); // adjacent
        assert_eq!(set.as_slice(), &[ByteRange { start: 10, end: 29 }]);

        set.insert(ByteRange { start: 5, end: 15 }); // overlapping left
        assert_eq!(set.as_slice(), &[ByteRange { start: 5, end: 29 }]);

        set.insert(ByteRange { start: 40, end: 50 });
        assert_eq!(set.cached_len(), 25 + 11);
        assert!(set.covers(ByteRange { start: 10, end: 25 }));
        assert!(!set.covers(ByteRange { start: 10, end: 35 }));

        let gaps = set.subtract(ByteRange { start: 0, end: 60 }).unwrap();
        assert_eq!(
            gaps,
            vec![
                ByteRange { start: 0, end: 4 },
                ByteRange { start: 30, end: 39 },
                ByteRange { start: 51, end: 60 },
            ]
        );

        set.normalize_total(45).unwrap();
        assert_eq!(
            set.as_slice(),
            &[
                ByteRange { start: 5, end: 29 },
                ByteRange { start: 40, end: 44 },
            ]
        );
    }

    #[test]
    fn parse_content_range() {
        let cr = ContentRange::parse("bytes 0-99/1000").unwrap();
        assert_eq!(cr.range, ByteRange { start: 0, end: 99 });
        assert_eq!(cr.total, Some(1000));
        assert_eq!(cr.to_header_value(), "bytes 0-99/1000");

        let cr_unknown = ContentRange::parse("bytes 10-20/*").unwrap();
        assert_eq!(cr_unknown.total, None);
    }

    proptest! {
        #[test]
        fn range_parser_never_panics(s in ".*") {
            let _ = RangeSpec::parse(&s);
        }

        #[test]
        fn range_set_invariants(ranges in prop::collection::vec((0u64..200, 0u64..200), 0..20)) {
            let mut set = RangeSet::new();
            for (a, b) in ranges {
                let (s, e) = if a <= b { (a, b) } else { (b, a) };
                set.insert(ByteRange { start: s, end: e });
            }
            // Sorted, non-overlapping, non-adjacent
            for w in set.as_slice().windows(2) {
                prop_assert!(w[0].end + 1 < w[1].start);
            }
        }
    }
}
