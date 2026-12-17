use crate::error::RangeError;
use crate::range::{ByteRange, RangeSet, RangeSpec, RequestedRange};

/// Ordered execution step produced by the range planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourcePlan {
    /// Serve bytes directly from local cached segments.
    File { range: ByteRange },
    /// Fetch missing bytes from upstream via `Transport`.
    Network { range: NetworkRange },
}

/// Range requested for a `Network` source plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkRange {
    /// Concrete inclusive byte range `[start, end]`.
    Closed(ByteRange),
    /// Open-ended range `bytes=start-` (when total length is not yet known).
    OpenEnded { start: u64 },
    /// Suffix range `bytes=-N` (when total length is not yet known).
    Suffix(u64),
    /// Full resource without a `Range` header (when total length is not yet known).
    Full,
}

impl NetworkRange {
    pub fn to_range_spec(&self) -> Option<RangeSpec> {
        match *self {
            Self::Closed(r) => Some(RangeSpec::From {
                start: r.start,
                end: Some(r.end),
            }),
            Self::OpenEnded { start } => Some(RangeSpec::From { start, end: None }),
            Self::Suffix(n) => Some(RangeSpec::Suffix(n)),
            Self::Full => None,
        }
    }

    pub fn expected_len(&self) -> Option<u64> {
        match *self {
            Self::Closed(r) => Some(r.len()),
            Self::OpenEnded { .. } | Self::Suffix(_) | Self::Full => None,
        }
    }
}

/// Plan ordered, alternating `File` and `Network` sources to satisfy `want`
/// given the currently `cached` byte intervals and optional known `total` size.
pub fn plan_sources(
    want: RequestedRange,
    cached: &RangeSet,
    total: Option<u64>,
) -> Result<Vec<SourcePlan>, RangeError> {
    if let Some(total_len) = total {
        let Some(resolved) = want.resolve(total_len)? else {
            // 0-byte resource with Full request -> empty plan (EOF immediately).
            return Ok(Vec::new());
        };
        return plan_closed(resolved, cached);
    }

    // Total length is unknown.
    match want {
        RequestedRange::Full => Ok(vec![SourcePlan::Network {
            range: NetworkRange::Full,
        }]),
        RequestedRange::Suffix(n) => Ok(vec![SourcePlan::Network {
            range: NetworkRange::Suffix(n),
        }]),
        RequestedRange::From {
            start,
            end: Some(end),
        } => {
            let resolved = ByteRange::new(start, end)?;
            plan_closed(resolved, cached)
        }
        RequestedRange::From { start, end: None } => {
            // Serve any cached prefix starting at `start` if available, then open-ended network.
            let mut plans = Vec::new();
            let mut cursor = start;

            for seg in cached.as_slice() {
                if seg.end < cursor {
                    continue;
                }
                if seg.start > cursor {
                    // Gap before next cached segment; since total is unknown, fetch open-ended from cursor.
                    plans.push(SourcePlan::Network {
                        range: NetworkRange::OpenEnded { start: cursor },
                    });
                    return Ok(plans);
                }
                plans.push(SourcePlan::File {
                    range: ByteRange {
                        start: cursor,
                        end: seg.end,
                    },
                });
                cursor = seg.end.saturating_add(1);
            }

            plans.push(SourcePlan::Network {
                range: NetworkRange::OpenEnded { start: cursor },
            });
            Ok(plans)
        }
    }
}

fn plan_closed(want: ByteRange, cached: &RangeSet) -> Result<Vec<SourcePlan>, RangeError> {
    let gaps = cached.subtract(want)?;
    let mut plans = Vec::new();
    let mut cursor = want.start;

    for gap in gaps {
        if gap.start > cursor {
            plans.push(SourcePlan::File {
                range: ByteRange {
                    start: cursor,
                    end: gap.start - 1,
                },
            });
        }
        plans.push(SourcePlan::Network {
            range: NetworkRange::Closed(gap),
        });
        cursor = gap.end.saturating_add(1);
    }

    if cursor <= want.end {
        plans.push(SourcePlan::File {
            range: ByteRange {
                start: cursor,
                end: want.end,
            },
        });
    }

    Ok(plans)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_full_miss_and_full_hit() {
        let empty = RangeSet::new();
        let plans = plan_sources(RequestedRange::Full, &empty, Some(100)).unwrap();
        assert_eq!(
            plans,
            vec![SourcePlan::Network {
                range: NetworkRange::Closed(ByteRange { start: 0, end: 99 })
            }]
        );

        let mut full = RangeSet::new();
        full.insert(ByteRange { start: 0, end: 99 });
        let plans = plan_sources(RequestedRange::Full, &full, Some(100)).unwrap();
        assert_eq!(
            plans,
            vec![SourcePlan::File {
                range: ByteRange { start: 0, end: 99 }
            }]
        );
    }

    #[test]
    fn plan_alternating_file_and_network() {
        let mut cached = RangeSet::new();
        cached.insert(ByteRange { start: 0, end: 9 });
        cached.insert(ByteRange { start: 20, end: 29 });
        cached.insert(ByteRange { start: 50, end: 99 });

        let plans = plan_sources(
            RequestedRange::From {
                start: 0,
                end: Some(79),
            },
            &cached,
            Some(100),
        )
        .unwrap();

        assert_eq!(
            plans,
            vec![
                SourcePlan::File {
                    range: ByteRange { start: 0, end: 9 }
                },
                SourcePlan::Network {
                    range: NetworkRange::Closed(ByteRange { start: 10, end: 19 })
                },
                SourcePlan::File {
                    range: ByteRange { start: 20, end: 29 }
                },
                SourcePlan::Network {
                    range: NetworkRange::Closed(ByteRange { start: 30, end: 49 })
                },
                SourcePlan::File {
                    range: ByteRange { start: 50, end: 79 }
                },
            ]
        );
    }

    #[test]
    fn plan_empty_resource_and_unsatisfiable() {
        let empty = RangeSet::new();
        assert_eq!(
            plan_sources(RequestedRange::Full, &empty, Some(0)).unwrap(),
            vec![]
        );
        assert_eq!(
            plan_sources(
                RequestedRange::From {
                    start: 100,
                    end: Some(150)
                },
                &empty,
                Some(100)
            ),
            Err(RangeError::Unsatisfiable { total: 100 })
        );
    }

    #[test]
    fn plan_suffix_known_and_unknown_total() {
        let empty = RangeSet::new();
        assert_eq!(
            plan_sources(RequestedRange::Suffix(20), &empty, None).unwrap(),
            vec![SourcePlan::Network {
                range: NetworkRange::Suffix(20)
            }]
        );
        assert_eq!(
            plan_sources(RequestedRange::Suffix(20), &empty, Some(100)).unwrap(),
            vec![SourcePlan::Network {
                range: NetworkRange::Closed(ByteRange { start: 80, end: 99 })
            }]
        );
    }
}
