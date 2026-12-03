use std::collections::HashMap;

use crate::{jobs::JobContext, models::FlagEntry};

use super::{integer::IntegerBins, HistogramTagBreakdown, HistogramTagSeries};

const VISIBLE_TAGS: usize = 6;
const MAX_DISTINCT_TAGS: usize = 16_384;

#[derive(Default)]
struct TagRank {
    rows: u64,
    last_position: Option<usize>,
}

pub(super) struct TagCounts<'a> {
    ranks: HashMap<&'a str, TagRank>,
    untagged: Vec<u64>,
}

impl<'a> TagCounts<'a> {
    pub(super) fn new(buckets: usize) -> Self {
        Self {
            ranks: HashMap::new(),
            untagged: vec![0; buckets],
        }
    }

    pub(super) fn record(
        &mut self,
        bucket: usize,
        position: usize,
        tags: &'a [String],
    ) -> Result<(), String> {
        if tags.is_empty() {
            self.untagged[bucket] += 1;
        }
        for tag in tags {
            let rank = self.ranks.entry(tag).or_default();
            if rank.last_position != Some(position) {
                rank.rows += 1;
                rank.last_position = Some(position);
            }
            if self.ranks.len() > MAX_DISTINCT_TAGS {
                return Err(
                    "Too many distinct tags in this timeline. Narrow the results or time window."
                        .into(),
                );
            }
        }
        Ok(())
    }

    pub(super) fn finish(
        self,
        points: &[(i64, usize)],
        bins: Option<&IntegerBins>,
        flags: impl Fn(usize) -> Option<&'a FlagEntry>,
        job: &JobContext,
    ) -> Result<HistogramTagBreakdown, String> {
        let mut ranked: Vec<_> = self.ranks.into_iter().collect();
        ranked.sort_unstable_by(|(name, rank), (other, other_rank)| {
            other_rank
                .rows
                .cmp(&rank.rows)
                .then_with(|| name.cmp(other))
        });
        let omitted_tags = ranked.len().saturating_sub(VISIBLE_TAGS);
        ranked.truncate(VISIBLE_TAGS);
        let lookup: HashMap<_, _> = ranked
            .iter()
            .enumerate()
            .map(|(index, (name, _))| (*name, index))
            .collect();
        let mut series: Vec<_> = ranked
            .iter()
            .map(|(name, _)| HistogramTagSeries {
                tag: (*name).to_owned(),
                counts: vec![0; self.untagged.len()],
            })
            .collect();
        if let Some(bins) = bins.filter(|_| !series.is_empty()) {
            // Bucket counts are needed only for the winning tags. Reuse the
            // parsed timestamps instead of allocating a bucket array per name.
            for (position, &(point, row)) in points.iter().enumerate() {
                if position.is_multiple_of(1024) {
                    job.check_cancelled().map_err(|error| error.to_string())?;
                }
                let Some(entry) = flags(row) else {
                    continue;
                };
                let Some(bucket) = bins.index(i128::from(point)) else {
                    continue;
                };
                let mut seen = [false; VISIBLE_TAGS];
                for tag in &entry.tags {
                    if let Some(&index) = lookup.get(tag.as_str()) {
                        if !seen[index] {
                            series[index].counts[bucket] += 1;
                            seen[index] = true;
                        }
                    }
                }
            }
        }
        job.check_cancelled().map_err(|error| error.to_string())?;
        Ok(HistogramTagBreakdown {
            series,
            untagged: self.untagged,
            omitted_tags,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limited_ranking_breaks_ties_by_exact_tag_name() {
        let mut flags = HashMap::new();
        let points = [(1, 0), (2, 1)];
        flags.insert(
            0,
            FlagEntry {
                flag: "".into(),
                memo: None,
                tags: [
                    "beta", "alpha", "epsilon", "zeta", "gamma", "Alpha", "eta", "theta",
                ]
                .map(str::to_owned)
                .to_vec(),
                bookmarked: false,
            },
        );
        flags.insert(
            1,
            FlagEntry {
                tags: vec!["zeta".into()],
                ..flags[&0].clone()
            },
        );
        let mut counts = TagCounts::new(2);
        for index in 0..points.len() {
            counts.record(index, index, &flags[&index].tags).unwrap();
        }
        let result = counts
            .finish(
                &points,
                Some(&IntegerBins::new(1, 2, 2)),
                |row| flags.get(&row),
                &JobContext::none(),
            )
            .unwrap();
        let names: Vec<_> = result
            .series
            .iter()
            .map(|series| series.tag.as_str())
            .collect();
        assert_eq!(names, ["zeta", "Alpha", "alpha", "beta", "epsilon", "eta"]);
        assert_eq!(result.series[0].counts, [1, 1]);
        assert_eq!(result.omitted_tags, 2);
        assert_eq!(result.untagged, [0, 0]);
    }
}
