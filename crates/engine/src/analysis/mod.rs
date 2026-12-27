pub(crate) mod datetime;
pub(crate) mod dupes;
pub mod group;
pub mod group_time;
pub mod histogram;
pub mod infer;
pub(crate) mod key_table;
pub mod stats;
pub(crate) mod temporal;
pub mod time;

#[derive(Clone, Copy)]
pub(crate) struct AggregationLimits {
    pub distinct: usize,
    pub bytes: usize,
}

pub(crate) const AGGREGATION_LIMITS: AggregationLimits = AggregationLimits {
    distinct: 1_000_000,
    bytes: 512 * 1024 * 1024,
};

// Groups and time intervals cross the desktop boundary as a complete result.
pub(crate) const MAX_PANEL_ITEMS: usize = 100_000;
pub(crate) const MAX_PANEL_LABEL_BYTES: usize = 128 * 1024 * 1024;

pub use histogram::{histogram_series, Histogram, HistogramBucket, DEFAULT_BUCKETS};
pub use infer::ColumnKind;
pub use stats::{summarize_series, ColumnStats, ValueCount};
pub use time::{analyze_series, TimeAnalysis, TimeSpan};
