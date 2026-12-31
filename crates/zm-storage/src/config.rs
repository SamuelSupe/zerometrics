use crate::model::MetricKind;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum WalMode {
    #[default]
    Sync,
    Async,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum VerifySegments {
    /// Verify every sealed page CRC at startup (strongest startup integrity check).
    Full,
    /// Verify segment footers and page indices at startup; page CRCs are still checked on every read.
    #[default]
    #[serde(
        alias = "index",
        alias = "footer-and-index",
        alias = "footer_and_index"
    )]
    #[value(
        alias = "index",
        alias = "footer-and-index",
        alias = "footer_and_index",
        alias = "footerandindex"
    )]
    FooterAndIndex,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum SegmentCompression {
    /// Hot L0 segments use LZ4 for fast sealing; compacted L1+ segments use Zstd.
    #[default]
    Auto,
    /// Always use LZ4 across all segment levels.
    Lz4,
    /// Always use Zstd across all segment levels for minimum disk footprint.
    Zstd,
}

impl SegmentCompression {
    #[inline]
    pub fn use_zstd(self, level: u8) -> bool {
        match self {
            Self::Auto => level >= 1,
            Self::Lz4 => false,
            Self::Zstd => true,
        }
    }
}

pub mod duration {
    use super::*;
    pub fn serialize<S: serde::Serializer>(value: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&humantime::format_duration(*value).to_string())
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let s = String::deserialize(d)?;
        humantime::parse_duration(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Statistic {
    Min,
    Max,
    Sum,
    Count,
    Last,
    LastTime,
    First,
    FirstTime,
    Increase,
    Resets,
    Histogram,
}

impl Statistic {
    pub const ALL: [Self; 11] = [
        Self::Min,
        Self::Max,
        Self::Sum,
        Self::Count,
        Self::Last,
        Self::LastTime,
        Self::First,
        Self::FirstTime,
        Self::Increase,
        Self::Resets,
        Self::Histogram,
    ];
    pub fn name(self) -> &'static str {
        match self {
            Self::Min => "min",
            Self::Max => "max",
            Self::Sum => "sum",
            Self::Count => "count",
            Self::Last => "last",
            Self::LastTime => "last_time",
            Self::First => "first",
            Self::FirstTime => "first_time",
            Self::Increase => "increase",
            Self::Resets => "resets",
            Self::Histogram => "histogram",
        }
    }
    pub fn defaults(kind: MetricKind) -> &'static [Self] {
        use Statistic::*;
        match kind {
            MetricKind::Counter => &[First, FirstTime, Last, LastTime, Increase, Resets, Count],
            MetricKind::Histogram | MetricKind::GaugeHistogram => &[Histogram, Count, Sum],
            MetricKind::Gauge => &[Min, Max, Sum, Count, Last, LastTime],
            _ => &[Min, Max, Sum, Count, Last],
        }
    }
    pub fn compatible(self, kind: MetricKind) -> bool {
        match kind {
            MetricKind::Histogram | MetricKind::GaugeHistogram => {
                matches!(self, Self::Histogram | Self::Sum | Self::Count)
            }
            _ => {
                self != Self::Histogram
                    && (kind == MetricKind::Counter
                        || !matches!(self, Self::Increase | Self::Resets))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub metric: String,
    #[serde(default)]
    pub kind: Option<MetricKind>,
    /// None preserves every label. An explicit empty list aggregates all instances.
    #[serde(default)]
    pub group_by: Option<Vec<String>>,
    #[serde(default)]
    pub stats: Option<Vec<Statistic>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tier {
    pub name: String,
    #[serde(with = "duration")]
    pub interval: Duration,
    #[serde(with = "duration")]
    pub retention: Duration,
    #[serde(default)]
    pub rules: Vec<Rule>,
    #[serde(default)]
    pub storage: crate::tenant::TierStorage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub cluster_id: String,
    #[serde(flatten)]
    pub platform: crate::tenant::Platform,
    #[serde(skip)]
    pub identity: Option<crate::tenant::Identity>,
    #[serde(skip)]
    pub archive: Option<std::sync::Arc<crate::storage::object::Binding>>,
    #[serde(skip)]
    pub policy_version: u64,
    #[serde(skip)]
    pub cluster_ha: Option<crate::tenant::Ha>,
    #[serde(skip)]
    pub tier_since: std::collections::BTreeMap<String, i64>,
    #[serde(skip)]
    pub quotas: crate::tenant::Quotas,
    #[serde(skip)]
    pub retention_hold: bool,
    #[serde(skip)]
    pub series_reservation: Option<usize>,
    #[serde(skip)]
    pub shards: u32,
    #[serde(skip)]
    pub minimum_free_mib: usize,
    pub data_dir: PathBuf,
    pub http_addr: SocketAddr,
    pub grpc_addr: SocketAddr,
    pub wal: WalMode,
    pub io_engine: zm_core::io_uring::IoEngine,
    pub verify_segments: VerifySegments,
    pub segment_compression: SegmentCompression,
    #[serde(with = "duration")]
    pub flush_interval: Duration,
    #[serde(with = "duration")]
    pub backfill_window: Duration,
    /// Zero disables raw expiry. There is no implicit rollup policy.
    #[serde(with = "duration")]
    pub raw_retention: Duration,
    #[serde(skip)]
    pub raw_storage: crate::tenant::TierStorage,
    #[serde(with = "duration")]
    pub checkpoint_interval: Duration,
    pub checkpoint_points: usize,
    pub max_series: usize,
    pub expected_series: usize,
    pub query_concurrency: usize,
    pub query_memory_mib: usize,
    pub query_max_series: usize,
    /// Shared budget for decoded immutable float columns. Zero disables retention.
    pub query_block_cache_mib: usize,
    pub query_result_cache: bool,
    pub batch_queries: bool,
    pub max_request_mib: usize,
    pub max_ingest_mib: usize,
    pub zerolang: bool,
    pub tiers: Vec<Tier>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            cluster_id: String::new(),
            platform: Default::default(),
            identity: None,
            archive: None,
            policy_version: 1,
            tier_since: Default::default(),
            cluster_ha: None,
            quotas: Default::default(),
            retention_hold: false,
            series_reservation: None,
            shards: 1,
            minimum_free_mib: 0,
            data_dir: "data".into(),
            http_addr: "127.0.0.1:8428".parse().unwrap(),
            grpc_addr: "127.0.0.1:4317".parse().unwrap(),
            wal: WalMode::Sync,
            io_engine: zm_core::io_uring::IoEngine::Auto,
            verify_segments: VerifySegments::FooterAndIndex,
            segment_compression: SegmentCompression::Auto,
            flush_interval: Duration::from_secs(1),
            backfill_window: Duration::from_secs(7200),
            raw_retention: Duration::ZERO,
            raw_storage: Default::default(),
            checkpoint_interval: Duration::from_secs(60),
            checkpoint_points: 30_000_000,
            max_series: 20_000_000,
            expected_series: 65_536,
            query_concurrency: 8,
            query_memory_mib: 256,
            query_max_series: 1_000_000,
            query_block_cache_mib: 2048,
            query_result_cache: true,
            batch_queries: true,
            max_request_mib: 32,
            max_ingest_mib: 512,
            zerolang: true,
            tiers: Vec::new(),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        Ok(Self::load_checked(path)?.0)
    }
    /// Loads a YAML configuration file and reports whether `io_engine` was explicitly specified.
    pub fn load_checked(path: &Path) -> Result<(Self, bool)> {
        let data = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
        let config: serde_yaml_ng::Value = serde_yaml_ng::from_slice(&data)?;
        ensure!(
            ["backfill_window", "raw_retention", "raw_storage", "tiers"]
                .iter()
                .all(|key| config.get(*key).is_none()),
            "backfill_window, raw_retention, raw_storage and tiers belong under tenants[].policy"
        );
        let io_engine_set = config.get("io_engine").is_some();
        Ok((serde_yaml_ng::from_value(config)?, io_engine_set))
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(self.shards > 0, "shards must be positive");
        ensure!(
            (1..=crate::model::MAX_SERIES).contains(&self.max_series),
            "max_series must be in 1..2^30"
        );
        ensure!(
            self.checkpoint_points > 0 && self.checkpoint_points <= 100_000_000,
            "invalid checkpoint_points"
        );
        ensure!(
            self.query_concurrency > 0 && self.query_memory_mib > 0 && self.query_max_series > 0,
            "query limits must be positive"
        );
        ensure!(
            self.query_block_cache_mib <= 65536,
            "query block cache exceeds 64 GiB"
        );
        ensure!(
            (1..=128).contains(&self.max_request_mib)
                && self.max_ingest_mib >= self.max_request_mib
                && self.max_ingest_mib <= 65536,
            "invalid request limits"
        );
        ensure!(
            self.flush_interval >= Duration::from_millis(1)
                && self.checkpoint_interval >= Duration::from_millis(1),
            "WAL timers must be at least 1ms"
        );
        for d in [
            self.flush_interval,
            self.backfill_window,
            self.raw_retention,
            self.raw_storage.evict_after,
            self.checkpoint_interval,
        ] {
            ensure!(
                d.as_millis() < i64::MAX as u128 && d.subsec_nanos() % 1_000_000 == 0,
                "invalid millisecond duration"
            );
        }
        ensure!(
            self.raw_retention.is_zero() || self.raw_retention > self.backfill_window,
            "raw_retention must exceed backfill_window"
        );
        let age = self.raw_storage.evict_after;
        if self.raw_storage.remote() {
            ensure!(
                age >= self.backfill_window
                    && (self.raw_retention.is_zero() || age < self.raw_retention),
                "raw evict_after must cover backfill and precede raw expiry"
            );
        } else {
            ensure!(age.is_zero(), "local raw storage cannot evict");
        }
        let mut names = std::collections::HashSet::new();
        for tier in &self.tiers {
            ensure!(
                !tier.name.is_empty()
                    && tier
                        .name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    && names.insert(&tier.name),
                "tier names must be unique alphanumeric identifiers"
            );
            ensure!(
                tier.interval.as_millis() > 0
                    && tier.interval.subsec_nanos() % 1_000_000 == 0
                    && tier.retention >= tier.interval
                    && tier.retention.as_millis() < i64::MAX as u128
                    && tier.retention.subsec_nanos() % 1_000_000 == 0,
                "invalid interval or retention in tier {}",
                tier.name
            );
            ensure!(
                self.raw_retention.is_zero()
                    || self.raw_retention >= self.backfill_window.saturating_add(tier.interval),
                "raw_retention cannot cover open windows and backfill for {}",
                tier.name
            );
            if tier.storage.remote() {
                let age = tier.storage.evict_after;
                ensure!(
                    !age.is_zero()
                        && age >= self.backfill_window
                        && age < tier.retention
                        && age.subsec_nanos() % 1_000_000 == 0,
                    "evict_after must cover backfill and be shorter than tier retention"
                );
            } else {
                ensure!(
                    tier.storage.evict_after.is_zero(),
                    "local tiers cannot be evicted"
                );
            }
            for rule in &tier.rules {
                regex::Regex::new(&format!("^(?:{})$", rule.metric))
                    .context("invalid metric pattern")?;
                if let Some(labels) = &rule.group_by {
                    let mut seen = std::collections::HashSet::new();
                    ensure!(
                        labels
                            .iter()
                            .all(|s| !s.is_empty() && s != crate::model::NAME && seen.insert(s)),
                        "invalid group_by"
                    );
                }
                if let Some(stats) = &rule.stats {
                    let mut seen = std::collections::HashSet::new();
                    ensure!(
                        !stats.is_empty() && stats.iter().all(|s| seen.insert(s)),
                        "empty or duplicate statistics"
                    );
                    if let Some(kind) = rule.kind {
                        ensure!(
                            stats.iter().all(|s| s.compatible(kind)),
                            "incompatible statistics for {} in tier {}",
                            rule.metric,
                            tier.name
                        );
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_impossible_retention() {
        let mut c: Config = serde_yaml_ng::from_str(
            "raw_retention: 3h\ntiers:\n  - name: wide\n    interval: 2h\n    retention: 30d",
        )
        .unwrap();
        assert!(c.validate().is_err());
        c.raw_retention = Duration::from_secs(4 * 3600);
        c.validate().unwrap();
    }

    #[test]
    fn rejects_zero_shards() {
        let c = Config {
            shards: 0,
            ..Default::default()
        };
        assert!(c.validate().is_err());
    }

    #[test]
    fn io_engine_defaults_to_auto_and_deserializes_yaml() {
        use zm_core::io_uring::IoEngine;
        let def: Config = serde_yaml_ng::from_str("{}").unwrap();
        assert_eq!(def.io_engine, IoEngine::Auto);
        for (yaml, want) in [
            ("io_engine: auto", IoEngine::Auto),
            ("io_engine: uring", IoEngine::Uring),
            ("io_engine: io_uring", IoEngine::Uring),
            ("io_engine: io-uring", IoEngine::Uring),
            ("io_engine: posix", IoEngine::Posix),
        ] {
            let cfg: Config = serde_yaml_ng::from_str(yaml).unwrap();
            assert_eq!(cfg.io_engine, want, "yaml={yaml}");
        }
    }
}
