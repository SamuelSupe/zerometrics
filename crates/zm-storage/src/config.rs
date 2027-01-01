use crate::model::MetricKind;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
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
    Full,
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
    #[default]
    Auto,
    Lz4,
    Zstd,
}
impl SegmentCompression {
    #[inline]
    pub fn use_zstd(self, level: u8) -> bool {
        matches!(self, Self::Zstd) || (self == Self::Auto && level >= 1)
    }
}

pub mod duration {
    use super::*;
    pub fn serialize<S: serde::Serializer>(value: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&humantime::format_duration(*value).to_string())
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        humantime::parse_duration(&String::deserialize(d)?).map_err(serde::de::Error::custom)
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
    const NAMES: [&'static str; 11] = [
        "min",
        "max",
        "sum",
        "count",
        "last",
        "last_time",
        "first",
        "first_time",
        "increase",
        "resets",
        "histogram",
    ];
    pub fn name(self) -> &'static str {
        Self::NAMES[self as usize]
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

macro_rules! config_struct {
    (skip: [$($sf:ident : $st:ty = $sv:expr),* $(,)?], dur: [$($df:ident = $dv:expr),* $(,)?], plain: [$($pf:ident : $pt:ty = $pv:expr),* $(,)?],) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        #[serde(default)]
        pub struct Config {
            pub cluster_id: String,
            #[serde(flatten)] pub platform: crate::tenant::Platform,
            $(#[serde(skip)] pub $sf: $st,)*
            $(#[serde(with = "duration")] pub $df: Duration,)*
            $(pub $pf: $pt,)*
        }
        impl Default for Config {
            fn default() -> Self {
                Self { cluster_id: String::new(), platform: Default::default(), $($sf: $sv,)* $($df: $dv,)* $($pf: $pv,)* }
            }
        }
    };
}

config_struct! {
    skip: [
        identity: Option<crate::tenant::Identity> = None,
        archive: Option<std::sync::Arc<crate::storage::object::Binding>> = None,
        policy_version: u64 = 1,
        cluster_ha: Option<crate::tenant::Ha> = None,
        tier_since: std::collections::BTreeMap<String, i64> = Default::default(),
        quotas: crate::tenant::Quotas = Default::default(),
        retention_hold: bool = false,
        series_reservation: Option<usize> = None,
        shards: u32 = 1,
        minimum_free_mib: usize = 0,
        raw_storage: crate::tenant::TierStorage = Default::default(),
    ],
    dur: [
        flush_interval = Duration::from_secs(1),
        backfill_window = Duration::from_secs(7200),
        raw_retention = Duration::ZERO,
        checkpoint_interval = Duration::from_secs(60),
    ],
    plain: [
        data_dir: PathBuf = "data".into(),
        http_addr: SocketAddr = "127.0.0.1:8428".parse().unwrap(),
        grpc_addr: SocketAddr = "127.0.0.1:4317".parse().unwrap(),
        wal: WalMode = WalMode::Sync,
        io_engine: zm_core::io_uring::IoEngine = zm_core::io_uring::IoEngine::Auto,
        verify_segments: VerifySegments = VerifySegments::FooterAndIndex,
        segment_compression: SegmentCompression = SegmentCompression::Auto,
        checkpoint_points: usize = 30_000_000,
        max_series: usize = 20_000_000,
        expected_series: usize = 65_536,
        query_concurrency: usize = 8,
        query_memory_mib: usize = 256,
        query_max_series: usize = 1_000_000,
        query_block_cache_mib: usize = 2048,
        query_result_cache: bool = true,
        batch_queries: bool = true,
        max_request_mib: usize = 32,
        max_ingest_mib: usize = 512,
        zerolang: bool = true,
        tiers: Vec<Tier> = Vec::new(),
    ],
}

fn whole_ms(d: Duration) -> bool {
    d.as_millis() < i64::MAX as u128 && d.subsec_nanos().is_multiple_of(1_000_000)
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        Ok(Self::load_checked(path)?.0)
    }
    pub fn load_checked(path: &Path) -> Result<(Self, bool)> {
        let config: serde_yaml_ng::Value = serde_yaml_ng::from_slice(
            &std::fs::read(path).with_context(|| format!("read {}", path.display()))?,
        )?;
        ensure!(
            ["backfill_window", "raw_retention", "raw_storage", "tiers"]
                .iter()
                .all(|k| config.get(*k).is_none()),
            "backfill_window, raw_retention, raw_storage and tiers belong under tenants[].policy"
        );
        let io_set = config.get("io_engine").is_some();
        Ok((serde_yaml_ng::from_value(config)?, io_set))
    }
    pub fn validate(&self) -> Result<()> {
        let age = self.raw_storage.evict_after;
        for (ok, msg) in [
            (self.shards > 0, "shards must be positive"),
            (
                (1..=crate::model::MAX_SERIES).contains(&self.max_series),
                "max_series must be in 1..2^30",
            ),
            (
                (1..=100_000_000).contains(&self.checkpoint_points),
                "invalid checkpoint_points",
            ),
            (
                self.query_concurrency > 0
                    && self.query_memory_mib > 0
                    && self.query_max_series > 0,
                "query limits must be positive",
            ),
            (
                self.query_block_cache_mib <= 65536,
                "query block cache exceeds 64 GiB",
            ),
            (
                (1..=128).contains(&self.max_request_mib)
                    && (self.max_request_mib..=65536).contains(&self.max_ingest_mib),
                "invalid request limits",
            ),
            (
                self.flush_interval >= Duration::from_millis(1)
                    && self.checkpoint_interval >= Duration::from_millis(1),
                "WAL timers must be at least 1ms",
            ),
            (
                [
                    self.flush_interval,
                    self.backfill_window,
                    self.raw_retention,
                    age,
                    self.checkpoint_interval,
                ]
                .into_iter()
                .all(whole_ms),
                "invalid millisecond duration",
            ),
            (
                self.raw_retention.is_zero() || self.raw_retention > self.backfill_window,
                "raw_retention must exceed backfill_window",
            ),
            (
                if self.raw_storage.remote() {
                    age >= self.backfill_window
                        && (self.raw_retention.is_zero() || age < self.raw_retention)
                } else {
                    age.is_zero()
                },
                "invalid raw_storage evict_after",
            ),
        ] {
            ensure!(ok, "{msg}");
        }
        let mut names = HashSet::new();
        for tier in &self.tiers {
            let ta = tier.storage.evict_after;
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
                !tier.interval.is_zero()
                    && whole_ms(tier.interval)
                    && whole_ms(tier.retention)
                    && tier.retention >= tier.interval,
                "invalid interval or retention in tier {}",
                tier.name
            );
            ensure!(
                self.raw_retention.is_zero()
                    || self.raw_retention >= self.backfill_window.saturating_add(tier.interval),
                "raw_retention cannot cover open windows and backfill for {}",
                tier.name
            );
            ensure!(
                if tier.storage.remote() {
                    !ta.is_zero()
                        && ta >= self.backfill_window
                        && ta < tier.retention
                        && whole_ms(ta)
                } else {
                    ta.is_zero()
                },
                "invalid tier evict_after in {}",
                tier.name
            );
            for rule in &tier.rules {
                regex::Regex::new(&format!("^(?:{})$", rule.metric))
                    .context("invalid metric pattern")?;
                if let Some(labels) = &rule.group_by {
                    let mut seen = HashSet::new();
                    ensure!(
                        labels
                            .iter()
                            .all(|s| !s.is_empty() && s != crate::model::NAME && seen.insert(s)),
                        "invalid group_by"
                    );
                }
                if let Some(stats) = &rule.stats {
                    let mut seen = HashSet::new();
                    ensure!(
                        !stats.is_empty() && stats.iter().all(|s| seen.insert(s)),
                        "empty or duplicate statistics"
                    );
                    ensure!(
                        rule.kind
                            .is_none_or(|k| stats.iter().all(|s| s.compatible(k))),
                        "incompatible statistics for {} in tier {}",
                        rule.metric,
                        tier.name
                    );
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
