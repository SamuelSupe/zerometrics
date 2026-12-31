//! Tenant identity is separate from the Prometheus label space. Only the
//! directory owns mutable authorization and policy generations.
pub mod auth;
mod config;
pub mod directory;
mod ha;
pub mod local;
pub mod quota;
pub mod routing;
pub use config::*;
pub use directory::{Record, State};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{fmt, num::NonZeroU64, str::FromStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TenantId(NonZeroU64);

impl TenantId {
    pub fn get(self) -> u64 {
        self.0.get()
    }
}
impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl FromStr for TenantId {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        const INVALID: &str = "expected one canonical nonzero decimal tenant id";
        if value.is_empty() || value.starts_with('0') || !value.bytes().all(|c| c.is_ascii_digit())
        {
            return Err(INVALID);
        }
        value.parse().map(Self).map_err(|_| INVALID)
    }
}
impl Serialize for TenantId {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if s.is_human_readable() {
            s.collect_str(self)
        } else {
            self.0.serialize(s)
        }
    }
}
impl<'de> Deserialize<'de> for TenantId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if !d.is_human_readable() {
            return NonZeroU64::deserialize(d).map(Self);
        }
        struct Decimal;
        impl de::Visitor<'_> for Decimal {
            type Value = TenantId;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("tenant id as a decimal string")
            }
            fn visit_str<E: de::Error>(self, s: &str) -> Result<Self::Value, E> {
                s.parse().map_err(E::custom)
            }
        }
        d.deserialize_any(Decimal)
    }
}

/// Persisted alongside every dictionary and its WAL. Moving a file tree to
/// another tenant or shard must fail before interpreting local series IDs.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Identity {
    pub cluster: String,
    pub tenant: TenantId,
    pub shard: u32,
    pub dictionary: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_canonical_tenant_ids() {
        for v in [
            "",
            "0",
            "01",
            "00",
            "+2",
            " 2",
            "2 ",
            "1,2",
            "1|2",
            "１",
            "18446744073709551616",
        ] {
            assert!(v.parse::<TenantId>().is_err());
        }
        let id: TenantId = u64::MAX.to_string().parse().unwrap();
        assert_eq!(
            serde_json::to_string(&id).unwrap(),
            "\"18446744073709551615\""
        );
        assert!(serde_yaml_ng::from_str::<TenantId>("13").is_err());
        assert_eq!(
            bincode::deserialize::<TenantId>(&bincode::serialize(&id).unwrap()).unwrap(),
            id
        );
    }
}
