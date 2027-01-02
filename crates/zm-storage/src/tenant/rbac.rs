//! Label-scoped RBAC roles, compact/structured label constraints, and fail-closed role evaluation.
use super::auth::Action;
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Deserializer, Serialize, de};
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

/// Label match operator used in RBAC label constraints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchOpKind {
    #[serde(alias = "=")]
    Eq,
    #[serde(alias = "!=")]
    Neq,
    #[serde(alias = "=~")]
    Re,
    #[serde(alias = "!~")]
    Nre,
}

impl MatchOpKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Neq => "!=",
            Self::Re => "=~",
            Self::Nre => "!~",
        }
    }

    /// Numeric discriminant compatible with `zm_promql::MatchOp as u8`.
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Eq => 0,
            Self::Neq => 1,
            Self::Re => 2,
            Self::Nre => 3,
        }
    }
}

/// A single mandatory label constraint attached to an [`RbacRole`].
///
/// Supports both compact Prometheus selector syntax (e.g. `namespace="team-a"`,
/// `service=~"pay-.*"`) and structured YAML/JSON maps (`{ name, op, value }`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct LabelConstraint {
    pub name: String,
    pub op: MatchOpKind,
    pub value: String,
}

impl LabelConstraint {
    pub fn new(name: impl Into<String>, op: MatchOpKind, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            op,
            value: value.into(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.name.is_empty() && !self.name.chars().any(char::is_control),
            "invalid RBAC label name {:?}",
            self.name
        );
        if matches!(self.op, MatchOpKind::Re | MatchOpKind::Nre) {
            let pat = format!("^(?s:(?:{}))$", self.value);
            regex::RegexBuilder::new(&pat)
                .size_limit(1 << 20)
                .build()
                .map_err(|e| anyhow::anyhow!("invalid RBAC regex {:?}: {e}", self.value))?;
        }
        Ok(())
    }
}

impl fmt::Display for LabelConstraint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}{:?}", self.name, self.op.as_str(), self.value)
    }
}

impl FromStr for LabelConstraint {
    type Err = anyhow::Error;

    fn from_str(input: &str) -> Result<Self> {
        let s = input.trim();
        ensure!(!s.is_empty(), "empty RBAC label constraint");
        let (name, rest) = if let Some(after_open) = s.strip_prefix('"') {
            let mut end = None;
            let mut escaped = false;
            for (idx, ch) in after_open.char_indices() {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    end = Some(idx);
                    break;
                }
            }
            let end_idx =
                end.ok_or_else(|| anyhow::anyhow!("unterminated quoted label name in {s:?}"))?;
            let quoted_label = &s[..end_idx + 2];
            let parsed_name = parse_quoted_value(quoted_label)?;
            (parsed_name, s[end_idx + 2..].trim_start())
        } else {
            let bytes = s.as_bytes();
            let mut i = 0usize;
            while i < bytes.len() && !matches!(bytes[i], b'=' | b'!' | b' ' | b'\t') {
                i += 1;
            }
            let raw_name = &s[..i];
            ensure!(
                !raw_name.chars().any(char::is_control),
                "control character in RBAC label name {s:?}"
            );
            (raw_name.trim().to_owned(), s[i..].trim_start())
        };
        ensure!(!name.is_empty(), "missing label name in constraint {s:?}");
        let (op, after_op) = if let Some(r) = rest.strip_prefix("=~") {
            (MatchOpKind::Re, r)
        } else if let Some(r) = rest.strip_prefix("!~") {
            (MatchOpKind::Nre, r)
        } else if let Some(r) = rest.strip_prefix("!=") {
            (MatchOpKind::Neq, r)
        } else if let Some(r) = rest.strip_prefix('=') {
            (MatchOpKind::Eq, r)
        } else {
            bail!("expected matcher operator (=, !=, =~, !~) in constraint {s:?}");
        };
        let val_raw = after_op.trim();
        let value = parse_quoted_value(val_raw)?;
        let c = Self { name, op, value };
        c.validate()?;
        Ok(c)
    }
}

fn parse_quoted_value(raw: &str) -> Result<String> {
    if raw.starts_with('"') {
        ensure!(
            raw.len() >= 2 && raw.ends_with('"'),
            "unterminated double-quoted value in constraint {raw:?}"
        );
        let inner = &raw[1..raw.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '"' {
                bail!("unescaped double quote inside constraint value {raw:?}");
            } else if ch == '\\' {
                match chars.next() {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('r') => out.push('\r'),
                    Some(other) => {
                        // Preserve regex escapes such as `\d`, `\.`, `\+`.
                        out.push('\\');
                        out.push(other);
                    }
                    None => bail!("trailing backslash in constraint value {raw:?}"),
                }
            } else {
                out.push(ch);
            }
        }
        Ok(out)
    } else if raw.starts_with('`') {
        ensure!(
            raw.len() >= 2 && raw.ends_with('`'),
            "unterminated backtick value in constraint {raw:?}"
        );
        let inner = &raw[1..raw.len() - 1];
        ensure!(
            !inner.contains('`'),
            "unescaped backtick inside constraint value {raw:?}"
        );
        Ok(inner.to_owned())
    } else if raw.starts_with('\'') {
        ensure!(
            raw.len() >= 2 && raw.ends_with('\''),
            "unterminated single-quoted value in constraint {raw:?}"
        );
        let inner = &raw[1..raw.len() - 1];
        ensure!(
            !inner.contains('\''),
            "unescaped single quote inside constraint value {raw:?}"
        );
        Ok(inner.to_owned())
    } else {
        bail!("constraint value must be quoted (e.g. `namespace=\"team-a\"`), got {raw:?}")
    }
}

impl<'de> Deserialize<'de> for LabelConstraint {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Structured {
            name: String,
            op: MatchOpKind,
            value: String,
        }

        struct Visitor;
        impl<'de> de::Visitor<'de> for Visitor {
            type Value = LabelConstraint;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a label constraint string (e.g. `namespace=\"team-a\"`) or `{name, op, value}` map")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                v.parse().map_err(E::custom)
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let s = Structured::deserialize(de::value::MapAccessDeserializer::new(map))?;
                let c = LabelConstraint {
                    name: s.name,
                    op: s.op,
                    value: s.value,
                };
                c.validate().map_err(de::Error::custom)?;
                Ok(c)
            }
        }
        d.deserialize_any(Visitor)
    }
}

/// An RBAC role binding a set of allowed [`Action`]s to mandatory [`LabelConstraint`]s
/// (AND within a role; empty `label_selectors` grants unrestricted access for those actions).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RbacRole {
    pub actions: Vec<Action>,
    pub label_selectors: Vec<LabelConstraint>,
}

impl RbacRole {
    pub fn validate(&self) -> Result<()> {
        for c in &self.label_selectors {
            c.validate()?;
        }
        Ok(())
    }
}

/// Effective RBAC decision computed from a principal's granted roles for a target [`Action`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RbacDecision {
    /// Fail-closed: no granted role authorizes the requested action.
    Denied,
    /// Authorized without label restrictions (at least one matching role has empty `label_selectors`).
    Unrestricted,
    /// Authorized with DNF label scope (OR across outer groups, AND within each inner group).
    Scoped(Vec<Vec<LabelConstraint>>),
}

/// Evaluate granted role names against configured [`RbacRole`] definitions for `action`.
///
/// - Unknown role names are ignored (never grant implicit permissions).
/// - Within a single role, all `label_selectors` are ANDed together.
/// - Across multiple roles granting `action`, scopes are ORed together; if any permitting
///   role has empty `label_selectors`, the effective scope collapses to `Unrestricted`.
/// - If no granted role permits `action`, returns `RbacDecision::Denied` (fail-closed).
pub fn evaluate_roles(
    role_defs: &BTreeMap<String, RbacRole>,
    granted_roles: &[String],
    action: Action,
) -> RbacDecision {
    let mut permitted = false;
    let mut scopes: Vec<Vec<LabelConstraint>> = Vec::new();
    for role_name in granted_roles {
        let Some(role) = role_defs.get(role_name) else {
            continue;
        };
        if !role.actions.contains(&action) {
            continue;
        }
        permitted = true;
        if role.label_selectors.is_empty() {
            return RbacDecision::Unrestricted;
        }
        if !scopes.contains(&role.label_selectors) {
            scopes.push(role.label_selectors.clone());
        }
    }
    if !permitted {
        RbacDecision::Denied
    } else {
        RbacDecision::Scoped(scopes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_compact_and_structured_yaml_label_constraints() {
        let yaml = r#"
actions: [read, write]
label_selectors:
  - 'namespace="team-a"'
  - 'service=~"pay-.*"'
  - name: env
    op: neq
    value: dev
  - name: pod
    op: "!~"
    value: "debug-.*"
"#;
        let role: RbacRole = serde_yaml_ng::from_str(yaml).unwrap();
        assert_eq!(role.actions, vec![Action::Read, Action::Write]);
        assert_eq!(
            role.label_selectors,
            vec![
                LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a"),
                LabelConstraint::new("service", MatchOpKind::Re, "pay-.*"),
                LabelConstraint::new("env", MatchOpKind::Neq, "dev"),
                LabelConstraint::new("pod", MatchOpKind::Nre, "debug-.*"),
            ]
        );
        role.validate().unwrap();
    }

    #[test]
    fn rejects_invalid_label_constraints_and_regexes() {
        for bad in [
            "",
            "namespace",
            "namespace=unquoted",
            "=\"val\"",
            "service=~\"[unclosed\"",
            "namespace=\"a\" or namespace=\"b\"",
            "namespace='a' 'b'",
            "namespace=`a` `b`",
            "\"unterminated=\"val\"",
            "ns\n=\"val\"",
        ] {
            assert!(
                bad.parse::<LabelConstraint>().is_err(),
                "expected error for {bad:?}"
            );
        }

        // UTF-8 quoted label name parses cleanly.
        let utf8: LabelConstraint = "\"my.tenant/ns\"=\"team-a\"".parse().unwrap();
        assert_eq!(utf8.name, "my.tenant/ns");
        assert_eq!(utf8.op, MatchOpKind::Eq);
        assert_eq!(utf8.value, "team-a");
    }

    #[test]
    fn multi_role_merge_never_escalates_across_disjoint_actions() {
        let mut defs = BTreeMap::new();
        defs.insert(
            "team-a-ro".into(),
            RbacRole {
                actions: vec![Action::Read],
                label_selectors: vec![LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a")],
            },
        );
        defs.insert(
            "unrestricted-writer".into(),
            RbacRole {
                actions: vec![Action::Write],
                label_selectors: vec![],
            },
        );

        // Holding unrestricted Write MUST NOT widen scoped Read to Unrestricted!
        assert_eq!(
            evaluate_roles(
                &defs,
                &["team-a-ro".into(), "unrestricted-writer".into()],
                Action::Read
            ),
            RbacDecision::Scoped(vec![vec![LabelConstraint::new(
                "namespace",
                MatchOpKind::Eq,
                "team-a"
            )]])
        );
        // Empty roles list fails closed.
        assert_eq!(
            evaluate_roles(&defs, &[], Action::Read),
            RbacDecision::Denied
        );
        assert_eq!(
            evaluate_roles(&defs, &["team-a-ro".into()], Action::Operate),
            RbacDecision::Denied
        );
    }

    #[test]
    fn evaluates_multi_role_or_and_fail_closed_semantics() {
        let mut defs = BTreeMap::new();
        defs.insert(
            "team-a-ro".into(),
            RbacRole {
                actions: vec![Action::Read],
                label_selectors: vec![
                    LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a"),
                    LabelConstraint::new("env", MatchOpKind::Eq, "prod"),
                ],
            },
        );
        defs.insert(
            "team-b-ro".into(),
            RbacRole {
                actions: vec![Action::Read],
                label_selectors: vec![LabelConstraint::new("namespace", MatchOpKind::Eq, "team-b")],
            },
        );
        defs.insert(
            "cluster-admin".into(),
            RbacRole {
                actions: vec![Action::Read, Action::Write, Action::Operate],
                label_selectors: vec![],
            },
        );

        // Fail-closed when no role matches or action not granted.
        assert_eq!(
            evaluate_roles(&defs, &["unknown".into()], Action::Read),
            RbacDecision::Denied
        );
        assert_eq!(
            evaluate_roles(&defs, &["team-a-ro".into()], Action::Write),
            RbacDecision::Denied
        );

        // Single scoped role preserves AND-group.
        assert_eq!(
            evaluate_roles(&defs, &["team-a-ro".into()], Action::Read),
            RbacDecision::Scoped(vec![vec![
                LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a"),
                LabelConstraint::new("env", MatchOpKind::Eq, "prod"),
            ]])
        );

        // Multiple scoped roles yield OR of AND-groups.
        assert_eq!(
            evaluate_roles(
                &defs,
                &["team-a-ro".into(), "team-b-ro".into()],
                Action::Read
            ),
            RbacDecision::Scoped(vec![
                vec![
                    LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a"),
                    LabelConstraint::new("env", MatchOpKind::Eq, "prod"),
                ],
                vec![LabelConstraint::new("namespace", MatchOpKind::Eq, "team-b")],
            ])
        );

        // Scoped + unrestricted role collapses to Unrestricted.
        assert_eq!(
            evaluate_roles(
                &defs,
                &["team-a-ro".into(), "cluster-admin".into()],
                Action::Read
            ),
            RbacDecision::Unrestricted
        );
    }
}
