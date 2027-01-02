//! Static service discovery (`static_configs`).

use crate::config::StaticConfig;
use crate::sd::TargetGroup;

/// Convert configured [`StaticConfig`] blocks into [`TargetGroup`]s.
pub fn discover_static(configs: &[StaticConfig]) -> Vec<TargetGroup> {
    configs
        .iter()
        .enumerate()
        .map(|(idx, sc)| TargetGroup {
            source: format!("static:{idx}"),
            targets: sc.targets.clone(),
            labels: sc.labels.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn converts_static_configs_preserving_targets_and_labels() {
        let mut labels = BTreeMap::new();
        labels.insert("env".into(), "prod".into());
        let groups = discover_static(&[StaticConfig {
            targets: vec!["127.0.0.1:9100".into(), "127.0.0.1:9101".into()],
            labels,
        }]);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].source, "static:0");
        assert_eq!(groups[0].targets.len(), 2);
        assert_eq!(
            groups[0].labels.get("env").map(String::as_str),
            Some("prod")
        );
    }
}
