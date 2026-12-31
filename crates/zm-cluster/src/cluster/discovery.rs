//! SRV may change a dial address. The signed member ID, TLS name, placement
//! weight, zone and volume remain immutable until the next generation.
use super::Network;
use anyhow::{Result, ensure};
use hickory_resolver::{
    Resolver,
    proto::rr::{Name, RData},
};
use std::{sync::Arc, time::Duration};

pub(super) fn validate(s: &str) -> Result<()> {
    let name = Name::from_ascii(s)?;
    ensure!(
        name.is_fqdn() && s.starts_with('_') && s.contains("._tcp."),
        "expected an absolute _service._tcp.name. SRV record"
    );
    Ok(())
}
pub(super) fn follow(network: &Arc<Network>) {
    for n in &network.cfg.storage {
        let Some(name) = n.dns_srv.clone() else {
            continue;
        };
        let weak = Arc::downgrade(network);
        let node = n.clone();
        tokio::spawn(async move {
            let mut last = node.rpc.clone();
            let resolver = match Resolver::builder_tokio().and_then(|b| b.build()) {
                Ok(resolver) => resolver,
                Err(e) => {
                    tracing::warn!(error=%e,"using configured address without SRV");
                    return;
                }
            };
            while weak.strong_count() > 0 {
                if let Ok(answer) = resolver.srv_lookup(name.clone()).await {
                    let target = answer
                        .answers()
                        .iter()
                        .filter_map(|record| {
                            let RData::SRV(s) = &record.data else {
                                return None;
                            };
                            if s.target.is_root() || s.port == 0 {
                                return None;
                            }
                            Some((
                                s.priority,
                                format!("{}:{}", s.target.to_ascii().trim_end_matches('.'), s.port),
                            ))
                        })
                        .min();
                    if let Some((_, addr)) = target
                        && addr != last
                        && let Some(net) = weak.upgrade()
                    {
                        match net.rediscover(&node, &addr) {
                            Ok(()) => last = addr,
                            Err(e) => {
                                tracing::warn!(error=%e,node=%node.id,"ignored unusable SRV record")
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
    }
}
