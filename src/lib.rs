//! ZeroMetrics storage, query, and replication engines.
pub use zm_cluster::{cluster, query};
pub use zm_core::{catalog, codec, delta, history, io_uring, kernel, model, wire};
pub use zm_http::http;
pub use zm_storage::{config, ingest, storage, tenant};

#[doc(hidden)]
pub mod runtime {
    use std::sync::{Arc, OnceLock};
    use tracing_subscriber::{
        EnvFilter, Registry, layer::SubscriberExt, reload, util::SubscriberInitExt,
    };
    use zm_core::io_uring::{self, IoEngine};

    pub const DEFAULT_LOG_FILTER: &str =
        "zerometrics=info,zm_storage=info,zm_cluster=info,zm_http=info";

    type FilterHandle = reload::Handle<EnvFilter, Registry>;
    static LOG_RELOAD: OnceLock<FilterHandle> = OnceLock::new();

    pub fn init_default() {
        init(DEFAULT_LOG_FILTER);
    }

    pub fn init(filter: &str) {
        let f = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(filter));
        let (reload_layer, handle) = reload::Layer::new(f);
        let fmt_layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(std::io::stderr)
            .log_internal_errors(false);
        if tracing_subscriber::registry()
            .with(reload_layer)
            .with(fmt_layer)
            .try_init()
            .is_ok()
        {
            let _ = LOG_RELOAD.set(handle);
        }
        zm_http::http::reload::register_log_filter_handler(Arc::new(set_log_filter));
        #[allow(deprecated)]
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    }

    pub fn set_log_filter(filter: &str) -> anyhow::Result<()> {
        zm_storage::config::validate_log_filter(filter)?;
        let parsed = EnvFilter::try_new(filter)
            .map_err(|e| anyhow::anyhow!("invalid log filter {filter:?}: {e}"))?;
        if let Some(handle) = LOG_RELOAD.get() {
            handle
                .reload(parsed)
                .map_err(|e| anyhow::anyhow!("failed to reload log filter: {e}"))?;
        }
        Ok(())
    }
    pub fn init_io_engine(
        cli: Option<IoEngine>,
        cfg: Option<(IoEngine, bool)>,
    ) -> anyhow::Result<IoEngine> {
        let e = match (cli, cfg) {
            (Some(e), _) => e,
            (None, Some((e, exp))) if exp || e != IoEngine::Auto => e,
            _ if std::env::var_os("ZM_IO_ENGINE").is_some_and(|v| !v.is_empty()) => {
                let _ = io_uring::is_active();
                return Ok(io_uring::mode());
            }
            _ => IoEngine::Auto,
        };
        io_uring::configure(e).map_err(anyhow::Error::msg)?;
        Ok(e)
    }
    pub async fn terminate() {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut t) = signal(SignalKind::terminate()) {
            tokio::select! { _ = t.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
        } else {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[doc(hidden)]
pub mod cli {
    use crate::cluster::{AdminArgs, Args, Mode, Options};
    use crate::{config::WalMode, http, io_uring::IoEngine, kernel, runtime};
    use clap::{Parser, ValueEnum};
    use std::{net::SocketAddr, path::PathBuf};

    #[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
    pub enum IoEngineArg {
        Auto,
        #[value(alias = "io_uring", alias = "io-uring")]
        Uring,
        Posix,
    }
    impl From<IoEngineArg> for IoEngine {
        fn from(a: IoEngineArg) -> Self {
            [Self::Auto, Self::Uring, Self::Posix][a as usize]
        }
    }
    macro_rules! args_struct {
        ($v:vis struct $n:ident; $($(#[$m:meta])* $fv:vis $f:ident: $t:ty),* $(,)?) => {
            #[derive(clap::Args, Debug)] $v struct $n { $($(#[$m])* $fv $f: $t,)* }
        };
    }
    args_struct!(pub struct NodeArgs;
        #[arg(short, long, alias = "cluster-config")] pub config: PathBuf,
        #[arg(long)] pub node_id: String, #[arg(long)] pub http_addr: Option<SocketAddr>,
        #[arg(long)] pub join: bool, #[arg(long)] pub previous_config: Option<PathBuf>,
        #[arg(long)] pub node_state_dir: Option<PathBuf>, #[arg(long)] pub config_public_key: Option<PathBuf>,
        #[arg(long)] pub no_zerolang: bool, #[arg(long)] pub check_config: bool,
    );

    pub type Plan = (Args, Options, bool, Option<IoEngine>);
    pub trait RoleCli: Parser {
        fn into_plan(self) -> Plan;
    }
    macro_rules! role_cli {
        ($n:ident, $b:literal, $a:literal; $($(#[$m:meta])* $f:ident: $t:ty),* $(,)?; |$s:ident| $body:expr) => {
            #[derive(Parser, Debug)] #[command(name = $b, version, about = $a)]
            pub struct $n { $($(#[$m])* $f: $t,)* }
            impl RoleCli for $n { fn into_plan(self) -> Plan { let $s = self; $body } }
        };
    }
    macro_rules! args_opts {
        ($role:expr, $id:expr, $join:expr, $once:expr, $dir:expr, $op:expr; $path:expr, $http:expr, $check:expr) => {
            (
                Args {
                    role: Some($role),
                    node_id: $id,
                    bootstrap: false,
                    recover_volume: false,
                    join: $join,
                    once: $once,
                    node_state_dir: $dir,
                    operation: $op,
                },
                Options {
                    wal: None,
                    path: $path,
                    root: None,
                    http: $http,
                    grpc: None,
                    batch: true,
                    check: $check,
                },
            )
        };
    }
    fn node_plan(n: NodeArgs, role: Mode) -> (Args, Options, bool) {
        let mut op = AdminArgs::default();
        (op.config_public_key, op.previous_config) = (n.config_public_key, n.previous_config);
        let (a, o) = args_opts!(role, Some(n.node_id), n.join, false, n.node_state_dir, op; n.config, n.http_addr, n.check_config);
        (a, o, !n.no_zerolang)
    }

    role_cli!(StorageCli, "zm-storage", "ZeroMetrics Shared-Nothing storage replica node";
        #[command(flatten)] node: NodeArgs, #[arg(long)] data_dir: Option<PathBuf>,
        #[arg(long, value_enum)] wal: Option<WalMode>, #[arg(long, value_enum)] io_engine: Option<IoEngineArg>,
        #[arg(long, conflicts_with = "join")] bootstrap: bool,
        #[arg(long, conflicts_with_all = ["bootstrap", "join"])] recover_volume: bool;
        |s| {
            let (mut a, mut o, z) = node_plan(s.node, Mode::Storage);
            (a.bootstrap, a.recover_volume, o.wal, o.root) = (s.bootstrap, s.recover_volume, s.wal, s.data_dir);
            (a, o, z, s.io_engine.map(Into::into))
        }
    );
    role_cli!(InsertCli, "zm-insert", "ZeroMetrics stateless ingestion gateway (Remote Write v1/v2 + OTLP HTTP/gRPC)";
        #[command(flatten)] node: NodeArgs, #[arg(long)] grpc_addr: Option<SocketAddr>;
        |s| { let (a, mut o, z) = node_plan(s.node, Mode::Insert); o.grpc = s.grpc_addr; (a, o, z, None) }
    );
    role_cli!(SelectCli, "zm-select", "ZeroMetrics stateless PromQL & Remote Read query gateway";
        #[command(flatten)] node: NodeArgs, #[arg(long, alias = "no-pushdown")] no_batch_queries: bool;
        |s| { let (a, mut o, z) = node_plan(s.node, Mode::Select); o.batch = !s.no_batch_queries; (a, o, z, None) }
    );
    #[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
    enum OpsRole {
        #[value(name = "zm-admin", alias = "admin")]
        Admin,
        #[value(name = "zm-backup", alias = "backup")]
        Backup,
        #[value(name = "zm-repair", alias = "repair")]
        Repair,
    }
    role_cli!(OpsCli, "zm-ops", "ZeroMetrics cluster administration, backup, and anti-entropy repair CLI";
        #[arg(long, value_enum, default_value_t = OpsRole::Admin)] role: OpsRole,
        #[arg(short, long, alias = "cluster-config")] config: Option<PathBuf>,
        #[arg(long)] node_id: Option<String>, #[arg(long)] once: bool,
        #[arg(long)] node_state_dir: Option<PathBuf>, #[command(flatten)] operation: AdminArgs,
        #[arg(long)] no_zerolang: bool, #[arg(long)] check_config: bool;
        |s| {
            let r = [Mode::Admin, Mode::Backup, Mode::Repair][s.role as usize];
            let (a, o) = args_opts!(r, s.node_id, false, s.once, s.node_state_dir, s.operation; s.config.unwrap_or_default(), None, s.check_config);
            (a, o, !s.no_zerolang, None)
        }
    );

    pub async fn run_plan((args, opts, zl, io): Plan) -> anyhow::Result<()> {
        kernel::set_enabled(zl);
        if !opts.check && (args.role == Some(Mode::Storage) || io.is_some()) {
            runtime::init_io_engine(io, None)?;
        }
        http::run_cluster(args, opts, runtime::terminate()).await
    }
    pub async fn run<C: RoleCli>() -> anyhow::Result<()> {
        runtime::init_default();
        run_plan(C::parse().into_plan()).await
    }
}

#[cfg(test)]
mod tests {
    use super::cli::{InsertCli, OpsCli, RoleCli, SelectCli, StorageCli};
    use crate::{cluster::Mode, io_uring::IoEngine};
    use clap::Parser;
    use std::path::PathBuf;
    use zm_core::prop;

    #[test]
    fn prop_dedicated_binaries_wire_join_and_previous_config() {
        prop::check(
            "cli_join_previous_config",
            128,
            |r| {
                (
                    r.next_usize(3),
                    r.next_usize(64),
                    r.bool(),
                    r.bool(),
                    r.bool(),
                    r.bool(),
                    r.bool(),
                    r.next_usize(4),
                )
            },
            |&(role, id, alias, join, prev, key, zl, extra)| {
                let mut out = Vec::new();
                if id > 0 {
                    out.push((role, 0, alias, join, prev, key, zl, extra));
                }
                if key {
                    out.push((role, id, alias, join, prev, false, zl, extra));
                }
                if zl {
                    out.push((role, id, alias, join, prev, key, false, extra));
                }
                out
            },
            |&(role, id, alias, join, extra_prev, has_key, no_zl, extra)| -> Result<(), String> {
                let has_prev = join || extra_prev;
                let cfg_flag = if alias {
                    "--cluster-config"
                } else {
                    "--config"
                };
                let (cfg_path, prev_path, key_path) = (
                    format!("/tmp/next-{id}.yaml"),
                    format!("/tmp/prev-{id}.yaml"),
                    format!("/tmp/pub-{id}.key"),
                );
                let (bin, node_id) = match role {
                    0 => ("zm-storage", format!("store-{id}")),
                    1 => ("zm-insert", format!("insert-{id}")),
                    _ => ("zm-select", format!("select-{id}")),
                };
                let mut argv = vec![
                    bin.into(),
                    cfg_flag.into(),
                    cfg_path.clone(),
                    "--node-id".into(),
                    node_id.clone(),
                ];
                if join {
                    argv.push("--join".into());
                }
                if has_prev {
                    argv.extend(["--previous-config".into(), prev_path.clone()]);
                }
                if has_key {
                    argv.extend(["--config-public-key".into(), key_path.clone()]);
                }
                if no_zl {
                    argv.push("--no-zerolang".into());
                }
                let (args, opts, zl, io) = match role {
                    0 => {
                        if extra == 1 {
                            argv.extend(["--io-engine".into(), "io_uring".into()]);
                        } else if extra == 2 {
                            argv.extend(["--io-engine".into(), "posix".into()]);
                        }
                        StorageCli::try_parse_from(&argv)
                            .map_err(|e| e.to_string())?
                            .into_plan()
                    }
                    1 => {
                        if extra == 1 {
                            argv.extend(["--grpc-addr".into(), "127.0.0.1:4317".into()]);
                        }
                        InsertCli::try_parse_from(&argv)
                            .map_err(|e| e.to_string())?
                            .into_plan()
                    }
                    _ => {
                        if extra == 1 {
                            argv.push("--no-pushdown".into());
                        }
                        SelectCli::try_parse_from(&argv)
                            .map_err(|e| e.to_string())?
                            .into_plan()
                    }
                };
                let want_mode = [Mode::Storage, Mode::Insert, Mode::Select][role];
                if args.role != Some(want_mode) || args.node_id.as_deref() != Some(&node_id) {
                    return Err("role or node_id mismatch".into());
                }
                if args.join != join {
                    return Err("join mismatch".into());
                }
                if args.operation.previous_config != has_prev.then(|| PathBuf::from(&prev_path)) {
                    return Err("previous_config mismatch".into());
                }
                if args.operation.config_public_key != has_key.then(|| PathBuf::from(&key_path)) {
                    return Err("config_public_key mismatch".into());
                }
                if opts.path != std::path::Path::new(&cfg_path) || zl != !no_zl {
                    return Err("config path or zerolang mismatch".into());
                }
                if role == 0 && extra == 1 && io != Some(IoEngine::Uring) {
                    return Err("io_uring alias failed".into());
                }
                if role == 2 && extra == 1 && opts.batch {
                    return Err("--no-pushdown alias failed".into());
                }
                Ok(())
            },
        );
    }

    #[test]
    fn dedicated_cli_conflicts_and_ops_aliases_preserved() {
        for bad in [
            [
                "zm-storage",
                "-c",
                "a.yaml",
                "--node-id",
                "store-0",
                "--bootstrap",
                "--join",
            ],
            [
                "zm-storage",
                "-c",
                "a.yaml",
                "--node-id",
                "store-0",
                "--recover-volume",
                "--join",
            ],
            [
                "zm-storage",
                "-c",
                "a.yaml",
                "--node-id",
                "store-0",
                "--recover-volume",
                "--bootstrap",
            ],
        ] {
            assert!(StorageCli::try_parse_from(bad).is_err());
        }
        let (args, _, _, _) =
            OpsCli::try_parse_from(["zm-ops", "--role", "repair", "--once", "-c", "a.yaml"])
                .unwrap()
                .into_plan();
        assert_eq!(args.role, Some(Mode::Repair));
        assert!(args.once);
    }

    #[test]
    fn runtime_log_filter_hot_reloads_and_rejects_invalid_directives() {
        crate::runtime::init_default();
        crate::runtime::set_log_filter("debug").unwrap();
        crate::runtime::set_log_filter("zm_http=debug,zm_storage=info").unwrap();
        crate::runtime::set_log_filter("info").unwrap();
        assert!(crate::runtime::set_log_filter("").is_err());
        assert!(crate::runtime::set_log_filter("zm_http=not_a_level").is_err());
        assert!(crate::runtime::set_log_filter("bogus_level").is_err());
    }
}
