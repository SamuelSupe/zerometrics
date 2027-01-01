use super::{
    Hub, Network, Role, admin, diagnostics, manifest, publication, rpc,
    service::Service,
    volume::{Mount, Volume},
};
use anyhow::{Context, Result, ensure};
use std::{future::Future, net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::{net::TcpListener, sync::Semaphore};

#[derive(Debug, Clone, Copy, clap::ValueEnum, PartialEq, Eq)]
pub enum Mode {
    #[value(name = "zm-storage")]
    Storage,
    #[value(name = "zm-insert")]
    Insert,
    #[value(name = "zm-select")]
    Select,
    #[value(name = "zm-admin")]
    Admin,
    #[value(name = "zm-backup")]
    Backup,
    #[value(name = "zm-repair")]
    Repair,
}

#[derive(clap::Args, Debug)]
pub struct Args {
    #[arg(long, value_enum)]
    pub role: Option<Mode>,
    #[arg(long, requires = "role")]
    pub node_id: Option<String>,
    #[arg(long, requires = "role", conflicts_with = "join")]
    pub bootstrap: bool,
    #[arg(long, requires = "role", conflicts_with_all = ["bootstrap", "join"])]
    pub recover_volume: bool,
    #[arg(long, requires = "role")]
    pub join: bool,
    #[arg(long)]
    pub once: bool,
    #[arg(long)]
    pub node_state_dir: Option<PathBuf>,
    #[command(flatten)]
    pub operation: admin::AdminArgs,
}

pub struct Options {
    pub wal: Option<crate::config::WalMode>,
    pub path: PathBuf,
    pub root: Option<PathBuf>,
    pub http: Option<SocketAddr>,
    pub grpc: Option<SocketAddr>,
    pub batch: bool,
    pub check: bool,
}

fn mode(role: Role) -> Mode {
    match role {
        Role::Storage(_) => Mode::Storage,
        Role::Insert => Mode::Insert,
        Role::Select => Mode::Select,
        Role::Admin => Mode::Admin,
        Role::Backup => Mode::Backup,
        Role::Repair => Mode::Repair,
    }
}

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait HttpBridge: Send + Sync {
    fn serve_storage<'a>(
        &'a self,
        web: TcpListener,
        app: axum::Router,
        auth: &'a crate::tenant::Auth,
    ) -> BoxFuture<'a, Result<()>>;
    fn serve_gateway<'a>(
        &'a self,
        hub: Arc<Hub>,
        web: TcpListener,
        grpc: Option<SocketAddr>,
        shutdown: BoxFuture<'a, ()>,
    ) -> BoxFuture<'a, Result<()>>;
}

pub async fn run_with_http(
    args: Args,
    opts: Options,
    http_bridge: &dyn HttpBridge,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<()> {
    let req = args.role.context("missing role")?;
    if admin::offline(req, &args.operation, &opts.path)? {
        return Ok(());
    }
    ensure!(!opts.path.as_os_str().is_empty(), "--config required");
    let _guard = if args.operation.operation == Some(admin::Op::Publish) {
        let f = std::fs::File::open(&opts.path)?;
        f.try_lock().context("deployment in use")?;
        Some(f)
    } else {
        None
    };
    let id = args.node_id.clone().context("--node-id required")?;
    let anchor = manifest::public_path(&opts.path, args.operation.config_public_key.as_deref());
    let key: Arc<[u8]> = std::fs::read(&anchor)
        .with_context(|| format!("read {}", anchor.display()))?
        .into();
    let tool = matches!(req, Mode::Admin | Mode::Backup | Mode::Repair);
    let vol_ok =
        req == Mode::Storage || (!args.bootstrap && !args.recover_volume && opts.root.is_none());
    let op_ok = matches!(req, Mode::Admin | Mode::Backup) || args.operation.operation.is_none();
    let flags_ok = super::config::valid_id(&id)
        && key.len() == 32
        && (req == Mode::Insert || opts.grpc.is_none())
        && vol_ok
        && (!args.once || req == Mode::Repair)
        && (!tool || !args.join)
        && op_ok;
    ensure!(flags_ok, "invalid role, identity, key or flags");
    let def_dir = || opts.path.with_file_name(format!(".zm-state-{id}"));
    let dir = args.node_state_dir.clone().unwrap_or_else(def_dir);
    let lock = (!tool && !opts.check)
        .then(|| publication::Owner::lock(&dir))
        .transpose()?;
    let mut live = if tool || opts.check {
        manifest::Signed::load(&opts.path, &key)?
    } else {
        let prev = args.operation.previous_config.as_deref();
        publication::recover(&dir, &opts.path, &key, &id, args.join, prev)?
    };
    let role = publication::preflight(&live, &id)?;
    ensure!(mode(role) == req, "identity does not match role");
    let wal_ok = opts.wal.is_none_or(|w| w == live.cfg.write_mode.wal());
    ensure!(wal_ok, "WAL mode conflicts with write_mode");
    if opts.check {
        ensure!(live.cfg.current(), "lease expired");
        println!(
            "{}",
            serde_json::json!({
                "valid": true, "active": live.active, "completed": live.completed,
                "generation": live.cfg.generation, "digest": super::snapshot::name(&live.cfg.digest)
            })
        );
        return Ok(());
    }
    if tool {
        let net = Network::new(live.for_node(&id)?, id)?;
        if req == Mode::Repair {
            ensure!(live.active, "repair needs active config");
            return tokio::select! {
                _ = shutdown => Ok(()),
                r = super::repair::run(net, args.once, &args.operation.scope) => r,
            };
        }
        return admin::run(role, net, &live, &key, &args.operation).await;
    }
    let _owner = publication::Owner::new(lock.context("no lock")?, &live.cfg.cluster_id, &id)?;
    let commissioned = args.bootstrap && dir.join("active.yaml").try_exists()?;
    ensure!(!commissioned, "node is already commissioned");
    let gen1 = !args.bootstrap || (live.cfg.generation == 1 && live.active);
    ensure!(gen1, "bootstrap needs genesis");
    let mut init = if args.recover_volume {
        ensure!(live.active, "recovery needs active config");
        Mount::Recover
    } else if args.bootstrap || (args.join && req == Mode::Storage) {
        Mount::Initialize
    } else {
        Mount::Existing
    };
    tokio::pin!(shutdown);
    loop {
        let local = publication::Local::open(dir.clone(), key.clone(), id.clone(), live.clone())?;
        let net = Network::new(live.for_node(&id)?, id.clone())?;
        net.publication
            .set(local.clone())
            .ok()
            .context("dup guard")?;
        let strict = live.cfg.quota_strategy == super::config::QuotaStrategy::StrictStatic;
        if matches!(req, Mode::Insert | Mode::Select) && strict {
            let ms = 1000 - super::wall_ms().rem_euclid(1000);
            tokio::time::sleep(std::time::Duration::from_millis(ms as u64)).await;
        }
        let (stop, rx) = tokio::sync::oneshot::channel();
        let svc = generation(net, role, &opts, init, http_bridge, async move {
            let _ = rx.await;
        });
        tokio::pin!(svc);
        let next = tokio::select! {
            r = &mut svc => return r,
            _ = &mut shutdown => None,
            next = local.watch(&opts.path) => Some(next?),
        };
        let _ = stop.send(());
        svc.await?;
        let Some(next) = next else { return Ok(()) };
        if rpc::role(&next.cfg, &id).is_err() {
            return Ok(());
        }
        tracing::info!(%id, generation = next.cfg.generation, "activating signed deployment");
        (live, init) = (next, Mount::Existing);
    }
}

async fn generation(
    net: Arc<Network>,
    role: Role,
    opts: &Options,
    init: Mount,
    http_bridge: &dyn HttpBridge,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let (cfg, id, m) = (net.cfg.clone(), net.id.clone(), mode(role));
    let http = opts.http.unwrap_or_else(|| match m {
        Mode::Insert => cfg.ingest.http_addr,
        Mode::Select => cfg.query.http_addr,
        _ => SocketAddr::from(([127, 0, 0, 1], 9430)),
    });
    let web = TcpListener::bind(http)
        .await
        .with_context(|| format!("bind {http}"))?;
    let addr = web.local_addr()?;
    tracing::info!(%id, cluster = %cfg.cluster_id, mode = ?m, http = %addr, zerolang = crate::kernel::enabled(), "starting role");
    let pub_guard = net.publication.get().context("missing guard")?;
    if let Role::Storage(num) = role {
        let def_root = || {
            cfg.named(&id)
                .map(|n| n.data_dir.clone())
                .unwrap_or_default()
        };
        let (root, replay) = (opts.root.clone().unwrap_or_else(def_root), net.clone());
        let vol =
            tokio::task::spawn_blocking(move || Volume::open(&root, &replay, num, init)).await??;
        let local = vol.handle();
        pub_guard.storage(local.clone())?;
        let qc = cfg.resources.query_concurrency;
        let workers = tokio::runtime::Handle::current().metrics().num_workers();
        let cold = qc.min(cfg.platform.node_resources.cold_read_concurrency);
        let service = Arc::new(Service {
            net: net.clone(),
            local: local.clone(),
            pushdown: opts.batch,
            scans: Arc::new(Semaphore::new(qc)),
            diagnostics: Arc::new(Semaphore::new(2)),
            cold_windows: Arc::new(Semaphore::new(cold)),
            windows: Arc::new(Semaphore::new(qc.min(workers))),
            writes: Arc::new(Semaphore::new(cfg.resources.max_ingest_mib << 20)),
        });
        let app = diagnostics::storage(net.clone(), local.view.clone(), local.images.clone())?;
        let mut worker = tokio::task::spawn_blocking(move || vol.run());
        let res = tokio::select! {
            _ = shutdown => Ok(()),
            r = &mut worker => return r?,
            r = net.serve(service, std::future::pending()) => r,
            r = http_bridge.serve_storage(web, app, &cfg.platform.auth) => r,
        };
        local.shutdown();
        let fin = worker.await;
        local.images.drain_archives().await;
        fin??;
        return res;
    }
    let hub = Hub::new(net.clone(), opts.batch);
    pub_guard.gateway(&hub)?;
    let grpc = (role == Role::Insert).then_some(opts.grpc.unwrap_or(cfg.ingest.grpc_addr));
    http_bridge
        .serve_gateway(hub, web, grpc, Box::pin(shutdown))
        .await
}
