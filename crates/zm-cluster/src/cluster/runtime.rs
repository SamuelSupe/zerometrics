use super::{
    Hub, Network, Role, admin, diagnostics, manifest, publication, rpc, service::Service,
    volume::Volume,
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
    /// Omit to run a standalone database.
    #[arg(long, value_enum)]
    pub role: Option<Mode>,
    /// Name of this member or client in the deployment and its TLS identity.
    #[arg(long, requires = "role")]
    pub node_id: Option<String>,
    /// Initialize a new, empty volume using the initial routing table.
    #[arg(long, requires = "role", conflicts_with = "join")]
    pub bootstrap: bool,
    /// Initialize a replacement on an empty volume. Exclude every owned
    /// slot until zm-repair has restored and checked its data.
    #[arg(long, requires = "role", conflicts_with_all = ["bootstrap", "join"])]
    pub recover_volume: bool,
    /// Join a staged deployment as a newly provisioned identity.
    #[arg(long, requires = "role")]
    pub join: bool,
    /// Run a single reconciliation pass and exit.
    #[arg(long)]
    pub once: bool,
    /// Writable directory for this identity's local generation guard.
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

/// Decouples `zm-cluster` from `zm-http` so the workspace crate graph stays strictly acyclic.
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
    let requested = args.role.context("missing cluster role")?;
    if admin::offline(requested, &args.operation, &opts.path)? {
        return Ok(());
    }
    ensure!(!opts.path.as_os_str().is_empty(), "--config is required");
    // Coordinate the publisher with a rolling binary upgrade using the
    // same local release pipeline. The durable per-member vote also
    // protects against publishers using other copies of the deployment.
    let _release_guard = if args.operation.operation == Some(admin::Op::Publish) {
        let file = std::fs::File::open(&opts.path)?;
        file.try_lock()
            .context("deployment in use by another publisher or upgrade")?;
        Some(file)
    } else {
        None
    };
    let id = args.node_id.clone().context("--node-id required")?;
    ensure!(super::config::valid_id(&id), "invalid node identity");
    let anchor = manifest::public_path(&opts.path, args.operation.config_public_key.as_deref());
    let key: Arc<[u8]> = std::fs::read(&anchor)
        .with_context(|| format!("read configuration trust anchor {}", anchor.display()))?
        .into();
    ensure!(
        key.len() == 32,
        "expected a raw 32 byte Ed25519 deployment key"
    );
    ensure!(
        requested == Mode::Insert || opts.grpc.is_none(),
        "OTLP gRPC only on zm-insert"
    );
    ensure!(
        requested == Mode::Storage
            || !args.bootstrap && !args.recover_volume && opts.root.is_none(),
        "only zm-storage has a volume"
    );
    ensure!(
        !args.once || requested == Mode::Repair,
        "--once requires zm-repair"
    );
    let tool = matches!(requested, Mode::Admin | Mode::Backup | Mode::Repair);
    ensure!(!tool || !args.join, "tools cannot join");
    ensure!(
        matches!(requested, Mode::Admin | Mode::Backup) || args.operation.operation.is_none(),
        "use the administration or backup tool"
    );
    let dir = args
        .node_state_dir
        .clone()
        .unwrap_or_else(|| opts.path.with_file_name(format!(".zm-state-{id}")));
    let lock = if tool || opts.check {
        None
    } else {
        Some(publication::Owner::lock(&dir)?)
    };
    let mut live = if tool || opts.check {
        manifest::Signed::load(&opts.path, &key)?
    } else {
        publication::recover(
            &dir,
            &opts.path,
            &key,
            &id,
            args.join,
            args.operation.previous_config.as_deref(),
        )?
    };
    let role = publication::preflight(&live, &id)?;
    ensure!(
        mode(role) == requested,
        "identity does not match requested role"
    );
    ensure!(
        opts.wal.is_none_or(|w| w == live.cfg.write_mode.wal()),
        "WAL mode conflicts with write_mode"
    );
    if opts.check {
        ensure!(live.cfg.current(), "configuration lease expired");
        println!(
            "{}",
            serde_json::json!({"valid":true,"active":live.active,"completed":live.completed,"generation":live.cfg.generation,"digest":super::snapshot::name(&live.cfg.digest)})
        );
        return Ok(());
    }
    if tool {
        let net = Network::new(live.for_node(&id)?, id)?;
        if requested == Mode::Repair {
            ensure!(live.active, "repair requires an activated configuration");
            return tokio::select! {_=shutdown=>Ok(()),r=super::repair::run(net,args.once,&args.operation.scope)=>r};
        }
        return admin::run(role, net, &live, &key, &args.operation).await;
    }
    let _owner = publication::Owner::new(
        lock.context("missing local lock")?,
        &live.cfg.cluster_id,
        &id,
    )?;
    ensure!(
        !args.bootstrap || !dir.join("active.yaml").try_exists()?,
        "node is already commissioned, use --recover-volume for a lost volume"
    );
    ensure!(
        !args.bootstrap || live.cfg.generation == 1 && live.active,
        "bootstrap requires a genesis deployment"
    );
    use super::volume::Mount;
    let mut init = if args.recover_volume {
        ensure!(live.active, "recovery requires an activated deployment");
        Mount::Recover
    } else if args.bootstrap || (args.join && requested == Mode::Storage) {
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
            .context("duplicate local publication guard")?;
        // A new static identity cannot spend the former process's budget
        // again within the same wall second, even after an abrupt exit.
        if matches!(requested, Mode::Insert | Mode::Select)
            && live.cfg.quota_strategy == super::config::QuotaStrategy::StrictStatic
        {
            let ms = 1000 - super::wall_ms().rem_euclid(1000);
            tokio::time::sleep(std::time::Duration::from_millis(ms as u64)).await;
        }
        let (stop, rx) = tokio::sync::oneshot::channel();
        let service = generation(net, role, &opts, init, http_bridge, async move {
            let _ = rx.await;
        });
        tokio::pin!(service);
        let next = tokio::select! {
            result=&mut service=>return result,
            _=&mut shutdown=>None,
            next=local.watch(&opts.path)=>Some(next?),
        };
        let _ = stop.send(());
        service.await?;
        let Some(next) = next else { return Ok(()) };
        if rpc::role(&next.cfg, &id).is_err() {
            return Ok(());
        }
        tracing::info!(%id,generation=next.cfg.generation,"activating signed deployment");
        live = next;
        init = Mount::Existing;
    }
}

async fn generation(
    net: Arc<Network>,
    role: Role,
    opts: &Options,
    init: super::volume::Mount,
    http_bridge: &dyn HttpBridge,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let cfg = net.cfg.clone();
    let id = net.id.clone();
    let mode = mode(role);
    let http = opts.http.unwrap_or_else(|| match mode {
        Mode::Insert => cfg.ingest.http_addr,
        Mode::Select => cfg.query.http_addr,
        _ => SocketAddr::from(([127, 0, 0, 1], 9430)),
    });
    let web = TcpListener::bind(http)
        .await
        .with_context(|| format!("bind HTTP {http}"))?;
    let http = web.local_addr()?;
    tracing::info!(%id,cluster=%cfg.cluster_id,?mode,%http,zerolang=crate::kernel::enabled(),"starting cluster role");
    if let Role::Storage(number) = role {
        let root = match &opts.root {
            Some(path) => path.clone(),
            None => cfg.named(&id)?.data_dir.clone(),
        };
        // WAL replay can materialize a sealed counter from an already
        // offloaded predecessor. Its synchronous OpenDAL bridge must run in
        // the blocking pool, just like normal volume application.
        let replay = net.clone();
        let volume =
            tokio::task::spawn_blocking(move || Volume::open(&root, &replay, number, init))
                .await??;
        let local = volume.handle();
        net.publication
            .get()
            .context("missing local publication guard")?
            .storage(local.clone())?;
        let service = Arc::new(Service {
            net: net.clone(),
            local: local.clone(),
            pushdown: opts.batch,
            scans: Arc::new(Semaphore::new(cfg.resources.query_concurrency)),
            diagnostics: Arc::new(Semaphore::new(2)),
            cold_windows: Arc::new(Semaphore::new(
                cfg.resources
                    .query_concurrency
                    .min(cfg.platform.node_resources.cold_read_concurrency),
            )),
            windows: Arc::new(Semaphore::new(
                cfg.resources
                    .query_concurrency
                    .min(tokio::runtime::Handle::current().metrics().num_workers()),
            )),
            writes: Arc::new(Semaphore::new(cfg.resources.max_ingest_mib << 20)),
        });
        let app = diagnostics::storage(net.clone(), local.view.clone(), local.images.clone())?;
        let mut worker = tokio::task::spawn_blocking(move || volume.run());
        let result = tokio::select! {
            _=shutdown=>Ok(()),
            r=&mut worker=>return r?,
            r=net.serve(service,std::future::pending())=>r,
            r=http_bridge.serve_storage(web,app,&cfg.platform.auth)=>r,
        };
        local.shutdown();
        let finished = worker.await;
        // The volume has dropped the publication queue. Allow any blocking
        // OpenDAL workers to release their timers before runtime teardown.
        local.images.drain_archives().await;
        finished??;
        return result;
    }
    let hub = Hub::new(net.clone(), opts.batch);
    net.publication
        .get()
        .context("missing local publication guard")?
        .gateway(&hub)?;
    let grpc = (role == Role::Insert).then_some(opts.grpc.unwrap_or(cfg.ingest.grpc_addr));
    http_bridge
        .serve_gateway(hub, web, grpc, Box::pin(shutdown))
        .await
}
