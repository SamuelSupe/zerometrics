//! A select opens a credit stream on an existing storage channel. Every
//! download waits for its cumulative ticket cost to be admitted by the requesting selector.
//! A failed stream cannot grant credit or leave the blocking scan waiting.
use super::*;
use crate::{
    cluster::{client::Client, wire::Ticket},
    storage::object::ColdFailure,
    tenant::quota::{Charge, Usage},
};
use futures_util::StreamExt;
use std::collections::BTreeSet;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;

pub type Charges = mpsc::Sender<(Id, Usage, oneshot::Sender<bool>)>;
const PIPELINE: usize = 8;

pub fn before_io(tx: &Charges, id: Id, mut cost: Usage) -> Result<()> {
    // Logical samples are charged at select after collapsing replica copies.
    cost.samples = 0;
    let (answer, reply) = oneshot::channel();
    tx.blocking_send((id, cost, answer))
        .map_err(|_| ColdFailure::Unavailable)?;
    ensure!(
        reply
            .blocking_recv()
            .map_err(|_| ColdFailure::Unavailable)?,
        ColdFailure::Quota
    );
    Ok(())
}

pub struct Meter(tokio::task::JoinHandle<()>);
impl Drop for Meter {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn message(
    input: &mut Streaming<Frame>,
    h: Header,
    first: Option<Frame>,
    max: usize,
) -> Result<Vec<u8>> {
    let mut d = Decoder::new(h, max, false);
    if let Some(frame) = first {
        d.push(frame)?;
    }
    while !d.complete {
        d.push(input.message().await?.context("credit stream closed")?)?;
    }
    d.finish()
}
fn packet(net: &Network, h: Header, body: Vec<u8>) -> Result<Frame> {
    ensure!(body.len() <= BLOCK, "credit message too large");
    frames(h, body, net.metrics.clone(), None, false, true)
        .next()
        .context("missing credit message")
}

impl Client {
    pub async fn meter(
        self: &Arc<Self>,
        node: NodeId,
        tickets: &[Ticket],
        until: Instant,
        progress: Arc<AtomicU64>,
    ) -> Result<Meter> {
        let net = &self.net;
        let grant = tickets.first().context("empty metered vector")?.grant;
        let ids = tickets.iter().map(|t| t.id).collect::<BTreeSet<_>>();
        let ttl = until
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(120));
        ensure!(!ttl.is_zero(), "cluster credit stream expired");
        let h = Header {
            cluster: net.cfg.cluster_id.clone(),
            layout: net.layout.clone(),
            sender: net.id.clone(),
            target: net.cfg.node(node)?.id.clone(),
            id: Bytes::copy_from_slice(&Id::new().bytes()),
            millis: ttl.as_millis().max(1) as u64,
        };
        let volume = *net
            .catalog
            .volumes
            .get(&node)
            .context("unregistered storage volume")?;
        let intro = frames(
            h.clone(),
            wire::encode(&(volume, tickets))?,
            net.metrics.clone(),
            None,
            false,
            false,
        );
        let channel = net
            .peers
            .read()
            .get(&node)
            .context("unknown credit endpoint")?[Lane::Data as usize]
            .clone();
        let (send, receive) = mpsc::channel(1);
        let mut req = Request::new(tokio_stream::iter(intro).chain(ReceiverStream::new(receive)));
        req.set_timeout(ttl);
        let mut input = timeout_at(until, MeshClient::new(channel).meter(req))
            .await??
            .into_inner();
        let reverse = h.clone().reverse();
        let ready = timeout_at(until, message(&mut input, reverse.clone(), None, 64)).await??;
        ensure!(wire::decode::<Id>(&ready)? == volume, "wrong budget stream");
        let client = self.clone();
        let run = async move {
            // Each storage
            // budget still waits for its own answer before starting I/O.
            // Preserve stream order, including when talking to an older peer
            // with at most one credit in flight.
            let ids = Arc::new(ids);
            let incoming =
                futures_util::stream::try_unfold((input, 1u64), move |(mut input, seq)| {
                    let reverse = reverse.clone();
                    let ids = ids.clone();
                    async move {
                        let data = message(&mut input, reverse, None, 256).await?;
                        let (n, id, used): (u64, Id, Usage) = wire::decode(&data)?;
                        ensure!(
                            seq == n && ids.contains(&id) && used.samples == 0,
                            "unexpected credit request"
                        );
                        let operation = Charge::Read {
                            id: grant.request,
                            lease: id.bytes(),
                            used,
                        };
                        Ok::<_, anyhow::Error>(Some(((seq, operation), (input, seq + 1))))
                    }
                });
            let replies = incoming
                .map(|item| {
                    let client = client.clone();
                    let progress = progress.clone();
                    async move {
                        let (seq, operation) = item?;
                        progress.fetch_add(1, Relaxed);
                        let allow = client.charge(grant, operation)?;
                        Ok::<_, anyhow::Error>((seq, allow))
                    }
                })
                .buffered(PIPELINE);
            tokio::pin!(replies);
            while let Some(answer) = replies.next().await {
                let (seq, allow) = answer?;
                send.send(packet(
                    &client.net,
                    h.clone(),
                    wire::encode(&(seq, allow))?,
                )?)
                .await?;
                progress.fetch_add(1, Relaxed);
            }
            Ok::<_, anyhow::Error>(())
        };
        Ok(Meter(tokio::spawn(async move {
            let _ = timeout_at(until, run).await;
        })))
    }
}

impl EndpointService {
    pub(super) async fn credit_stream(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        let (peer, role) = self.identity(&req)?;
        if role != Role::Select {
            return Err(Status::permission_denied("select identity required"));
        }
        let mut input = req.into_inner();
        let net = self.network.clone();
        let init = async {
            let first = input.message().await?.context("missing credit request")?;
            let _admission = net.admit(false).await?;
            net.publication
                .get()
                .context("uninitialized meter")?
                .authorize(&first.layout, role, None)?;
            let h = Header {
                cluster: net.cfg.cluster_id.clone(),
                layout: first.layout.clone(),
                sender: peer.to_owned(),
                target: net.id.clone(),
                id: first.request_id.clone(),
                millis: first.remaining_ms,
            };
            ensure!(
                h.valid(&first) && net.clock.sample(first.sent_ms),
                "invalid metering frame or clock skew"
            );
            let body = message(&mut input, h.clone(), Some(first), FRAME).await?;
            let (volume, tickets): (Id, Vec<Ticket>) = wire::decode(&body)?;
            ensure!(
                net.local_volume.get() == Some(&volume)
                    && tickets.len() <= net.cfg.shard_count as usize,
                "unexpected metering target"
            );
            let (tx, charges) = mpsc::channel(8);
            self.handler
                .meter(xxhash_rust::xxh3::xxh3_64(peer.as_bytes()), &tickets, tx)?;
            let ready = packet(&net, h.clone().reverse(), wire::encode(&volume)?)?;
            Ok::<_, anyhow::Error>((h, charges, ready))
        };
        let (h, mut charges, ready) = tokio::time::timeout(Duration::from_secs(3), init)
            .await
            .map_err(|_| Status::deadline_exceeded("credit handshake timeout"))?
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let (out, rx) = mpsc::channel(1);
        let until = Instant::now() + Duration::from_millis(h.millis);
        let send = out.clone();
        let run = async move {
            send.send(Ok(ready)).await?;
            let (queued, mut pending) = mpsc::channel(PIPELINE);
            let write = async {
                for seq in 1u64.. {
                    let Some((id, used, answer)) = charges.recv().await else {
                        break;
                    };
                    let request =
                        packet(&net, h.clone().reverse(), wire::encode(&(seq, id, used))?)?;
                    queued.send((seq, answer)).await?;
                    send.send(Ok(request)).await?;
                }
                drop(queued);
                Ok::<_, anyhow::Error>(())
            };
            let read = async {
                while let Some((seq, answer)) = pending.recv().await {
                    let data = message(&mut input, h.clone(), None, 64).await?;
                    let (n, allow): (u64, bool) = wire::decode(&data)?;
                    ensure!(seq == n, "wrong acknowledgement");
                    let _ = answer.send(allow);
                }
                Ok::<_, anyhow::Error>(())
            };
            tokio::try_join!(write, read)?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::spawn(async move {
            tokio::select! { _=out.closed()=>{}, _=timeout_at(until,run)=>{} }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
