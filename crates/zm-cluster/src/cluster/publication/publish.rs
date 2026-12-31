//! Resume is driven by the same signed input and durable receipt. We
//! retain both endpoint sets until activation has been acknowledged.
use super::*;
use crate::cluster::{Client, repair, wire::Call};
use futures_util::future::join_all;
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::collections::BTreeSet;
use tokio::time::{Instant, sleep};

fn members(s: &Signed) -> Result<BTreeSet<String>> {
    let mut names = s
        .cfg
        .storage
        .iter()
        .map(|n| n.id.clone())
        .collect::<BTreeSet<_>>();
    for id in &s.cfg.transport.clients {
        if matches!(rpc::role(&s.cfg, id)?, Role::Insert | Role::Select) {
            ensure!(
                s.cfg.transport.management.contains_key(id),
                "publish requires a management address for {id}"
            );
            names.insert(id.clone());
        }
    }
    Ok(names)
}
struct Participant<'a> {
    id: &'a str,
    current: &'a Network,
    target: Option<&'a Network>,
    storage: bool,
}
impl Participant<'_> {
    async fn send(&self, n: &Network, c: &Call, end: Instant) -> Result<Reply> {
        let until =
            end.min(Instant::now() + Duration::from_millis(n.cfg.resources.request_timeout_ms));
        n.call(xxhash_rust::xxh3::xxh3_64(self.id.as_bytes()), c, until)
            .await
            .with_context(|| format!("participant {}", self.id))
    }
    // During resume one member may already speak the successor, another
    // may still be on the parent. A rejection from a live, unrelated
    // generation must not be mistaken for a network outage.
    async fn probe(&self, resume: bool, end: Instant) -> Result<()> {
        let probe = Call::Publish(Change::Probe);
        let first = self.send(self.current, &probe, end).await;
        let response = match first {
            Err(first) if resume => {
                let Some(target) = self.target else {
                    return Err(first);
                };
                match self.send(target, &probe, end).await {
                    Ok(reply) => reply,
                    Err(other) if offline(&first) => return Err(other),
                    Err(_) => return Err(first),
                }
            }
            other => other?,
        };
        let Reply::Data(bytes) = response else {
            anyhow::bail!("invalid member probe")
        };
        let (hash, _, generation, _) = wire::decode::<(Digest, bool, u64, bool)>(&bytes)?;
        let matches = |n: &Network| n.cfg.digest == hash && n.cfg.generation == generation;
        ensure!(
            matches(self.current) || resume && self.target.is_some_and(matches),
            "unexpected publication state on {}",
            self.id
        );
        Ok(())
    }
    async fn active(&self, end: Instant) -> bool {
        let Some(n) = self.target else { return false };
        let op = Call::Publish(Change::Probe);
        let until = end.min(Instant::now() + Duration::from_secs(2));
        if let Ok(Reply::Data(bytes)) = self.send(n, &op, until).await
            && let Ok((hash, ready, generation, _)) =
                wire::decode::<(Digest, bool, u64, bool)>(&bytes)
        {
            return ready && hash == n.cfg.digest && generation == n.cfg.generation;
        }
        false
    }
    async fn activate(&self, c: &Call, end: Instant) -> Result<()> {
        let start = Instant::now();
        let mut delivered = false;
        loop {
            if !delivered && matches!(self.send(self.current, c, end).await, Ok(Reply::Done)) {
                delivered = true;
                if self.target.is_none() {
                    return Ok(());
                }
            }
            if self.active(end).await {
                return Ok(());
            }
            ensure!(
                Instant::now() < end,
                "activation of {} not confirmed, resume with the saved receipt",
                self.id
            );
            // Cold activations briefly restart their listeners. Keep
            // waiting for in-flight work, but detect a lost participant.
            if start.elapsed() > Duration::from_secs(4) {
                self.probe(true, end.min(Instant::now() + Duration::from_secs(2)))
                    .await?;
            }
            sleep(Duration::from_millis(150)).await;
        }
    }
}
async fn step(
    participants: &[Participant<'_>],
    filter: Option<bool>,
    op: Change,
    end: Instant,
) -> Result<()> {
    let call = &Call::Publish(op);
    let replies = join_all(
        participants
            .iter()
            .filter(|p| filter.is_none_or(|storage| storage == p.storage))
            .map(|p| p.send(p.current, call, end)),
    )
    .await;
    for reply in replies {
        ensure!(matches!(reply?, Reply::Done), "stage rejected");
    }
    Ok(())
}

async fn stage(
    participants: &[Participant<'_>],
    parent: &Signed,
    next: &Signed,
    rolling: bool,
    _output: &Path,
    end: Instant,
) -> Result<()> {
    // Stage is durable. Losing the publisher before the next phase
    // leaves the preceding generation fully operational.
    step(participants, None, Change::Check(next.data.to_vec()), end).await?;
    // All contenders start with the same member of the *parent*.
    // Otherwise concurrent fan-outs can split votes indefinitely.
    let first = participants
        .iter()
        .find(|p| p.storage && parent.cfg.named(p.id).is_ok())
        .context("empty parent")?;
    let stage = Change::Stage(next.data.to_vec());
    step(std::slice::from_ref(first), None, stage.clone(), end).await?;
    step(participants, None, stage, end).await?;
    #[cfg(feature = "fault-injection")]
    crate::cluster::pause_before(
        _output.parent().unwrap_or(Path::new(".")),
        "STAGED",
        next.cfg.generation,
    )?;
    if !rolling {
        // An incompatible policy change invalidates grants. Drain
        // outstanding evaluations and writes before revoking them.
        step(
            participants,
            Some(false),
            Change::Fence(next.cfg.digest),
            end,
        )
        .await?;
        step(
            participants,
            Some(true),
            Change::Fence(next.cfg.digest),
            end,
        )
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(
            _output.parent().unwrap_or(Path::new(".")),
            "FENCED",
            next.cfg.generation,
        )?;
    } else {
        // A removed standby has no active slots. It cannot accept
        // the successor, so fence just that retiring identity.
        let fence = Call::Publish(Change::Fence(next.cfg.digest));
        for p in participants.iter().filter(|p| p.target.is_none()) {
            ensure!(
                matches!(p.send(p.current, &fence, end).await?, Reply::Done),
                "retirement fence failed"
            );
        }
    }
    Ok(())
}

pub(in crate::cluster) async fn publish(
    c: &Client,
    parent: &Signed,
    next: &Signed,
    key: &Ed25519KeyPair,
    output: &Path,
    args: &crate::cluster::admin::AdminArgs,
    end: Instant,
) -> Result<serde_json::Value> {
    ensure!(
        parent.completed && !next.active && next.cfg.current(),
        "expected a valid candidate and an active parent"
    );
    parent.successor(next)?;
    let old = members(parent)?;
    let new = members(next)?;
    if !output.try_exists()?
        && (parent.cfg.restore_from.is_some()
            || old
                .difference(&new)
                .any(|name| parent.cfg.named(name).is_ok()))
    {
        let observation = c.observe(c.deadline().min(end)).await;
        for member in &parent.cfg.storage {
            if parent.cfg.restore_from.is_none() && new.contains(&member.id) {
                continue;
            }
            let health = observation
                .get(&member.number())
                .context("recovery or drain member is offline")?;
            if !new.contains(&member.id) {
                ensure!(
                    health.pending_deletes == 0
                        && health.pending_purges.is_empty()
                        && health.slots.is_empty(),
                    "removal must wait for local and remote reclamation"
                );
            }
            if let Some(pin) = &parent.cfg.restore_from {
                ensure!(
                    health.origin.is_some_and(|o| snapshot::name(&o) == *pin)
                        && health.slots.values().all(|s| !s.damaged),
                    "restore origin or coverage mismatch"
                );
            }
        }
    }
    let target = Network::new(next.cfg.clone(), c.net.id.clone())?;
    let mut participants = old
        .union(&new)
        .map(|name| Participant {
            id: name,
            current: if old.contains(name) { &c.net } else { &target },
            target: new.contains(name).then_some(&*target),
            storage: parent.cfg.named(name).is_ok() || next.cfg.named(name).is_ok(),
        })
        .collect::<Vec<_>>();
    let mut lock = output.as_os_str().to_owned();
    lock.push(".lock");
    let _owner = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lock)?;
    _owner
        .try_lock()
        .context("publication receipt already in use")?;
    let rolling = parent.can_roll(next)?;
    let mut receipt = if output.try_exists()? {
        let prior = Signed::load(output, key.public_key().as_ref())?;
        ensure!(
            prior.active && prior.cfg.digest == next.cfg.digest && prior.rolling == rolling,
            "receipt conflicts with candidate"
        );
        parent.successor(&prior)?;
        if prior.completed {
            ensure!(
                args.isolate.iter().all(|id| prior.isolated.contains(id)),
                "isolation cannot change after completion"
            );
            ensure!(
                !args.require_all || prior.isolated.is_empty(),
                "published with isolated members"
            );
            participants.retain(|p| p.target.is_some() && !prior.isolated.contains(p.id));
            return Ok(summary(&prior, output, participants.len(), &[]));
        }
        let isolated = isolate(
            &mut participants,
            parent,
            next,
            args,
            &prior.isolated,
            true,
            end,
        )
        .await?;
        if isolated == prior.isolated {
            prior
        } else {
            let revision = next.endorse(
                key,
                prior.cfg.coverage_digest.clone(),
                isolated,
                rolling,
                false,
            )?;
            snapshot::atomic(output, &revision.data)?;
            revision
        }
    } else {
        let mut isolated = BTreeSet::new();
        let mut failure = None;
        let proof = loop {
            let confirmed =
                isolate(&mut participants, parent, next, args, &isolated, false, end).await?;
            if let Some(err) = failure
                && confirmed == isolated
            {
                return Err(err);
            }
            isolated = confirmed;
            let round = async {
                stage(&participants, parent, next, rolling, output, end).await?;
                let proof = if c.net.catalog.route.pending.is_some() && next.cfg.previous.is_empty()
                {
                    let scope = repair::Scope {
                        promote: true,
                        isolated: isolated
                            .iter()
                            .filter_map(|id| c.cfg().named(id).ok().map(|n| n.number()))
                            .collect(),
                        jobs: args.scope.jobs,
                        ..Default::default()
                    };
                    let (report, digest) = repair::once(c, &scope, end).await?;
                    ensure!(
                        report.verified == c.cfg().shard_count as u64,
                        "historical coverage is incomplete"
                    );
                    Some(digest)
                } else {
                    None
                };
                Ok::<_, anyhow::Error>(proof)
            }
            .await;
            match round {
                Ok(proof) => break proof,
                // Replaying an identical stage and fence is idempotent. Only
                // an independently confirmed outage can shrink this cohort.
                // Online validation failures must fail the publication.
                Err(err) if !args.require_all && Instant::now() < end => failure = Some(err),
                Err(err) => return Err(err),
            }
        };
        let signed = next.endorse(key, proof, isolated, rolling, false)?;
        parent.successor(&signed)?;
        snapshot::atomic(output, &signed.data)?;
        signed
    };
    let mut pending_retirements = Vec::new();
    let op = &Call::Publish(Change::Activate(receipt.data.to_vec()));
    for p in participants.iter().filter(|p| p.target.is_none()) {
        if !matches!(p.send(p.current, op, end).await, Ok(Reply::Done)) {
            pending_retirements.push(p.id);
        }
    }
    participants.retain(|p| p.target.is_some());
    while let Err(error) = activate(&participants, parent, &receipt, output, end).await {
        if args.require_all || Instant::now() >= end {
            return Err(error);
        }
        let isolated = isolate(
            &mut participants,
            parent,
            next,
            args,
            &receipt.isolated,
            true,
            end,
        )
        .await?;
        if isolated == receipt.isolated {
            return Err(error);
        }
        receipt = next.endorse(
            key,
            receipt.cfg.coverage_digest.clone(),
            isolated,
            rolling,
            false,
        )?;
        snapshot::atomic(output, &receipt.data)?;
    }
    // The first signature only permits staged participants to activate.
    // Only this signature (after both role barriers) permits isolated
    // members to catch up and a subsequent publisher to begin.
    let finished = next.endorse(
        key,
        receipt.cfg.coverage_digest.clone(),
        receipt.isolated,
        rolling,
        true,
    )?;
    snapshot::atomic(output, &finished.data)?;
    Ok(summary(
        &finished,
        output,
        participants.len(),
        &pending_retirements,
    ))
}

fn summary(receipt: &Signed, output: &Path, count: usize, pending: &[&str]) -> serde_json::Value {
    serde_json::json!({"generation":receipt.cfg.generation,"configuration_digest":snapshot::name(&receipt.cfg.digest),
        "rolling":receipt.rolling,"isolated":receipt.isolated,
        "coverage_digest":receipt.cfg.coverage_digest,"participants":count,"unconfirmed_retirements":pending,"receipt":output,"active":true,"completed":receipt.completed})
}

async fn activate(
    participants: &[Participant<'_>],
    parent: &Signed,
    receipt: &Signed,
    _output: &Path,
    end: Instant,
) -> Result<()> {
    let op = &Call::Publish(Change::Activate(receipt.data.to_vec()));
    let storage = |p: &&Participant<'_>| p.storage;
    for result in join_all(
        participants
            .iter()
            .filter(storage)
            .map(|p| p.activate(op, end)),
    )
    .await
    {
        result?;
    }
    #[cfg(feature = "fault-injection")]
    crate::cluster::pause_before(
        _output.parent().unwrap_or(Path::new(".")),
        "GATEWAYS",
        receipt.cfg.generation,
    )?;
    // During promotion old writers still satisfy BOTH sets. Switch and
    // drain old readers first, then allow writers to drop the old ring.
    for result in join_all(
        participants
            .iter()
            .filter(|p| !p.storage && p.id.starts_with("select-"))
            .map(|p| p.activate(op, end)),
    )
    .await
    {
        result?;
    }
    if receipt.rolling {
        storage_barrier(participants, Change::CloseReaders(receipt.cfg.digest), end).await?;
    }
    if receipt.isolated.iter().any(|n| n.starts_with("select-")) {
        expire_authority(end, Duration::ZERO).await?;
    }
    if receipt.rolling {
        storage_barrier(participants, Change::OpenWriters(receipt.cfg.digest), end).await?;
    }
    #[cfg(feature = "fault-injection")]
    crate::cluster::pause_before(
        _output.parent().unwrap_or(Path::new(".")),
        "WRITERS",
        receipt.cfg.generation,
    )?;
    for result in join_all(
        participants
            .iter()
            .filter(|p| !p.storage && p.id.starts_with("insert-"))
            .map(|p| p.activate(op, end)),
    )
    .await
    {
        result?;
    }
    if receipt.rolling {
        storage_barrier(participants, Change::Seal(receipt.cfg.digest), end).await?;
    }
    if receipt
        .isolated
        .iter()
        .any(|n| receipt.cfg.named(n).is_ok())
    {
        // A paused storage can still have a predecessor Status frame in
        // its TCP receive queue. Even at the maximum permitted clock skew,
        // it must not regain readiness after we sign the completed receipt.
        // The successor already serves traffic throughout this wait.
        let skew = Duration::from_millis(parent.cfg.resources.max_clock_skew_ms);
        expire_authority(end, skew).await?;
    } else if receipt.isolated.iter().any(|n| n.starts_with("insert-")) {
        expire_authority(end, Duration::ZERO).await?;
    }
    Ok(())
}

async fn storage_barrier(participants: &[Participant<'_>], op: Change, end: Instant) -> Result<()> {
    let call = &Call::Publish(op);
    let votes = join_all(
        participants
            .iter()
            .filter(|p| p.storage)
            .map(|p| async move {
                let target = p.target.context("missing successor network")?;
                p.send(target, call, end).await
            }),
    )
    .await;
    for vote in votes {
        ensure!(matches!(vote?, Reply::Done), "route barrier rejected");
    }
    Ok(())
}

async fn expire_authority(end: Instant, skew: Duration) -> Result<()> {
    let expires = Instant::now() + crate::cluster::client::AUTHORITY_TTL + skew;
    ensure!(
        expires < end,
        "insufficient time to expire old gateway authority"
    );
    tokio::time::sleep_until(expires).await;
    Ok(())
}

fn offline(error: &anyhow::Error) -> bool {
    error.downcast_ref::<tonic::Status>().is_some_and(|s| {
        matches!(
            s.code(),
            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
        ) || s.code() == tonic::Code::Internal && std::error::Error::source(s).is_some()
    }) || error.is::<super::rpc::Deadline>()
}

async fn isolate(
    participants: &mut Vec<Participant<'_>>,
    parent: &Signed,
    next: &Signed,
    args: &crate::cluster::admin::AdminArgs,
    previous: &BTreeSet<String>,
    resume: bool,
    end: Instant,
) -> Result<BTreeSet<String>> {
    let old = members(parent)?;
    let new = members(next)?;
    let mut isolated = previous.clone();
    ensure!(
        !args.require_all || isolated.is_empty(),
        "publication has isolated members"
    );
    isolated.extend(args.isolate.iter().cloned());
    let replies = join_all(
        participants
            .iter()
            .filter(|p| !isolated.contains(p.id) && (!resume || p.target.is_some()))
            .map(|p| async move {
                let mut probe = p
                    .probe(resume, end.min(Instant::now() + Duration::from_secs(2)))
                    .await;
                if probe.as_ref().err().is_some_and(offline) && Instant::now() < end {
                    // A transport can briefly be draining the previous
                    // generation's HTTP/2 listener. Confirm the outage on
                    // a reconnected stream before excluding this identity.
                    sleep(Duration::from_millis(150)).await;
                    probe = p
                        .probe(resume, end.min(Instant::now() + Duration::from_secs(2)))
                        .await;
                }
                (p.id, probe)
            }),
    )
    .await;
    for (id, result) in replies {
        if let Err(e) = result {
            if args.require_all || !offline(&e) {
                return Err(e);
            }
            tracing::warn!(member=id,error=%e,"isolating unreachable deployment member");
            isolated.insert(id.to_owned());
        }
    }
    ensure!(
        isolated.iter().all(|n| old.contains(n) && new.contains(n)),
        "joining and retiring members must participate"
    );
    for doc in [parent, next] {
        let total = doc.cfg.storage.len();
        let voters = doc
            .cfg
            .storage
            .iter()
            .filter(|n| !isolated.contains(&n.id))
            .count();
        ensure!(
            voters > total / 2,
            "deployment requires a majority of the old and new storage identities (generation {}, confirmed {voters}/{total}, isolated {isolated:?})",
            doc.cfg.generation
        );
    }
    participants.retain(|p| !isolated.contains(p.id));
    Ok(isolated)
}

/// Re-apply exactly one endorsed successor on an isolated identity.
/// A stale local mount can also receive this receipt by atomic replacement.
pub(in crate::cluster) async fn catch_up(
    c: &Client,
    next: &Signed,
    id: &str,
    end: Instant,
) -> Result<()> {
    ensure!(
        next.completed && next.isolated.contains(id),
        "expected an isolated member's activation receipt"
    );
    let target = Network::new(next.cfg.clone(), c.net.id.clone())?;
    let p = Participant {
        id,
        current: &c.net,
        target: Some(&target),
        storage: next.cfg.named(id).is_ok(),
    };
    let call = Call::Publish(Change::CatchUp(next.data.to_vec()));
    // The identity may already be on the target with an unsealed
    // overlap, or still on the parent. A settled (even expired) receipt
    // permits the next hop, never data traffic on an expired generation.
    let mut sent = false;
    loop {
        ensure!(Instant::now() < end, "catch-up of {id} not confirmed");
        let until = end.min(Instant::now() + Duration::from_secs(2));
        let destination = if let Ok(Reply::Data(data)) =
            p.send(&target, &Call::Publish(Change::Probe), until).await
        {
            let (hash, _, generation, settled) = wire::decode::<(Digest, bool, u64, bool)>(&data)?;
            if hash == next.cfg.digest && generation == next.cfg.generation && settled {
                return Ok(());
            }
            &*target
        } else {
            p.current
        };
        if !sent {
            match p.send(destination, &call, end).await {
                Ok(Reply::Done) => sent = true,
                Ok(_) => anyhow::bail!("invalid recovery acknowledgement"),
                Err(err) if offline(&err) => {}
                Err(err) => return Err(err),
            }
        }
        sleep(Duration::from_millis(150)).await;
    }
}
