//! One chain: coverage, head follower, backfill, promotion of code classes.

use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

use crate::alarm::Alarms;
use crate::config::{Birth, ChainConfig, ChainRules};
use crate::db::{self, ChainRow, Store};
use crate::hex;
use crate::log::{Filter, Log};
use crate::upstream::{fetch_range, first_ok, Client, Header, Keys, Upstream, UpstreamSet};

/// Largest span the follower or the backfiller commits at once.
const COMMIT_SPAN: u64 = 50_000;

#[derive(Debug, Clone, Default)]
pub struct Coverage {
    pub start_block: u64,
    pub head: u64,
    pub head_hash: [u8; 32],
    pub final_num: u64,
    pub final_hash: [u8; 32],
    /// address -> (from_block, covered_to)
    pub watch: HashMap<[u8; 20], (u64, u64)>,
    /// topic0 -> covered_to
    pub sigs: HashMap<[u8; 32], u64>,
}

impl Coverage {
    /// Can the index answer this filter completely? (`f.to` must not exceed the head.)
    pub fn answers(&self, f: &Filter) -> bool {
        if f.to > self.head {
            return false;
        }
        if !f.addresses.is_empty() && f.addresses.iter().all(|a| self.watch.get(a).is_some_and(|(_, cov)| *cov >= f.to)) {
            return true;
        }
        if let Some(Some(t0s)) = f.topics.first() {
            if f.from >= self.start_block && t0s.iter().all(|t| self.sigs.get(t).is_some_and(|cov| *cov >= f.to)) {
                return true;
            }
        }
        false
    }

    fn caught_up(&self) -> (Vec<[u8; 20]>, Vec<[u8; 32]>) {
        let a = self.watch.iter().filter(|(_, (_, c))| *c == self.head).map(|(k, _)| *k).collect();
        let t = self.sigs.iter().filter(|(_, c)| **c == self.head).map(|(k, _)| *k).collect();
        (a, t)
    }
}

#[derive(Debug, Default, Clone)]
pub struct Status {
    pub upstream_head: u64,
    pub behind_since: Option<Instant>,
    pub last_error: Option<String>,
    pub halted: Option<String>,
    pub lagging_entries: usize,
}

pub struct Chain {
    pub id: u64,
    pub rules: RwLock<ChainRules>,
    pub cov: RwLock<Coverage>,
    pub main: UpstreamSet,
    pub archive: UpstreamSet,
    pub forward: UpstreamSet,
    pub status: Mutex<Status>,
    pub poll: Duration,
    lock: tokio::sync::Mutex<()>,
    pub wake_follow: Notify,
    wake_backfill: Notify,
    store: Arc<Store>,
    client: Client,
    alarms: Arc<Alarms>,
    stop: AtomicBool,
    final_checked: AtomicU64,
}

fn set_of(list: &[crate::config::UpstreamConfig]) -> Result<UpstreamSet> {
    let mut v = Vec::new();
    for u in list {
        v.push(Arc::new(Upstream::new(u.url()?, u.max_blocks())));
    }
    Ok(UpstreamSet::new(v))
}

fn fast_chain(id: u64) -> bool {
    matches!(id, 10 | 8453 | 11155420 | 84532 | 42161 | 421614)
}

impl Chain {
    pub async fn open(cfg: &ChainConfig, rules: ChainRules, store: Arc<Store>, client: Client, alarms: Arc<Alarms>) -> Result<Arc<Chain>> {
        let main = set_of(&cfg.upstreams)?;
        let archive = if cfg.archive.is_empty() {
            set_of(&cfg.upstreams)?
        } else {
            set_of(&cfg.archive)?
        };
        let forward = if cfg.forward.is_empty() {
            set_of(&cfg.upstreams)?
        } else {
            set_of(&cfg.forward)?
        };
        let poll = Duration::from_millis(cfg.poll_ms.unwrap_or(if fast_chain(cfg.id) { 1000 } else { 4000 }));
        let chain = Arc::new(Chain {
            id: cfg.id,
            rules: RwLock::new(rules),
            cov: RwLock::new(Coverage::default()),
            main,
            archive,
            forward,
            status: Mutex::new(Status::default()),
            poll,
            lock: tokio::sync::Mutex::new(()),
            wake_follow: Notify::new(),
            wake_backfill: Notify::new(),
            store,
            client,
            alarms,
            stop: AtomicBool::new(false),
            final_checked: AtomicU64::new(0),
        });
        chain.init().await?;
        Ok(chain)
    }

    async fn init(self: &Arc<Self>) -> Result<()> {
        let id = self.id;
        let existing = self.store.read(move |c| db::load_chain(c, id)).await?;
        let start = self.rules.read().unwrap().start_block.unwrap_or(0);
        if existing.is_none() {
            let me = self.clone();
            let latest = first_ok(&self.main, move |u| {
                let me = me.clone();
                async move { me.client.header(&u, "latest").await }
            })
            .await
            .map_err(|e| anyhow!("chain {id}: cannot read the head from any upstream: {e}"))?;
            let row = ChainRow {
                start_block: start,
                head_num: latest.number,
                head_hash: latest.hash,
                final_num: latest.number,
                final_hash: latest.hash,
            };
            self.store.write(move |c| db::insert_chain(c, id, &row)).await?;
            tracing::info!(chain = id, head = latest.number, "new chain, starting from the current head");
        }
        self.sync_rules().await?;
        self.reload().await
    }

    /// Insert rules that are not in the database yet. Existing entries are kept.
    pub async fn sync_rules(self: &Arc<Self>) -> Result<()> {
        let id = self.id;
        let rules = self.rules.read().unwrap().clone();
        let start_db = self.store.read(move |c| Ok(db::load_chain(c, id)?.map(|r| r.start_block).unwrap_or(0))).await?;
        let start = rules.start_block.unwrap_or(start_db);
        let added = self
            .store
            .write(move |c| {
                let mut n = 0;
                for k in &rules.contracts {
                    n += db::add_watch(c, id, &k.address, k.deploy, "config", &k.name)? as usize;
                }
                for e in &rules.events {
                    n += db::add_sig(c, id, &e.topic0, &e.signature, start)? as usize;
                }
                Ok(n)
            })
            .await?;
        if added > 0 {
            tracing::info!(chain = id, added, "rules added, backfilling");
            self.wake_backfill.notify_one();
        }
        Ok(())
    }

    /// Rebuild the in-memory coverage from the database.
    pub async fn reload(self: &Arc<Self>) -> Result<()> {
        let id = self.id;
        let (row, watch, sigs) = self
            .store
            .read(move |c| {
                Ok((
                    db::load_chain(c, id)?.ok_or_else(|| anyhow!("chain row missing"))?,
                    db::load_watch(c, id)?,
                    db::load_sigs(c, id)?,
                ))
            })
            .await?;
        let mut cov = Coverage {
            start_block: row.start_block,
            head: row.head_num,
            head_hash: row.head_hash,
            final_num: row.final_num,
            final_hash: row.final_hash,
            ..Default::default()
        };
        for w in watch {
            cov.watch.insert(w.address, (w.from_block, w.covered_to));
        }
        for s in sigs {
            cov.sigs.insert(s.topic0, s.covered_to);
        }
        *self.cov.write().unwrap() = cov;
        Ok(())
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        self.wake_follow.notify_one();
        self.wake_backfill.notify_one();
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    async fn header(self: &Arc<Self>, block: String) -> Result<Header, String> {
        let me = self.clone();
        first_ok(&self.main, move |u| {
            let me = me.clone();
            let block = block.clone();
            async move { me.client.header(&u, &block).await }
        })
        .await
    }

    // ------------------------------------------------------------ follower

    pub async fn follow(self: Arc<Self>) {
        while !self.stopped() {
            let again = {
                let _g = self.lock.lock().await;
                if self.status.lock().unwrap().halted.is_some() {
                    false
                } else {
                    match self.round().await {
                        Ok(again) => again,
                        Err(e) => {
                            tracing::warn!(chain = self.id, "follow: {e}");
                            self.status.lock().unwrap().last_error = Some(e);
                            false
                        }
                    }
                }
            };
            self.maybe_update_final().await;
            if !again {
                tokio::select! {
                    _ = tokio::time::sleep(self.poll) => {}
                    _ = self.wake_follow.notified() => {}
                }
            }
        }
    }

    /// One follower round. Returns true when more blocks are waiting.
    async fn round(self: &Arc<Self>) -> Result<bool, String> {
        let latest = self.header("latest".into()).await?;
        let (h, head_hash) = {
            let c = self.cov.read().unwrap();
            (c.head, c.head_hash)
        };
        {
            let mut st = self.status.lock().unwrap();
            st.upstream_head = latest.number;
        }
        if latest.number <= h {
            self.mark_behind(false);
            return Ok(false);
        }
        let end = latest.number.min(h + COMMIT_SPAN);
        let next = if latest.number == h + 1 {
            latest
        } else {
            self.header(hex::quantity(h + 1)).await?
        };
        if next.parent != head_hash {
            self.reorg(h).await?;
            return Ok(true);
        }
        let end_header = if end == latest.number {
            latest
        } else {
            self.header(hex::quantity(end)).await?
        };
        let (addrs, topics) = self.cov.read().unwrap().caught_up();
        let mut logs = Vec::new();
        if !addrs.is_empty() {
            logs.extend(fetch_range(&self.client, &self.main, &Keys::Addresses(addrs), h + 1, end).await?);
        }
        if !topics.is_empty() {
            logs.extend(fetch_range(&self.client, &self.main, &Keys::Topics(topics), h + 1, end).await?);
        }
        if logs.iter().any(|l| l.block_num == end && l.block_hash != end_header.hash) {
            return Err(format!("chain {}: block {end} changed while reading, retrying", self.id));
        }
        dedup(&mut logs);
        let id = self.id;
        let lg = logs.clone();
        let hh = end_header.hash;
        self.store
            .write(move |c| db::commit_follow(c, id, &lg, h, end, &hh))
            .await
            .map_err(|e| e.to_string())?;
        {
            let mut c = self.cov.write().unwrap();
            for v in c.watch.values_mut() {
                if v.1 == h {
                    v.1 = end;
                }
            }
            for v in c.sigs.values_mut() {
                if *v == h {
                    *v = end;
                }
            }
            c.head = end;
            c.head_hash = end_header.hash;
        }
        self.promote(&logs).await;
        self.mark_behind(end < latest.number);
        self.status.lock().unwrap().last_error = None;
        Ok(end < latest.number)
    }

    fn mark_behind(&self, behind: bool) {
        let mut st = self.status.lock().unwrap();
        if behind {
            st.behind_since.get_or_insert_with(Instant::now);
        } else {
            st.behind_since = None;
        }
    }

    async fn reorg(self: &Arc<Self>, h: u64) -> Result<(), String> {
        let (fnum, fhash) = {
            let c = self.cov.read().unwrap();
            (c.final_num, c.final_hash)
        };
        let canonical = self.header(hex::quantity(fnum)).await?;
        if canonical.hash != fhash {
            let why = format!(
                "chain {}: the finalized block {fnum} no longer matches the upstream; following stopped",
                self.id
            );
            self.status.lock().unwrap().halted = Some(why.clone());
            self.alarms.raise(&format!("halt-{}", self.id), &why).await;
            return Err(why);
        }
        tracing::warn!(chain = self.id, from = h, to = fnum, "reorg: rolling back to the finalized block");
        {
            let mut c = self.cov.write().unwrap();
            for v in c.watch.values_mut() {
                v.1 = v.1.min(fnum);
            }
            for v in c.sigs.values_mut() {
                *v = (*v).min(fnum);
            }
            c.head = fnum;
            c.head_hash = fhash;
        }
        let id = self.id;
        let detail = format!("rolled back from {h} to {fnum}");
        self.store
            .write(move |c| {
                db::rollback(c, id, fnum, &fhash)?;
                db::audit(c, id, "reorg", &detail)
            })
            .await
            .map_err(|e| e.to_string())?;
        // Watched code-class entries born above the finalized block were dropped; reload to match.
        self.reload().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn maybe_update_final(self: &Arc<Self>) {
        let now = db::now() as u64;
        if now.saturating_sub(self.final_checked.load(Ordering::Relaxed)) < 30 {
            return;
        }
        self.final_checked.store(now, Ordering::Relaxed);
        let Ok(f) = self.header("finalized".into()).await else { return };
        let (num, hash) = {
            let c = self.cov.read().unwrap();
            if f.number <= c.head {
                (f.number, f.hash)
            } else {
                (c.head, c.head_hash)
            }
        };
        let id = self.id;
        if self.store.write(move |c| db::set_final(c, id, num, &hash)).await.is_ok() {
            let mut c = self.cov.write().unwrap();
            c.final_num = num;
            c.final_hash = hash;
        }
    }

    // ------------------------------------------------------------ backfill

    pub async fn backfill(self: Arc<Self>) {
        while !self.stopped() {
            match self.backfill_step().await {
                Ok(true) => {}
                Ok(false) => {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        _ = self.wake_backfill.notified() => {}
                    }
                }
                Err(e) => {
                    tracing::warn!(chain = self.id, "backfill: {e}");
                    self.status.lock().unwrap().last_error = Some(e);
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        }
    }

    /// Pick the lagging group with the lowest coverage and advance it one segment.
    /// Returns false when nothing lags.
    async fn backfill_step(self: &Arc<Self>) -> Result<bool, String> {
        let job = {
            let c = self.cov.read().unwrap();
            let lag_a: Vec<([u8; 20], u64)> = c.watch.iter().filter(|(_, (_, cov))| *cov < c.head).map(|(k, (_, cov))| (*k, *cov)).collect();
            let lag_t: Vec<([u8; 32], u64)> = c.sigs.iter().filter(|(_, cov)| **cov < c.head).map(|(k, cov)| (*k, *cov)).collect();
            self.status.lock().unwrap().lagging_entries = lag_a.len() + lag_t.len();
            plan(&lag_a, &lag_t, c.head)
        };
        let Some(job) = job else { return Ok(false) };
        let reaches_head = {
            let c = self.cov.read().unwrap();
            job.to >= c.head
        };
        if reaches_head {
            // The last stretch: hold the follower so the head cannot move under us.
            let _g = self.lock.lock().await;
            let head = self.cov.read().unwrap().head;
            let keys = job.keys.clone();
            let from = job.from;
            let logs = if from <= head {
                fetch_range(&self.client, &self.main, &keys, from, head).await?
            } else {
                Vec::new()
            };
            self.commit_backfill(logs, keys, head).await?;
        } else {
            let logs = fetch_range(&self.client, &self.main, &job.keys, job.from, job.to).await?;
            self.commit_backfill(logs, job.keys, job.to).await?;
        }
        Ok(true)
    }

    async fn commit_backfill(self: &Arc<Self>, logs: Vec<Log>, keys: Keys, to: u64) -> Result<(), String> {
        let id = self.id;
        let lg = logs.clone();
        let k2 = keys.clone();
        self.store
            .write(move |c| db::commit_backfill(c, id, &lg, &k2, to))
            .await
            .map_err(|e| e.to_string())?;
        {
            let mut c = self.cov.write().unwrap();
            match &keys {
                Keys::Addresses(a) => {
                    for x in a {
                        if let Some(v) = c.watch.get_mut(x) {
                            v.1 = v.1.max(to);
                        }
                    }
                }
                Keys::Topics(t) => {
                    for x in t {
                        if let Some(v) = c.sigs.get_mut(x) {
                            *v = (*v).max(to);
                        }
                    }
                }
            }
        }
        self.promote(&logs).await;
        Ok(())
    }

    // ------------------------------------------------------------ promotion

    /// Emitters of class events whose code hash is in a class become watched contracts.
    async fn promote(self: &Arc<Self>, logs: &[Log]) {
        let classes = self.rules.read().unwrap().classes.clone();
        if classes.is_empty() {
            return;
        }
        let mut cand: BTreeMap<[u8; 20], (u64, [u8; 32])> = BTreeMap::new();
        {
            let c = self.cov.read().unwrap();
            for l in logs {
                let Some(t0) = l.topics.first() else { continue };
                if c.watch.contains_key(&l.address) || !classes.iter().any(|k| k.via.contains(t0)) {
                    continue;
                }
                cand.entry(l.address).or_insert((l.block_num, *t0));
            }
        }
        if cand.is_empty() {
            return;
        }
        let id = self.id;
        let addrs: Vec<[u8; 20]> = cand.keys().copied().collect();
        let a2 = addrs.clone();
        let known = match self.store.read(move |c| db::known_emitters(c, id, &a2)).await {
            Ok(k) => k,
            Err(e) => {
                tracing::warn!(chain = id, "promote: {e}");
                return;
            }
        };
        let mut promoted = 0;
        for (addr, known) in addrs.into_iter().zip(known) {
            if known {
                continue;
            }
            let (seen, t0) = cand[&addr];
            let me = self.clone();
            let code = match first_ok(&self.main, move |u| {
                let me = me.clone();
                async move { me.client.code(&u, &addr, "latest").await }
            })
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(chain = id, "promote: code of {}: {e}", hex::encode(&addr));
                    continue;
                }
            };
            let hash = hex::keccak(&code);
            let class = classes.iter().find(|k| k.via.contains(&t0) && k.code_hashes.contains(&hash)).cloned();
            let birth = match &class {
                Some(k) if k.birth == Birth::Bisect => match self.bisect_birth(&addr, seen).await {
                    Ok(b) => Some(b),
                    Err(e) => {
                        tracing::warn!(chain = id, "promote: birth of {}: {e}", hex::encode(&addr));
                        continue;
                    }
                },
                Some(_) => Some(seen),
                None => None,
            };
            let label = class.as_ref().map(|k| k.name.clone()).unwrap_or_default();
            let res = self
                .store
                .write(move |c| {
                    db::add_emitter(c, id, &addr, &hash, seen)?;
                    if let Some(b) = birth {
                        db::add_watch(c, id, &addr, b, "code", &label)?;
                        db::audit(c, id, "promote", &format!("{} {label} from {b}", hex::encode(&addr)))?;
                    }
                    Ok(())
                })
                .await;
            if let Err(e) = res {
                tracing::warn!(chain = id, "promote: {e}");
                continue;
            }
            if let Some(b) = birth {
                self.cov.write().unwrap().watch.insert(addr, (b, b.saturating_sub(1)));
                promoted += 1;
            }
        }
        if promoted > 0 {
            tracing::info!(chain = id, promoted, "contracts promoted by code hash");
            self.wake_backfill.notify_one();
        }
    }

    /// Smallest block at which `addr` has code, at or below `seen`.
    async fn bisect_birth(self: &Arc<Self>, addr: &[u8; 20], seen: u64) -> Result<u64, String> {
        let (mut lo, mut hi) = (0u64, seen);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let me = self.clone();
            let a = *addr;
            let code = first_ok(&self.archive, move |u| {
                let me = me.clone();
                async move { me.client.code(&u, &a, &hex::quantity(mid)).await }
            })
            .await?;
            if code.is_empty() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    // ------------------------------------------------------------ reconcile

    /// Every few hours, read the newly finalized stretch again from another upstream and
    /// compare it with the index. A difference raises an alarm; nothing is rewritten.
    pub async fn reconcile(self: Arc<Self>) {
        let mut done_to = self.cov.read().unwrap().final_num;
        loop {
            tokio::time::sleep(Duration::from_secs(6 * 3600)).await;
            if self.stopped() {
                return;
            }
            if self.main.list.len() < 2 {
                continue;
            }
            let fin = self.cov.read().unwrap().final_num;
            if fin <= done_to {
                continue;
            }
            match self.reconcile_range(done_to + 1, fin).await {
                Ok(None) => done_to = fin,
                Ok(Some(diff)) => {
                    let id = self.id;
                    let d2 = diff.clone();
                    let _ = self.store.write(move |c| db::audit(c, id, "reconcile", &d2)).await;
                    self.alarms.raise(&format!("reconcile-{id}"), &format!("chain {id}: {diff}")).await;
                    done_to = fin;
                }
                Err(e) => tracing::warn!(chain = self.id, "reconcile: {e}"),
            }
        }
    }

    async fn reconcile_range(self: &Arc<Self>, from: u64, to: u64) -> Result<Option<String>, String> {
        let cur = self.main.current_index();
        let other = (cur + 1) % self.main.list.len();
        let single = UpstreamSet::new(vec![self.main.list[other].clone()]);
        let (addrs, topics): (Vec<[u8; 20]>, Vec<[u8; 32]>) = {
            let c = self.cov.read().unwrap();
            (
                c.watch.iter().filter(|(_, (_, cov))| *cov >= to).map(|(k, _)| *k).collect(),
                c.sigs.iter().filter(|(_, cov)| **cov >= to).map(|(k, _)| *k).collect(),
            )
        };
        let mut checks: Vec<(Keys, Filter)> = Vec::new();
        for chunk in addrs.chunks(MAX_KEYS) {
            checks.push((
                Keys::Addresses(chunk.to_vec()),
                Filter {
                    addresses: chunk.to_vec(),
                    topics: vec![],
                    from,
                    to,
                },
            ));
        }
        if !topics.is_empty() {
            checks.push((
                Keys::Topics(topics.clone()),
                Filter {
                    addresses: vec![],
                    topics: vec![Some(topics)],
                    from,
                    to,
                },
            ));
        }
        for (keys, f) in checks {
            let theirs = fetch_range(&self.client, &single, &keys, from, to).await?;
            let id = self.id;
            let mine = match self.store.read(move |c| db::query(c, id, &f)).await.map_err(|e| e.to_string())? {
                db::QueryOut::Rows(r) => r,
                db::QueryOut::TooMany => return Ok(None),
            };
            let mut theirs = theirs;
            dedup(&mut theirs);
            let strip = |v: &[Log]| v.iter().map(|l| Log { block_ts: None, ..l.clone() }).collect::<Vec<_>>();
            if strip(&mine) != strip(&theirs) {
                return Ok(Some(format!(
                    "blocks {from}..{to}: the index holds {} logs, {} answered {}",
                    mine.len(),
                    self.main.list[other].host,
                    theirs.len()
                )));
            }
        }
        Ok(None)
    }

    // ------------------------------------------------------------ admin

    pub async fn add_address(self: &Arc<Self>, addr: [u8; 20], from: u64, label: String) -> Result<bool> {
        let id = self.id;
        let added = self.store.write(move |c| db::add_watch(c, id, &addr, from, "admin", &label)).await?;
        if added {
            self.cov.write().unwrap().watch.insert(addr, (from, from.saturating_sub(1)));
            self.wake_backfill.notify_one();
        }
        Ok(added)
    }

    pub async fn add_signature(self: &Arc<Self>, signature: String) -> Result<bool> {
        let id = self.id;
        let t0 = hex::topic0_of(&signature);
        let start = self.cov.read().unwrap().start_block;
        let added = self.store.write(move |c| db::add_sig(c, id, &t0, &signature, start)).await?;
        if added {
            self.cov.write().unwrap().sigs.insert(t0, start.saturating_sub(1));
            self.wake_backfill.notify_one();
        }
        Ok(added)
    }
}

fn dedup(logs: &mut Vec<Log>) {
    logs.sort_by_key(|l| (l.block_num, l.log_index));
    logs.dedup_by_key(|l| (l.block_num, l.log_index));
}

#[derive(Debug, Clone)]
struct Job {
    keys: Keys,
    from: u64,
    to: u64,
}

/// Most addresses sent in one eth_getLogs.
const MAX_KEYS: usize = 200;

/// Choose the next backfill segment: start at the lowest coverage `c`, run to `c + COMMIT_SPAN`
/// or the head, and take every lagging entry whose coverage lies below the segment's end.
/// Entries already covered past `c` read a stretch twice; the duplicates are dropped on insert,
/// and groups that started at different blocks merge at once.
fn plan(lag_a: &[([u8; 20], u64)], lag_t: &[([u8; 32], u64)], head: u64) -> Option<Job> {
    let min_a = lag_a.iter().map(|(_, c)| *c).min();
    let min_t = lag_t.iter().map(|(_, c)| *c).min();
    let use_addresses = match (min_a, min_t) {
        (None, None) => return None,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (Some(a), Some(t)) => a <= t,
    };
    if use_addresses {
        let c = min_a.unwrap();
        let to = head.min(c + COMMIT_SPAN);
        let mut v: Vec<([u8; 20], u64)> = lag_a.iter().filter(|(_, x)| *x < to).copied().collect();
        v.sort_by_key(|(k, x)| (*x, *k));
        v.truncate(MAX_KEYS);
        Some(Job {
            keys: Keys::Addresses(v.into_iter().map(|(k, _)| k).collect()),
            from: c + 1,
            to,
        })
    } else {
        let c = min_t.unwrap();
        let to = head.min(c + COMMIT_SPAN);
        let keys: Vec<[u8; 32]> = lag_t.iter().filter(|(_, x)| *x < to).map(|(k, _)| *k).collect();
        Some(Job {
            keys: Keys::Topics(keys),
            from: c + 1,
            to,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_merges_groups_and_stops_at_head() {
        let a = [([1u8; 20], 100u64), ([2u8; 20], 150), ([3u8; 20], 100), ([4u8; 20], 2_000)];
        let j = plan(&a, &[], 1_000).unwrap();
        assert_eq!((j.from, j.to), (101, 1_000));
        match j.keys {
            Keys::Addresses(k) => assert_eq!(k.len(), 3),
            _ => panic!(),
        }
        let j = plan(&[([1u8; 20], 990)], &[], 1_000).unwrap();
        assert_eq!((j.from, j.to), (991, 1_000));
        assert!(plan(&[], &[], 5).is_none());
    }

    #[test]
    fn coverage_answers() {
        let mut c = Coverage {
            start_block: 10,
            head: 100,
            ..Default::default()
        };
        c.watch.insert([1u8; 20], (20, 100));
        c.sigs.insert([9u8; 32], 100);
        c.sigs.insert([8u8; 32], 50);
        let f = |a: Vec<[u8; 20]>, t: Vec<Option<Vec<[u8; 32]>>>, from, to| Filter {
            addresses: a,
            topics: t,
            from,
            to,
        };
        assert!(c.answers(&f(vec![[1u8; 20]], vec![], 0, 100)));
        assert!(!c.answers(&f(vec![[1u8; 20]], vec![], 0, 101)));
        assert!(!c.answers(&f(vec![[2u8; 20]], vec![], 0, 100)));
        assert!(c.answers(&f(vec![[2u8; 20]], vec![Some(vec![[9u8; 32]])], 10, 100)));
        assert!(!c.answers(&f(vec![], vec![Some(vec![[9u8; 32]])], 9, 100)));
        assert!(!c.answers(&f(vec![], vec![Some(vec![[9u8; 32], [8u8; 32]])], 10, 100)));
        assert!(c.answers(&f(vec![], vec![Some(vec![[9u8; 32], [8u8; 32]])], 10, 50)));
    }
}
