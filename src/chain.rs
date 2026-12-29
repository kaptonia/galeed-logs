//! One chain: coverage, head follower, backfill, promotion of code classes.

use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

use crate::alarm::Alarms;
use crate::config::{Birth, ChainConfig, ChainRules, Class, Mention};
use crate::db::{self, ChainRow, Store};
use crate::hex;
use crate::log::{Filter, Log};
use crate::upstream::{fetch_prefix, fetch_range, first_ok, Client, Header, Keys, Purpose, Standby, Tally, Upstream, UpstreamSet, BULK, QUICK};

/// Largest span the backfiller reads at once. What it read before a failure is kept.
const COMMIT_SPAN: u64 = 50_000;

/// Largest span the follower commits at once. A follower commit needs its addresses and its
/// signatures read to the same block, so catching up goes in steps small enough that a rate
/// limit costs one step, not the whole stretch.
const FOLLOW_SPAN: u64 = 1_000;

/// Most blocks a backfill reads while it holds the follower: the last stretch, after which its
/// entries follow the head with the others. Everything before is read beside the follower, so
/// the length of a backfill and the width of the node it reads from never stop the head.
const HELD_SPAN: u64 = 100;

/// While every regular upstream rests after a rate limit, the follower turns to a standby one
/// this often at most. A round takes in every block since the last, so nothing is missed; what
/// it costs depends on time alone. Without a standby one it tries the regular upstream due
/// first this often.
const STANDBY_EVERY: Duration = Duration::from_secs(3);
const RESTING_EVERY: Duration = Duration::from_secs(1);
/// How often the counted upstream calls are stored.
const TALLY_EVERY: Duration = Duration::from_secs(60);

/// Largest span compared with another upstream at once.
const RECONCILE_SPAN: u64 = 5_000;
/// The comparison starts this long after the service, and runs again this often.
const RECONCILE_FIRST: Duration = Duration::from_secs(600);
const RECONCILE_EVERY: Duration = Duration::from_secs(6 * 3600);
/// Rest between two compared spans, and after every other upstream refused one.
const RECONCILE_PAUSE: Duration = Duration::from_secs(2);
const RECONCILE_RETRY: Duration = Duration::from_secs(600);
/// Refusals in a row by a standby upstream that end a pass. Its free quota has a small
/// per-second share, and a moment later it answers again.
const STANDBY_REFUSALS: u32 = 3;
/// A standby upstream resting longer than this has no quota left and is not asked at all.
const LONG_REST: Duration = Duration::from_secs(60);
/// Contracts whose code is read under one hold of the follower, and the wait before asking
/// again for the ones no upstream answered.
const ADOPT_BATCH: usize = 10;
const ADOPT_RETRY: Duration = Duration::from_secs(300);

/// Code read for the sake of a query naming an address the index does not know: the most
/// addresses per query, the reads at once, the reads a minute on one chain, and the time a
/// query gives it. Anyone may ask about any address, and the upstreams are shared with the
/// follower.
const ASK_FAN: usize = 64;
const ASK_AT_ONCE: usize = 8;
const ASK_A_MINUTE: u32 = 600;
const ASK_WAIT: Duration = Duration::from_secs(5);
/// How long an address without code is not read again: it may be deployed any moment.
const NO_CODE_FOR: Duration = Duration::from_secs(2);
/// Addresses remembered as nothing of ours.
const STRANGERS: usize = 100_000;
/// No span compared for this long raises an alarm.
const UNCHECKED_ALARM: Duration = Duration::from_secs(24 * 3600);

#[derive(Debug, Clone, Default)]
pub struct Coverage {
    pub start_block: u64,
    pub head: u64,
    pub head_hash: [u8; 32],
    /// The head block's own time, Unix seconds. While the blocks a reorg took away are read
    /// again it stays the time of the head before it: that stretch was reached once.
    pub head_time: u64,
    /// The head before a rollback, until it is reached again.
    pub refilling_to: Option<u64>,
    pub final_num: u64,
    pub final_hash: [u8; 32],
    /// address -> (from_block, covered_to)
    pub watch: HashMap<[u8; 20], (u64, u64)>,
    /// topic0 -> covered_to
    pub sigs: HashMap<[u8; 32], u64>,
    /// (topic0, topic position, mentioned address) -> (from_block, covered_to)
    pub mentions: HashMap<MKey, (u64, u64)>,
    /// Members of classes collected by signature: address -> every topic0 a member can emit.
    pub members: HashMap<[u8; 20], Arc<Vec<[u8; 32]>>>,
    /// Mention rules (topic0, position) whose earlier emptiness an ERC-20 balance can show.
    pub provable: HashSet<([u8; 32], u8)>,
    /// (mention entry, token): the entry's address had no code and none of the token at the
    /// block before the entry's start, so no transfer of that token reached it earlier.
    pub proofs: HashSet<(MKey, [u8; 20])>,
    /// Mention entries ended by their rule's `until` event, with that event's block. They are
    /// kept up to it and followed no further.
    pub ended: HashMap<MKey, u64>,
}

/// Mention entries this close to the head are kept up by the mention lane; further behind,
/// by the backfiller.
pub const NEAR: u64 = 1_000;

/// How often the mention lane runs. Queries that need it sooner run it themselves.
const MENTION_EVERY: Duration = Duration::from_secs(30);

/// Most tokens checked for one query's proofs.
const PROOF_TOKENS: usize = 8;

/// Where a contract born at `birth` starts its mentions under rule `m`.
pub fn mention_from(m: &Mention, birth: u64, start: u64) -> u64 {
    let floor = m.since.unwrap_or(start);
    match m.lookback {
        Some(lb) => birth.saturating_sub(lb).max(floor),
        None => floor,
    }
}

/// A mention entry: logs of a topic0 whose topic at a position names an address.
pub type MKey = ([u8; 32], u8, [u8; 20]);

/// A mention rule's topic0 and position.
type MGroup = ([u8; 32], u8);

/// The address in an indexed address topic, if the topic is one.
fn topic_address(t: &[u8; 32]) -> Option<[u8; 20]> {
    if t[..12].iter().any(|b| *b != 0) {
        return None;
    }
    let mut a = [0u8; 20];
    a.copy_from_slice(&t[12..]);
    Some(a)
}

impl Coverage {
    /// Can the index answer this filter completely? (`f.to` must not exceed the head.)
    pub fn answers(&self, f: &Filter) -> bool {
        if f.to > self.head {
            return false;
        }
        if !f.addresses.is_empty() && f.addresses.iter().all(|a| self.address_held(a, f.to)) {
            return true;
        }
        if let Some(Some(t0s)) = f.topics.first() {
            if f.from >= self.start_block && t0s.iter().all(|t| self.sigs.get(t).is_some_and(|cov| *cov >= f.to)) {
                return true;
            }
            if !t0s.is_empty() && t0s.iter().all(|t0| self.mention_answers(t0, f)) {
                return true;
            }
        }
        false
    }

    /// All logs of `a` up to `to` are held: it is a watched contract covered that far, or a
    /// member of a class whose every event is collected that far.
    fn address_held(&self, a: &[u8; 20], to: u64) -> bool {
        self.watch.get(a).is_some_and(|(_, cov)| *cov >= to)
            || self
                .members
                .get(a)
                .is_some_and(|ev| ev.iter().all(|t| self.sigs.get(t).is_some_and(|c| *c >= to)))
    }

    /// Every value the filter gives at some topic position is an address whose mentions
    /// under `t0` at that position are held over the filter's whole range.
    fn mention_answers(&self, t0: &[u8; 32], f: &Filter) -> bool {
        (1..=3u8).any(|pos| {
            let Some(Some(list)) = f.topics.get(pos as usize) else { return false };
            !list.is_empty()
                && list.iter().all(|t| {
                    topic_address(t).is_some_and(|a| {
                        let k = (*t0, pos, a);
                        self.mentions
                            .get(&k)
                            .is_some_and(|(from, cov)| *cov >= f.to && (f.from >= *from || self.proven(&k, f)))
                    })
                })
        })
    }

    /// The addresses in this filter that the index does not collect. Where the filter gives
    /// addresses at a mentioned position, those are the ones that count; otherwise the emitters.
    pub fn not_held(&self, f: &Filter) -> Vec<[u8; 20]> {
        if let Some(Some(t0s)) = f.topics.first() {
            for pos in 1..=3u8 {
                let Some(Some(list)) = f.topics.get(pos as usize) else { continue };
                if !t0s.is_empty() && t0s.iter().all(|t0| self.provable.contains(&(*t0, pos))) {
                    return list
                        .iter()
                        .filter_map(topic_address)
                        .filter(|a| !t0s.iter().all(|t0| self.mentions.contains_key(&(*t0, pos, *a))))
                        .collect();
                }
            }
        }
        let to = f.to.min(self.head);
        f.addresses.iter().filter(|a| !self.address_held(a, to)).copied().collect()
    }

    /// The filter names tokens, and for each a proof says none reached the entry's address
    /// before the entry's start.
    fn proven(&self, k: &MKey, f: &Filter) -> bool {
        !f.addresses.is_empty() && self.provable.contains(&(k.0, k.1)) && f.addresses.iter().all(|tok| self.proofs.contains(&(*k, *tok)))
    }

    /// A filter the mentions will answer once the mention lane has run and any proofs are in:
    /// the entries it reads, with their starts. None when some entry is missing, still being
    /// backfilled, or starts after `fromBlock` with no way to show the earlier part empty.
    pub fn mention_entries(&self, f: &Filter) -> Option<Vec<(MKey, u64)>> {
        let Some(Some(t0s)) = f.topics.first() else { return None };
        if t0s.is_empty() {
            return None;
        }
        let mut out = Vec::new();
        for t0 in t0s {
            let found = (1..=3u8).find_map(|pos| {
                let Some(Some(list)) = f.topics.get(pos as usize) else { return None };
                if list.is_empty() {
                    return None;
                }
                let mut v = Vec::new();
                for t in list {
                    let k = (*t0, pos, topic_address(t)?);
                    let (from, cov) = self.mentions.get(&k)?;
                    // Short of the filter with no more to come, or still far behind: not for
                    // the lane. An ended entry covered to the filter's end stays readable
                    // however long ago it ended.
                    if *cov < f.to && (self.ended.contains_key(&k) || cov + NEAR < self.head) {
                        return None;
                    }
                    if f.from < *from && (f.addresses.is_empty() || !self.provable.contains(&(k.0, k.1))) {
                        return None;
                    }
                    v.push((k, *from));
                }
                Some(v)
            })?;
            out.extend(found);
        }
        Some(out)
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
    pub last_error: Option<String>,
    pub halted: Option<String>,
    pub lagging_entries: usize,
    /// The newest block each following upstream reported at the last head check.
    pub upstream_heads: Vec<Option<u64>>,
}

pub struct Chain {
    pub id: u64,
    pub rules: RwLock<ChainRules>,
    pub cov: RwLock<Coverage>,
    pub main: UpstreamSet,
    pub archive: UpstreamSet,
    pub forward: UpstreamSet,
    /// Upstream calls counted since they were last stored.
    tally: Arc<Tally>,
    pub status: Mutex<Status>,
    pub poll: Duration,
    lock: tokio::sync::Mutex<()>,
    pub wake_follow: Notify,
    wake_backfill: Notify,
    store: Arc<Store>,
    client: Client,
    alarms: Arc<Alarms>,
    stop: AtomicBool,
    /// Stored logs may name contracts whose code was never read; see `adopt`.
    unread: AtomicBool,
    asked: Mutex<Asked>,
    final_checked: AtomicU64,
    /// The last block compared with another upstream.
    pub checked: AtomicU64,
    /// Rollbacks so far: what was read beside the follower across one is of the old branch
    /// above the finalized block.
    reorgs: AtomicU64,
}

/// What reading code for queries has learned; see `recognize`.
#[derive(Default)]
struct Asked {
    /// Addresses whose code is not of a class: until when (None: for good).
    strangers: HashMap<[u8; 20], Option<Instant>>,
    /// The current minute and the reads made in it.
    minute: Option<(Instant, u32)>,
}

impl Asked {
    fn is_stranger(&self, a: &[u8; 20], now: Instant) -> bool {
        self.strangers.get(a).is_some_and(|until| until.map_or(true, |t| now < t))
    }

    fn remember(&mut self, a: [u8; 20], until: Option<Instant>) {
        if self.strangers.len() >= STRANGERS {
            self.strangers.clear();
        }
        self.strangers.insert(a, until);
    }

    /// Up to `want` reads, as many as this minute still allows.
    fn allow(&mut self, want: usize, now: Instant) -> usize {
        let (start, used) = match self.minute {
            Some((s, u)) if now.duration_since(s) < Duration::from_secs(60) => (s, u),
            _ => (now, 0),
        };
        let n = want.min(ASK_A_MINUTE.saturating_sub(used) as usize);
        self.minute = Some((start, used + n as u32));
        n
    }
}

/// What is known of a chain's upstreams, by URL.
type Nodes = HashMap<String, crate::upstream::Node>;

fn set_of(list: &[crate::config::UpstreamConfig], nodes: &mut Nodes, tally: &Arc<Tally>) -> Result<UpstreamSet> {
    let mut v = Vec::new();
    let mut hosts: HashMap<String, u32> = HashMap::new();
    for u in list {
        let url = u.url()?;
        let node = nodes.entry(url.clone()).or_default().clone();
        let up = Upstream::new(url, u.max_blocks());
        let n = hosts.entry(up.host.clone()).or_default();
        *n += 1;
        let label = if *n == 1 { up.host.clone() } else { format!("{} #{n}", up.host) };
        v.push(Arc::new(up.standby(u.standby()).reconcile_calls(u.reconcile_calls()).shared(
            label,
            node,
            tally.clone(),
        )));
    }
    Ok(UpstreamSet::new(v))
}

fn fast_chain(id: u64) -> bool {
    matches!(id, 10 | 8453 | 11155420 | 84532 | 42161 | 421614)
}

/// Default head poll: half a second on Base (blocks every 0.2 s), a second on the other
/// fast chains, four seconds elsewhere.
fn default_poll_ms(id: u64) -> u64 {
    match id {
        8453 | 84532 => 500,
        _ if fast_chain(id) => 1000,
        _ => 4000,
    }
}

impl Chain {
    pub async fn open(cfg: &ChainConfig, rules: ChainRules, store: Arc<Store>, client: Client, alarms: Arc<Alarms>) -> Result<Arc<Chain>> {
        let mut nodes = Nodes::new();
        let tally = Arc::new(Tally::default());
        let main = set_of(&cfg.upstreams, &mut nodes, &tally)?;
        let archive = if cfg.archive.is_empty() {
            set_of(&cfg.upstreams, &mut nodes, &tally)?
        } else {
            set_of(&cfg.archive, &mut nodes, &tally)?
        };
        let forward = if cfg.forward.is_empty() {
            set_of(&cfg.upstreams, &mut nodes, &tally)?
        } else {
            set_of(&cfg.forward, &mut nodes, &tally)?
        };
        let poll = Duration::from_millis(cfg.poll_ms.unwrap_or(default_poll_ms(cfg.id)));
        let chain = Arc::new(Chain {
            id: cfg.id,
            rules: RwLock::new(rules),
            cov: RwLock::new(Coverage::default()),
            main,
            archive,
            forward,
            tally,
            status: Mutex::new(Status::default()),
            poll,
            lock: tokio::sync::Mutex::new(()),
            wake_follow: Notify::new(),
            wake_backfill: Notify::new(),
            store,
            client,
            alarms,
            stop: AtomicBool::new(false),
            unread: AtomicBool::new(true),
            asked: Mutex::new(Asked::default()),
            final_checked: AtomicU64::new(0),
            checked: AtomicU64::new(0),
            reorgs: AtomicU64::new(0),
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
                updated_at: latest.time,
            };
            self.store.write(move |c| db::insert_chain(c, id, &row)).await?;
            tracing::info!(chain = id, head = latest.number, "new chain, starting from the current head");
        }
        self.sync_rules().await?;
        self.reload().await?;
        let first = self.cov.read().unwrap().final_num;
        let checked = self.store.write(move |c| db::load_checked(c, id, first)).await?;
        self.checked.store(checked, Ordering::Relaxed);
        Ok(())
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
                for k in &rules.classes {
                    if k.events.is_empty() {
                        // Followed by address again: backfill picks up from where each stopped.
                        c.execute(
                            "UPDATE watch SET origin = 'code' WHERE chain_id = ? AND origin = 'member' AND label = ?",
                            rusqlite::params![id as i64, &k.name],
                        )?;
                    } else {
                        db::make_members(c, id, &k.name)?;
                    }
                }
                for m in &rules.mentions {
                    for (a, birth) in db::watched_of_class(c, id, &m.class)? {
                        n += db::add_mention(c, id, &m.topic0, m.pos, &a, mention_from(m, birth, start), &m.name)? as usize;
                    }
                    if let Some(u) = &m.until {
                        db::end_mentions_from_log(c, id, &m.topic0, m.pos, u)?;
                    }
                }
                Ok(n)
            })
            .await?;
        self.unread.store(true, Ordering::Relaxed);
        if added > 0 {
            tracing::info!(chain = id, added, "rules added, backfilling");
            self.wake_backfill.notify_one();
        }
        Ok(())
    }

    /// Rebuild the in-memory coverage from the database.
    pub async fn reload(self: &Arc<Self>) -> Result<()> {
        let id = self.id;
        let (row, watch, sigs, mentions) = self
            .store
            .read(move |c| {
                Ok((
                    db::load_chain(c, id)?.ok_or_else(|| anyhow!("chain row missing"))?,
                    db::load_watch(c, id)?,
                    db::load_sigs(c, id)?,
                    db::load_mentions(c, id)?,
                ))
            })
            .await?;
        let mut cov = Coverage {
            start_block: row.start_block,
            head: row.head_num,
            head_hash: row.head_hash,
            // Until a header tells: the head was committed no earlier than it was mined.
            head_time: row.updated_at,
            final_num: row.final_num,
            final_hash: row.final_hash,
            ..Default::default()
        };
        let class_events: HashMap<String, Arc<Vec<[u8; 32]>>> = {
            let r = self.rules.read().unwrap();
            for m in r.mentions.iter().filter(|m| m.prove_balance) {
                cov.provable.insert((m.topic0, m.pos));
            }
            r.classes
                .iter()
                .filter(|k| !k.events.is_empty())
                .map(|k| (k.name.clone(), Arc::new(k.events.clone())))
                .collect()
        };
        for w in watch {
            match (w.origin.as_str(), class_events.get(&w.label)) {
                ("member", Some(ev)) => {
                    cov.members.insert(w.address, ev.clone());
                }
                _ => {
                    cov.watch.insert(w.address, (w.from_block, w.covered_to));
                }
            }
        }
        for s in sigs {
            cov.sigs.insert(s.topic0, s.covered_to);
        }
        for m in mentions {
            cov.mentions.insert((m.topic0, m.pos, m.address), (m.from_block, m.covered_to));
            if let Some(u) = m.until {
                cov.ended.insert((m.topic0, m.pos, m.address), u);
            }
        }
        let mut c = self.cov.write().unwrap();
        if c.head == cov.head && c.head_time > 0 {
            cov.head_time = c.head_time;
            cov.refilling_to = c.refilling_to;
        }
        *c = cov;
        Ok(())
    }

    /// How old the newest indexed block is, in seconds; 0 while it is as fresh as the chain's
    /// own block interval allows. It depends on nothing but that block and the clock, so it
    /// grows whatever keeps the index from advancing. A rollback after a reorg does not add to
    /// it; a refill that gets stuck does, as the clock goes on.
    pub fn behind_seconds(&self) -> u64 {
        behind(self.cov.read().unwrap().head_time, db::now() as u64, fast_chain(self.id))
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
        let mut lane = Instant::now();
        let mut counted = Instant::now();
        let mut on_standby: Option<Instant> = None;
        while !self.stopped() {
            // Between two rounds on a standby upstream the regular ones alone are asked.
            let hold = on_standby.is_some_and(|t| t.elapsed() < STANDBY_EVERY);
            let purpose = Purpose::new("follow").standby(if hold { Standby::No } else { Standby::Yes }).patient();
            let used = purpose.used_standby.clone();
            let asked = Instant::now();
            let again = purpose.run(self.follow_once(hold)).await;
            if used.load(Ordering::Relaxed) {
                on_standby = Some(asked);
            }
            if lane.elapsed() >= MENTION_EVERY {
                lane = Instant::now();
                if let Err(e) = self.mention_lane().await {
                    tracing::warn!(chain = self.id, "mentions: {e}");
                }
            }
            if counted.elapsed() >= TALLY_EVERY {
                counted = Instant::now();
                self.store_tally().await;
            }
            if !again {
                tokio::select! {
                    _ = tokio::time::sleep(self.poll) => {}
                    _ = self.wake_follow.notified() => {}
                }
            }
            while !self.stopped() {
                let wait = self.round_in(asked, on_standby);
                if wait.is_zero() {
                    break;
                }
                // A look now and then: a rest ends early when the node answers someone else.
                tokio::time::sleep(wait.min(Duration::from_millis(250))).await;
            }
        }
        self.store_tally().await;
    }

    /// One round and the check of the finalized block. Returns true when more blocks are
    /// waiting. With `hold` a standby upstream is due in a moment, and a failure until then is
    /// no news.
    async fn follow_once(self: &Arc<Self>, hold: bool) -> bool {
        let again = {
            let _g = self.lock.lock().await;
            if self.status.lock().unwrap().halted.is_some() {
                false
            } else {
                match self.round().await {
                    Ok(again) => again,
                    Err(e) if hold && self.main.standby_ready() => {
                        tracing::debug!(chain = self.id, "follow: {e}");
                        false
                    }
                    Err(e) => {
                        tracing::warn!(chain = self.id, "follow: {e}");
                        self.status.lock().unwrap().last_error = Some(e);
                        false
                    }
                }
            }
        };
        self.maybe_update_final().await;
        again
    }

    /// How long the next follower round has to wait while the regular upstreams rest, the last
    /// round having begun at `last` and the last one on a standby upstream at `on_standby`.
    /// Zero when a regular upstream may be asked.
    fn round_in(&self, last: Instant, on_standby: Option<Instant>) -> Duration {
        let regular = self.main.regular_in();
        let due = if self.main.standby_ready() {
            on_standby.map(|t| STANDBY_EVERY.saturating_sub(t.elapsed())).unwrap_or_default()
        } else {
            RESTING_EVERY.saturating_sub(last.elapsed())
        };
        regular.min(due)
    }

    /// Add the calls counted since the last time to the day's count.
    async fn store_tally(&self) {
        let (id, day, calls) = (self.id, db::now() / 86_400, self.tally.take());
        if calls.is_empty() {
            return;
        }
        if let Err(e) = self.store.write(move |c| db::add_calls(c, id, day, &calls)).await {
            tracing::warn!(chain = id, "counting calls: {e}");
        }
    }

    /// Follow the freshest upstream when the current one lags, without spending the other
    /// upstreams' quota while all is well. The follower already learns the current upstream's
    /// head every round, so the others are asked only when the index head stalls (no new block
    /// for twice the poll interval, at least a second) and on a slow periodic check. A stall
    /// moves following to another upstream that is ahead while the current one has nothing
    /// newer; the periodic check moves it when the current one has not even reached the block
    /// another upstream reported a check earlier.
    pub async fn watch_heads(self: Arc<Self>) {
        let n = self.main.list.len();
        if self.main.list.iter().filter(|u| !u.standby).count() < 2 {
            return;
        }
        let tick = self.poll.min(Duration::from_secs(1));
        let stall = (self.poll * 2).max(Duration::from_secs(1));
        let mut head = self.cov.read().unwrap().head;
        let mut moved = Instant::now();
        let mut checked = Instant::now();
        let mut periodic = Instant::now();
        let mut prev: Vec<Option<u64>> = vec![None; n];
        while !self.stopped() {
            tokio::time::sleep(tick).await;
            let h = self.cov.read().unwrap().head;
            if h != head {
                head = h;
                moved = Instant::now();
            }
            let stalled = moved.elapsed() >= stall && checked.elapsed() >= stall;
            let due = periodic.elapsed() >= HEAD_CHECK;
            if !stalled && !due {
                continue;
            }
            checked = Instant::now();
            let now = self.upstream_heads().await;
            let cur = self.main.current_index();
            // Past a double stall the current upstream's own number is not taken on trust: a
            // node can report a new number while its header for "latest" stays old.
            let trust = moved.elapsed() < stall * 2;
            let to = if stalled { ahead_of_stalled(cur, head, &now, trust) } else { None };
            let to = to.or_else(|| if due { lagging(cur, &prev, &now) } else { None });
            if due {
                periodic = Instant::now();
                prev = now.clone();
            }
            if let Some((best, best_head)) = to {
                tracing::info!(
                    chain = self.id,
                    from = %self.main.list[cur].host,
                    to = %self.main.list[best].host,
                    stale = ?now[cur],
                    fresh = best_head,
                    "following the freshest upstream"
                );
                self.main.settle_on(best);
                self.wake_follow.notify_one();
            }
        }
    }

    /// Every following upstream's newest block, asked at once; None where it did not answer or
    /// rests after a rate limit.
    async fn upstream_heads(self: &Arc<Self>) -> Vec<Option<u64>> {
        let mut asks = tokio::task::JoinSet::new();
        for (i, u) in self.main.list.iter().enumerate().filter(|(_, u)| !u.standby && u.rest.left().is_none()) {
            let u = u.clone();
            let client = self.client.clone();
            asks.spawn(Purpose::new("heads").run(async move { (i, client.block_number(&u).await.ok()) }));
        }
        let mut now: Vec<Option<u64>> = vec![None; self.main.list.len()];
        while let Some(Ok((i, h))) = asks.join_next().await {
            now[i] = h;
        }
        self.status.lock().unwrap().upstream_heads = now.clone();
        now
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
            if latest.number == h && latest.hash == head_hash {
                let mut c = self.cov.write().unwrap();
                c.head_time = latest.time;
                c.refilling_to = None;
            }
            return Ok(false);
        }
        let latest_number = latest.number;
        let end = latest_number.min(h + FOLLOW_SPAN);
        let next = if latest.number == h + 1 {
            latest
        } else {
            self.header(hex::quantity(h + 1)).await?
        };
        if next.parent != head_hash {
            self.reorg(h).await?;
            return Ok(true);
        }
        {
            // The head is no newer than the block after it.
            let mut c = self.cov.write().unwrap();
            if c.refilling_to.is_none() {
                c.head_time = c.head_time.min(next.time);
            }
        }
        let end_header = if end == latest.number {
            latest
        } else {
            self.header(hex::quantity(end)).await?
        };
        let (addrs, topics) = self.cov.read().unwrap().caught_up();
        let mut logs = Vec::new();
        if !addrs.is_empty() {
            logs.extend(fetch_range(&self.client, &self.main, &Keys::Addresses(addrs), h + 1, end, QUICK).await?);
        }
        if !topics.is_empty() {
            logs.extend(fetch_range(&self.client, &self.main, &Keys::Topics(topics), h + 1, end, QUICK).await?);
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
            if end == latest_number || c.refilling_to.map_or(true, |to| end >= to) {
                c.head_time = end_header.time;
                c.refilling_to = None;
            }
        }
        self.take_from(&logs).await;
        self.status.lock().unwrap().last_error = None;
        Ok(end < latest.number)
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
        self.reorgs.fetch_add(1, Ordering::Relaxed);
        {
            let mut c = self.cov.write().unwrap();
            for v in c.watch.values_mut() {
                v.1 = v.1.min(fnum);
            }
            for v in c.sigs.values_mut() {
                *v = (*v).min(fnum);
            }
            for v in c.mentions.values_mut() {
                v.1 = v.1.min(fnum);
            }
            c.head = fnum;
            c.head_hash = fhash;
            c.refilling_to = c.refilling_to.max(Some(h));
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
        let mut adopt_at = Instant::now();
        while !self.stopped() {
            if self.unread.load(Ordering::Relaxed) && Instant::now() >= adopt_at {
                adopt_at = Instant::now() + ADOPT_RETRY;
                if let Err(e) = Purpose::new("code").run(self.adopt()).await {
                    tracing::warn!(chain = self.id, "adopt: {e}");
                }
            }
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
            let lag_m: Vec<(MKey, u64)> = c
                .mentions
                .iter()
                .filter(|(k, (_, cov))| match c.ended.get(*k) {
                    Some(until) => cov < until,
                    None => cov + NEAR < c.head,
                })
                .map(|(k, (_, cov))| (*k, *cov))
                .collect();
            self.status.lock().unwrap().lagging_entries = lag_a.len() + lag_t.len() + lag_m.len();
            plan(&lag_a, &lag_t, &lag_m, c.head)
        };
        let Some(job) = job else { return Ok(false) };
        let head = self.cov.read().unwrap().head;
        if job.to < head {
            self.backfill_read(job.keys, job.from, job.to, None).await?;
        } else if job.from + HELD_SPAN <= head {
            // Close to the head first, with the follower running.
            self.backfill_read(job.keys, job.from, head - HELD_SPAN / 2, None).await?;
        } else {
            // The last stretch: hold the follower so the head cannot move under us.
            let g = self.lock.lock().await;
            let head = self.cov.read().unwrap().head;
            if job.from <= head {
                self.backfill_read(job.keys, job.from, head, Some(g)).await?;
            } else {
                self.commit_backfill(Vec::new(), job.keys, head).await?;
            }
        }
        Ok(true)
    }

    /// Read a stretch and keep whatever was read, also when the upstreams stop half way.
    /// `held` is the follower's lock when the caller has it; otherwise the follower runs on and
    /// waits only while the stretch is stored.
    async fn backfill_read(self: &Arc<Self>, keys: Keys, from: u64, to: u64, held: Option<tokio::sync::MutexGuard<'_, ()>>) -> Result<(), String> {
        // A long stretch can wait for the regular upstreams to rest; a short one is a contract
        // just deployed.
        let standby = if to - from < FOLLOW_SPAN { Standby::Yes } else { Standby::UnlessResting };
        let reorgs = self.reorgs.load(Ordering::Relaxed);
        let read = fetch_prefix(&self.client, &self.main, &keys, from, to, BULK);
        let mut r = Purpose::new("backfill").standby(standby).patient().run(read).await;
        if r.next > from {
            let beside = held.is_none();
            let g = match held {
                Some(g) => g,
                None => self.lock.lock().await,
            };
            if beside && self.reorgs.load(Ordering::Relaxed) != reorgs {
                let fin = self.cov.read().unwrap().final_num;
                r.next = r.next.min(fin + 1);
                r.logs.retain(|l| l.block_num <= fin);
            }
            if r.next > from {
                self.store_backfill(&r.logs, keys, r.next - 1).await?;
                // The code of new contracts is read with the follower running again.
                let g = if beside { None } else { Some(g) };
                self.take_from(&r.logs).await;
                drop(g);
            }
        }
        match r.error {
            None => Ok(()),
            Some(e) => Err(e),
        }
    }

    async fn commit_backfill(self: &Arc<Self>, logs: Vec<Log>, keys: Keys, to: u64) -> Result<(), String> {
        self.store_backfill(&logs, keys, to).await?;
        self.take_from(&logs).await;
        Ok(())
    }

    /// What newly stored logs say about contracts: new members, and orders that ended.
    async fn take_from(self: &Arc<Self>, logs: &[Log]) {
        Purpose::new("code").run(self.promote(logs)).await;
        self.end_mentions(logs).await;
    }

    async fn store_backfill(self: &Arc<Self>, logs: &[Log], keys: Keys, to: u64) -> Result<(), String> {
        let id = self.id;
        let lg = logs.to_vec();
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
                Keys::Mention { topic0, pos, addrs } => {
                    for a in addrs {
                        if let Some(v) = c.mentions.get_mut(&(*topic0, *pos, *a)) {
                            v.1 = v.1.max(to);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// A mentioned contract that emits its rule's `until` event ends that entry at the block.
    async fn end_mentions(self: &Arc<Self>, logs: &[Log]) {
        let rules: Vec<([u8; 32], u8, [u8; 32])> = self
            .rules
            .read()
            .unwrap()
            .mentions
            .iter()
            .filter_map(|m| m.until.map(|u| (m.topic0, m.pos, u)))
            .collect();
        if rules.is_empty() {
            return;
        }
        let mut ends: Vec<(MKey, u64)> = Vec::new();
        {
            let c = self.cov.read().unwrap();
            for l in logs {
                let Some(t0) = l.topics.first() else { continue };
                for (topic0, pos, u) in &rules {
                    let k = (*topic0, *pos, l.address);
                    if u == t0 && c.mentions.contains_key(&k) && c.ended.get(&k).map_or(true, |b| *b > l.block_num) {
                        ends.push((k, l.block_num));
                    }
                }
            }
        }
        if ends.is_empty() {
            return;
        }
        let id = self.id;
        let e2 = ends.clone();
        let res = self
            .store
            .write(move |c| {
                for ((t0, pos, a), b) in &e2 {
                    db::end_mention(c, id, t0, *pos, a, *b)?;
                }
                Ok(())
            })
            .await;
        if let Err(e) = res {
            tracing::warn!(chain = id, "mentions: {e}");
            return;
        }
        let mut c = self.cov.write().unwrap();
        for (k, b) in ends {
            let e = c.ended.entry(k).or_insert(b);
            *e = (*e).min(b);
        }
    }

    // ------------------------------------------------------------ promotion

    /// Emitters of class events whose code hash is in a class become watched contracts.
    async fn promote(self: &Arc<Self>, logs: &[Log]) {
        let (classes, mentions) = {
            let r = self.rules.read().unwrap();
            (r.classes.clone(), r.mentions.clone())
        };
        if classes.is_empty() {
            return;
        }
        let mut cand: BTreeMap<[u8; 20], (u64, [u8; 32])> = BTreeMap::new();
        // Mentions of a member first met by a later log, as the follower does while history
        // is still being read: they start from its first log after all.
        let mut lower: Vec<(MKey, u64)> = Vec::new();
        {
            let c = self.cov.read().unwrap();
            for l in logs {
                let Some(t0) = l.topics.first() else { continue };
                let Some(class) = classes.iter().find(|k| k.via.contains(t0)) else { continue };
                if c.watch.contains_key(&l.address) || c.members.contains_key(&l.address) {
                    for m in mentions.iter().filter(|m| m.class == class.name) {
                        let k = (m.topic0, m.pos, l.address);
                        let from = mention_from(m, l.block_num, c.start_block);
                        if c.mentions.get(&k).is_some_and(|(f, _)| *f > from) {
                            lower.push((k, from));
                        }
                    }
                    continue;
                }
                cand.entry(l.address).or_insert((l.block_num, *t0));
            }
        }
        if !lower.is_empty() {
            self.lower_mentions(lower).await;
        }
        if !cand.is_empty() {
            self.promote_these(cand).await;
        }
    }

    async fn lower_mentions(self: &Arc<Self>, lower: Vec<(MKey, u64)>) {
        let (id, l2) = (self.id, lower.clone());
        let res = self
            .store
            .write(move |c| {
                for ((t0, pos, a), from) in &l2 {
                    db::lower_mention(c, id, t0, *pos, a, *from)?;
                }
                Ok(())
            })
            .await;
        if let Err(e) = res {
            tracing::warn!(chain = id, "mentions: {e}");
            return;
        }
        let mut c = self.cov.write().unwrap();
        for (k, from) in lower {
            if let Some(v) = c.mentions.get_mut(&k) {
                if v.0 > from {
                    *v = (from, from.saturating_sub(1));
                }
            }
        }
        drop(c);
        self.wake_backfill.notify_one();
    }

    /// Read the code of every contract the stored logs name under a class's `via` events and
    /// whose code was never read: a rule may have gained an event since the logs came in, or
    /// no upstream answered at the time.
    async fn adopt(self: &Arc<Self>) -> Result<(), String> {
        let id = self.id;
        let via: Vec<[u8; 32]> = self.rules.read().unwrap().classes.iter().flat_map(|k| k.via.clone()).collect();
        self.unread.store(false, Ordering::Relaxed);
        let found = match self.store.read(move |c| db::unread_emitters(c, id, &via)).await {
            Ok(v) => v,
            Err(e) => {
                self.unread.store(true, Ordering::Relaxed);
                return Err(e.to_string());
            }
        };
        if found.is_empty() {
            return Ok(());
        }
        tracing::info!(chain = id, contracts = found.len(), "reading the code of contracts in stored logs");
        for batch in found.chunks(ADOPT_BATCH) {
            if self.stopped() {
                return Ok(());
            }
            let _g = self.lock.lock().await;
            let cand = batch.iter().map(|(a, b, t)| (*a, (*b, *t))).collect();
            self.promote_these(cand).await;
        }
        // Those whose mentions already ended.
        let _g = self.lock.lock().await;
        let rules: Vec<([u8; 32], u8, [u8; 32])> = {
            let r = self.rules.read().unwrap();
            r.mentions.iter().filter_map(|m| m.until.map(|u| (m.topic0, m.pos, u))).collect()
        };
        self.store
            .write(move |c| {
                for (t0, pos, u) in &rules {
                    db::end_mentions_from_log(c, id, t0, *pos, u)?;
                }
                Ok(())
            })
            .await
            .map_err(|e| e.to_string())?;
        self.reload().await.map_err(|e| e.to_string())
    }

    /// Read each candidate's code and take in those of a class.
    async fn promote_these(self: &Arc<Self>, cand: BTreeMap<[u8; 20], (u64, [u8; 32])>) {
        let (classes, mentions) = {
            let r = self.rules.read().unwrap();
            (r.classes.clone(), r.mentions.clone())
        };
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
                    self.unread.store(true, Ordering::Relaxed);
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
                        self.unread.store(true, Ordering::Relaxed);
                        continue;
                    }
                },
                Some(_) => Some(seen),
                None => None,
            };
            if self.take_in(addr, hash, seen, class.as_ref().zip(birth), &mentions).await {
                promoted += 1;
            }
        }
        if promoted > 0 {
            tracing::info!(chain = id, promoted, "contracts promoted by code hash");
            self.wake_backfill.notify_one();
        }
    }

    /// Record a contract whose code was read, and take it in when it is of a class. Returns
    /// whether it was taken in.
    async fn take_in(self: &Arc<Self>, addr: [u8; 20], hash: [u8; 32], seen: u64, of: Option<(&Class, u64)>, mentions: &[Mention]) -> bool {
        let id = self.id;
        let start = self.cov.read().unwrap().start_block;
        let label = of.map(|(k, _)| k.name.clone()).unwrap_or_default();
        // Mentions of this contract, kept from each rule's own start (it may receive
        // before it is born, at an address known in advance).
        let mine: Vec<(MKey, u64, String)> = match of {
            Some((_, b)) => mentions
                .iter()
                .filter(|m| m.class == label)
                .map(|m| ((m.topic0, m.pos, addr), mention_from(m, b, start), m.name.clone()))
                .collect(),
            None => Vec::new(),
        };
        // A class collected by signature makes its contracts members, not watched contracts.
        let member_events = of.filter(|(k, _)| !k.events.is_empty()).map(|(k, _)| Arc::new(k.events.clone()));
        let origin = if member_events.is_some() { "member" } else { "code" };
        let birth = of.map(|(_, b)| b);
        let mine2 = mine.clone();
        let res = self
            .store
            .write(move |c| {
                db::add_emitter(c, id, &addr, &hash, seen)?;
                if let Some(b) = birth {
                    db::add_watch(c, id, &addr, b, origin, &label)?;
                    for ((t0, pos, a), from, name) in &mine2 {
                        db::add_mention(c, id, t0, *pos, a, *from, name)?;
                    }
                    db::audit(c, id, "promote", &format!("{} {label} from {b}", hex::encode(&addr)))?;
                }
                Ok(())
            })
            .await;
        if let Err(e) = res {
            tracing::warn!(chain = id, "promote: {e}");
            return false;
        }
        let Some(b) = birth else { return false };
        let mut c = self.cov.write().unwrap();
        match member_events {
            Some(ev) => {
                c.members.insert(addr, ev);
            }
            None => {
                c.watch.insert(addr, (b, b.saturating_sub(1)));
            }
        }
        for (k, from, _) in mine {
            c.mentions.entry(k).or_insert((from, from.saturating_sub(1)));
        }
        true
    }

    /// A query names addresses the index does not know. Read their code, and take in those
    /// of a class collected by signature: every log they ever emitted is already held, so
    /// the query can be answered at once, with nothing if they emitted nothing yet. A contract
    /// is known this way from the block it is deployed in, before its first event.
    pub async fn recognize(self: &Arc<Self>, f: &Filter) {
        let _ = tokio::time::timeout(ASK_WAIT, self.recognize_these(self.unknown(f))).await;
    }

    /// The filter's uncollected addresses worth reading the code of now.
    fn unknown(&self, f: &Filter) -> Vec<[u8; 20]> {
        if !self.rules.read().unwrap().classes.iter().any(|k| !k.events.is_empty()) {
            return Vec::new();
        }
        let mut v = {
            let c = self.cov.read().unwrap();
            let mut v = c.not_held(f);
            v.retain(|a| !c.watch.contains_key(a) && !c.members.contains_key(a));
            v
        };
        v.sort();
        v.dedup();
        let now = Instant::now();
        let mut asked = self.asked.lock().unwrap();
        v.retain(|a| !asked.is_stranger(a, now));
        // A query with more than its share is refused with their names instead.
        if v.len() > ASK_FAN {
            return Vec::new();
        }
        let n = asked.allow(v.len(), now);
        v.truncate(n);
        v
    }

    async fn recognize_these(self: &Arc<Self>, unknown: Vec<[u8; 20]>) {
        let mut found = Vec::new();
        for batch in unknown.chunks(ASK_AT_ONCE) {
            let mut reads = tokio::task::JoinSet::new();
            for a in batch {
                let (me, a) = (self.clone(), *a);
                reads.spawn(Purpose::new("code").run(async move { (a, me.code_now(&a).await) }));
            }
            while let Some(r) = reads.join_next().await {
                let Ok((a, Some(code))) = r else { continue };
                let hash = hex::keccak(&code);
                let class = {
                    let r = self.rules.read().unwrap();
                    r.classes.iter().find(|k| !k.events.is_empty() && k.code_hashes.contains(&hash)).cloned()
                };
                match class {
                    Some(k) => found.push((a, hash, k)),
                    None => {
                        let until = code.is_empty().then(|| Instant::now() + NO_CODE_FOR);
                        self.asked.lock().unwrap().remember(a, until);
                    }
                }
            }
        }
        if found.is_empty() {
            return;
        }
        let mentions = self.rules.read().unwrap().mentions.clone();
        let _g = self.lock.lock().await;
        for (a, hash, class) in found {
            let head = {
                let c = self.cov.read().unwrap();
                if c.members.contains_key(&a) {
                    continue;
                }
                c.head
            };
            // Deployed at the head or before; paid shortly before that. Its first event will
            // not move this later.
            self.take_in(a, hash, head, Some((&class, head)), &mentions).await;
        }
        self.wake_backfill.notify_one();
    }

    /// The code at `a` now, from the regular upstreams, the one followed first. One that
    /// shows none may be behind the deployment, so a second is asked. None when none answered.
    async fn code_now(&self, a: &[u8; 20]) -> Option<Vec<u8>> {
        let mut none = 0;
        for i in self.main.order() {
            let u = &self.main.list[i];
            if u.standby {
                continue;
            }
            match self.client.code_quick(u, a).await {
                Ok(c) if !c.is_empty() => return Some(c),
                Ok(_) => none += 1,
                Err(_) => {}
            }
            if none == 2 {
                break;
            }
        }
        (none > 0).then(Vec::new)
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

    // ------------------------------------------------------------ mentions

    /// Bring every mention entry near the head up to it: one eth_getLogs per thousand
    /// mentioned addresses, run every `MENTION_EVERY` and whenever a query needs it.
    pub async fn mention_lane(self: &Arc<Self>) -> Result<(), String> {
        let _g = self.lock.lock().await;
        let (head, jobs) = {
            let c = self.cov.read().unwrap();
            let mut groups: BTreeMap<MGroup, Vec<([u8; 20], u64)>> = BTreeMap::new();
            for ((t0, pos, a), (_, cov)) in &c.mentions {
                if *cov < c.head && cov + NEAR >= c.head && !c.ended.contains_key(&(*t0, *pos, *a)) {
                    groups.entry((*t0, *pos)).or_default().push((*a, *cov));
                }
            }
            let mut jobs = Vec::new();
            for ((topic0, pos), mut v) in groups {
                v.sort_by_key(|(a, cov)| (*cov, *a));
                for chunk in v.chunks(MENTION_FAN) {
                    let from = chunk.iter().map(|(_, cov)| cov + 1).min().unwrap_or(c.head);
                    jobs.push((
                        Keys::Mention {
                            topic0,
                            pos,
                            addrs: chunk.iter().map(|(a, _)| *a).collect(),
                        },
                        from,
                    ));
                }
            }
            (c.head, jobs)
        };
        for (keys, from) in jobs {
            let logs = Purpose::new("mentions")
                .run(fetch_range(&self.client, &self.main, &keys, from, head, BULK))
                .await?;
            self.commit_backfill(logs, keys, head).await?;
        }
        Ok(())
    }

    /// For each entry that starts after the filter's `fromBlock` and each token the filter
    /// names, show that no transfer of the token reached the entry's address earlier: at the
    /// block before the entry's start the address had no code (so nothing could have moved
    /// tokens out of it) and a zero balance of the token.
    pub async fn prove_empty(self: &Arc<Self>, f: &Filter, entries: &[(MKey, u64)]) {
        for (k, from) in entries {
            if f.from >= *from || *from == 0 {
                continue;
            }
            for tok in f.addresses.iter().take(PROOF_TOKENS) {
                if self.cov.read().unwrap().proofs.contains(&(*k, *tok)) {
                    continue;
                }
                let (holder, token, at) = (k.2, *tok, hex::quantity(from - 1));
                let me = self.clone();
                let at2 = at.clone();
                let code = first_ok(&self.archive, move |u| {
                    let me = me.clone();
                    let at = at2.clone();
                    async move { me.client.code(&u, &holder, &at).await }
                })
                .await;
                if !matches!(&code, Ok(c) if c.is_empty()) {
                    continue;
                }
                let me = self.clone();
                let balance = first_ok(&self.archive, move |u| {
                    let me = me.clone();
                    let at = at.clone();
                    async move { me.client.balance_of(&u, &token, &holder, &at).await }
                })
                .await;
                if matches!(&balance, Ok(b) if b.len() == 32 && b.iter().all(|x| *x == 0)) {
                    self.cov.write().unwrap().proofs.insert((*k, token));
                }
            }
        }
    }

    // ------------------------------------------------------------ reconcile

    /// Every few hours, read the newly finalized stretch again from another upstream and
    /// compare it with the index. A log the index lacks is added once a second upstream shows
    /// it too; any other difference raises an alarm, and nothing held is ever rewritten. The
    /// stretch is compared span by span and each compared span is recorded, so a refusal or a
    /// restart resumes where the comparison stopped.
    pub async fn reconcile(self: Arc<Self>) {
        let mut wait = RECONCILE_FIRST;
        let mut advanced = Instant::now();
        loop {
            tokio::time::sleep(wait).await;
            if self.stopped() {
                return;
            }
            let before = self.checked.load(Ordering::Relaxed);
            let done = Purpose::new("compare").run(self.reconcile_pass(RECONCILE_PAUSE)).await;
            let now = self.checked.load(Ordering::Relaxed);
            if done.is_ok() || now > before {
                advanced = Instant::now();
            }
            wait = match done {
                Ok(()) => RECONCILE_EVERY,
                Err(e) => {
                    tracing::warn!(chain = self.id, checked = now, "reconcile: {e}");
                    if advanced.elapsed() >= UNCHECKED_ALARM {
                        let id = self.id;
                        self.alarms
                            .raise(
                                &format!("unchecked-{id}"),
                                &format!("chain {id}: nothing past block {now} could be compared with another upstream for a day; last error: {e}"),
                            )
                            .await;
                    }
                    RECONCILE_RETRY
                }
            };
        }
    }

    /// Compare from the last compared block to the finalized one. An error means every other
    /// upstream refused the next span; the spans before it are done.
    ///
    /// A regular upstream that refused is left alone for the rest of the pass: the follower
    /// may need it. Once all of them refused, a standby upstream with a daily allowance
    /// for this goes on, until the allowance is spent.
    async fn reconcile_pass(self: &Arc<Self>, pause: Duration) -> Result<(), String> {
        let mut span = RECONCILE_SPAN;
        let mut refused: HashMap<usize, String> = HashMap::new();
        let mut stumbles = 0;
        while !self.stopped() {
            let from = self.checked.load(Ordering::Relaxed) + 1;
            let fin = self.cov.read().unwrap().final_num;
            if from > fin {
                return Ok(());
            }
            // The upstreams the index is not reading from now: the regular ones, the widest
            // first, then the standby ones that may be asked for this.
            let current = self.main.current_index();
            let list = &self.main.list;
            let mut others: Vec<usize> = (0..list.len())
                .filter(|&i| i != current && (!list[i].standby || list[i].reconcile_calls > 0))
                .collect();
            if others.is_empty() {
                return Ok(());
            }
            others.sort_by_key(|&i| (list[i].standby, std::cmp::Reverse(list[i].width())));
            let mut errors = Vec::new();
            let mut found = None;
            let mut again = false;
            let mut resting: Option<Duration> = None;
            for i in others {
                if let Some(e) = refused.get(&i) {
                    errors.push(e.clone());
                    continue;
                }
                let u = &list[i];
                if u.standby && self.spent_today(u).await? >= u.reconcile_calls {
                    errors.push(format!("{}: the {} calls allowed for today are spent", u.host, u.reconcile_calls));
                    continue;
                }
                // The follower met this one's limit. Asking again would only prolong it.
                if let Some(left) = u.rest.left().filter(|l| !u.standby || *l > LONG_REST) {
                    if !u.standby {
                        resting = Some(resting.map_or(left, |r| r.min(left)));
                    }
                    errors.push(format!("{} rests after a refusal", u.host));
                    continue;
                }
                let to = fin.min(from + span.min(u.width()) - 1);
                match self.reconcile_range(i, from, to, pause / 2).await {
                    Ok(c) => {
                        found = Some((c, to, i));
                        break;
                    }
                    Err(e) => {
                        if u.standby {
                            again = true;
                        } else {
                            refused.insert(i, e.clone());
                        }
                        errors.push(e);
                    }
                }
            }
            let Some((c, to, c_other)) = found else {
                if let Some(left) = resting.filter(|_| !again) {
                    tokio::time::sleep(left.max(pause)).await;
                    continue;
                }
                stumbles += 1;
                if again && stumbles < STANDBY_REFUSALS {
                    tokio::time::sleep(pause * 5).await;
                    continue;
                }
                return Err(errors.join("; "));
            };
            stumbles = 0;
            let id = self.id;
            match c {
                Compared::Same => {}
                Compared::TooMany if to > from => {
                    span = (to - from).div_ceil(2);
                    continue;
                }
                Compared::TooMany => return Err(format!("block {from} holds too many logs to compare")),
                Compared::Differs { missing, keys, .. } if self.repair(c_other, &keys, &missing).await? > 0 => continue,
                Compared::Differs { detail: diff, .. } => {
                    let d2 = diff.clone();
                    let _ = self.store.write(move |c| db::audit(c, id, "reconcile", &d2)).await;
                    self.alarms.raise(&format!("reconcile-{id}"), &format!("chain {id}: {diff}")).await;
                }
            }
            self.store.write(move |c| db::set_checked(c, id, to)).await.map_err(|e| e.to_string())?;
            self.checked.store(to, Ordering::Relaxed);
            tokio::time::sleep(pause).await;
        }
        Ok(())
    }

    /// The comparison's log calls to standby upstream `u` since midnight UTC.
    async fn spent_today(&self, u: &Upstream) -> Result<u64, String> {
        let (id, host, day) = (self.id, u.host.clone(), db::now() / 86_400);
        self.store.read(move |c| db::spent(c, id, &host, day)).await.map_err(|e| e.to_string())
    }

    /// Compare `[from, to]` with what upstream `other` alone answers. Calls to a standby
    /// upstream are `gap` apart and counted against its allowance.
    async fn reconcile_range(self: &Arc<Self>, other: usize, from: u64, to: u64, gap: Duration) -> Result<Compared, String> {
        let single = UpstreamSet::new(vec![self.main.list[other].clone()]);
        let (addrs, topics, mentions): (Vec<[u8; 20]>, Vec<[u8; 32]>, Vec<Keys>) = {
            let c = self.cov.read().unwrap();
            (
                c.watch.iter().filter(|(_, (_, cov))| *cov >= to).map(|(k, _)| *k).collect(),
                c.sigs.iter().filter(|(_, cov)| **cov >= to).map(|(k, _)| *k).collect(),
                // Only entries held over the whole stretch.
                mention_keys(c.mentions.iter().filter(|(_, (f, cov))| *f <= from && *cov >= to).map(|(k, _)| *k)),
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
        for keys in mentions {
            let Keys::Mention { topic0, pos, addrs } = &keys else { continue };
            let mut topics: Vec<Option<Vec<[u8; 32]>>> = vec![Some(vec![*topic0])];
            topics.resize(*pos as usize, None);
            topics.push(Some(addrs.iter().map(hex::address_topic).collect()));
            let f = Filter {
                addresses: vec![],
                topics,
                from,
                to,
            };
            checks.push((keys, f));
        }
        for (keys, f) in checks {
            let id = self.id;
            let u = &self.main.list[other];
            let before = single.asked.load(Ordering::Relaxed);
            if u.standby && before > 0 {
                tokio::time::sleep(gap).await;
            }
            let theirs = fetch_range(&self.client, &single, &keys, from, to, BULK).await;
            if u.standby {
                let (host, day) = (u.host.clone(), db::now() / 86_400);
                let calls = single.asked.load(Ordering::Relaxed) - before;
                self.store
                    .write(move |c| db::add_spent(c, id, &host, day, calls))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let theirs = theirs?;
            let mine = match self.store.read(move |c| db::query(c, id, &f)).await.map_err(|e| e.to_string())? {
                db::QueryOut::Rows(r) => r,
                db::QueryOut::TooMany => return Ok(Compared::TooMany),
            };
            let mut theirs = theirs;
            dedup(&mut theirs);
            let strip = |v: &[Log]| v.iter().map(|l| Log { block_ts: None, ..l.clone() }).collect::<Vec<_>>();
            if strip(&mine) != strip(&theirs) {
                let have: HashSet<(u64, u64)> = mine.iter().map(|l| (l.block_num, l.log_index)).collect();
                return Ok(Compared::Differs {
                    detail: format!(
                        "blocks {from}..{to}: the index holds {} logs, {} answered {}",
                        mine.len(),
                        self.main.list[other].host,
                        theirs.len()
                    ),
                    missing: theirs.into_iter().filter(|l| !have.contains(&(l.block_num, l.log_index))).collect(),
                    keys,
                });
            }
        }
        Ok(Compared::Same)
    }

    /// Add finalized logs the index lacks and upstream `other` showed: a node may name a new
    /// block before it has its logs, and answer that there are none. Each block's are added
    /// only when a second regular upstream shows the same ones. Returns how many were added.
    async fn repair(self: &Arc<Self>, other: usize, keys: &Keys, missing: &[Log]) -> Result<usize, String> {
        let mut blocks: BTreeMap<u64, Vec<Log>> = BTreeMap::new();
        for l in missing {
            blocks.entry(l.block_num).or_default().push(l.clone());
        }
        let bare = |l: &Log| Log { block_ts: None, ..l.clone() };
        let mut sure: Vec<Log> = Vec::new();
        for (b, logs) in blocks {
            for (_, u) in self.main.list.iter().enumerate().filter(|(i, u)| *i != other && !u.standby) {
                let Ok(seen) = self.client.logs(u, keys, b, b, BULK).await else { continue };
                let seen: Vec<Log> = seen.iter().map(bare).collect();
                if logs.iter().all(|l| seen.contains(&bare(l))) {
                    sure.extend(logs);
                    break;
                }
            }
        }
        if sure.is_empty() {
            return Ok(0);
        }
        let id = self.id;
        let lg = sure.clone();
        let blocks: BTreeSet<u64> = sure.iter().map(|l| l.block_num).collect();
        let detail = format!("added {} logs left out of blocks {blocks:?}", sure.len());
        let d2 = detail.clone();
        let n = self
            .store
            .write(move |c| {
                let n = db::insert_logs(c, id, &lg)?;
                db::audit(c, id, "repair", &d2)?;
                Ok(n)
            })
            .await
            .map_err(|e| e.to_string())?;
        tracing::warn!(chain = id, "reconcile: {detail}");
        self.take_from(&sure).await;
        Ok(n)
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

enum Compared {
    Same,
    Differs {
        detail: String,
        /// The logs under `keys` the upstream showed and the index lacks.
        missing: Vec<Log>,
        keys: Keys,
    },
    /// More logs than one query returns: compare a shorter span.
    TooMany,
}

/// Seconds the index head's age counts as behind: 0 up to a few block intervals.
fn behind(head_time: u64, now: u64, fast: bool) -> u64 {
    let age = now.saturating_sub(head_time);
    if age <= if fast { 10 } else { 30 } {
        0
    } else {
        age
    }
}

/// Group mention entries by topic0 and position, in chunks of at most `MENTION_FAN` addresses.
fn mention_keys(entries: impl Iterator<Item = MKey>) -> Vec<Keys> {
    let mut groups: BTreeMap<([u8; 32], u8), Vec<[u8; 20]>> = BTreeMap::new();
    for (t0, pos, a) in entries {
        groups.entry((t0, pos)).or_default().push(a);
    }
    let mut out = Vec::new();
    for ((topic0, pos), mut addrs) in groups {
        addrs.sort();
        for chunk in addrs.chunks(MENTION_FAN) {
            out.push(Keys::Mention {
                topic0,
                pos,
                addrs: chunk.to_vec(),
            });
        }
    }
    out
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

/// Most mentioned addresses sent in one topic position of an eth_getLogs.
const MENTION_FAN: usize = 1000;

/// How often the other upstreams are asked while the index head keeps moving.
const HEAD_CHECK: Duration = Duration::from_secs(10);

/// While the index head is stalled at `head`: the upstream to switch to when another upstream
/// is ahead and the current one, `cur`, has nothing newer (or does not answer). With `trust`
/// false the current upstream's own number is ignored. Returns the upstream with the highest head.
fn ahead_of_stalled(cur: usize, head: u64, now: &[Option<u64>], trust: bool) -> Option<(usize, u64)> {
    if trust && now[cur].is_some_and(|h| h > head) {
        return None;
    }
    let (best, top) = now
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != cur)
        .filter_map(|(i, h)| h.map(|h| (i, h)))
        .max_by_key(|(i, h)| (*h, std::cmp::Reverse(*i)))?;
    (top > head).then_some((best, top))
}

/// The upstream to switch to when the current one, `cur`, is a check behind: its head now is
/// below the best head another upstream reported at the previous check. Returns that other
/// upstream with the highest head now.
fn lagging(cur: usize, prev: &[Option<u64>], now: &[Option<u64>]) -> Option<(usize, u64)> {
    let prev_best = prev.iter().enumerate().filter(|(i, _)| *i != cur).filter_map(|(_, h)| *h).max()?;
    if now[cur].is_some_and(|h| h >= prev_best) {
        return None;
    }
    let (best, head) = now
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != cur)
        .filter_map(|(i, h)| h.map(|h| (i, h)))
        .max_by_key(|(i, h)| (*h, std::cmp::Reverse(*i)))?;
    if now[cur].is_some_and(|h| h >= head) {
        return None;
    }
    Some((best, head))
}

/// Choose the next backfill segment: start at the lowest coverage `c`, run to `c + COMMIT_SPAN`
/// or the head, and take every lagging entry whose coverage lies below the segment's end.
/// Entries already covered past `c` read a stretch twice; the duplicates are dropped on insert,
/// and groups that started at different blocks merge at once.
fn plan(lag_a: &[([u8; 20], u64)], lag_t: &[([u8; 32], u64)], lag_m: &[(MKey, u64)], head: u64) -> Option<Job> {
    let min_a = lag_a.iter().map(|(_, c)| *c).min();
    let min_t = lag_t.iter().map(|(_, c)| *c).min();
    let min_m = lag_m.iter().map(|(k, c)| (*c, k.0, k.1)).min();
    let lowest = [min_a, min_t, min_m.map(|m| m.0)].into_iter().flatten().min()?;
    if min_a != Some(lowest) && min_t != Some(lowest) {
        // The mention group (topic0, position) with the lowest coverage, and every lagging
        // entry of that group below the segment's end.
        let (c, topic0, pos) = min_m.unwrap();
        let to = head.min(c + COMMIT_SPAN);
        let mut v: Vec<([u8; 20], u64)> = lag_m
            .iter()
            .filter(|((t, p, _), x)| *t == topic0 && *p == pos && *x < to)
            .map(|((_, _, a), x)| (*a, *x))
            .collect();
        v.sort_by_key(|(a, x)| (*x, *a));
        v.truncate(MENTION_FAN);
        return Some(Job {
            keys: Keys::Mention {
                topic0,
                pos,
                addrs: v.into_iter().map(|(a, _)| a).collect(),
            },
            from: c + 1,
            to,
        });
    }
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
    fn follows_the_freshest_upstream_only_when_a_check_behind() {
        // Current (0) is one block behind a peer that just got the block: wait a check.
        assert_eq!(lagging(0, &[Some(99), Some(99)], &[Some(99), Some(100)]), None);
        // A check later it has the block: stay.
        assert_eq!(lagging(0, &[Some(99), Some(100)], &[Some(100), Some(101)]), None);
        // A check later it still has not reached what the peer had then: switch to the freshest.
        assert_eq!(lagging(0, &[Some(99), Some(100), Some(100)], &[Some(99), Some(101), Some(102)]), Some((2, 102)));
        // Silent or slow current upstream counts as behind.
        assert_eq!(lagging(1, &[Some(100), Some(100)], &[Some(101), None]), Some((0, 101)));
        // Nobody else answered before: nothing to compare.
        assert_eq!(lagging(0, &[Some(100), None], &[Some(100), Some(105)]), None);
    }

    #[test]
    fn a_stalled_head_moves_to_an_upstream_that_is_ahead() {
        // The current upstream has a newer block: the follower will take it, stay.
        assert_eq!(ahead_of_stalled(0, 100, &[Some(101), Some(102)], true), None);
        // ... unless the stall has lasted so long that its number is not taken on trust.
        assert_eq!(ahead_of_stalled(0, 100, &[Some(101), Some(102)], false), Some((1, 102)));
        // The current upstream is stuck at the index head while others are ahead: freshest wins.
        assert_eq!(ahead_of_stalled(0, 100, &[Some(100), Some(101), Some(103)], true), Some((2, 103)));
        // The current upstream does not answer: same.
        assert_eq!(ahead_of_stalled(1, 100, &[Some(102), None], true), Some((0, 102)));
        // Nobody is ahead: the chain itself is quiet, stay.
        assert_eq!(ahead_of_stalled(0, 100, &[Some(100), Some(100), None], false), None);
    }

    #[test]
    fn plan_merges_groups_and_stops_at_head() {
        let a = [([1u8; 20], 100u64), ([2u8; 20], 150), ([3u8; 20], 100), ([4u8; 20], 2_000)];
        let j = plan(&a, &[], &[], 1_000).unwrap();
        assert_eq!((j.from, j.to), (101, 1_000));
        match j.keys {
            Keys::Addresses(k) => assert_eq!(k.len(), 3),
            _ => panic!(),
        }
        let j = plan(&[([1u8; 20], 990)], &[], &[], 1_000).unwrap();
        assert_eq!((j.from, j.to), (991, 1_000));
        assert!(plan(&[], &[], &[], 5).is_none());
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

    #[test]
    fn coverage_answers_mentions() {
        let t0 = [7u8; 32];
        let inst = [5u8; 20];
        let other = [6u8; 20];
        let token = [9u8; 20];
        let mut c = Coverage {
            start_block: 10,
            head: 1_000,
            ..Default::default()
        };
        // Held from 100 (the rule's start, before the instance was born) to 900.
        c.mentions.insert((t0, 2, inst), (100, 900));
        let at = |a: [u8; 20]| hex::address_topic(&a);
        let f = |addresses: Vec<[u8; 20]>, topics: Vec<Option<Vec<[u8; 32]>>>, from, to| Filter { addresses, topics, from, to };
        // Transfers into the instance, any token or one token, any sender.
        assert!(c.answers(&f(vec![], vec![Some(vec![t0]), None, Some(vec![at(inst)])], 100, 900)));
        assert!(c.answers(&f(vec![token], vec![Some(vec![t0]), None, Some(vec![at(inst)])], 500, 900)));
        assert!(c.answers(&f(vec![], vec![Some(vec![t0]), Some(vec![at(token)]), Some(vec![at(inst)])], 100, 900)));
        // Before the rule's start, past the coverage, or the wrong position: not held.
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0]), None, Some(vec![at(inst)])], 99, 900)));
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0]), None, Some(vec![at(inst)])], 100, 901)));
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0]), Some(vec![at(inst)])], 100, 900)));
        // Another address in the list, a topic that is not an address, or no topic at all.
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0]), None, Some(vec![at(inst), at(other)])], 100, 900)));
        let mut not_addr = at(inst);
        not_addr[0] = 1;
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0]), None, Some(vec![not_addr])], 100, 900)));
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0])], 100, 900)));
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0]), None, Some(vec![])], 100, 900)));
        // A second topic0 the mentions do not hold.
        assert!(!c.answers(&f(vec![], vec![Some(vec![t0, [8u8; 32]]), None, Some(vec![at(inst)])], 100, 900)));
    }

    #[test]
    fn plan_takes_the_lowest_mention_group() {
        let t0 = [7u8; 32];
        let m = [
            ((t0, 2, [1u8; 20]), 99u64),
            ((t0, 2, [2u8; 20]), 500),
            ((t0, 2, [3u8; 20]), 99),
            (([8u8; 32], 1, [4u8; 20]), 99),
        ];
        // Addresses are further along: the mentions go first, one group at a time.
        let j = plan(&[([9u8; 20], 700)], &[], &m, 1_000).unwrap();
        assert_eq!((j.from, j.to), (100, 1_000));
        match j.keys {
            Keys::Mention { topic0, pos, addrs } => {
                assert_eq!((topic0, pos), (t0, 2));
                assert_eq!(addrs, vec![[1u8; 20], [3u8; 20], [2u8; 20]]);
            }
            _ => panic!(),
        }
        // A tie with addresses or signatures goes to them.
        let j = plan(&[([9u8; 20], 99)], &[], &m, 1_000).unwrap();
        assert!(matches!(j.keys, Keys::Addresses(_)));
        let j = plan(&[], &[([9u8; 32], 99)], &m, 1_000).unwrap();
        assert!(matches!(j.keys, Keys::Topics(_)));
    }

    #[test]
    fn mention_keys_group_and_chunk() {
        let t0 = [7u8; 32];
        let mut e: Vec<MKey> = (0..(MENTION_FAN as u32 + 5))
            .map(|i| {
                let mut a = [0u8; 20];
                a[..4].copy_from_slice(&i.to_be_bytes());
                (t0, 2, a)
            })
            .collect();
        e.push(([8u8; 32], 1, [1u8; 20]));
        let k = mention_keys(e.into_iter());
        let sizes: Vec<usize> = k
            .iter()
            .map(|k| match k {
                Keys::Mention { addrs, .. } => addrs.len(),
                _ => 0,
            })
            .collect();
        assert_eq!(sizes, vec![MENTION_FAN, 5, 1]);
    }

    #[test]
    fn members_are_answered_from_their_signatures() {
        let ev = Arc::new(vec![[1u8; 32], [2u8; 32]]);
        let m = [5u8; 20];
        let mut c = Coverage {
            start_block: 10,
            head: 1_000,
            ..Default::default()
        };
        c.members.insert(m, ev);
        c.sigs.insert([1u8; 32], 1_000);
        c.sigs.insert([2u8; 32], 900);
        let f = |to| Filter {
            addresses: vec![m],
            topics: vec![],
            from: 0,
            to,
        };
        // Held as far as every one of the class's events is collected.
        assert!(c.answers(&f(900)));
        assert!(!c.answers(&f(901)));
        c.sigs.insert([2u8; 32], 1_000);
        assert!(c.answers(&f(1_000)));
        // Together with a watched contract, both must be held.
        c.watch.insert([6u8; 20], (0, 500));
        let both = Filter {
            addresses: vec![m, [6u8; 20]],
            topics: vec![],
            from: 0,
            to: 600,
        };
        assert!(!c.answers(&both));
    }

    #[test]
    fn earlier_than_an_entry_needs_a_proof_per_token() {
        let t0 = [7u8; 32];
        let (inst, usdc, weth) = ([5u8; 20], [9u8; 20], [8u8; 20]);
        let mut c = Coverage {
            start_block: 10,
            head: 1_000,
            ..Default::default()
        };
        c.mentions.insert((t0, 2, inst), (500, 1_000));
        let at = |a: [u8; 20]| hex::address_topic(&a);
        let f = |addresses: Vec<[u8; 20]>, from| Filter {
            addresses,
            topics: vec![Some(vec![t0]), None, Some(vec![at(inst)])],
            from,
            to: 1_000,
        };
        // From the entry's start: held, and no proof is needed.
        assert!(c.answers(&f(vec![], 500)));
        assert_eq!(c.mention_entries(&f(vec![], 500)), Some(vec![((t0, 2, inst), 500)]));
        // Earlier: not held, and with no provable rule not even pending.
        assert!(!c.answers(&f(vec![usdc], 100)));
        assert_eq!(c.mention_entries(&f(vec![usdc], 100)), None);
        c.provable.insert((t0, 2));
        // Provable but the filter names no token: nothing to prove against.
        assert_eq!(c.mention_entries(&f(vec![], 100)), None);
        assert!(c.mention_entries(&f(vec![usdc], 100)).is_some());
        assert!(!c.answers(&f(vec![usdc], 100)));
        c.proofs.insert(((t0, 2, inst), usdc));
        assert!(c.answers(&f(vec![usdc], 100)));
        // Every token named needs its own proof.
        assert!(!c.answers(&f(vec![usdc, weth], 100)));
        // An entry still being backfilled is not pending for the lane.
        c.head = 10_000;
        c.mentions.insert((t0, 2, inst), (500, 10_000 - NEAR - 1));
        let far = Filter { to: 10_000, ..f(vec![], 500) };
        assert_eq!(c.mention_entries(&far), None);
        c.mentions.insert((t0, 2, inst), (500, 10_000 - NEAR));
        assert!(c.mention_entries(&far).is_some());
        assert!(!c.answers(&far));
        // Ended at 9_000 and kept that far: answered up to it, and past it not even pending.
        c.ended.insert((t0, 2, inst), 9_000);
        c.mentions.insert((t0, 2, inst), (500, 9_000));
        assert!(c.answers(&Filter { to: 9_000, ..f(vec![], 500) }));
        assert_eq!(c.mention_entries(&far), None);
        assert!(!c.answers(&far));
        // Long after its end, what is kept can still be shown whole from earlier blocks.
        c.head = 50_000;
        c.proofs.clear();
        let old = Filter {
            to: 9_000,
            ..f(vec![usdc], 100)
        };
        assert!(!c.answers(&old));
        assert!(c.mention_entries(&old).is_some());
    }

    #[test]
    fn mention_starts_a_lookback_before_birth_never_before_since() {
        let mut m = crate::config::parse_rules(crate::config::BUILTIN_RULES).unwrap()[&8453].mentions[0].clone();
        m.since = Some(1_000);
        m.lookback = Some(100);
        assert_eq!(mention_from(&m, 5_000, 10), 4_900);
        assert_eq!(mention_from(&m, 1_050, 10), 1_000);
        m.lookback = None;
        assert_eq!(mention_from(&m, 5_000, 10), 1_000);
        m.since = None;
        assert_eq!(mention_from(&m, 5_000, 10), 10);
    }

    // ------------------------------------------------ a node that refuses and lags

    /// A chain of empty blocks but for one log every hundred, served over JSON-RPC.
    struct Node {
        latest: AtomicU64,
        fin: AtomicU64,
        /// eth_getLogs calls answered before the node reports a rate limit.
        budget: std::sync::atomic::AtomicI64,
        calls: AtomicU64,
        width: u64,
        /// Leaves this block's log out.
        hole: AtomicU64,
        /// Milliseconds an eth_getLogs answer takes.
        slow: AtomicU64,
        /// Runtime code by address; an address missing here gets an error.
        code: Mutex<HashMap<String, String>>,
    }

    const ADDR: [u8; 20] = [0xaa; 20];
    const GENESIS: u64 = 1_700_000_000;

    fn block_hash(n: u64) -> String {
        format!("0x{:064x}", n + 1)
    }

    fn answer(n: &Node, q: &serde_json::Value) -> serde_json::Value {
        use serde_json::json;
        let p = &q["params"][0];
        let ok = |v: serde_json::Value| json!({"jsonrpc": "2.0", "id": 1, "result": v});
        match q["method"].as_str().unwrap() {
            "eth_blockNumber" => ok(json!(hex::quantity(n.latest.load(Ordering::Relaxed)))),
            "eth_getBlockByNumber" => {
                let b = match p.as_str().unwrap() {
                    "latest" => n.latest.load(Ordering::Relaxed),
                    "finalized" => n.fin.load(Ordering::Relaxed),
                    x => hex::parse_quantity(x).unwrap(),
                };
                ok(json!({"number": hex::quantity(b), "hash": block_hash(b), "parentHash": block_hash(b - 1), "timestamp": hex::quantity(GENESIS + b)}))
            }
            "eth_getLogs" => {
                n.calls.fetch_add(1, Ordering::Relaxed);
                if n.budget.fetch_sub(1, Ordering::Relaxed) <= 0 {
                    return json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32005, "message": "rate limit exceeded"}});
                }
                let at = |k: &str| hex::parse_quantity(p[k].as_str().unwrap()).unwrap();
                let (from, to) = (at("fromBlock"), at("toBlock"));
                assert!(to - from < n.width);
                let hole = n.hole.load(Ordering::Relaxed);
                let logs: Vec<_> = (from..=to)
                    .filter(|b| b % 100 == 0 && *b != hole)
                    .map(|b| {
                        json!({"address": hex::encode(&ADDR), "topics": [hex::encode(&hex::topic0_of("Seen()"))], "data": "0x",
                            "blockNumber": hex::quantity(b), "blockHash": block_hash(b), "transactionHash": block_hash(b),
                            "transactionIndex": "0x0", "logIndex": "0x0"})
                    })
                    .collect();
                ok(json!(logs))
            }
            "eth_getCode" => match n.code.lock().unwrap().get(p.as_str().unwrap()) {
                Some(c) => ok(json!(c)),
                None => json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "try later"}}),
            },
            m => panic!("{m}"),
        }
    }

    async fn node(latest: u64, width: u64) -> (Arc<Node>, crate::config::UpstreamConfig) {
        let n = Arc::new(Node {
            latest: AtomicU64::new(latest),
            fin: AtomicU64::new(latest),
            budget: std::sync::atomic::AtomicI64::new(i64::MAX),
            calls: AtomicU64::new(0),
            width,
            hole: AtomicU64::new(0),
            slow: AtomicU64::new(0),
            code: Mutex::new(HashMap::new()),
        });
        let served = n.clone();
        let app = axum::Router::new().fallback(move |body: axum::Json<serde_json::Value>| {
            let n = served.clone();
            async move {
                let slow = n.slow.load(Ordering::Relaxed);
                if slow > 0 && body.0["method"] == "eth_getLogs" {
                    tokio::time::sleep(Duration::from_millis(slow)).await;
                }
                axum::Json(answer(&n, &body.0))
            }
        });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let cfg = crate::config::UpstreamConfig::Full {
            url,
            max_blocks: Some(width),
            standby: false,
            reconcile_calls: 0,
        };
        (n, cfg)
    }

    async fn chain_at(name: &str, start: u64, upstreams: Vec<crate::config::UpstreamConfig>) -> Arc<Chain> {
        let dir = std::env::temp_dir().join(format!("galeed-logs-chain-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("t.db"), 2).unwrap();
        let cfg = ChainConfig {
            id: 8453,
            upstreams,
            archive: vec![],
            forward: vec![],
            poll_ms: Some(10),
            start_block: None,
            names: vec![],
        };
        let rules = ChainRules {
            contracts: vec![crate::config::Contract {
                name: "k".into(),
                address: ADDR,
                deploy: start,
            }],
            events: vec![crate::config::Event {
                signature: "Seen()".into(),
                topic0: hex::topic0_of("Seen()"),
            }],
            classes: vec![],
            mentions: vec![],
            start_block: Some(start),
        };
        Chain::open(&cfg, rules, store, Client::new(), Arc::new(Alarms::new(None, "t".into())))
            .await
            .unwrap()
    }

    async fn held(c: &Arc<Chain>) -> u64 {
        let id = c.id;
        c.store.read(move |x| db::count_logs(x, id)).await.unwrap()
    }

    #[tokio::test]
    async fn catching_up_keeps_what_it_read_before_a_rate_limit() {
        let (n, cfg) = node(1_000, 1_000).await;
        let c = chain_at("follow", 1_001, vec![cfg]).await;
        while c.backfill_step().await.unwrap() {}
        // The outage: 32,000 blocks behind, and the node answers nine log calls at a time.
        n.latest.store(33_000, Ordering::Relaxed);
        let mut tries = 0;
        let mut head = 1_000;
        while c.cov.read().unwrap().head < 33_000 {
            n.budget.store(9, Ordering::Relaxed);
            while matches!(c.round().await, Ok(true)) {}
            let now = c.cov.read().unwrap().head;
            assert!(now > head, "no progress at {now}");
            head = now;
            tries += 1;
        }
        // Two calls a step: four steps a try.
        assert_eq!(tries, 8);
        assert_eq!(held(&c).await, 320);
    }

    #[tokio::test]
    async fn a_backfill_keeps_what_it_read_before_a_rate_limit() {
        let (n, cfg) = node(33_000, 1_000).await;
        let c = chain_at("backfill", 1_001, vec![cfg]).await;
        let mut tries = 0;
        loop {
            n.budget.store(10, Ordering::Relaxed);
            let mut r = c.backfill_step().await;
            while matches!(r, Ok(true)) {
                r = c.backfill_step().await;
            }
            tries += 1;
            assert!(tries < 20);
            if r.is_ok() {
                break;
            }
        }
        assert_eq!(held(&c).await, 320);
        assert!(c.cov.read().unwrap().watch.values().all(|(_, to)| *to == 33_000));
    }

    #[tokio::test]
    async fn a_long_backfill_does_not_stop_the_head() {
        let (n, cfg) = node(44_000, 100).await;
        let c = chain_at("beside", 1_001, vec![cfg]).await;
        // 430 calls of 10 ms: over four seconds, all of it within one segment of the head.
        n.slow.store(10, Ordering::Relaxed);
        let (follow, fill) = (tokio::spawn(c.clone().follow()), tokio::spawn(c.clone().backfill()));
        for i in 1..=10u64 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            n.latest.store(44_000 + i, Ordering::Relaxed);
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        {
            let cov = c.cov.read().unwrap();
            assert_eq!(cov.head, 44_010);
            assert!(cov.watch.values().all(|(_, to)| *to < 44_000), "the backfill is over already");
        }
        // It joins the head all the same.
        let begun = Instant::now();
        while !c.cov.read().unwrap().watch.values().all(|(_, to)| *to == 44_010) || !c.cov.read().unwrap().sigs.values().all(|to| *to == 44_010) {
            assert!(begun.elapsed() < Duration::from_secs(30));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(held(&c).await, 430);
        c.stop();
        c.wake_backfill.notify_one();
        follow.await.unwrap();
        fill.await.unwrap();
    }

    #[tokio::test]
    async fn a_backfill_across_a_reorg_keeps_the_finalized_part_alone() {
        let (n, cfg) = node(20_000, 1_000).await;
        let c = chain_at("across", 1_001, vec![cfg]).await;
        n.latest.store(33_000, Ordering::Relaxed);
        while c.round().await.unwrap() {}
        n.slow.store(20, Ordering::Relaxed);
        let step = tokio::spawn({
            let c = c.clone();
            async move { c.backfill_step().await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        // The head turns out to be of another branch while the stretch is being read.
        n.latest.store(33_001, Ordering::Relaxed);
        {
            let _g = c.lock.try_lock().expect("the follower is free");
            c.cov.write().unwrap().head_hash = [9; 32];
            assert!(c.round().await.unwrap());
        }
        assert!(!step.is_finished());
        step.await.unwrap().unwrap();
        assert!(c.cov.read().unwrap().watch.values().all(|(_, to)| *to <= 20_000));
        assert!(held(&c).await <= 190);
        // Nothing is lost.
        n.slow.store(0, Ordering::Relaxed);
        while c.round().await.unwrap() {}
        while c.backfill_step().await.unwrap() {}
        assert_eq!(held(&c).await, 320);
        assert!(c.cov.read().unwrap().watch.values().all(|(_, to)| *to == 33_001));
    }

    #[tokio::test]
    async fn the_age_of_the_head_shows_whatever_stops_it() {
        assert_eq!(behind(1_000, 1_010, true), 0);
        assert_eq!(behind(1_000, 1_011, true), 11);
        assert_eq!(behind(1_000, 1_030, false), 0);
        assert_eq!(behind(1_000, 1_100, false), 100);
        assert_eq!(behind(1_000, 990, false), 0);
        let now = db::now() as u64;
        let (n, cfg) = node(now - GENESIS, 1_000).await;
        let c = chain_at("age", now - GENESIS, vec![cfg]).await;
        while c.backfill_step().await.unwrap() {}
        assert!(!c.round().await.unwrap());
        assert_eq!(c.behind_seconds(), 0);
        // The head stops while every round fails: the age is reported all the same.
        c.cov.write().unwrap().head_time -= 100;
        n.budget.store(0, Ordering::Relaxed);
        n.latest.fetch_add(5, Ordering::Relaxed);
        assert!(c.round().await.is_err());
        assert!(c.behind_seconds() >= 100, "{}", c.behind_seconds());
        // And it is gone once the head moves.
        n.budget.store(100, Ordering::Relaxed);
        c.round().await.unwrap();
        assert_eq!(c.behind_seconds(), 0);
    }

    #[tokio::test]
    async fn a_rollback_does_not_make_the_head_old_but_a_stuck_refill_does() {
        let now = db::now() as u64;
        let (n, cfg) = node(now - GENESIS - 2_500, 1_000).await;
        let c = chain_at("rollback", now - GENESIS - 2_500, vec![cfg]).await;
        while c.backfill_step().await.unwrap() {}
        n.latest.store(now - GENESIS, Ordering::Relaxed);
        while c.round().await.unwrap() {}
        assert_eq!(c.behind_seconds(), 0);
        // The head turns out to be of another branch: back to the finalized block, 2,500 s old.
        c.cov.write().unwrap().head_hash = [9; 32];
        n.latest.fetch_add(1, Ordering::Relaxed);
        assert!(c.round().await.unwrap());
        assert_eq!(c.cov.read().unwrap().head, now - GENESIS - 2_500);
        assert_eq!(c.behind_seconds(), 0);
        // On the way up again it is not behind either.
        assert!(c.round().await.unwrap());
        assert!(c.cov.read().unwrap().head < now - GENESIS);
        assert_eq!(c.behind_seconds(), 0);
        // The refill gets stuck, and the clock goes on.
        n.budget.store(0, Ordering::Relaxed);
        assert!(c.round().await.is_err());
        c.cov.write().unwrap().head_time -= 100;
        assert!(c.behind_seconds() >= 100);
        // Reached again: the head tells its own time as before.
        n.budget.store(100, Ordering::Relaxed);
        while c.round().await.unwrap() {}
        let cov = c.cov.read().unwrap().clone();
        assert_eq!((cov.head, cov.head_time, cov.refilling_to), (now - GENESIS + 1, now + 1, None));
        assert_eq!(c.behind_seconds(), 0);
    }

    #[tokio::test]
    async fn reconcile_resumes_after_a_refusal_and_a_restart_and_finds_a_gap() {
        let (_a, main) = node(1_000, 10_000).await;
        let (b, other) = node(1_000, 1_000).await;
        let (narrow, third) = node(1_000, 100).await;
        let all = vec![main, other, third];
        let c = chain_at("reconcile", 1_001, all.clone()).await;
        while c.backfill_step().await.unwrap() {}
        for x in [&_a, &b, &narrow] {
            x.latest.store(21_000, Ordering::Relaxed);
            x.fin.store(21_000, Ordering::Relaxed);
        }
        while c.round().await.unwrap() {}
        c.maybe_update_final().await;
        let (cur, before) = (c.main.current_index(), narrow.calls.load(Ordering::Relaxed));
        assert_eq!(cur, 0);
        // The wide upstream answers, and stops half way; the narrow one refuses.
        b.budget.store(9, Ordering::Relaxed);
        narrow.budget.store(0, Ordering::Relaxed);
        assert!(c.reconcile_pass(Duration::ZERO).await.is_err());
        assert_eq!(c.checked.load(Ordering::Relaxed), 5_000);
        assert_eq!(narrow.calls.load(Ordering::Relaxed), before + 1);
        // A restart resumes from there. The other upstream now holds a log fewer.
        drop(c);
        let c = chain_at("reconcile", 1_001, all).await;
        assert_eq!(c.checked.load(Ordering::Relaxed), 5_000);
        b.budget.store(1_000, Ordering::Relaxed);
        b.hole.store(9_500, Ordering::Relaxed);
        c.reconcile_pass(Duration::ZERO).await.unwrap();
        assert_eq!(c.checked.load(Ordering::Relaxed), 21_000);
        let found: Vec<String> = c
            .store
            .read(|x| {
                let mut st = x.prepare("SELECT detail FROM audit WHERE kind = 'reconcile'")?;
                let r = st.query_map([], |r| r.get(0))?.collect::<std::result::Result<_, _>>()?;
                Ok(r)
            })
            .await
            .unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("blocks 9001..10000: the index holds 10 logs"), "{found:?}");
    }

    async fn audited(c: &Arc<Chain>, kind: &'static str) -> Vec<String> {
        c.store
            .read(move |x| {
                let mut st = x.prepare("SELECT detail FROM audit WHERE kind = ?")?;
                let r = st.query_map([kind], |r| r.get(0))?.collect::<std::result::Result<_, _>>()?;
                Ok(r)
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn reconcile_adds_a_log_left_out_at_the_head_once_a_second_upstream_shows_it() {
        let (a, main) = node(1_000, 10_000).await;
        let (b, other) = node(1_000, 5_000).await;
        let c = chain_at("repair", 1_001, vec![main, other]).await;
        while c.backfill_step().await.unwrap() {}
        for x in [&a, &b] {
            x.latest.store(21_000, Ordering::Relaxed);
            x.fin.store(21_000, Ordering::Relaxed);
        }
        // The node followed names block 9,500 and has no logs for it yet.
        a.hole.store(9_500, Ordering::Relaxed);
        while c.round().await.unwrap() {}
        c.maybe_update_final().await;
        assert_eq!(held(&c).await, 199);
        // Nobody confirms it: an alarm, and nothing is added.
        c.reconcile_pass(Duration::ZERO).await.unwrap();
        assert_eq!(held(&c).await, 199);
        assert_eq!((audited(&c, "reconcile").await.len(), audited(&c, "repair").await.len()), (1, 0));
        // The node has the logs by now: added, and the span is compared to its end.
        a.hole.store(0, Ordering::Relaxed);
        c.checked.store(1_000, Ordering::Relaxed);
        c.reconcile_pass(Duration::ZERO).await.unwrap();
        assert_eq!(held(&c).await, 200);
        assert_eq!(audited(&c, "repair").await, vec!["added 1 logs left out of blocks {9500}"]);
        assert_eq!(audited(&c, "reconcile").await.len(), 1);
        assert_eq!(c.checked.load(Ordering::Relaxed), 21_000);
    }

    fn standby(cfg: crate::config::UpstreamConfig, calls: u64) -> crate::config::UpstreamConfig {
        let crate::config::UpstreamConfig::Full { url, max_blocks, .. } = cfg else {
            unreachable!()
        };
        crate::config::UpstreamConfig::Full {
            url,
            max_blocks,
            standby: true,
            reconcile_calls: calls,
        }
    }

    #[tokio::test]
    async fn reconcile_goes_on_with_a_standby_upstream_within_its_daily_allowance() {
        let (a, main) = node(1_000, 10_000).await;
        let (b, other) = node(1_000, 1_000).await;
        let (k, keyed) = node(1_000, 1_000).await;
        let (z, never) = node(1_000, 10_000).await;
        let all = vec![main, other, standby(never, 0), standby(keyed, 20)];
        let c = chain_at("standby", 1_001, all.clone()).await;
        while c.backfill_step().await.unwrap() {}
        for x in [&a, &b, &k, &z] {
            x.latest.store(31_000, Ordering::Relaxed);
            x.fin.store(31_000, Ordering::Relaxed);
        }
        while c.round().await.unwrap() {}
        c.maybe_update_final().await;
        assert_eq!(k.calls.load(Ordering::Relaxed) + z.calls.load(Ordering::Relaxed), 0);
        // Two calls a span: the regular upstream answers two spans and refuses the third. It is
        // asked no more, and the standby one goes on for the 20 calls it may be asked a day.
        b.budget.store(4, Ordering::Relaxed);
        let asked = b.calls.load(Ordering::Relaxed);
        let e = c.reconcile_pass(Duration::ZERO).await.unwrap_err();
        assert!(e.contains("the 20 calls allowed for today are spent"), "{e}");
        assert_eq!(b.calls.load(Ordering::Relaxed), asked + 5);
        assert_eq!(k.calls.load(Ordering::Relaxed), 20);
        assert_eq!(c.checked.load(Ordering::Relaxed), 13_000);
        // A restart does not renew the allowance.
        drop(c);
        let c = chain_at("standby", 1_001, all).await;
        assert!(c.reconcile_pass(Duration::ZERO).await.is_err());
        assert_eq!(k.calls.load(Ordering::Relaxed), 20);
        // The next day does.
        c.store
            .write(|x| Ok(x.execute("UPDATE spent SET day = day - 1", []).map(|_| ())?))
            .await
            .unwrap();
        // A refusal by the standby upstream is tried again at once, three times in a row at most.
        k.budget.store(3, Ordering::Relaxed);
        assert!(c.reconcile_pass(Duration::ZERO).await.is_err());
        assert_eq!(c.checked.load(Ordering::Relaxed), 14_000);
        assert_eq!(k.calls.load(Ordering::Relaxed), 20 + 3 + 3);
        // With no allowance a standby upstream is never asked.
        assert_eq!(z.calls.load(Ordering::Relaxed), 0);
        // A gap is found through the standby upstream as well.
        k.budget.store(1_000, Ordering::Relaxed);
        k.hole.store(14_500, Ordering::Relaxed);
        assert!(c.reconcile_pass(Duration::ZERO).await.is_err());
        let found: i64 = c
            .store
            .read(|x| Ok(x.query_row("SELECT count(*) FROM audit WHERE kind = 'reconcile'", [], |r| r.get(0))?))
            .await
            .unwrap();
        assert_eq!(found, 1);
    }

    /// Rows of the calls table for the chain under `purpose`: (upstream, method, calls, limited).
    async fn counted(c: &Arc<Chain>, purpose: &'static str) -> Vec<(String, String, u64, u64)> {
        c.store_tally().await;
        let rows = c.store.read(|x| db::load_calls(x, 0)).await.unwrap();
        rows.into_iter()
            .filter(|r| r.purpose == purpose)
            .map(|r| (r.upstream, r.method, r.calls, r.limited))
            .collect()
    }

    #[tokio::test]
    async fn the_follower_turns_to_a_standby_upstream_now_and_then_while_the_others_rest() {
        let (a, main) = node(1_000, 1_000).await;
        let (k, keyed) = node(1_000, 1_000).await;
        let c = chain_at("paced", 1_001, vec![main, standby(keyed, 0)]).await;
        while c.backfill_step().await.unwrap() {}
        a.budget.store(0, Ordering::Relaxed);
        let asked = a.calls.load(Ordering::Relaxed);
        for x in [&a, &k] {
            x.latest.store(1_010, Ordering::Relaxed);
        }
        let run = tokio::spawn(c.clone().follow());
        // New blocks all the while, and a query waiting for the head ten times a second.
        for i in 0..40u64 {
            for x in [&a, &k] {
                x.latest.store(1_010 + i, Ordering::Relaxed);
            }
            c.wake_follow.notify_one();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Four seconds: a round at the start and one three seconds later, two log calls each.
        assert_eq!(k.calls.load(Ordering::Relaxed), 4);
        assert!(c.cov.read().unwrap().head >= 1_030, "{}", c.cov.read().unwrap().head);
        // The node that refused was asked once and left alone.
        assert_eq!(a.calls.load(Ordering::Relaxed), asked + 1);
        // Once its rest is over it is followed again and the standby one is not asked.
        a.budget.store(i64::MAX, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let spent = k.calls.load(Ordering::Relaxed);
        for x in [&a, &k] {
            x.latest.store(1_100, Ordering::Relaxed);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(c.cov.read().unwrap().head, 1_100);
        assert_eq!(k.calls.load(Ordering::Relaxed), spent);
        c.stop();
        run.await.unwrap();
        assert_eq!(held(&c).await, 1);
        let logs: Vec<_> = counted(&c, "follow").await.into_iter().filter(|r| r.1 == "eth_getLogs").collect();
        let mine = |l: &str| logs.iter().find(|r| r.0 == l).map(|r| (r.2, r.3)).unwrap();
        assert_eq!(mine("127.0.0.1 #2"), (spent, 0), "{logs:?}");
        assert_eq!(mine("127.0.0.1").1, 1, "{logs:?}");
    }

    #[tokio::test]
    async fn with_every_upstream_resting_the_one_due_first_is_tried_each_second() {
        let (a, one) = node(1_000, 1_000).await;
        let (b, two) = node(1_000, 1_000).await;
        let c = chain_at("resting", 1_001, vec![one, two]).await;
        while c.backfill_step().await.unwrap() {}
        let asked = a.calls.load(Ordering::Relaxed) + b.calls.load(Ordering::Relaxed);
        for x in [&a, &b] {
            x.budget.store(0, Ordering::Relaxed);
            x.latest.store(1_010, Ordering::Relaxed);
        }
        let run = tokio::spawn(c.clone().follow());
        for _ in 0..25 {
            c.wake_follow.notify_one();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Both in the first round, then one a second.
        let now = a.calls.load(Ordering::Relaxed) + b.calls.load(Ordering::Relaxed);
        assert!((asked + 3..=asked + 5).contains(&now), "{}", now - asked);
        // The head moves within about a second of the first answer.
        for x in [&a, &b] {
            x.budget.store(i64::MAX, Ordering::Relaxed);
        }
        tokio::time::sleep(Duration::from_millis(1_400)).await;
        assert_eq!(c.cov.read().unwrap().head, 1_010);
        c.stop();
        run.await.unwrap();
    }

    #[tokio::test]
    async fn a_long_backfill_leaves_the_standby_upstream_alone_while_the_others_rest() {
        let (a, main) = node(33_000, 1_000).await;
        let (k, keyed) = node(33_000, 1_000).await;
        let c = chain_at("bulk", 1_001, vec![main, standby(keyed, 0)]).await;
        a.budget.store(10, Ordering::Relaxed);
        while !matches!(c.backfill_step().await, Ok(false) | Err(_)) {}
        // The one call that met the limit moved on; the rest of the stretch waits.
        assert_eq!(k.calls.load(Ordering::Relaxed), 1);
        assert!(held(&c).await < 320);
        a.budget.store(i64::MAX, Ordering::Relaxed);
        while c.backfill_step().await.unwrap() {}
        assert_eq!(held(&c).await, 320);
        assert_eq!(k.calls.load(Ordering::Relaxed), 1);
    }

    fn log_of(address: [u8; 20], signature: &str, block: u64) -> Log {
        Log::from_json(
            &serde_json::json!({"address": hex::encode(&address), "topics": [hex::encode(&hex::topic0_of(signature))], "data": "0x",
            "blockNumber": hex::quantity(block), "blockHash": block_hash(block), "transactionHash": block_hash(block),
            "transactionIndex": "0x0", "logIndex": hex::quantity(address[0] as u64)}),
        )
        .unwrap()
    }

    /// Rules with one class found by Opened or Refunded, and inflows kept from 50 blocks
    /// before birth to Closed.
    fn order_rules(c: &Chain) -> [u8; 32] {
        let transfer = hex::topic0_of("Transfer(address,address,uint256)");
        let text = format!(
            "[[contract]]\nname = \"k\"\naddress = \"{}\"\ndeploy = {{ 8453 = 1001 }}\n\
             [[class]]\nname = \"order\"\nvia = [\"Opened()\", \"Refunded()\"]\ncode_hashes = [\"{}\"]\nbirth = \"first-log\"\n\
             events = [\"Opened()\", \"Refunded()\", \"Closed()\"]\n\
             [[mention]]\nname = \"in\"\nsignature = \"Transfer(address,address,uint256)\"\ntopic = 2\nclass = \"order\"\n\
             lookback = {{ 8453 = 50 }}\nprove = \"erc20-balance\"\nuntil = \"Closed()\"\n",
            hex::encode(&ADDR),
            hex::encode(&hex::keccak(&[0x60, 0x01]))
        );
        let cfg = ChainConfig {
            id: 8453,
            upstreams: vec![],
            archive: vec![],
            forward: vec![],
            poll_ms: None,
            start_block: None,
            names: vec![],
        };
        *c.rules.write().unwrap() = crate::config::rules_for(&crate::config::parse_rules(&text).unwrap(), &cfg).unwrap();
        transfer
    }

    #[tokio::test]
    async fn orders_already_stored_are_taken_in_once_their_event_is_in_the_rules() {
        let (n, cfg) = node(5_000, 10_000).await;
        let c = chain_at("adopt", 1_001, vec![cfg]).await;
        let (refunded, closed, foreign, later) = ([1u8; 20], [2u8; 20], [3u8; 20], [4u8; 20]);
        let stored = vec![
            log_of(refunded, "Refunded()", 2_000),
            log_of(closed, "Refunded()", 2_100),
            log_of(closed, "Closed()", 2_200),
            log_of(foreign, "Refunded()", 2_300),
            log_of(later, "Refunded()", 2_400),
        ];
        c.store.write(move |x| db::insert_logs(x, 8453, &stored)).await.unwrap();
        for a in [refunded, closed] {
            n.code.lock().unwrap().insert(hex::encode(&a), "0x6001".into());
        }
        n.code.lock().unwrap().insert(hex::encode(&foreign), "0x6002".into());
        let transfer = order_rules(&c);
        c.sync_rules().await.unwrap();
        c.reload().await.unwrap();
        c.adopt().await.unwrap();
        {
            let cov = c.cov.read().unwrap();
            assert!(cov.members.contains_key(&refunded) && cov.members.contains_key(&closed));
            assert!(!cov.members.contains_key(&foreign) && !cov.members.contains_key(&later));
            assert_eq!(cov.mentions[&(transfer, 2, refunded)], (1_950, 1_949));
            assert_eq!(cov.ended.get(&(transfer, 2, closed)), Some(&2_200));
            assert_eq!(cov.ended.get(&(transfer, 2, refunded)), None);
        }
        // The one no upstream answered for is asked again; the foreign one is not.
        assert!(c.unread.load(Ordering::Relaxed));
        n.code.lock().unwrap().remove(&hex::encode(&foreign));
        n.code.lock().unwrap().insert(hex::encode(&later), "0x6001".into());
        c.adopt().await.unwrap();
        assert!(!c.unread.load(Ordering::Relaxed));
        assert!(c.cov.read().unwrap().members.contains_key(&later));
    }

    #[tokio::test]
    async fn an_order_first_met_at_its_refund_is_read_from_its_opening() {
        let (n, cfg) = node(5_000, 10_000).await;
        let c = chain_at("lower", 1_001, vec![cfg]).await;
        let order = [1u8; 20];
        n.code.lock().unwrap().insert(hex::encode(&order), "0x6001".into());
        let transfer = order_rules(&c);
        let k = (transfer, 2u8, order);
        c.promote(&[log_of(order, "Refunded()", 3_000)]).await;
        c.cov.write().unwrap().mentions.get_mut(&k).unwrap().1 = 4_000;
        // History reaches the opening afterwards.
        c.promote(&[log_of(order, "Opened()", 2_000)]).await;
        assert_eq!(c.cov.read().unwrap().mentions[&k], (1_950, 1_949));
        c.reload().await.unwrap();
        assert_eq!(c.cov.read().unwrap().mentions[&k], (1_950, 1_949));
        // A later event changes nothing.
        c.cov.write().unwrap().mentions.get_mut(&k).unwrap().1 = 4_000;
        c.promote(&[log_of(order, "Refunded()", 3_000)]).await;
        assert_eq!(c.cov.read().unwrap().mentions[&k], (1_950, 4_000));
    }

    #[test]
    fn a_refusal_names_the_addresses_not_collected() {
        let (t0, member, unknown, token) = ([7u8; 32], [5u8; 20], [6u8; 20], [9u8; 20]);
        let mut c = Coverage {
            head: 1_000,
            ..Default::default()
        };
        c.sigs.insert([1u8; 32], 1_000);
        c.members.insert(member, Arc::new(vec![[1u8; 32]]));
        c.provable.insert((t0, 2));
        c.mentions.insert((t0, 2, member), (100, 900));
        let f = |addresses: Vec<[u8; 20]>, topics: Vec<Option<Vec<[u8; 32]>>>| Filter {
            addresses,
            topics,
            from: 1,
            to: 1_500,
        };
        assert_eq!(c.not_held(&f(vec![member, unknown, token], vec![])), vec![unknown, token]);
        assert_eq!(c.not_held(&f(vec![unknown], vec![])), vec![unknown]);
        assert!(c.not_held(&f(vec![member], vec![])).is_empty());
        // Transfers of a token into orders: the orders count, not the token.
        let to = |v: &[[u8; 20]]| Some(v.iter().map(hex::address_topic).collect::<Vec<_>>());
        assert_eq!(c.not_held(&f(vec![token], vec![Some(vec![t0]), None, to(&[member, unknown])])), vec![unknown]);
        assert!(c.not_held(&f(vec![token], vec![Some(vec![t0]), None, to(&[member])])).is_empty());
        assert!(c.not_held(&f(vec![], vec![Some(vec![t0])])).is_empty());
    }

    fn by_address(a: &[[u8; 20]], to: u64) -> Filter {
        Filter {
            addresses: a.to_vec(),
            topics: vec![],
            from: 1_500,
            to,
        }
    }

    #[tokio::test]
    async fn a_contract_is_known_from_its_code_before_its_first_event() {
        let (n, cfg) = node(20_000, 100_000).await;
        let c = chain_at("ask", 1_001, vec![cfg]).await;
        let transfer = order_rules(&c);
        c.sync_rules().await.unwrap();
        c.reload().await.unwrap();
        while c.backfill_step().await.unwrap() {}
        let (order, foreign, bare) = ([1u8; 20], [3u8; 20], [4u8; 20]);
        n.code.lock().unwrap().insert(hex::encode(&order), "0x6001".into());
        n.code.lock().unwrap().insert(hex::encode(&foreign), "0x6002".into());
        n.code.lock().unwrap().insert(hex::encode(&bare), "0x".into());
        let f = by_address(&[order, foreign, bare], 20_000);
        assert!(!c.cov.read().unwrap().answers(&f));
        c.recognize(&f).await;
        {
            let cov = c.cov.read().unwrap();
            assert!(cov.answers(&by_address(&[order], 20_000)));
            assert_eq!(cov.not_held(&f), vec![foreign, bare]);
            assert_eq!(cov.mentions[&(transfer, 2, order)], (19_950, 19_949));
        }
        // It is there after a restart as well.
        c.reload().await.unwrap();
        assert!(c.cov.read().unwrap().members.contains_key(&order));
        // The foreign one is not read again, though its answer would differ now.
        n.code.lock().unwrap().insert(hex::encode(&foreign), "0x6001".into());
        c.recognize(&f).await;
        assert!(!c.cov.read().unwrap().members.contains_key(&foreign));
        // The bare one is, once a moment has passed and it is deployed.
        n.code.lock().unwrap().insert(hex::encode(&bare), "0x6001".into());
        assert!(!c.unknown(&f).contains(&bare));
        tokio::time::sleep(NO_CODE_FOR).await;
        c.recognize(&f).await;
        assert!(c.cov.read().unwrap().members.contains_key(&bare));
        // Its opening comes later and changes nothing.
        let k = (transfer, 2u8, order);
        c.promote(&[log_of(order, "Opened()", 20_000)]).await;
        assert_eq!(c.cov.read().unwrap().mentions[&k].0, 19_950);
        // Transfers into an order nobody met yet bring it in too.
        let fresh = [6u8; 20];
        n.code.lock().unwrap().insert(hex::encode(&fresh), "0x6001".into());
        c.recognize(&Filter {
            topics: vec![Some(vec![transfer]), None, Some(vec![hex::address_topic(&fresh)])],
            ..by_address(&[[9u8; 20]], 20_000)
        })
        .await;
        assert!(c.cov.read().unwrap().members.contains_key(&fresh));
    }

    #[tokio::test]
    async fn reading_code_for_queries_is_bounded() {
        let (_n, cfg) = node(20_000, 100_000).await;
        let c = chain_at("bounded", 1_001, vec![cfg]).await;
        order_rules(&c);
        let many = |from: usize, n: usize| -> Vec<[u8; 20]> {
            (from..from + n)
                .map(|i| {
                    let mut a = [7u8; 20];
                    a[..8].copy_from_slice(&(i as u64).to_be_bytes());
                    a
                })
                .collect()
        };
        // More than one query's share: none is read.
        assert!(c.unknown(&by_address(&many(0, ASK_FAN + 1), 20_000)).is_empty());
        // The same address twice counts once.
        let mut twice = many(0, 1);
        twice.extend(many(0, 1));
        assert_eq!(c.unknown(&by_address(&twice, 20_000)).len(), 1);
        // A minute's reads, then no more.
        let mut read = 1;
        for q in 0..20 {
            read += c.unknown(&by_address(&many(100 * q, ASK_FAN), 20_000)).len();
        }
        assert_eq!(read, ASK_A_MINUTE as usize);
        let mut a = Asked::default();
        let t = Instant::now();
        assert_eq!(a.allow(ASK_A_MINUTE as usize, t), ASK_A_MINUTE as usize);
        assert_eq!(a.allow(1, t + Duration::from_secs(59)), 0);
        assert_eq!(a.allow(1, t + Duration::from_secs(60)), 1);
    }
}
