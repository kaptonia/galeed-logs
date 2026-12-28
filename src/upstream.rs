//! Upstream JSON-RPC nodes: calls, error classes, per-upstream width, failover.

use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::hex;
use crate::log::Log;

#[derive(Debug, Clone)]
pub enum UpErr {
    /// 429 or a rate-limit message: wait, do not narrow.
    RateLimited(String),
    /// 402: the quota is used up, for hours perhaps.
    Spent(String),
    /// The upstream refuses the block span or result size: narrow.
    TooWide(String),
    /// No answer within the deadline: narrow a wide span, otherwise try the next upstream.
    TimedOut(String),
    /// Anything else: try the next upstream.
    Failed(String),
}

impl std::fmt::Display for UpErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UpErr::RateLimited(m) => write!(f, "rate limited: {m}"),
            UpErr::Spent(m) => write!(f, "quota used up: {m}"),
            UpErr::TooWide(m) => write!(f, "range refused: {m}"),
            UpErr::TimedOut(m) => write!(f, "{m}"),
            UpErr::Failed(m) => write!(f, "{m}"),
        }
    }
}

/// The first rest after a rate limit, doubled each time the limit comes back within `EASED`
/// of the rest before, and the longest.
const REST: Duration = Duration::from_secs(5);
const REST_MOST: Duration = Duration::from_secs(60);
const EASED: Duration = Duration::from_secs(60);
/// The rest of a node whose quota is used up.
const REST_SPENT: Duration = Duration::from_secs(600);

/// How long a node that refused for its rate limit is left alone, so that the limit can lift.
/// Shared by every set that names the node.
#[derive(Default)]
pub struct Rest(Mutex<RestState>);

#[derive(Default)]
struct RestState {
    /// The method the limit was met on. A node may limit log calls alone.
    method: String,
    noted: Option<Instant>,
    until: Option<Instant>,
    step: Duration,
}

impl Rest {
    /// What is left of the rest; None when the node may be asked.
    pub fn left(&self) -> Option<Duration> {
        let until = self.0.lock().unwrap().until?;
        until.checked_duration_since(Instant::now()).filter(|d| !d.is_zero())
    }

    /// A call begun at `begun` met the rate limit. Calls under way when the rest began say
    /// nothing new.
    fn limited(&self, begun: Instant, method: &str) {
        let mut s = self.0.lock().unwrap();
        if s.noted.is_some_and(|t| t >= begun) {
            return;
        }
        let now = Instant::now();
        let again = s.until.is_some_and(|u| now < u + EASED);
        s.step = if again { (s.step * 2).clamp(REST, REST_MOST) } else { REST };
        s.noted = Some(now);
        s.until = Some(now + s.step);
        s.method = method.to_string();
    }

    fn spent(&self, method: &str) {
        let mut s = self.0.lock().unwrap();
        let now = Instant::now();
        s.noted = Some(now);
        s.until = Some(now + REST_SPENT);
        s.step = REST;
        s.method = method.to_string();
    }

    /// A call begun at `begun` was answered: a rest that began before it, on the same method,
    /// is over.
    fn answered(&self, begun: Instant, method: &str) {
        let mut s = self.0.lock().unwrap();
        let now = Instant::now();
        if s.until.is_some_and(|u| u > now) && s.noted.is_some_and(|t| t < begun) && s.method == method {
            s.until = Some(now);
        }
    }
}

/// Whether a piece of work may turn to a standby upstream.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Standby {
    Yes,
    No,
    /// Not while a regular upstream rests: the work can wait for it.
    UnlessResting,
}

/// What the calls of a task are for. It is counted by this name, and decides which upstreams
/// are asked while some of them rest.
#[derive(Debug, Clone)]
pub struct Purpose {
    pub name: &'static str,
    pub standby: Standby,
    /// The task comes back soon by itself: of the resting upstreams only the one due first is
    /// asked, once nothing else answered. Otherwise all of them are.
    pub patient: bool,
    /// Set once a standby upstream was asked.
    pub used_standby: Arc<AtomicBool>,
}

impl Purpose {
    pub fn new(name: &'static str) -> Purpose {
        Purpose {
            name,
            standby: Standby::Yes,
            patient: false,
            used_standby: Arc::default(),
        }
    }
    pub fn standby(mut self, s: Standby) -> Purpose {
        self.standby = s;
        self
    }
    pub fn patient(mut self) -> Purpose {
        self.patient = true;
        self
    }
    /// Run `f` for this purpose.
    pub async fn run<F: std::future::Future>(self, f: F) -> F::Output {
        PURPOSE.scope(self, f).await
    }
}

tokio::task_local! {
    static PURPOSE: Purpose;
}

/// One counted line: the upstream's label, the purpose, the method.
pub type TallyKey = (String, &'static str, String);

/// Calls made, and of those the ones refused for a rate limit or a used-up quota, since the
/// last `take`.
#[derive(Default)]
pub struct Tally(Mutex<BTreeMap<TallyKey, (u64, u64)>>);

impl Tally {
    fn add(&self, label: &str, purpose: &'static str, method: &str, limited: bool) {
        let mut t = self.0.lock().unwrap();
        let e = t.entry((label.to_string(), purpose, method.to_string())).or_default();
        e.0 += 1;
        e.1 += limited as u64;
    }
    pub fn take(&self) -> BTreeMap<TallyKey, (u64, u64)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// What is known of a node whichever set asks it: its rest and the highest block it has shown.
pub type Node = (Arc<Rest>, Arc<AtomicU64>);

pub struct Upstream {
    pub url: String,
    /// Host only, for /health and logs (the URL may carry a key).
    pub host: String,
    max: u64,
    width: AtomicU64,
    streak: AtomicU32,
    /// Asked only after every other upstream failed; see `UpstreamSet::order`.
    pub standby: bool,
    /// Log calls a UTC day the comparison may spend on this standby upstream; 0 is never.
    pub reconcile_calls: u64,
    /// The host, numbered when several upstreams of a list share it (two keys, say).
    pub label: String,
    pub rest: Arc<Rest>,
    /// The highest block the node has shown it holds, shared like its rest.
    seen: Arc<AtomicU64>,
    tally: Arc<Tally>,
}

impl Upstream {
    pub fn new(url: String, max: u64) -> Upstream {
        let host = url::Url::parse(&url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .unwrap_or_else(|| "upstream".into());
        Upstream {
            url,
            label: host.clone(),
            host,
            max,
            width: AtomicU64::new(max),
            streak: AtomicU32::new(0),
            standby: false,
            reconcile_calls: 0,
            rest: Arc::default(),
            seen: Arc::default(),
            tally: Arc::default(),
        }
    }
    /// Share what is known of the node and the chain's count of calls with other sets.
    pub fn shared(mut self, label: String, (rest, seen): Node, tally: Arc<Tally>) -> Upstream {
        self.label = label;
        self.rest = rest;
        self.seen = seen;
        self.tally = tally;
        self
    }
    pub fn standby(mut self, standby: bool) -> Upstream {
        self.standby = standby;
        self
    }
    pub fn reconcile_calls(mut self, calls: u64) -> Upstream {
        self.reconcile_calls = calls;
        self
    }
    pub fn width(&self) -> u64 {
        self.width.load(Ordering::Relaxed).max(1)
    }
    /// Halve the width below a span the upstream refused or could not answer in time.
    pub fn narrow_below(&self, span: u64) {
        let w = self.width().min(span);
        self.width.store((w / 2).max(1), Ordering::Relaxed);
        self.streak.store(0, Ordering::Relaxed);
    }
    fn widen(&self) {
        let s = self.streak.fetch_add(1, Ordering::Relaxed) + 1;
        if s >= 8 {
            let w = self.width();
            self.width.store((w + w / 4 + 1).min(self.max), Ordering::Relaxed);
            self.streak.store(0, Ordering::Relaxed);
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Header {
    pub number: u64,
    /// Unix seconds.
    pub time: u64,
    pub hash: [u8; 32],
    pub parent: [u8; 32],
}

pub fn classify(status: u16, body_msg: &str) -> UpErr {
    let m = body_msg.to_ascii_lowercase();
    if status == 402 {
        return UpErr::Spent(trim(body_msg));
    }
    if status == 429
        || m.contains("rate limit")
        || m.contains("too many requests")
        || m.contains("rate-limit")
        || m.contains("exceeded the quota")
        || m.contains("throughput")
        || m.contains("compute units")
        || m.contains("error code: 1015")
    {
        return UpErr::RateLimited(trim(body_msg));
    }
    if m.contains("pruned") || m.contains("4444") || m.contains("missing trie node") || m.contains("historical state") || m.contains("not available") {
        return UpErr::Failed(trim(body_msg));
    }
    if m.contains("range")
        || m.contains("blocks")
        || m.contains("block span")
        || m.contains("too many")
        || m.contains("more than")
        || m.contains("query returned")
        || m.contains("response size")
        || m.contains("limit exceeded")
        || m.contains("exceed")
        || m.contains("too large")
    {
        return UpErr::TooWide(trim(body_msg));
    }
    if m.contains("timeout") || m.contains("timed out") {
        return UpErr::TimedOut(trim(body_msg));
    }
    UpErr::Failed(trim(body_msg))
}

fn trim(s: &str) -> String {
    let s = s.trim();
    if s.len() > 300 {
        let mut end = 300;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}…", &s[..end])
    } else {
        s.to_string()
    }
}

/// Deadline for calls at the head: block numbers, headers, and logs over the few newest
/// blocks. A healthy node answers these in well under a second; a slower one is skipped.
pub const QUICK: Duration = Duration::from_secs(1);
/// Deadline for wide log reads. A span that cannot be answered in time is halved.
pub const BULK: Duration = Duration::from_secs(3);
/// Spans up to this many blocks are never narrowed on a timeout: the node is slow, not the span wide.
const SLOW_SPAN: u64 = 100;

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
}

impl Client {
    pub fn new() -> Client {
        let http = reqwest::Client::builder()
            .timeout(BULK)
            .connect_timeout(BULK)
            .user_agent(concat!("galeed-logs/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("http client");
        Client { http }
    }

    pub async fn call(&self, u: &Upstream, method: &str, params: Value) -> Result<Value, UpErr> {
        self.call_within(u, method, params, BULK).await
    }

    pub async fn call_within(&self, u: &Upstream, method: &str, params: Value, deadline: Duration) -> Result<Value, UpErr> {
        let begun = Instant::now();
        let r = self.send(u, method, params, deadline).await;
        let limited = match &r {
            Err(UpErr::RateLimited(_)) => {
                u.rest.limited(begun, method);
                true
            }
            Err(UpErr::Spent(_)) => {
                u.rest.spent(method);
                true
            }
            Ok(_) => {
                u.rest.answered(begun, method);
                false
            }
            Err(_) => false,
        };
        let purpose = PURPOSE.try_with(|p| {
            if u.standby {
                p.used_standby.store(true, Ordering::Relaxed);
            }
            p.name
        });
        u.tally.add(&u.label, purpose.unwrap_or("other"), method, limited);
        r
    }

    async fn send(&self, u: &Upstream, method: &str, params: Value, deadline: Duration) -> Result<Value, UpErr> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let fail = |e: reqwest::Error| {
            if e.is_timeout() {
                UpErr::TimedOut(format!("{} did not answer within {} ms", u.host, deadline.as_millis()))
            } else {
                UpErr::Failed(format!("{}: {}", u.host, without_url(&e)))
            }
        };
        let resp = self.http.post(&u.url).timeout(deadline).json(&body).send().await.map_err(fail)?;
        let status = resp.status().as_u16();
        let text = resp.text().await.map_err(fail)?;
        let v: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => return Err(classify(status, &format!("{} answered HTTP {status} without JSON: {}", u.host, trim(&text)))),
        };
        if let Some(err) = v.get("error") {
            let msg = err.get("message").and_then(Value::as_str).unwrap_or("");
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
            let detail = format!("{} error {code}: {msg}", u.host);
            if code == -32005 && !msg.to_ascii_lowercase().contains("rate") {
                return Err(UpErr::TooWide(detail));
            }
            return Err(classify(status, &detail));
        }
        if status >= 400 {
            return Err(classify(status, &format!("{} answered HTTP {status}", u.host)));
        }
        v.get("result")
            .cloned()
            .ok_or_else(|| UpErr::Failed(format!("{} answered without a result", u.host)))
    }

    pub async fn header(&self, u: &Upstream, block: &str) -> Result<Header, UpErr> {
        let v = self.call_within(u, "eth_getBlockByNumber", json!([block, false]), QUICK).await?;
        let h = parse_header(&v).ok_or_else(|| UpErr::Failed(format!("{} has no block {block}", u.host)))?;
        u.seen.fetch_max(h.number, Ordering::Relaxed);
        Ok(h)
    }

    /// `token.balanceOf(holder)` at `block`, the raw return data.
    pub async fn balance_of(&self, u: &Upstream, token: &[u8; 20], holder: &[u8; 20], block: &str) -> Result<Vec<u8>, UpErr> {
        let mut data = String::from("0x70a08231");
        data.push_str(&hex::encode(&hex::address_topic(holder))[2..]);
        let v = self.call(u, "eth_call", json!([{"to": hex::encode(token), "data": data}, block])).await?;
        v.as_str()
            .and_then(hex::decode)
            .ok_or_else(|| UpErr::Failed(format!("{} answered eth_call without hex data", u.host)))
    }

    pub async fn code(&self, u: &Upstream, address: &[u8; 20], block: &str) -> Result<Vec<u8>, UpErr> {
        let v = self.call(u, "eth_getCode", json!([hex::encode(address), block])).await?;
        v.as_str()
            .and_then(hex::decode)
            .ok_or_else(|| UpErr::Failed(format!("{} answered eth_getCode malformed", u.host)))
    }

    /// The code at the newest block, within the short deadline.
    pub async fn code_quick(&self, u: &Upstream, address: &[u8; 20]) -> Result<Vec<u8>, UpErr> {
        let v = self.call_within(u, "eth_getCode", json!([hex::encode(address), "latest"]), QUICK).await?;
        v.as_str()
            .and_then(hex::decode)
            .ok_or_else(|| UpErr::Failed(format!("{} answered eth_getCode malformed", u.host)))
    }

    pub async fn block_number(&self, u: &Upstream) -> Result<u64, UpErr> {
        let v = self.call_within(u, "eth_blockNumber", json!([]), QUICK).await?;
        let n = v
            .as_str()
            .and_then(hex::parse_quantity)
            .ok_or_else(|| UpErr::Failed(format!("{} answered eth_blockNumber malformed", u.host)))?;
        u.seen.fetch_max(n, Ordering::Relaxed);
        Ok(n)
    }

    /// Whether the node has reached `block`: from what it has shown, else by asking it now.
    /// A node may answer a log query past its own head with nothing instead of an error.
    pub async fn reached(&self, u: &Upstream, block: u64) -> Result<bool, UpErr> {
        Ok(u.seen.load(Ordering::Relaxed) >= block || self.block_number(u).await? >= block)
    }

    /// One eth_getLogs call for our own keys, with shape checks.
    pub async fn logs(&self, u: &Upstream, keys: &Keys, from: u64, to: u64, deadline: Duration) -> Result<Vec<Log>, UpErr> {
        let filter = match keys {
            Keys::Addresses(a) => {
                json!({"address": a.iter().map(|x| hex::encode(x)).collect::<Vec<_>>(), "fromBlock": hex::quantity(from), "toBlock": hex::quantity(to)})
            }
            Keys::Topics(t) => {
                json!({"topics": [t.iter().map(|x| hex::encode(x)).collect::<Vec<_>>()], "fromBlock": hex::quantity(from), "toBlock": hex::quantity(to)})
            }
            Keys::Mention { topic0, pos, addrs } => {
                let mut topics = vec![Value::String(hex::encode(topic0))];
                topics.resize(*pos as usize, Value::Null);
                topics.push(Value::Array(addrs.iter().map(|a| Value::String(hex::encode(&hex::address_topic(a)))).collect()));
                json!({"topics": topics, "fromBlock": hex::quantity(from), "toBlock": hex::quantity(to)})
            }
        };
        let v = self.call_within(u, "eth_getLogs", json!([filter]), deadline).await?;
        let arr = v
            .as_array()
            .ok_or_else(|| UpErr::Failed(format!("{} answered eth_getLogs without an array", u.host)))?;
        let mut out = Vec::with_capacity(arr.len());
        let mut seen = HashSet::with_capacity(arr.len());
        for x in arr {
            let l = Log::from_json(x).map_err(|e| UpErr::Failed(format!("{}: {e}", u.host)))?;
            if l.block_num < from || l.block_num > to {
                return Err(UpErr::Failed(format!("{} answered a log outside the asked range", u.host)));
            }
            let ok = match keys {
                Keys::Addresses(a) => a.contains(&l.address),
                Keys::Topics(t) => l.topics.first().is_some_and(|t0| t.contains(t0)),
                Keys::Mention { topic0, pos, addrs } => {
                    l.topics.first() == Some(topic0) && l.topics.get(*pos as usize).is_some_and(|t| addrs.iter().any(|a| hex::address_topic(a) == *t))
                }
            };
            if !ok {
                return Err(UpErr::Failed(format!("{} answered a log that does not match the filter", u.host)));
            }
            if !seen.insert((l.block_num, l.log_index)) {
                return Err(UpErr::Failed(format!("{} answered a log twice", u.host)));
            }
            out.push(l);
        }
        out.sort_by_key(|l| (l.block_num, l.log_index));
        Ok(out)
    }

    /// Forward a raw eth_getLogs filter and return the raw array.
    pub async fn raw_logs(&self, u: &Upstream, filter: Value) -> Result<Vec<Value>, UpErr> {
        let v = self.call(u, "eth_getLogs", json!([filter])).await?;
        match v {
            Value::Array(a) => Ok(a),
            _ => Err(UpErr::Failed(format!("{} answered eth_getLogs without an array", u.host))),
        }
    }
}

fn without_url(e: &reqwest::Error) -> String {
    // reqwest errors print the URL, which may carry a key.
    let mut s = e.to_string();
    if let Some(u) = e.url() {
        s = s.replace(u.as_str(), "<upstream>");
    }
    s
}

pub fn parse_header(v: &Value) -> Option<Header> {
    Some(Header {
        number: hex::parse_quantity(v.get("number")?.as_str()?)?,
        time: hex::parse_quantity(v.get("timestamp")?.as_str()?)?,
        hash: hex::fixed(v.get("hash")?.as_str()?)?,
        parent: hex::fixed(v.get("parentHash")?.as_str()?)?,
    })
}

#[derive(Debug, Clone)]
pub enum Keys {
    Addresses(Vec<[u8; 20]>),
    Topics(Vec<[u8; 32]>),
    /// Logs of `topic0` whose topic at `pos` is one of `addrs`, whoever emits them.
    Mention {
        topic0: [u8; 32],
        pos: u8,
        addrs: Vec<[u8; 20]>,
    },
}

/// An ordered list of upstreams with a current choice that fails over and drifts back
/// to the first after a while.
pub struct UpstreamSet {
    pub list: Vec<Arc<Upstream>>,
    current: AtomicUsize,
    switched_at: Mutex<Option<Instant>>,
    pub last_error: Mutex<Option<String>>,
    /// Log calls made through this set, answered or not.
    pub asked: AtomicU64,
}

const RETURN_AFTER: Duration = Duration::from_secs(600);

impl UpstreamSet {
    pub fn new(list: Vec<Arc<Upstream>>) -> UpstreamSet {
        UpstreamSet {
            list,
            current: AtomicUsize::new(0),
            switched_at: Mutex::new(None),
            last_error: Mutex::new(None),
            asked: AtomicU64::new(0),
        }
    }

    pub fn current_index(&self) -> usize {
        let i = self.current.load(Ordering::Relaxed);
        if i != 0 {
            let mut at = self.switched_at.lock().unwrap();
            if at.is_some_and(|t| t.elapsed() > RETURN_AFTER) {
                self.current.store(0, Ordering::Relaxed);
                *at = None;
                return 0;
            }
        }
        i.min(self.list.len().saturating_sub(1))
    }

    pub fn current(&self) -> Arc<Upstream> {
        self.list[self.current_index()].clone()
    }

    /// Indexes to try: the regular upstreams from the current one on, then the standby ones the
    /// task may turn to, then the ones resting after a rate limit, the one due first in front.
    /// A patient task asks only that one of them.
    pub fn order(&self) -> Vec<usize> {
        let (standby, patient) = PURPOSE.try_with(|p| (p.standby, p.patient)).unwrap_or((Standby::Yes, false));
        let n = self.list.len();
        let c = self.current_index();
        let ring: Vec<usize> = (0..n).map(|k| (c + k) % n).collect();
        let left: Vec<Option<Duration>> = self.list.iter().map(|u| u.rest.left()).collect();
        let regular = |i: &usize| !self.list[*i].standby;
        let mut out: Vec<usize> = ring.iter().copied().filter(|i| regular(i) && left[*i].is_none()).collect();
        let mut resting: Vec<usize> = ring.iter().copied().filter(|i| regular(i) && left[*i].is_some()).collect();
        let may = match standby {
            Standby::Yes => true,
            Standby::No => false,
            Standby::UnlessResting => resting.is_empty(),
        };
        if may {
            out.extend(ring.iter().copied().filter(|i| !regular(i) && left[*i].is_none()));
        }
        resting.sort_by_key(|&i| left[i]);
        if patient {
            resting.truncate(1);
        }
        out.extend(resting);
        if out.is_empty() {
            return ring;
        }
        out
    }

    /// How long until a regular upstream may be asked; zero when one may be now.
    pub fn regular_in(&self) -> Duration {
        let regular = self.list.iter().filter(|u| !u.standby);
        regular.map(|u| u.rest.left().unwrap_or_default()).min().unwrap_or_default()
    }

    /// Whether a standby upstream may be asked now.
    pub fn standby_ready(&self) -> bool {
        self.list.iter().any(|u| u.standby && u.rest.left().is_none())
    }

    /// Keep asking upstream `i` first from now on. A standby upstream is never kept.
    pub fn settle_on(&self, i: usize) {
        if self.list[i].standby {
            return;
        }
        if self.current.swap(i, Ordering::Relaxed) != i {
            *self.switched_at.lock().unwrap() = if i == 0 { None } else { Some(Instant::now()) };
        }
    }

    pub fn note_error(&self, e: &str) {
        *self.last_error.lock().unwrap() = Some(e.to_string());
    }
}

/// What to do after one failed log call over `span` blocks.
pub enum Next {
    /// Ask the same upstream again: its width was cut below the span.
    Retry,
    /// Move on to the next upstream.
    Skip,
}

/// Narrow on a refused or slow wide span; move on for anything else. Rate limits move on at once:
/// another upstream answers sooner than a wait would.
pub fn after_error(u: &Upstream, e: &UpErr, span: u64) -> Next {
    match e {
        UpErr::TooWide(_) if span > 1 => {
            u.narrow_below(span);
            Next::Retry
        }
        UpErr::TimedOut(_) if span > SLOW_SPAN => {
            u.narrow_below(span);
            Next::Retry
        }
        _ => Next::Skip,
    }
}

/// Fetch our logs over `[from, to]`, all of it or an error.
pub async fn fetch_range(client: &Client, set: &UpstreamSet, keys: &Keys, from: u64, to: u64, deadline: Duration) -> Result<Vec<Log>, String> {
    let r = fetch_prefix(client, set, keys, from, to, deadline).await;
    match r.error {
        None => Ok(r.logs),
        Some(e) => Err(e),
    }
}

/// What was read before the upstreams stopped answering: every log in `[from, next)`.
pub struct Prefix {
    pub logs: Vec<Log>,
    pub next: u64,
    /// Why the read stopped short; None when it reached the end.
    pub error: Option<String>,
}

/// Fetch our logs over `[from, to]`, cutting the span to each upstream's width and failing
/// over between upstreams. When none answers, what was read so far is returned with the error.
pub async fn fetch_prefix(client: &Client, set: &UpstreamSet, keys: &Keys, from: u64, to: u64, deadline: Duration) -> Prefix {
    let mut out = Vec::new();
    let mut at = from;
    while at <= to {
        let mut done = false;
        let mut errors = Vec::new();
        'upstreams: for i in set.order() {
            let u = set.list[i].clone();
            loop {
                let end = to.min(at.saturating_add(u.width() - 1));
                set.asked.fetch_add(1, Ordering::Relaxed);
                match client.logs(&u, keys, at, end, deadline).await {
                    Ok(mut logs) => {
                        u.widen();
                        out.append(&mut logs);
                        set.settle_on(i);
                        at = end + 1;
                        done = true;
                        break 'upstreams;
                    }
                    Err(e) => {
                        if let Next::Skip = after_error(&u, &e, end - at + 1) {
                            errors.push(e.to_string());
                            continue 'upstreams;
                        }
                    }
                }
            }
        }
        if !done {
            let e = format!("no upstream answered blocks {at}..{to}: {}", errors.join("; "));
            set.note_error(&e);
            return Prefix {
                logs: out,
                next: at,
                error: Some(e),
            };
        }
        if at == 0 {
            break; // to was u64::MAX-ish guard
        }
    }
    Prefix {
        logs: out,
        next: at,
        error: None,
    }
}

/// Ask the upstreams in order for one call; fail over on any error.
pub async fn first_ok<T, F, Fut>(set: &UpstreamSet, mut f: F) -> Result<T, String>
where
    F: FnMut(Arc<Upstream>) -> Fut,
    Fut: std::future::Future<Output = Result<T, UpErr>>,
{
    let mut errors = Vec::new();
    for i in set.order() {
        let u = set.list[i].clone();
        match f(u.clone()).await {
            Ok(v) => {
                set.settle_on(i);
                return Ok(v);
            }
            Err(e) => errors.push(e.to_string()),
        }
    }
    let e = errors.join("; ");
    set.note_error(&e);
    Err(e)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_common_messages() {
        assert!(matches!(classify(200, "maximum 1400 blocks without an access key"), UpErr::TooWide(_)));
        assert!(matches!(classify(200, "query returned more than 10000 results"), UpErr::TooWide(_)));
        assert!(matches!(classify(429, "slow down"), UpErr::RateLimited(_)));
        assert!(matches!(classify(402, "node answered HTTP 402"), UpErr::Spent(_)));
        assert!(matches!(classify(200, "error code: 1015"), UpErr::RateLimited(_)));
        assert!(matches!(classify(200, "4444 pruned history unavailable"), UpErr::Failed(_)));
        assert!(matches!(classify(200, "execution reverted"), UpErr::Failed(_)));
        assert!(matches!(classify(408, "Request timeout on the free plan"), UpErr::TimedOut(_)));
        assert!(matches!(
            classify(400, "ranges over 100 blocks are not supported on free plan"),
            UpErr::TooWide(_)
        ));
    }

    #[test]
    fn narrows_below_the_span_or_moves_on() {
        let u = Upstream::new("https://node.example".into(), 10_000);
        // A refused span of three blocks narrows below three, whatever the width was.
        assert!(matches!(after_error(&u, &UpErr::TooWide("x".into()), 3), Next::Retry));
        assert_eq!(u.width(), 1);
        assert!(matches!(after_error(&u, &UpErr::TooWide("x".into()), 1), Next::Skip));
        // A timeout on a few blocks is a slow node: move on and keep the width.
        let u = Upstream::new("https://node.example".into(), 10_000);
        assert!(matches!(after_error(&u, &UpErr::TimedOut("x".into()), 5), Next::Skip));
        assert_eq!(u.width(), 10_000);
        // A timeout on a wide span narrows.
        assert!(matches!(after_error(&u, &UpErr::TimedOut("x".into()), 8_000), Next::Retry));
        assert_eq!(u.width(), 4_000);
        // Rate limits move on at once.
        assert!(matches!(after_error(&u, &UpErr::RateLimited("x".into()), 8_000), Next::Skip));
    }

    #[test]
    fn standby_upstreams_come_last_and_are_never_kept() {
        let up = |s: bool| Arc::new(Upstream::new("https://node.example".into(), 100).standby(s));
        let set = UpstreamSet::new(vec![up(false), up(true), up(false), up(true)]);
        assert_eq!(set.order(), vec![0, 2, 1, 3]);
        set.settle_on(2);
        assert_eq!(set.order(), vec![2, 0, 3, 1]);
        set.settle_on(3);
        assert_eq!(set.current_index(), 2);
    }

    #[test]
    fn a_rest_doubles_when_the_limit_comes_back_and_ends_with_an_answer() {
        let r = Rest::default();
        let secs = |r: &Rest| r.left().map(|d| d.as_secs_f64().round() as u64);
        assert_eq!(secs(&r), None);
        let early = Instant::now();
        r.limited(early, "logs");
        assert_eq!(secs(&r), Some(5));
        // Calls under way when it began change nothing, refused or answered.
        r.limited(early, "logs");
        r.answered(early, "logs");
        assert_eq!(secs(&r), Some(5));
        for want in [10, 20, 40, 60, 60] {
            r.limited(Instant::now(), "logs");
            assert_eq!(secs(&r), Some(want));
        }
        // An answer to another method says nothing about the limit.
        r.answered(Instant::now(), "header");
        assert_eq!(secs(&r), Some(60));
        r.answered(Instant::now(), "logs");
        assert_eq!(secs(&r), None);
        // Quiet for a minute after a rest, it starts over.
        r.limited(Instant::now(), "logs");
        assert_eq!(secs(&r), Some(60));
        {
            let mut s = r.0.lock().unwrap();
            s.until = Instant::now().checked_sub(Duration::from_secs(61));
        }
        r.limited(Instant::now(), "logs");
        assert_eq!(secs(&r), Some(5));
        r.spent("logs");
        assert_eq!(secs(&r), Some(600));
    }

    #[tokio::test]
    async fn resting_upstreams_come_last_and_the_purpose_decides_on_the_standby_ones() {
        let up = |s: bool| Arc::new(Upstream::new("https://node.example".into(), 100).standby(s));
        let set = UpstreamSet::new(vec![up(false), up(false), up(true), up(false)]);
        let order = |p: Purpose| p.run(async { set.order() });
        let bulk = || Purpose::new("t").standby(Standby::UnlessResting).patient();
        assert_eq!(set.order(), vec![0, 1, 3, 2]);
        assert_eq!(order(bulk()).await, vec![0, 1, 3, 2]);
        set.list[1].rest.limited(Instant::now(), "logs");
        set.list[0].rest.limited(Instant::now(), "logs");
        // A call begun in the very instant the limit was noted counts as under way.
        std::thread::sleep(Duration::from_millis(1));
        set.list[0].rest.limited(Instant::now(), "logs");
        assert_eq!(set.order(), vec![3, 2, 1, 0]);
        assert_eq!(order(Purpose::new("t").patient()).await, vec![3, 2, 1]);
        assert_eq!(order(bulk()).await, vec![3, 1]);
        assert_eq!(order(Purpose::new("t").standby(Standby::No)).await, vec![3, 1, 0]);
        assert_eq!(set.regular_in(), Duration::ZERO);
        set.list[3].rest.limited(Instant::now(), "logs");
        assert!(set.regular_in() > Duration::from_secs(4));
        // A standby one without quota is not asked, and a list of nothing else still is.
        set.list[2].rest.spent("logs");
        assert!(!set.standby_ready());
        assert_eq!(set.order(), vec![1, 3, 0]);
        assert_eq!(UpstreamSet::new(vec![set.list[2].clone()]).order(), vec![0]);
    }
}
