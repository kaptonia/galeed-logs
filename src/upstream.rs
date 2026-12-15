//! Upstream JSON-RPC nodes: calls, error classes, per-upstream width, failover.

use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::hex;
use crate::log::Log;

#[derive(Debug, Clone)]
pub enum UpErr {
    /// 429 or a rate-limit message: wait, do not narrow.
    RateLimited(String),
    /// The upstream refuses the block span or result size: narrow.
    TooWide(String),
    /// Anything else: try the next upstream.
    Failed(String),
}

impl std::fmt::Display for UpErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UpErr::RateLimited(m) => write!(f, "rate limited: {m}"),
            UpErr::TooWide(m) => write!(f, "range refused: {m}"),
            UpErr::Failed(m) => write!(f, "{m}"),
        }
    }
}

pub struct Upstream {
    pub url: String,
    /// Host only, for /health and logs (the URL may carry a key).
    pub host: String,
    max: u64,
    width: AtomicU64,
    streak: AtomicU32,
}

impl Upstream {
    pub fn new(url: String, max: u64) -> Upstream {
        let host = url::Url::parse(&url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .unwrap_or_else(|| "upstream".into());
        Upstream {
            url,
            host,
            max,
            width: AtomicU64::new(max),
            streak: AtomicU32::new(0),
        }
    }
    pub fn width(&self) -> u64 {
        self.width.load(Ordering::Relaxed).max(1)
    }
    pub fn narrow(&self) {
        let w = self.width();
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
    pub hash: [u8; 32],
    pub parent: [u8; 32],
}

pub fn classify(status: u16, body_msg: &str) -> UpErr {
    let m = body_msg.to_ascii_lowercase();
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
        || m.contains("timeout")
        || m.contains("timed out")
    {
        return UpErr::TooWide(trim(body_msg));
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

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
}

impl Client {
    pub fn new() -> Client {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(10))
            .user_agent(concat!("galeed-logs/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("http client");
        Client { http }
    }

    pub async fn call(&self, u: &Upstream, method: &str, params: Value) -> Result<Value, UpErr> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let resp = self.http.post(&u.url).json(&body).send().await.map_err(|e| {
            if e.is_timeout() {
                UpErr::TooWide("upstream timed out".into())
            } else {
                UpErr::Failed(format!("{}: {}", u.host, without_url(&e)))
            }
        })?;
        let status = resp.status().as_u16();
        let text = resp.text().await.map_err(|e| UpErr::Failed(format!("{}: {}", u.host, without_url(&e))))?;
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
        let v = self.call(u, "eth_getBlockByNumber", json!([block, false])).await?;
        parse_header(&v).ok_or_else(|| UpErr::Failed(format!("{} has no block {block}", u.host)))
    }

    pub async fn code(&self, u: &Upstream, address: &[u8; 20], block: &str) -> Result<Vec<u8>, UpErr> {
        let v = self.call(u, "eth_getCode", json!([hex::encode(address), block])).await?;
        v.as_str()
            .and_then(hex::decode)
            .ok_or_else(|| UpErr::Failed(format!("{} answered eth_getCode malformed", u.host)))
    }

    /// One eth_getLogs call for our own keys, with shape checks.
    pub async fn logs(&self, u: &Upstream, keys: &Keys, from: u64, to: u64) -> Result<Vec<Log>, UpErr> {
        let filter = match keys {
            Keys::Addresses(a) => {
                json!({"address": a.iter().map(|x| hex::encode(x)).collect::<Vec<_>>(), "fromBlock": hex::quantity(from), "toBlock": hex::quantity(to)})
            }
            Keys::Topics(t) => {
                json!({"topics": [t.iter().map(|x| hex::encode(x)).collect::<Vec<_>>()], "fromBlock": hex::quantity(from), "toBlock": hex::quantity(to)})
            }
        };
        let v = self.call(u, "eth_getLogs", json!([filter])).await?;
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
        hash: hex::fixed(v.get("hash")?.as_str()?)?,
        parent: hex::fixed(v.get("parentHash")?.as_str()?)?,
    })
}

#[derive(Debug, Clone)]
pub enum Keys {
    Addresses(Vec<[u8; 20]>),
    Topics(Vec<[u8; 32]>),
}

/// An ordered list of upstreams with a current choice that fails over and drifts back
/// to the first after a while.
pub struct UpstreamSet {
    pub list: Vec<Arc<Upstream>>,
    current: AtomicUsize,
    switched_at: Mutex<Option<Instant>>,
    pub last_error: Mutex<Option<String>>,
}

const RETURN_AFTER: Duration = Duration::from_secs(600);

impl UpstreamSet {
    pub fn new(list: Vec<Arc<Upstream>>) -> UpstreamSet {
        UpstreamSet {
            list,
            current: AtomicUsize::new(0),
            switched_at: Mutex::new(None),
            last_error: Mutex::new(None),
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

    /// Indexes to try, current first.
    pub fn order(&self) -> Vec<usize> {
        let n = self.list.len();
        let c = self.current_index();
        (0..n).map(|k| (c + k) % n).collect()
    }

    pub fn settle_on(&self, i: usize) {
        if self.current.swap(i, Ordering::Relaxed) != i {
            *self.switched_at.lock().unwrap() = if i == 0 { None } else { Some(Instant::now()) };
        }
    }

    pub fn note_error(&self, e: &str) {
        *self.last_error.lock().unwrap() = Some(e.to_string());
    }
}

/// Fetch our logs over `[from, to]`, cutting the span to each upstream's width and failing
/// over between upstreams. Returns the logs and the host that served the last segment.
pub async fn fetch_range(client: &Client, set: &UpstreamSet, keys: &Keys, from: u64, to: u64) -> Result<Vec<Log>, String> {
    let mut out = Vec::new();
    let mut at = from;
    while at <= to {
        let mut done = false;
        let mut errors = Vec::new();
        'upstreams: for i in set.order() {
            let u = set.list[i].clone();
            let mut waits = [300u64, 900, 2700].into_iter();
            loop {
                let end = to.min(at.saturating_add(u.width() - 1));
                match client.logs(&u, keys, at, end).await {
                    Ok(mut logs) => {
                        u.widen();
                        out.append(&mut logs);
                        set.settle_on(i);
                        at = end + 1;
                        done = true;
                        break 'upstreams;
                    }
                    Err(UpErr::TooWide(m)) => {
                        if u.width() == 1 {
                            errors.push(m);
                            continue 'upstreams;
                        }
                        u.narrow();
                    }
                    Err(UpErr::RateLimited(m)) => match waits.next() {
                        Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                        None => {
                            errors.push(m);
                            continue 'upstreams;
                        }
                    },
                    Err(UpErr::Failed(m)) => {
                        errors.push(m);
                        continue 'upstreams;
                    }
                }
            }
        }
        if !done {
            let e = format!("no upstream answered blocks {at}..{to}: {}", errors.join("; "));
            set.note_error(&e);
            return Err(e);
        }
        if at == 0 {
            break; // to was u64::MAX-ish guard
        }
    }
    Ok(out)
}

/// Ask the upstreams in order for one call; failover on any error.
pub async fn first_ok<T, F, Fut>(set: &UpstreamSet, mut f: F) -> Result<T, String>
where
    F: FnMut(Arc<Upstream>) -> Fut,
    Fut: std::future::Future<Output = Result<T, UpErr>>,
{
    let mut errors = Vec::new();
    for i in set.order() {
        let u = set.list[i].clone();
        let mut waits = [300u64, 900].into_iter();
        loop {
            match f(u.clone()).await {
                Ok(v) => {
                    set.settle_on(i);
                    return Ok(v);
                }
                Err(UpErr::RateLimited(m)) => match waits.next() {
                    Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                    None => {
                        errors.push(m);
                        break;
                    }
                },
                Err(e) => {
                    errors.push(e.to_string());
                    break;
                }
            }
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
        assert!(matches!(classify(200, "error code: 1015"), UpErr::RateLimited(_)));
        assert!(matches!(classify(200, "4444 pruned history unavailable"), UpErr::Failed(_)));
        assert!(matches!(classify(200, "execution reverted"), UpErr::Failed(_)));
    }
}
