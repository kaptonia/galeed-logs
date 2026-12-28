//! The public JSON-RPC interface, /health, and the loopback admin interface.

use axum::body::Bytes;
use axum::extract::{Path, Query, Request as HttpRequest, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware::{from_fn, Next as Inner};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::chain::Chain;
use crate::db::{self, QueryOut, Store};
use crate::hex;
use crate::log::{BlockRef, Filter, Request};
use crate::status::{self, Board, Route};
use crate::upstream::{after_error, Client, Next, Purpose};

/// Widest span forwarded for logs outside the index.
pub const FORWARD_SPAN: u64 = 200_000;
/// How long a query waits for the head to reach its toBlock.
const TAIL_WAIT: Duration = Duration::from_secs(5);
/// How long a query waits for the mention lane, and again for proofs.
const MENTION_WAIT: Duration = Duration::from_secs(10);

pub struct App {
    pub chains: BTreeMap<u64, Arc<Chain>>,
    pub store: Arc<Store>,
    pub client: Client,
    pub tokens: Vec<String>,
    pub started: Instant,
    pub lag_alarm: u64,
    pub forward_refused: AtomicU64,
    pub backup: Option<Arc<crate::backup::Backup>>,
    /// Path name -> chain id.
    pub names: BTreeMap<String, u64>,
    pub board: Board,
}

pub fn public_router(app: Arc<App>) -> Router {
    Router::new()
        .route("/", get(status::page))
        .route("/page.css", get(status::css))
        .route("/page.js", get(status::js))
        .route("/mono-bold.woff2", get(status::font))
        .route("/status", get(|State(app): State<Arc<App>>| status::status(app)))
        .route("/health", get(health))
        .route("/{a}", post(rpc_one))
        .route("/{a}/{b}", post(rpc_two))
        .layer(tower_http::compression::CompressionLayer::new().gzip(true))
        .layer(from_fn(any_origin))
        .with_state(app)
}

/// Lets a web page of any origin read the public interface, errors included: a page saved to
/// disk has the origin `null`, and the service answers everyone alike and takes no credentials.
async fn any_origin(req: HttpRequest, inner: Inner) -> Response {
    let mut r = if req.method() == Method::OPTIONS {
        let allow = [
            (header::ACCESS_CONTROL_ALLOW_METHODS, "POST, OPTIONS"),
            (header::ACCESS_CONTROL_ALLOW_HEADERS, "content-type"),
            (header::ACCESS_CONTROL_MAX_AGE, "86400"),
        ];
        (StatusCode::NO_CONTENT, allow).into_response()
    } else {
        inner.run(req).await
    };
    r.headers_mut().insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    r
}

pub fn admin_router(app: Arc<App>) -> Router {
    Router::new()
        .route("/admin/watch", get(admin_list).post(admin_add))
        .route("/admin/backup", post(admin_backup))
        .route("/admin/explain", post(admin_explain))
        .route("/admin/calls", get(admin_calls))
        .with_state(app)
}

fn json_response(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn rpc_one(State(app): State<Arc<App>>, Path(a): Path<String>, body: Bytes) -> Response {
    if !app.tokens.is_empty() {
        return json_response(StatusCode::NOT_FOUND, r#"{"error":"use /<token>/<chain id>"}"#.into());
    }
    serve(app, &a, body).await
}

async fn rpc_two(State(app): State<Arc<App>>, Path((a, b)): Path<(String, String)>, body: Bytes) -> Response {
    if app.tokens.is_empty() || !app.tokens.iter().any(|t| t == &a) {
        return json_response(StatusCode::NOT_FOUND, r#"{"error":"unknown path"}"#.into());
    }
    serve(app, &b, body).await
}

async fn serve(app: Arc<App>, chain: &str, body: Bytes) -> Response {
    let id = chain.parse::<u64>().ok().or_else(|| app.names.get(&chain.to_ascii_lowercase()).copied());
    let Some(chain) = id.and_then(|id| app.chains.get(&id).cloned()) else {
        return json_response(StatusCode::NOT_FOUND, r#"{"error":"unknown chain"}"#.into());
    };
    let v: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return json_response(StatusCode::OK, err_json(&Value::Null, -32700, "parse error")),
    };
    match v {
        Value::Array(items) => {
            if items.is_empty() {
                return json_response(StatusCode::OK, err_json(&Value::Null, -32600, "empty batch"));
            }
            let mut out = String::from("[");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&one(&app, &chain, item).await);
            }
            out.push(']');
            json_response(StatusCode::OK, out)
        }
        item => json_response(StatusCode::OK, one(&app, &chain, &item).await),
    }
}

fn err_json(id: &Value, code: i64, message: &str) -> String {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}).to_string()
}

fn refusal_json(id: &Value, e: &RpcErr) -> String {
    match &e.data {
        None => err_json(id, e.code, &e.message),
        Some(d) => json!({"jsonrpc": "2.0", "id": id, "error": {"code": e.code, "message": e.message, "data": d}}).to_string(),
    }
}

fn ok_raw(id: &Value, result: &str) -> String {
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{},\"result\":{}}}", id, result)
}

async fn one(app: &Arc<App>, chain: &Arc<Chain>, item: &Value) -> String {
    let id = item.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = item.get("method").and_then(Value::as_str) else {
        return err_json(&id, -32600, "invalid request");
    };
    let params = item.get("params").cloned().unwrap_or(Value::Array(vec![]));
    match method {
        "eth_chainId" => ok_raw(&id, &format!("\"{}\"", hex::quantity(chain.id))),
        "eth_blockNumber" => {
            let h = chain.cov.read().unwrap().head;
            ok_raw(&id, &format!("\"{}\"", hex::quantity(h)))
        }
        "eth_getLogs" => {
            let (t, mut route) = (Instant::now(), Route::Held);
            let out = get_logs(app, chain, &params, &mut route).await;
            // A malformed question is the caller's, and is not counted.
            let end = match &out {
                Ok(_) => Some(route),
                Err(e) if e.code == -32602 => None,
                Err(e) if e.code == -32005 => Some(Route::Refused),
                Err(_) => Some(Route::Failed),
            };
            if let Some(end) = end {
                app.board.count(chain.id, end, t.elapsed());
            }
            match out {
                Ok(body) => ok_raw(&id, &body),
                Err(e) => refusal_json(&id, &e),
            }
        }
        _ => err_json(&id, -32601, "galeed-logs answers eth_getLogs, eth_blockNumber and eth_chainId only"),
    }
}

struct RpcErr {
    code: i64,
    message: String,
    data: Option<Value>,
}

impl From<(i64, String)> for RpcErr {
    fn from((code, message): (i64, String)) -> RpcErr {
        RpcErr { code, message, data: None }
    }
}

async fn get_logs(app: &Arc<App>, chain: &Arc<Chain>, params: &Value, route: &mut Route) -> Result<String, RpcErr> {
    let req = Request::parse(params).map_err(|e| (-32602, e))?;
    if req.matches_nothing() {
        return Ok("[]".into());
    }
    if req.block_hash.is_some() {
        let filter = params.as_array().and_then(|a| a.first()).cloned().unwrap_or(Value::Null);
        *route = Route::Forwarded;
        let logs = Purpose::new("forward").run(forward_one(app, chain, filter)).await?;
        return Ok(Value::Array(logs).to_string());
    }
    let (head, fin) = {
        let c = chain.cov.read().unwrap();
        (c.head, c.final_num)
    };
    let resolve = |b: BlockRef| match b {
        BlockRef::Number(n) => n,
        BlockRef::Latest => head,
        BlockRef::Finalized => fin,
        BlockRef::Earliest => 0,
    };
    let from = resolve(req.from);
    let to = resolve(req.to);
    if from > to {
        return Err((-32602, "invalid block range params".to_string()).into());
    }
    let mut f = Filter {
        addresses: req.addresses.clone(),
        topics: req.topics.clone(),
        from,
        to,
    };

    // Would the index answer this filter once the head reaches `to`?
    let at_head = |f: &Filter| {
        let c = chain.cov.read().unwrap();
        let probe = Filter {
            to: c.head,
            from: f.from.min(c.head),
            ..f.clone()
        };
        c.answers(&probe) || c.mention_entries(&probe).is_some()
    };
    let mut indexed_at_head = at_head(&f);
    if !indexed_at_head {
        // It may name a contract of a class that has not emitted anything yet.
        chain.recognize(&f).await;
        indexed_at_head = at_head(&f);
    }
    if to > head && indexed_at_head {
        let deadline = Instant::now() + TAIL_WAIT;
        loop {
            chain.wake_follow.notify_one();
            tokio::time::sleep(Duration::from_millis(100)).await;
            if chain.cov.read().unwrap().head >= to {
                break;
            }
            if Instant::now() >= deadline {
                return Err((-32000, "header not found".to_string()).into());
            }
        }
    }
    let mut answers = chain.cov.read().unwrap().answers(&f);
    if !answers {
        // Mentions follow every half minute: bring them to the head now, and show any part
        // before an entry's start empty for the tokens asked.
        let entries = chain.cov.read().unwrap().mention_entries(&f);
        if let Some(entries) = entries {
            let behind = {
                let c = chain.cov.read().unwrap();
                entries.iter().any(|(k, _)| c.mentions.get(k).is_some_and(|(_, cov)| *cov < f.to))
            };
            if behind {
                let _ = tokio::time::timeout(MENTION_WAIT, chain.mention_lane()).await;
            }
            if !chain.cov.read().unwrap().answers(&f) {
                let _ = tokio::time::timeout(MENTION_WAIT, Purpose::new("proof").run(chain.prove_empty(&f, &entries))).await;
            }
            answers = chain.cov.read().unwrap().answers(&f);
        }
    }
    if answers {
        let id = chain.id;
        let q = f.clone();
        let out = app
            .store
            .read(move |c| db::query(c, id, &q))
            .await
            .map_err(|e| (-32603, format!("internal error: {e}")))?;
        return match out {
            QueryOut::Rows(rows) => {
                let mut s = String::with_capacity(rows.len() * 600 + 2);
                s.push('[');
                for (i, l) in rows.iter().enumerate() {
                    if i > 0 {
                        s.push(',');
                    }
                    l.write_json(&mut s);
                }
                s.push(']');
                Ok(s)
            }
            QueryOut::TooMany => Err((-32005, format!("query returns more than {} logs, narrow the range", db::ROW_CAP)).into()),
        };
    }
    // Outside the index: forward to the chain's upstreams.
    if f.to - f.from + 1 > FORWARD_SPAN {
        app.forward_refused.fetch_add(1, Ordering::Relaxed);
        // Name the addresses at fault: without them the rest of the filter can be answered.
        let missing: Vec<String> = chain.cov.read().unwrap().not_held(&f).iter().map(|a| hex::encode(a)).collect();
        return Err(RpcErr {
            code: -32005,
            message: format!("logs outside the galeed-logs index are served at most {FORWARD_SPAN} blocks per request"),
            data: (!missing.is_empty()).then(|| json!({"addresses": missing})),
        });
    }
    f.addresses.sort();
    *route = Route::Forwarded;
    let logs = Purpose::new("forward").run(forward_range(app, chain, params, f.from, f.to)).await?;
    Ok(Value::Array(logs).to_string())
}

async fn forward_one(app: &Arc<App>, chain: &Arc<Chain>, filter: Value) -> Result<Vec<Value>, RpcErr> {
    let client = app.client.clone();
    crate::upstream::first_ok(&chain.forward, move |u| {
        let client = client.clone();
        let filter = filter.clone();
        async move { client.raw_logs(&u, filter).await }
    })
    .await
    .map_err(|e| (-32000, format!("upstream: {e}")).into())
}

/// Forward a filter over `[from, to]`, cut to the upstream width, results concatenated. A
/// node's answer counts only once it has reached the last block asked for.
async fn forward_range(app: &Arc<App>, chain: &Arc<Chain>, params: &Value, from: u64, to: u64) -> Result<Vec<Value>, RpcErr> {
    let base = params.as_array().and_then(|a| a.first()).cloned().unwrap_or(Value::Null);
    let mut out = Vec::new();
    let mut at = from;
    let mut calls = 0;
    let mut waited = false;
    while at <= to {
        let mut done = false;
        let mut behind = false;
        let mut errors = Vec::new();
        'ups: for i in chain.forward.order() {
            let u = chain.forward.list[i].clone();
            loop {
                calls += 1;
                if calls > 80 {
                    return Err((-32005, "too many upstream calls for this range, narrow it".to_string()).into());
                }
                let end = to.min(at + u.width() - 1);
                match app.client.reached(&u, end).await {
                    Ok(true) => {}
                    Ok(false) => {
                        behind = true;
                        errors.push(format!("{} has not reached block {end}", u.host));
                        continue 'ups;
                    }
                    Err(e) => {
                        errors.push(e.to_string());
                        continue 'ups;
                    }
                }
                let mut filter = base.clone();
                if let Some(o) = filter.as_object_mut() {
                    o.insert("fromBlock".into(), Value::String(hex::quantity(at)));
                    o.insert("toBlock".into(), Value::String(hex::quantity(end)));
                }
                match app.client.raw_logs(&u, filter).await {
                    Ok(mut logs) => {
                        out.append(&mut logs);
                        if out.len() > db::ROW_CAP {
                            return Err((-32005, format!("query returns more than {} logs, narrow the range", db::ROW_CAP)).into());
                        }
                        chain.forward.settle_on(i);
                        at = end + 1;
                        done = true;
                        break 'ups;
                    }
                    Err(e) => {
                        if let Next::Skip = after_error(&u, &e, end - at + 1) {
                            errors.push(e.to_string());
                            continue 'ups;
                        }
                    }
                }
            }
        }
        if !done {
            // Asked for a block just mined: once the follower has it, so has a node.
            if behind && !waited && head_reaches(chain, to).await {
                waited = true;
                continue;
            }
            return Err((-32000, format!("upstream: {}", errors.join("; "))).into());
        }
    }
    Ok(out)
}

/// Wait for the head to come from below `to` up to it; false when it does not in time, or was
/// there already.
async fn head_reaches(chain: &Chain, to: u64) -> bool {
    let head = || chain.cov.read().unwrap().head;
    if head() >= to {
        return false;
    }
    let deadline = Instant::now() + TAIL_WAIT;
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if head() >= to {
            return true;
        }
    }
    false
}

// ------------------------------------------------------------------ health

async fn health(State(app): State<Arc<App>>) -> Response {
    let mut chains = Vec::new();
    let mut ok = true;
    for (id, c) in &app.chains {
        let (head, fin, nwatch, nmember, nsig, nmention) = {
            let cov = c.cov.read().unwrap();
            (cov.head, cov.final_num, cov.watch.len(), cov.members.len(), cov.sigs.len(), cov.mentions.len())
        };
        let st = c.status.lock().unwrap().clone();
        let behind = c.behind_seconds();
        if st.halted.is_some() || behind > app.lag_alarm {
            ok = false;
        }
        chains.push(json!({
            "chain": id,
            "head": head,
            "upstream_head": st.upstream_head,
            "behind_seconds": behind,
            "finalized": fin,
            "checked": c.checked.load(Ordering::Relaxed),
            "upstream": c.main.current().host,
            "upstreams": c.main.list.iter().enumerate().map(|(i, u)| json!({"host": u.host, "head": st.upstream_heads.get(i).copied().flatten(), "standby": u.standby, "resting_seconds": u.rest.left().map(|d| d.as_secs())})).collect::<Vec<_>>(),
            "contracts": nwatch,
            "members": nmember,
            "signatures": nsig,
            "mentions": nmention,
            "backfilling": st.lagging_entries,
            "last_error": st.last_error,
            "halted": st.halted,
        }));
    }
    let body = json!({
        "ok": ok,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": app.started.elapsed().as_secs(),
        "chains": chains,
    });
    json_response(if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, body.to_string())
}

// ------------------------------------------------------------------ admin

#[derive(Deserialize)]
struct ChainQ {
    chain: u64,
}

async fn admin_list(State(app): State<Arc<App>>, Query(q): Query<ChainQ>) -> Response {
    let Some(c) = app.chains.get(&q.chain).cloned() else {
        return json_response(StatusCode::NOT_FOUND, r#"{"error":"unknown chain"}"#.into());
    };
    let id = q.chain;
    let rows = app
        .store
        .read(move |c| Ok((db::load_watch(c, id)?, db::load_sigs(c, id)?, db::load_mentions(c, id)?, db::count_logs(c, id)?)))
        .await;
    match rows {
        Ok((watch, sigs, mentions, n)) => {
            let head = c.cov.read().unwrap().head;
            let body = json!({
                "chain": id,
                "head": head,
                "logs": n,
                "contracts": watch.iter().map(|w| json!({"address": hex::encode(&w.address), "label": w.label, "origin": w.origin, "from": w.from_block, "covered_to": w.covered_to})).collect::<Vec<_>>(),
                "signatures": sigs.iter().map(|s| json!({"topic0": hex::encode(&s.topic0), "signature": s.label, "covered_to": s.covered_to})).collect::<Vec<_>>(),
                "mentions": mentions.iter().map(|m| json!({"rule": m.label, "topic0": hex::encode(&m.topic0), "topic": m.pos, "address": hex::encode(&m.address), "from": m.from_block, "covered_to": m.covered_to, "until": m.until})).collect::<Vec<_>>(),
            });
            json_response(StatusCode::OK, body.to_string())
        }
        Err(e) => json_response(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()}).to_string()),
    }
}

#[derive(Deserialize)]
struct AddReq {
    chain: u64,
    address: Option<String>,
    from: Option<u64>,
    label: Option<String>,
    signature: Option<String>,
}

async fn admin_add(State(app): State<Arc<App>>, Json(r): Json<AddReq>) -> Response {
    let Some(c) = app.chains.get(&r.chain).cloned() else {
        return json_response(StatusCode::NOT_FOUND, r#"{"error":"unknown chain"}"#.into());
    };
    let res = match (&r.address, &r.signature) {
        (Some(a), None) => match hex::fixed::<20>(a) {
            Some(addr) => {
                c.add_address(addr, r.from.unwrap_or(0), r.label.clone().unwrap_or_else(|| "admin".into()))
                    .await
            }
            None => return json_response(StatusCode::BAD_REQUEST, r#"{"error":"bad address"}"#.into()),
        },
        (None, Some(s)) => c.add_signature(s.clone()).await,
        _ => return json_response(StatusCode::BAD_REQUEST, r#"{"error":"give address (with from) or signature"}"#.into()),
    };
    match res {
        Ok(added) => json_response(StatusCode::OK, json!({"added": added}).to_string()),
        Err(e) => json_response(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()}).to_string()),
    }
}

#[derive(Deserialize)]
struct DaysQ {
    days: Option<u32>,
}

/// The calls made to each upstream, by UTC day, chain, purpose and method; `?days=` counts
/// today (default 1). At most a minute behind.
async fn admin_calls(State(app): State<Arc<App>>, Query(q): Query<DaysQ>) -> Response {
    let since = db::now() / 86_400 - i64::from(q.days.unwrap_or(1).max(1)) + 1;
    match app.store.read(move |c| db::load_calls(c, since)).await {
        Ok(rows) => {
            let rows: Vec<Value> = rows
                .iter()
                .map(|r| json!({"day": r.day, "chain": r.chain, "upstream": r.upstream, "purpose": r.purpose, "method": r.method, "calls": r.calls, "limited": r.limited}))
                .collect();
            json_response(StatusCode::OK, json!({"calls": rows}).to_string())
        }
        Err(e) => json_response(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()}).to_string()),
    }
}

async fn admin_backup(State(app): State<Arc<App>>) -> Response {
    let Some(b) = app.backup.clone() else {
        return json_response(StatusCode::BAD_REQUEST, r#"{"error":"no [backup] configured"}"#.into());
    };
    match b.run().await {
        Ok(name) => json_response(StatusCode::OK, json!({"snapshot": name}).to_string()),
        Err(e) => json_response(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()}).to_string()),
    }
}

/// Show the query plan for a filter (to check index use).
async fn admin_explain(State(app): State<Arc<App>>, Json(v): Json<Value>) -> Response {
    let chain = v.get("chain").and_then(Value::as_u64).unwrap_or(0);
    let params = json!([v.get("filter").cloned().unwrap_or(Value::Null)]);
    let req = match Request::parse(&params) {
        Ok(r) => r,
        Err(e) => return json_response(StatusCode::BAD_REQUEST, json!({"error": e}).to_string()),
    };
    let n = |b: BlockRef| if let BlockRef::Number(n) = b { n } else { 0 };
    let f = Filter {
        addresses: req.addresses,
        topics: req.topics,
        from: n(req.from),
        to: n(req.to),
    };
    let plan = app.store.read(move |c| db::explain(c, chain, &f)).await;
    match plan {
        Ok(p) => json_response(StatusCode::OK, json!({"plan": p}).to_string()),
        Err(e) => json_response(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()}).to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_carries_its_data_only_when_it_has_some() {
        let mut e = RpcErr::from((-32005, "too wide".to_string()));
        assert_eq!(
            refusal_json(&json!(7), &e),
            r#"{"error":{"code":-32005,"message":"too wide"},"id":7,"jsonrpc":"2.0"}"#
        );
        e.data = Some(json!({"addresses": ["0x01"]}));
        assert_eq!(
            refusal_json(&json!(7), &e),
            r#"{"error":{"code":-32005,"data":{"addresses":["0x01"]},"message":"too wide"},"id":7,"jsonrpc":"2.0"}"#
        );
    }

    /// A node at the returned head that answers a log query past it with what it has, and
    /// holds one log, in block 95. The second counter is its log calls.
    async fn silent_node(head: u64) -> (Arc<AtomicU64>, Arc<AtomicU64>, crate::config::UpstreamConfig) {
        let (at, asked) = (Arc::new(AtomicU64::new(head)), Arc::new(AtomicU64::new(0)));
        let (h, n) = (at.clone(), asked.clone());
        let app = Router::new().fallback(move |q: Json<Value>| {
            let (h, n) = (h.clone(), n.clone());
            async move {
                let head = h.load(Ordering::Relaxed);
                Json(match q["method"].as_str().unwrap() {
                    "eth_blockNumber" => json!({"jsonrpc": "2.0", "id": 1, "result": hex::quantity(head)}),
                    "eth_getBlockByNumber" => {
                        let hash = format!("0x{head:064x}");
                        json!({"jsonrpc": "2.0", "id": 1, "result": {"number": hex::quantity(head), "hash": hash, "parentHash": hash, "timestamp": "0x1"}})
                    }
                    "eth_getLogs" => {
                        n.fetch_add(1, Ordering::Relaxed);
                        let b = |k: &str| hex::parse_quantity(q["params"][0][k].as_str().unwrap()).unwrap();
                        let has = b("fromBlock") <= 95 && 95 <= b("toBlock").min(head);
                        json!({"jsonrpc": "2.0", "id": 1, "result": if has { vec![json!({"blockNumber": "0x5f"})] } else { vec![] }})
                    }
                    m => panic!("{m}"),
                })
            }
        });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        (at, asked, crate::config::UpstreamConfig::Url(url))
    }

    #[tokio::test]
    async fn a_node_behind_the_blocks_asked_does_not_answer_for_them() {
        let dir = std::env::temp_dir().join(format!("galeed-logs-behind-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("t.db"), 1).unwrap();
        let (late, late_asked, a) = silent_node(90).await;
        let (_, _, b) = silent_node(100).await;
        let cfg = crate::config::ChainConfig {
            id: 1,
            upstreams: vec![a, b],
            archive: vec![],
            forward: vec![],
            poll_ms: None,
            start_block: Some(1),
            names: vec![],
        };
        let rules = crate::config::ChainRules {
            contracts: vec![],
            events: vec![],
            classes: vec![],
            mentions: vec![],
            start_block: Some(1),
        };
        let alarms = Arc::new(crate::alarm::Alarms::new(None, "t".into()));
        let chain = Chain::open(&cfg, rules, store.clone(), Client::new(), alarms).await.unwrap();
        chain.cov.write().unwrap().head = 100;
        let app = Arc::new(App {
            chains: BTreeMap::new(),
            store,
            client: Client::new(),
            tokens: vec![],
            started: Instant::now(),
            lag_alarm: 60,
            forward_refused: AtomicU64::new(0),
            backup: None,
            names: BTreeMap::new(),
            board: Board::default(),
        });
        let ask = |to: u64| {
            let (app, chain) = (app.clone(), chain.clone());
            async move { forward_range(&app, &chain, &json!([{}]), 80, to).await.map(|v| v.len()).map_err(|e| e.message) }
        };
        // Only the second node has block 95: the first is passed over, not believed.
        assert_eq!(ask(98).await, Ok(1));
        assert_eq!(late_asked.load(Ordering::Relaxed), 0);
        // For blocks it has, the first answers.
        chain.forward.settle_on(0);
        assert_eq!(ask(88).await, Ok(0));
        assert_eq!(late_asked.load(Ordering::Relaxed), 1);
        // No node has block 105, nor does the follower reach it: an error, never an empty answer.
        chain.cov.write().unwrap().head = 105;
        assert!(ask(105).await.unwrap_err().contains("has not reached block 105"));
        // A block just mined is waited for.
        chain.cov.write().unwrap().head = 100;
        let mined = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            late.store(105, Ordering::Relaxed);
            chain.cov.write().unwrap().head = 105;
        };
        assert_eq!(tokio::join!(ask(105), mined).0, Ok(1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_page_of_any_origin_reads_the_public_interface_and_not_the_admin_one() {
        const CORS: [&str; 5] = ["allow-origin", "allow-methods", "allow-headers", "max-age", "allow-credentials"];
        let dir = std::env::temp_dir().join(format!("galeed-logs-origin-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("t.db"), 1).unwrap();
        let serve_on = |r: Router| async move {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(l, r).await.unwrap() });
            url
        };
        let http = reqwest::Client::new();
        for tokens in [vec![], vec!["t".to_string()]] {
            let app = Arc::new(App {
                chains: BTreeMap::new(),
                store: store.clone(),
                client: Client::new(),
                tokens,
                started: Instant::now(),
                lag_alarm: 60,
                forward_refused: AtomicU64::new(0),
                backup: None,
                names: BTreeMap::new(),
                board: Board::default(),
            });
            let public = serve_on(public_router(app.clone())).await;
            let admin = serve_on(admin_router(app)).await;
            let ask = |method: reqwest::Method, url: String| {
                let http = http.clone();
                async move {
                    let r = http.request(method, url).header("origin", "null").body("[]").send().await.unwrap();
                    let h = CORS.map(|n| {
                        let all: Vec<_> = r.headers().get_all(format!("access-control-{n}")).iter().collect();
                        all.iter().map(|v| v.to_str().unwrap()).collect::<Vec<_>>().join("|")
                    });
                    (r.status().as_u16(), h)
                }
            };
            for path in ["/base", "/t/base"] {
                let (status, h) = ask(reqwest::Method::OPTIONS, format!("{public}{path}")).await;
                assert_eq!((status, h), (204, ["*", "POST, OPTIONS", "content-type", "86400", ""].map(String::from)));
            }
            // An unknown chain, a wrong method and an unknown path are refused, readably.
            let refused = [
                (reqwest::Method::POST, "/none", 404),
                (reqwest::Method::GET, "/base", 405),
                (reqwest::Method::POST, "/a/b/c", 404),
            ];
            for (method, path, want) in refused {
                let (status, h) = ask(method, format!("{public}{path}")).await;
                assert_eq!((status, h), (want, ["*", "", "", "", ""].map(String::from)), "{path}");
            }
            // The status page and its parts load; the figures come once the first round has read them.
            for (path, kind) in [
                ("/", "text/html"),
                ("/page.css", "text/css"),
                ("/page.js", "text/javascript"),
                ("/mono-bold.woff2", "font/woff2"),
            ] {
                let r = http.get(format!("{public}{path}")).send().await.unwrap();
                assert_eq!(r.status().as_u16(), 200, "{path}");
                assert!(r.headers()["content-type"].to_str().unwrap().starts_with(kind), "{path}");
                assert_eq!(r.headers().contains_key("content-security-policy"), path == "/");
            }
            assert_eq!(http.get(format!("{public}/status")).send().await.unwrap().status().as_u16(), 503);
            for method in [reqwest::Method::GET, reqwest::Method::OPTIONS] {
                let (_, h) = ask(method, format!("{admin}/admin/calls")).await;
                assert_eq!(h, [""; 5].map(String::from));
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
