//! The status page and what it shows: health samples, query counts, and the figures read
//! from the store. Everything here is a total over a chain; nothing names who asked, or
//! counts by the contract or key a log came from.

use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex, RwLock};
use std::time::Duration;

use crate::db::{self, Sample, Served};
use crate::hex;
use crate::rpc::{App, FORWARD_SPAN};

/// Seconds between two looks at each chain.
const LOOK: i64 = 10;
/// Seconds one stored sample covers.
const SPAN: i64 = 300;
/// Looks a full sample holds, and how many it may miss (a restart) and still count as full.
const FULL: u64 = (SPAN / LOOK) as u64;
const SLACK: u64 = 3;
const HOUR: i64 = 3600;
const DAY: i64 = 86_400;
/// Cells the page draws for the last day (15 minutes each) and for the last days.
const DAY_CELL: i64 = 900;
const DAYS: i64 = 30;
/// Slices of time a chain's stored logs are drawn in.
const BINS: usize = 120;
/// Rounds of the minute between two counts of the stored logs.
const RECOUNT: u64 = 10;
/// Upper bounds of the speed slots, in milliseconds.
const SLOTS: [u64; 14] = [1, 2, 3, 5, 10, 20, 30, 50, 100, 200, 500, 1000, 3000, 10_000];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Held,
    Forwarded,
    Refused,
    Failed,
}

#[derive(Default)]
struct Pending {
    samples: BTreeMap<(u64, i64), Sample>,
    served: BTreeMap<(u64, i64), Served>,
    speed: BTreeMap<(i64, u32), u64>,
}

#[derive(Default)]
struct Strata {
    secs: u64,
    bins: Vec<u64>,
    first: Option<u64>,
    last: Option<u64>,
}

#[derive(Default)]
pub struct Board {
    pending: Mutex<Pending>,
    body: RwLock<Arc<str>>,
}

impl Board {
    /// Count one log query by how it ended.
    pub fn count(&self, chain: u64, route: Route, took: Duration) {
        let at = db::now() / HOUR * HOUR;
        let mut p = self.pending.lock().unwrap();
        let s = p.served.entry((chain, at)).or_default();
        match route {
            Route::Held => {
                s.held += 1;
                let ms = took.as_millis() as u64;
                let slot = SLOTS.iter().position(|top| ms < *top).unwrap_or(SLOTS.len()) as u32;
                *p.speed.entry((at, slot)).or_default() += 1;
            }
            Route::Forwarded => s.forwarded += 1,
            Route::Refused => s.refused += 1,
            Route::Failed => s.failed += 1,
        }
    }

    fn look(&self, app: &App) {
        let at = db::now() / SPAN * SPAN;
        let mut p = self.pending.lock().unwrap();
        for (id, c) in &app.chains {
            let behind = c.behind_seconds();
            let bad = c.status.lock().unwrap().halted.is_some() || behind > app.lag_alarm;
            let s = p.samples.entry((*id, at)).or_default();
            s.n += 1;
            s.bad += bad as u64;
            s.late += (behind > 0) as u64;
            s.worst = s.worst.max(behind);
        }
    }
}

/// Store what was counted since the last time. What cannot be written is counted again later.
pub async fn flush(app: &Arc<App>) {
    let p = Arc::new(std::mem::take(&mut *app.board.pending.lock().unwrap()));
    let w = p.clone();
    let out = app
        .store
        .write(move |c| {
            let tx = c.transaction()?;
            db::add_samples(&tx, &w.samples)?;
            db::add_served(&tx, &w.served, &w.speed)?;
            Ok(tx.commit()?)
        })
        .await;
    if let Err(e) = out {
        tracing::warn!("storing the service record: {e:#}");
        let mut now = app.board.pending.lock().unwrap();
        for (k, s) in &p.samples {
            let t = now.samples.entry(*k).or_default();
            *t = Sample {
                n: t.n + s.n,
                bad: t.bad + s.bad,
                late: t.late + s.late,
                worst: t.worst.max(s.worst),
            };
        }
        for (k, s) in &p.served {
            let t = now.served.entry(*k).or_default();
            *t = Served {
                held: t.held + s.held,
                forwarded: t.forwarded + s.forwarded,
                refused: t.refused + s.refused,
                failed: t.failed + s.failed,
            };
        }
        for (k, n) in &p.speed {
            *now.speed.entry(*k).or_default() += n;
        }
    }
}

/// Look at every chain each ten seconds; each minute store the counts and renew the figures.
pub async fn keep(app: Arc<App>) {
    let mut strata: BTreeMap<u64, Strata> = BTreeMap::new();
    let mut tick = tokio::time::interval(Duration::from_secs(LOOK as u64));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut looks = 0u64;
    loop {
        tick.tick().await;
        app.board.look(&app);
        let n = looks;
        looks += 1;
        if n % 6 != 0 {
            continue;
        }
        flush(&app).await;
        match figures(&app, &mut strata, (n / 6) % RECOUNT == 0).await {
            Ok(v) => *app.board.body.write().unwrap() = v.to_string().into(),
            Err(e) => tracing::warn!("status figures: {e:#}"),
        }
    }
}

async fn figures(app: &Arc<App>, strata: &mut BTreeMap<u64, Strata>, recount: bool) -> anyhow::Result<Value> {
    let now = db::now();
    let today = now / DAY * DAY;
    let since = today - (DAYS - 1) * DAY;
    let samples = app.store.read(move |c| db::load_samples(c, since)).await?;
    let mut by_chain: BTreeMap<u64, BTreeMap<i64, Sample>> = BTreeMap::new();
    for (id, at, s) in samples {
        by_chain.entry(id).or_default().insert(at, s);
    }
    let from_hour = now / HOUR * HOUR - 23 * HOUR;
    let (hours, slots) = app.store.read(move |c| db::load_served(c, from_hour)).await?;

    let mut chains = Vec::new();
    let mut outages = Vec::new();
    for (id, c) in &app.chains {
        let (id, head) = (*id, c.cov.read().unwrap().head);
        let start = c.cov.read().unwrap().start_block;
        let known = strata.entry(id).or_default();
        if let Some((a, b)) = app.store.read(move |c| db::log_ends(c, id)).await? {
            (known.first, known.last) = (Some(a), Some(b));
        }
        if let (true, Some(first)) = (recount || known.bins.is_empty(), known.first) {
            let secs = (now as u64).saturating_sub(first) / BINS as u64 + 1;
            known.bins = app.store.read(move |c| db::logs_over_time(c, id, (start, head), first, secs, BINS)).await?;
            known.secs = secs;
        }
        let empty = BTreeMap::new();
        let looks = by_chain.get(&id).unwrap_or(&empty);
        outages.extend(gaps(looks, now).into_iter().map(|g| json!({"chain": id, "from": g.0, "to": g.1, "down": g.2})));
        let r = c.rules.read().unwrap();
        chains.push(json!({
            "chain": id,
            "name": app.names.iter().find(|(_, n)| **n == id).map(|(n, _)| n),
            "start": start,
            "logs": known.bins.iter().sum::<u64>(),
            "first_log": known.first,
            "last_log": known.last,
            "slice": known.secs,
            "slices": known.bins,
            "contracts": r.contracts.iter().map(|k| json!({"name": k.name, "address": checksummed(&k.address), "from": k.deploy})).collect::<Vec<_>>(),
            "events": r.events.iter().map(|e| &e.signature).collect::<Vec<_>>(),
            "classes": r.classes.iter().map(|k| &k.name).collect::<Vec<_>>(),
            "mentions": r.mentions.iter().map(|m| json!({"signature": m.signature, "class": m.class})).collect::<Vec<_>>(),
            "day": cells(looks, now / DAY_CELL * DAY_CELL - 95 * DAY_CELL, DAY_CELL, 96, now),
            "days": cells(looks, since, DAY, DAYS, now),
        }));
    }
    outages.sort_by_key(|o| std::cmp::Reverse(o["from"].as_i64()));
    outages.truncate(20);
    Ok(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "at": now,
        "started": now - app.started.elapsed().as_secs() as i64,
        "open": app.tokens.is_empty(),
        "lag": app.lag_alarm,
        "rows": db::ROW_CAP,
        "forward_blocks": FORWARD_SPAN,
        "record_from": by_chain.values().filter_map(|m| m.keys().next()).min(),
        "chains": chains,
        "outages": outages,
        "queries": {
            "from": from_hour,
            "hours": (0..24).map(|h| hours.get(&(from_hour + h * HOUR)).map(|s| json!([s.held, s.forwarded, s.refused, s.failed]))).collect::<Vec<_>>(),
            "ms": {"half": within(&slots, 50), "most": within(&slots, 95)},
        },
    }))
}

/// The address with the letter case of its checksum (EIP-55).
fn checksummed(address: &[u8; 20]) -> String {
    let plain = hex::encode(address);
    let sum = hex::encode(&hex::topic0_of(&plain[2..]));
    let cased = |(a, h): (char, char)| if h >= '8' { a.to_ascii_uppercase() } else { a };
    "0x".chars().chain(plain[2..].chars().zip(sum[2..].chars()).map(cased)).collect()
}

/// Looks one sample span should hold, and how many of them found the chain in order. The span
/// still running and the first one ever count by the looks they hold.
fn share(at: i64, s: Option<&Sample>, first: i64, now: i64) -> (u64, u64) {
    let n = s.map_or(0, |s| s.n);
    let whole = if at == first || at + SPAN > now || n + SLACK >= FULL { n } else { FULL };
    (whole, n - s.map_or(0, |s| s.bad).min(n))
}

/// The record cut into `count` cells of `width` seconds from `from`: per cell the share of looks
/// in order, in thousandths, and the most seconds behind; null where nothing was recorded yet.
fn cells(looks: &BTreeMap<i64, Sample>, from: i64, width: i64, count: i64, now: i64) -> Vec<Value> {
    let Some(first) = looks.keys().next().copied() else {
        return vec![Value::Null; count as usize];
    };
    (0..count)
        .map(|i| {
            let (a, b) = (from + i * width, (from + (i + 1) * width).min(now + 1));
            let (mut whole, mut good, mut worst) = (0, 0, 0);
            let mut at = a.max(first);
            while at < b {
                let s = looks.get(&at);
                let (w, g) = share(at, s, first, now);
                (whole, good, worst) = (whole + w, good + g, worst.max(s.map_or(0, |s| s.worst)));
                at += SPAN;
            }
            if whole == 0 {
                return Value::Null;
            }
            json!([good * 1000 / whole, worst])
        })
        .collect()
}

/// Stretches in which the chain was not in order, as (from, to, the service itself was down).
fn gaps(looks: &BTreeMap<i64, Sample>, now: i64) -> Vec<(i64, i64, bool)> {
    let mut out: Vec<(i64, i64, bool)> = Vec::new();
    let Some(first) = looks.keys().next().copied() else {
        return out;
    };
    let mut at = first;
    while at <= now {
        let s = looks.get(&at);
        let (whole, good) = share(at, s, first, now);
        // The span under way has nothing stored during its first minute.
        let running = at + SPAN > now;
        if good < whole {
            let down = s.map_or(true, |s| s.bad == 0);
            match out.last_mut() {
                Some(g) if g.1 == at && g.2 == down => g.1 = (at + SPAN).min(now),
                _ => out.push((at, (at + SPAN).min(now), down)),
            }
        }
        if running {
            break;
        }
        at += SPAN;
    }
    out
}

/// The slot bound under which `percent` of the answers fell, in milliseconds.
fn within(slots: &BTreeMap<u32, u64>, percent: u64) -> Option<u64> {
    let all: u64 = slots.values().sum();
    let mut seen = 0;
    for (slot, n) in slots {
        seen += n;
        if seen * 100 >= all * percent {
            return Some(SLOTS.get(*slot as usize).copied().unwrap_or(*SLOTS.last().unwrap()));
        }
    }
    None
}

// ------------------------------------------------------------------ the page

const CSS: &str = include_str!("../web/page.css");
const JS: &str = include_str!("../web/page.js");
const FONT: &[u8] = include_bytes!("../web/mono-bold.woff2");
/// The page names its parts by their content, so a browser may keep each for good.
static HTML: LazyLock<String> = LazyLock::new(|| {
    let mark = |s: &str| hex::encode(&hex::topic0_of(s))[2..12].to_string();
    include_str!("../web/index.html")
        .replace("page.css", &format!("page.css?v={}", mark(CSS)))
        .replace("page.js", &format!("page.js?v={}", mark(JS)))
});

const POLICY: &str = "default-src 'none'; style-src 'self'; script-src 'self'; font-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
const KEEP: &str = "public, max-age=31536000, immutable";

fn part(kind: &'static str, cache: &'static str, body: impl IntoResponse) -> Response {
    let mut r = body.into_response();
    let h: &mut HeaderMap = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    r
}

pub async fn page() -> Response {
    let mut r = part("text/html; charset=utf-8", "no-cache", HTML.as_str());
    r.headers_mut().insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(POLICY));
    r.headers_mut().insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    r
}

pub async fn css() -> Response {
    part("text/css; charset=utf-8", KEEP, CSS)
}

pub async fn js() -> Response {
    part("text/javascript; charset=utf-8", KEEP, JS)
}

pub async fn font() -> Response {
    part("font/woff2", KEEP, FONT)
}

pub async fn status(app: Arc<App>) -> Response {
    let body = app.board.body.read().unwrap().clone();
    if body.is_empty() {
        let mut r = part("application/json", "no-store", r#"{"error":"starting"}"#);
        *r.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        return r;
    }
    part("application/json", "public, max-age=20", body.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: i64 = 1_800_000_000;

    fn full() -> Sample {
        Sample { n: FULL, ..Default::default() }
    }

    fn record(spans: &[Option<Sample>]) -> BTreeMap<i64, Sample> {
        spans.iter().enumerate().filter_map(|(i, s)| s.map(|s| (T + i as i64 * SPAN, s))).collect()
    }

    #[test]
    fn a_record_without_faults_is_whole_whatever_its_first_and_last_span_hold() {
        let short = Sample { n: 4, ..Default::default() };
        let restarted = Sample {
            n: FULL - SLACK,
            ..Default::default()
        };
        let r = record(&[Some(short), Some(full()), Some(restarted), Some(short)]);
        let now = T + 3 * SPAN + 45;
        assert_eq!(cells(&r, T, 2 * SPAN, 3, now), [json!([1000, 0]), json!([1000, 0]), Value::Null]);
        assert!(gaps(&r, now).is_empty());
        // A span that has only begun has nothing stored yet, and that is no fault.
        assert!(gaps(&record(&[Some(full())]), T + SPAN + 5).is_empty());
    }

    #[test]
    fn a_missing_span_is_the_service_down_and_a_bad_one_the_chain_behind() {
        let late = Sample {
            n: FULL,
            bad: FULL / 2,
            late: FULL,
            worst: 200,
        };
        let r = record(&[Some(full()), None, None, Some(full()), Some(late), Some(full())]);
        let now = T + 6 * SPAN - 1;
        assert_eq!(gaps(&r, now), [(T + SPAN, T + 3 * SPAN, true), (T + 4 * SPAN, T + 5 * SPAN, false)]);
        assert_eq!(
            cells(&r, T - 2 * SPAN, 2 * SPAN, 4, now),
            [Value::Null, json!([500, 0]), json!([500, 0]), json!([750, 200])]
        );
    }

    #[test]
    fn addresses_carry_their_checksum() {
        let known = "0x5dA2894FC5260832330305f50F948401b3C904d8";
        assert_eq!(checksummed(&hex::fixed(known).unwrap()), known);
    }

    #[test]
    fn no_record_draws_nothing() {
        assert_eq!(cells(&BTreeMap::new(), T, SPAN, 2, T), [Value::Null, Value::Null]);
        assert!(gaps(&BTreeMap::new(), T).is_empty());
        assert_eq!(within(&BTreeMap::new(), 50), None);
    }

    #[test]
    fn speeds_are_read_from_their_slots() {
        let slots = BTreeMap::from([(1, 50), (4, 45), (14, 5)]);
        assert_eq!((within(&slots, 50), within(&slots, 95), within(&slots, 96)), (Some(2), Some(10), Some(10_000)));
    }

    #[test]
    fn the_page_names_its_parts_by_content() {
        assert!(HTML.contains("page.css?v=") && HTML.contains("page.js?v="));
        assert!(!HTML.contains("<script>") && !HTML.contains("<style"), "the policy lets no inline part run");
    }
}
