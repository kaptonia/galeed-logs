//! SQLite storage. One writer connection, a small pool of readers, WAL mode.
//!
//! Every query names its index with `INDEXED BY`: without statistics SQLite's planner
//! picks the primary key for this table and scans it whole.

use anyhow::{Context, Result};
use rusqlite::{params, params_from_iter, Connection, OpenFlags, OptionalExtension};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

use crate::log::{Filter, Log};
use crate::upstream::{Keys, TallyKey};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS chain (
  chain_id    INTEGER PRIMARY KEY,
  start_block INTEGER NOT NULL,
  head_num    INTEGER NOT NULL,
  head_hash   BLOB    NOT NULL,
  final_num   INTEGER NOT NULL,
  final_hash  BLOB    NOT NULL,
  updated_at  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS watch (
  chain_id    INTEGER NOT NULL,
  address     BLOB    NOT NULL,
  from_block  INTEGER NOT NULL,
  covered_to  INTEGER NOT NULL,
  origin      TEXT    NOT NULL,
  label       TEXT    NOT NULL,
  added_at    INTEGER NOT NULL,
  PRIMARY KEY (chain_id, address)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS sig (
  chain_id    INTEGER NOT NULL,
  topic0      BLOB    NOT NULL,
  label       TEXT    NOT NULL,
  covered_to  INTEGER NOT NULL,
  PRIMARY KEY (chain_id, topic0)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS mention (
  chain_id    INTEGER NOT NULL,
  topic0      BLOB    NOT NULL,
  pos         INTEGER NOT NULL,
  address     BLOB    NOT NULL,
  from_block  INTEGER NOT NULL,
  covered_to  INTEGER NOT NULL,
  label       TEXT    NOT NULL,
  until       INTEGER,
  PRIMARY KEY (chain_id, topic0, pos, address)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS emitter (
  chain_id    INTEGER NOT NULL,
  address     BLOB    NOT NULL,
  code_hash   BLOB    NOT NULL,
  first_block INTEGER NOT NULL,
  PRIMARY KEY (chain_id, address)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS log (
  chain_id   INTEGER NOT NULL,
  block_num  INTEGER NOT NULL,
  log_index  INTEGER NOT NULL,
  block_hash BLOB    NOT NULL,
  block_ts   INTEGER,
  tx_hash    BLOB    NOT NULL,
  tx_index   INTEGER NOT NULL,
  address    BLOB    NOT NULL,
  ntopics    INTEGER NOT NULL,
  topic0 BLOB, topic1 BLOB, topic2 BLOB, topic3 BLOB,
  data       BLOB    NOT NULL,
  PRIMARY KEY (chain_id, block_num, log_index)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS log_a   ON log (chain_id, address, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_at0 ON log (chain_id, address, topic0, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_at1 ON log (chain_id, address, topic0, topic1, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_at2 ON log (chain_id, address, topic0, topic2, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_s0  ON log (chain_id, topic0, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_s1  ON log (chain_id, topic0, topic1, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_s2  ON log (chain_id, topic0, topic2, block_num, log_index);
CREATE INDEX IF NOT EXISTS log_s3  ON log (chain_id, topic0, topic3, block_num, log_index);
CREATE TABLE IF NOT EXISTS checked (
  chain_id    INTEGER PRIMARY KEY,
  to_block    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS spent (
  chain_id    INTEGER NOT NULL,
  host        TEXT    NOT NULL,
  day         INTEGER NOT NULL,
  calls       INTEGER NOT NULL,
  PRIMARY KEY (chain_id, host)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS calls (
  chain_id    INTEGER NOT NULL,
  day         INTEGER NOT NULL,
  upstream    TEXT    NOT NULL,
  purpose     TEXT    NOT NULL,
  method      TEXT    NOT NULL,
  calls       INTEGER NOT NULL,
  limited     INTEGER NOT NULL,
  PRIMARY KEY (chain_id, day, upstream, purpose, method)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS sample (
  chain_id    INTEGER NOT NULL,
  at          INTEGER NOT NULL,
  n           INTEGER NOT NULL,
  bad         INTEGER NOT NULL,
  late        INTEGER NOT NULL,
  worst       INTEGER NOT NULL,
  PRIMARY KEY (chain_id, at)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS served (
  chain_id    INTEGER NOT NULL,
  at          INTEGER NOT NULL,
  held        INTEGER NOT NULL,
  forwarded   INTEGER NOT NULL,
  refused     INTEGER NOT NULL,
  failed      INTEGER NOT NULL,
  PRIMARY KEY (chain_id, at)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS speed (
  at          INTEGER NOT NULL,
  slot        INTEGER NOT NULL,
  n           INTEGER NOT NULL,
  PRIMARY KEY (at, slot)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS audit (at INTEGER, chain_id INTEGER, kind TEXT, detail TEXT);
"#;

/// Columns added after a table was first created.
fn migrate(c: &Connection) -> Result<()> {
    let has_until: bool = c.query_row("SELECT count(*) FROM pragma_table_info('mention') WHERE name = 'until'", [], |r| {
        r.get::<_, i64>(0)
    })? > 0;
    if !has_until {
        c.execute("ALTER TABLE mention ADD COLUMN until INTEGER", [])?;
    }
    Ok(())
}

pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct ChainRow {
    pub start_block: u64,
    pub head_num: u64,
    pub head_hash: [u8; 32],
    pub final_num: u64,
    pub final_hash: [u8; 32],
    /// When the row was last written, Unix seconds.
    pub updated_at: u64,
}

#[derive(Debug, Clone)]
pub struct WatchRow {
    pub address: [u8; 20],
    pub from_block: u64,
    pub covered_to: u64,
    pub origin: String,
    pub label: String,
}

#[derive(Debug, Clone)]
pub struct SigRow {
    pub topic0: [u8; 32],
    pub label: String,
    pub covered_to: u64,
}

#[derive(Debug, Clone)]
pub struct MentionRow {
    pub topic0: [u8; 32],
    pub pos: u8,
    pub address: [u8; 20],
    pub from_block: u64,
    pub covered_to: u64,
    pub label: String,
    /// The block whose event ended this entry; nothing after it is kept.
    pub until: Option<u64>,
}

pub struct Store {
    writer: Mutex<Connection>,
    readers: Mutex<Vec<Connection>>,
    reader_slots: Semaphore,
}

fn arr<const N: usize>(v: Vec<u8>) -> [u8; N] {
    let mut out = [0u8; N];
    let n = v.len().min(N);
    out[..n].copy_from_slice(&v[..n]);
    out
}

fn tune(c: &Connection) -> Result<()> {
    c.busy_timeout(std::time::Duration::from_secs(30))?;
    c.pragma_update(None, "journal_mode", "WAL")?;
    c.pragma_update(None, "synchronous", "NORMAL")?;
    c.pragma_update(None, "temp_store", "MEMORY")?;
    c.pragma_update(None, "cache_size", -65536)?;
    Ok(())
}

impl Store {
    pub fn open(path: &Path, readers: usize) -> Result<Arc<Store>> {
        let w = Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        tune(&w)?;
        w.execute_batch(SCHEMA)?;
        migrate(&w)?;
        let mut rs = Vec::with_capacity(readers);
        for _ in 0..readers {
            let r = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
            r.busy_timeout(std::time::Duration::from_secs(30))?;
            r.pragma_update(None, "cache_size", -32768)?;
            rs.push(r);
        }
        Ok(Arc::new(Store {
            writer: Mutex::new(w),
            readers: Mutex::new(rs),
            reader_slots: Semaphore::new(readers),
        }))
    }

    /// Run `f` on the writer connection on a blocking thread.
    pub async fn write<T: Send + 'static>(self: &Arc<Self>, f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static) -> Result<T> {
        let me = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut c = me.writer.lock().unwrap_or_else(|e| e.into_inner());
            f(&mut c)
        })
        .await?
    }

    /// Run `f` on a reader connection on a blocking thread.
    pub async fn read<T: Send + 'static>(self: &Arc<Self>, f: impl FnOnce(&Connection) -> Result<T> + Send + 'static) -> Result<T> {
        let _permit = self.reader_slots.acquire().await?;
        let me = self.clone();
        tokio::task::spawn_blocking(move || {
            let c = me.readers.lock().unwrap_or_else(|e| e.into_inner()).pop().expect("a reader per permit");
            let out = f(&c);
            me.readers.lock().unwrap_or_else(|e| e.into_inner()).push(c);
            out
        })
        .await?
    }
}

// ------------------------------------------------------------------ chain state

pub fn load_chain(c: &Connection, chain: u64) -> Result<Option<ChainRow>> {
    Ok(c.query_row(
        "SELECT start_block, head_num, head_hash, final_num, final_hash, updated_at FROM chain WHERE chain_id = ?",
        [chain as i64],
        |r| {
            Ok(ChainRow {
                start_block: r.get::<_, i64>(0)? as u64,
                head_num: r.get::<_, i64>(1)? as u64,
                head_hash: arr(r.get(2)?),
                final_num: r.get::<_, i64>(3)? as u64,
                final_hash: arr(r.get(4)?),
                updated_at: r.get::<_, i64>(5)? as u64,
            })
        },
    )
    .optional()?)
}

/// The last block compared with another upstream; `first` on a chain never compared.
pub fn load_checked(c: &Connection, chain: u64, first: u64) -> Result<u64> {
    c.execute(
        "INSERT OR IGNORE INTO checked (chain_id, to_block) VALUES (?, ?)",
        params![chain as i64, first as i64],
    )?;
    Ok(c.query_row("SELECT to_block FROM checked WHERE chain_id = ?", [chain as i64], |r| r.get::<_, i64>(0))? as u64)
}

pub fn set_checked(c: &Connection, chain: u64, to: u64) -> Result<()> {
    c.execute("UPDATE checked SET to_block = ? WHERE chain_id = ?", params![to as i64, chain as i64])?;
    Ok(())
}

/// Log calls the comparison made to a standby upstream on `day` (days since 1970, UTC).
pub fn spent(c: &Connection, chain: u64, host: &str, day: i64) -> Result<u64> {
    Ok(c.query_row(
        "SELECT calls FROM spent WHERE chain_id = ? AND host = ? AND day = ?",
        params![chain as i64, host, day],
        |r| r.get::<_, i64>(0),
    )
    .optional()?
    .unwrap_or(0) as u64)
}

/// Add to that count; a new day starts it over.
pub fn add_spent(c: &Connection, chain: u64, host: &str, day: i64, calls: u64) -> Result<()> {
    c.execute(
        "INSERT INTO spent (chain_id, host, day, calls) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (chain_id, host) DO UPDATE SET calls = CASE WHEN day = ?3 THEN calls + ?4 ELSE ?4 END, day = ?3",
        params![chain as i64, host, day, calls as i64],
    )?;
    Ok(())
}

/// Days of upstream call counts kept.
const CALL_DAYS: i64 = 30;

/// Add counted upstream calls to `day` (days since 1970, UTC), and drop days long past.
pub fn add_calls(c: &Connection, chain: u64, day: i64, calls: &BTreeMap<TallyKey, (u64, u64)>) -> Result<()> {
    let mut st = c.prepare_cached(
        "INSERT INTO calls (chain_id, day, upstream, purpose, method, calls, limited) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT DO UPDATE SET calls = calls + ?6, limited = limited + ?7",
    )?;
    for ((upstream, purpose, method), (n, limited)) in calls {
        st.execute(params![chain as i64, day, upstream, purpose, method, *n as i64, *limited as i64])?;
    }
    c.execute("DELETE FROM calls WHERE chain_id = ? AND day <= ?", params![chain as i64, day - CALL_DAYS])?;
    Ok(())
}

#[derive(Debug)]
pub struct CallRow {
    pub chain: u64,
    /// Midnight UTC of the day, Unix seconds.
    pub day: i64,
    pub upstream: String,
    pub purpose: String,
    pub method: String,
    pub calls: u64,
    pub limited: u64,
}

/// The counts from `since` (days since 1970, UTC) on, the latest day and the largest first.
pub fn load_calls(c: &Connection, since: i64) -> Result<Vec<CallRow>> {
    let mut st = c.prepare("SELECT chain_id, day, upstream, purpose, method, calls, limited FROM calls WHERE day >= ? ORDER BY day DESC, calls DESC")?;
    let rows = st.query_map([since], |r| {
        Ok(CallRow {
            chain: r.get::<_, i64>(0)? as u64,
            day: r.get::<_, i64>(1)? * 86_400,
            upstream: r.get(2)?,
            purpose: r.get(3)?,
            method: r.get(4)?,
            calls: r.get::<_, i64>(5)? as u64,
            limited: r.get::<_, i64>(6)? as u64,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Days the health samples and the query counts are kept.
const RECORD_DAYS: i64 = 90;

/// A chain's health over the five minutes from `at`: how many times it was looked at, how
/// often it had stopped or lagged past the alarm (`bad`) or was behind at all (`late`), and
/// the most seconds it was behind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sample {
    pub n: u64,
    pub bad: u64,
    pub late: u64,
    pub worst: u64,
}

/// Log queries of one hour: answered from the index, forwarded, refused as outside what the
/// service serves, or failed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Served {
    pub held: u64,
    pub forwarded: u64,
    pub refused: u64,
    pub failed: u64,
}

pub fn add_samples(c: &Connection, rows: &BTreeMap<(u64, i64), Sample>) -> Result<()> {
    let mut st = c.prepare_cached(
        "INSERT INTO sample (chain_id, at, n, bad, late, worst) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT DO UPDATE SET n = n + ?3, bad = bad + ?4, late = late + ?5, worst = max(worst, ?6)",
    )?;
    for ((chain, at), s) in rows {
        st.execute(params![*chain as i64, at, s.n as i64, s.bad as i64, s.late as i64, s.worst as i64])?;
    }
    c.execute("DELETE FROM sample WHERE at < ?", [now() - RECORD_DAYS * 86_400])?;
    Ok(())
}

pub fn load_samples(c: &Connection, since: i64) -> Result<Vec<(u64, i64, Sample)>> {
    let mut st = c.prepare("SELECT chain_id, at, n, bad, late, worst FROM sample WHERE at >= ? ORDER BY chain_id, at")?;
    let rows = st.query_map([since], |r| {
        let n = |i| r.get::<_, i64>(i).map(|x| x as u64);
        Ok((
            n(0)?,
            r.get(1)?,
            Sample {
                n: n(2)?,
                bad: n(3)?,
                late: n(4)?,
                worst: n(5)?,
            },
        ))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub fn add_served(c: &Connection, rows: &BTreeMap<(u64, i64), Served>, speed: &BTreeMap<(i64, u32), u64>) -> Result<()> {
    let mut st = c.prepare_cached(
        "INSERT INTO served (chain_id, at, held, forwarded, refused, failed) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT DO UPDATE SET held = held + ?3, forwarded = forwarded + ?4, refused = refused + ?5, failed = failed + ?6",
    )?;
    for ((chain, at), s) in rows {
        st.execute(params![*chain as i64, at, s.held as i64, s.forwarded as i64, s.refused as i64, s.failed as i64])?;
    }
    let mut st = c.prepare_cached("INSERT INTO speed (at, slot, n) VALUES (?1, ?2, ?3) ON CONFLICT DO UPDATE SET n = n + ?3")?;
    for ((at, slot), n) in speed {
        st.execute(params![at, slot, *n as i64])?;
    }
    let old = now() - RECORD_DAYS * 86_400;
    c.execute("DELETE FROM served WHERE at < ?", [old])?;
    c.execute("DELETE FROM speed WHERE at < ?", [old])?;
    Ok(())
}

/// Counts per hour over all chains, and how many answers fell in each speed slot.
pub fn load_served(c: &Connection, since: i64) -> Result<(BTreeMap<i64, Served>, BTreeMap<u32, u64>)> {
    let mut st = c.prepare("SELECT at, sum(held), sum(forwarded), sum(refused), sum(failed) FROM served WHERE at >= ? GROUP BY at")?;
    let hours = st.query_map([since], |r| {
        let n = |i| r.get::<_, i64>(i).map(|x| x as u64);
        Ok((
            r.get(0)?,
            Served {
                held: n(1)?,
                forwarded: n(2)?,
                refused: n(3)?,
                failed: n(4)?,
            },
        ))
    })?;
    let hours = hours.collect::<rusqlite::Result<_>>()?;
    let mut st = c.prepare("SELECT slot, sum(n) FROM speed WHERE at >= ? GROUP BY slot")?;
    let slots = st.query_map([since], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64)))?;
    let slots = slots.collect::<rusqlite::Result<_>>()?;
    Ok((hours, slots))
}

/// Stretches of blocks counted for each slice of time, so that a slice's edge falls within one
/// of many rather than cutting one of a few.
const FINE: u64 = 50;

/// How many stored logs fall in each of `slices` slices of `secs` seconds from `from`. The logs
/// are counted by stretches of blocks, which the smallest index alone answers, and a stretch
/// belongs to the slice its middle block was made in: blocks come faster at one time than another.
pub fn logs_over_time(c: &Connection, chain: u64, blocks: (u64, u64), from: u64, secs: u64, slices: usize) -> Result<Vec<u64>> {
    let (start, head) = blocks;
    let mut time_at = c.prepare("SELECT block_ts FROM log WHERE chain_id = ? AND block_num >= ? AND block_ts IS NOT NULL ORDER BY block_num LIMIT 1")?;
    // The first block of each later slice, by halving.
    let mut cuts = Vec::with_capacity(slices);
    let mut low = start;
    for i in 1..slices as u64 {
        let (mut a, mut b) = (low, head + 1);
        while a < b {
            let mid = a + (b - a) / 2;
            let t: Option<i64> = time_at.query_row(params![chain as i64, mid as i64], |r| r.get(0)).optional()?;
            if t.map_or(true, |t| t as u64 >= from + i * secs) {
                b = mid;
            } else {
                a = mid + 1;
            }
        }
        cuts.push(a);
        low = a;
    }
    let width = (head - start) / (slices as u64 * FINE) + 1;
    let mut out = vec![0; slices];
    let mut st =
        c.prepare("SELECT (block_num - ?2) / ?3, count(*) FROM log INDEXED BY log_a WHERE chain_id = ?1 AND block_num BETWEEN ?2 AND ?4 GROUP BY 1")?;
    let rows = st.query_map(params![chain as i64, start as i64, width as i64, head as i64], |r| {
        Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64))
    })?;
    for r in rows {
        let (at, n) = r?;
        let middle = start + at * width + width / 2;
        out[cuts.partition_point(|cut| *cut <= middle)] += n;
    }
    Ok(out)
}

/// Block times of the first and the last stored log.
pub fn log_ends(c: &Connection, chain: u64) -> Result<Option<(u64, u64)>> {
    let one = |order: &str| -> Result<Option<i64>> {
        let sql = format!("SELECT block_ts FROM log WHERE chain_id = ? AND block_ts IS NOT NULL ORDER BY block_num {order}, log_index {order} LIMIT 1");
        Ok(c.query_row(&sql, [chain as i64], |r| r.get(0)).optional()?)
    };
    Ok(one("ASC")?.zip(one("DESC")?).map(|(a, b)| (a as u64, b as u64)))
}

pub fn insert_chain(c: &Connection, chain: u64, row: &ChainRow) -> Result<()> {
    c.execute(
        "INSERT INTO chain (chain_id, start_block, head_num, head_hash, final_num, final_hash, updated_at) VALUES (?,?,?,?,?,?,?)",
        params![
            chain as i64,
            row.start_block as i64,
            row.head_num as i64,
            &row.head_hash[..],
            row.final_num as i64,
            &row.final_hash[..],
            now()
        ],
    )?;
    Ok(())
}

pub fn load_watch(c: &Connection, chain: u64) -> Result<Vec<WatchRow>> {
    let mut st = c.prepare("SELECT address, from_block, covered_to, origin, label FROM watch WHERE chain_id = ?")?;
    let rows = st.query_map([chain as i64], |r| {
        Ok(WatchRow {
            address: arr(r.get(0)?),
            from_block: r.get::<_, i64>(1)? as u64,
            covered_to: r.get::<_, i64>(2)? as u64,
            origin: r.get(3)?,
            label: r.get(4)?,
        })
    })?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

pub fn load_sigs(c: &Connection, chain: u64) -> Result<Vec<SigRow>> {
    let mut st = c.prepare("SELECT topic0, label, covered_to FROM sig WHERE chain_id = ?")?;
    let rows = st.query_map([chain as i64], |r| {
        Ok(SigRow {
            topic0: arr(r.get(0)?),
            label: r.get(1)?,
            covered_to: r.get::<_, i64>(2)? as u64,
        })
    })?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

pub fn load_mentions(c: &Connection, chain: u64) -> Result<Vec<MentionRow>> {
    let mut st = c.prepare("SELECT topic0, pos, address, from_block, covered_to, label, until FROM mention WHERE chain_id = ?")?;
    let rows = st.query_map([chain as i64], |r| {
        Ok(MentionRow {
            topic0: arr(r.get(0)?),
            pos: r.get::<_, i64>(1)? as u8,
            address: arr(r.get(2)?),
            from_block: r.get::<_, i64>(3)? as u64,
            covered_to: r.get::<_, i64>(4)? as u64,
            label: r.get(5)?,
            until: r.get::<_, Option<i64>>(6)?.map(|x| x as u64),
        })
    })?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

pub fn add_mention(c: &Connection, chain: u64, topic0: &[u8; 32], pos: u8, address: &[u8; 20], from_block: u64, label: &str) -> Result<bool> {
    let n = c.execute(
        "INSERT OR IGNORE INTO mention (chain_id, topic0, pos, address, from_block, covered_to, label) VALUES (?,?,?,?,?,?,?)",
        params![
            chain as i64,
            &topic0[..],
            pos as i64,
            &address[..],
            from_block as i64,
            from_block.saturating_sub(1) as i64,
            label
        ],
    )?;
    Ok(n > 0)
}

/// End a mention entry at `block` (an earlier end wins).
pub fn end_mention(c: &Connection, chain: u64, topic0: &[u8; 32], pos: u8, address: &[u8; 20], block: u64) -> Result<bool> {
    Ok(c.execute(
        "UPDATE mention SET until = ? WHERE chain_id = ? AND topic0 = ? AND pos = ? AND address = ? AND (until IS NULL OR until > ?)",
        params![block as i64, chain as i64, &topic0[..], pos as i64, &address[..], block as i64],
    )? > 0)
}

/// End every open entry of a mention rule whose address has already emitted `until_topic0`.
pub fn end_mentions_from_log(c: &Connection, chain: u64, topic0: &[u8; 32], pos: u8, until_topic0: &[u8; 32]) -> Result<usize> {
    Ok(c.execute(
        "UPDATE mention SET until = (SELECT min(block_num) FROM log INDEXED BY log_at0
             WHERE log.chain_id = mention.chain_id AND log.address = mention.address AND log.topic0 = ?1)
         WHERE chain_id = ?2 AND topic0 = ?3 AND pos = ?4 AND until IS NULL
           AND EXISTS (SELECT 1 FROM log INDEXED BY log_at0
             WHERE log.chain_id = mention.chain_id AND log.address = mention.address AND log.topic0 = ?1)",
        params![&until_topic0[..], chain as i64, &topic0[..], pos as i64],
    )?)
}

/// Contracts of a code class with their birth blocks (their label is the class name).
pub fn watched_of_class(c: &Connection, chain: u64, class: &str) -> Result<Vec<([u8; 20], u64)>> {
    let mut st = c.prepare("SELECT address, from_block FROM watch WHERE chain_id = ? AND origin IN ('code', 'member') AND label = ?")?;
    let rows = st.query_map(params![chain as i64, class], |r| Ok((arr::<20>(r.get(0)?), r.get::<_, i64>(1)? as u64)))?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

/// A class whose events are collected by signature: its contracts become members, answered
/// from those signatures and no longer followed by address. Returns how many changed.
pub fn make_members(c: &Connection, chain: u64, class: &str) -> Result<usize> {
    Ok(c.execute(
        "UPDATE watch SET origin = 'member' WHERE chain_id = ? AND origin = 'code' AND label = ?",
        params![chain as i64, class],
    )?)
}

pub fn add_watch(c: &Connection, chain: u64, address: &[u8; 20], from_block: u64, origin: &str, label: &str) -> Result<bool> {
    let n = c.execute(
        "INSERT OR IGNORE INTO watch (chain_id, address, from_block, covered_to, origin, label, added_at) VALUES (?,?,?,?,?,?,?)",
        params![
            chain as i64,
            &address[..],
            from_block as i64,
            from_block.saturating_sub(1) as i64,
            origin,
            label,
            now()
        ],
    )?;
    Ok(n > 0)
}

pub fn add_sig(c: &Connection, chain: u64, topic0: &[u8; 32], label: &str, start_block: u64) -> Result<bool> {
    let n = c.execute(
        "INSERT OR IGNORE INTO sig (chain_id, topic0, label, covered_to) VALUES (?,?,?,?)",
        params![chain as i64, &topic0[..], label, start_block.saturating_sub(1) as i64],
    )?;
    Ok(n > 0)
}

pub fn insert_logs(c: &Connection, chain: u64, logs: &[Log]) -> Result<usize> {
    let mut st = c.prepare_cached(
        "INSERT OR IGNORE INTO log (chain_id, block_num, log_index, block_hash, block_ts, tx_hash, tx_index, address, ntopics, topic0, topic1, topic2, topic3, data)
         VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
    )?;
    let mut n = 0;
    for l in logs {
        let t = |i: usize| l.topics.get(i).map(|x| x.to_vec());
        n += st.execute(params![
            chain as i64,
            l.block_num as i64,
            l.log_index as i64,
            &l.block_hash[..],
            l.block_ts.map(|x| x as i64),
            &l.tx_hash[..],
            l.tx_index as i64,
            &l.address[..],
            l.topics.len() as i64,
            t(0),
            t(1),
            t(2),
            t(3),
            &l.data[..],
        ])?;
    }
    Ok(n)
}

/// Commit one round of the head follower: new logs, new head, and every entry that was
/// caught up at the old head moves to the new head.
pub fn commit_follow(c: &mut Connection, chain: u64, logs: &[Log], old_head: u64, head: u64, head_hash: &[u8; 32]) -> Result<()> {
    let tx = c.transaction()?;
    insert_logs(&tx, chain, logs)?;
    tx.execute(
        "UPDATE chain SET head_num = ?, head_hash = ?, updated_at = ? WHERE chain_id = ?",
        params![head as i64, &head_hash[..], now(), chain as i64],
    )?;
    tx.execute(
        "UPDATE watch SET covered_to = ? WHERE chain_id = ? AND covered_to = ?",
        params![head as i64, chain as i64, old_head as i64],
    )?;
    tx.execute(
        "UPDATE sig SET covered_to = ? WHERE chain_id = ? AND covered_to = ?",
        params![head as i64, chain as i64, old_head as i64],
    )?;
    tx.commit()?;
    Ok(())
}

/// Commit one backfill segment for a group of entries.
pub fn commit_backfill(c: &mut Connection, chain: u64, logs: &[Log], keys: &Keys, covered_to: u64) -> Result<()> {
    let tx = c.transaction()?;
    insert_logs(&tx, chain, logs)?;
    match keys {
        Keys::Addresses(a) => {
            let mut st = tx.prepare("UPDATE watch SET covered_to = ? WHERE chain_id = ? AND address = ? AND covered_to < ?")?;
            for x in a {
                st.execute(params![covered_to as i64, chain as i64, &x[..], covered_to as i64])?;
            }
        }
        Keys::Topics(t) => {
            let mut st = tx.prepare("UPDATE sig SET covered_to = ? WHERE chain_id = ? AND topic0 = ? AND covered_to < ?")?;
            for x in t {
                st.execute(params![covered_to as i64, chain as i64, &x[..], covered_to as i64])?;
            }
        }
        Keys::Mention { topic0, pos, addrs } => {
            let mut st = tx.prepare("UPDATE mention SET covered_to = ? WHERE chain_id = ? AND topic0 = ? AND pos = ? AND address = ? AND covered_to < ?")?;
            for x in addrs {
                st.execute(params![covered_to as i64, chain as i64, &topic0[..], *pos as i64, &x[..], covered_to as i64])?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

pub fn set_final(c: &Connection, chain: u64, num: u64, hash: &[u8; 32]) -> Result<()> {
    c.execute(
        "UPDATE chain SET final_num = ?, final_hash = ? WHERE chain_id = ?",
        params![num as i64, &hash[..], chain as i64],
    )?;
    Ok(())
}

/// Roll the chain back to its last finalized block.
pub fn rollback(c: &mut Connection, chain: u64, to: u64, to_hash: &[u8; 32]) -> Result<usize> {
    let tx = c.transaction()?;
    let n = tx.execute("DELETE FROM log WHERE chain_id = ? AND block_num > ?", params![chain as i64, to as i64])?;
    tx.execute(
        "DELETE FROM watch WHERE chain_id = ? AND origin IN ('code', 'member') AND from_block > ?",
        params![chain as i64, to as i64],
    )?;
    tx.execute("DELETE FROM emitter WHERE chain_id = ? AND first_block > ?", params![chain as i64, to as i64])?;
    // Mentions of code-class contracts that were just dropped go with them.
    tx.execute(
        "DELETE FROM mention WHERE chain_id = ?1 AND address NOT IN (SELECT address FROM watch WHERE chain_id = ?1)",
        params![chain as i64],
    )?;
    tx.execute(
        "UPDATE mention SET covered_to = ? WHERE chain_id = ? AND covered_to > ?",
        params![to as i64, chain as i64, to as i64],
    )?;
    tx.execute(
        "UPDATE mention SET until = NULL WHERE chain_id = ? AND until > ?",
        params![chain as i64, to as i64],
    )?;
    tx.execute(
        "UPDATE watch SET covered_to = ? WHERE chain_id = ? AND covered_to > ?",
        params![to as i64, chain as i64, to as i64],
    )?;
    tx.execute(
        "UPDATE sig SET covered_to = ? WHERE chain_id = ? AND covered_to > ?",
        params![to as i64, chain as i64, to as i64],
    )?;
    tx.execute(
        "UPDATE chain SET head_num = ?, head_hash = ?, updated_at = ? WHERE chain_id = ?",
        params![to as i64, &to_hash[..], now(), chain as i64],
    )?;
    tx.commit()?;
    Ok(n)
}

pub fn known_emitters(c: &Connection, chain: u64, addrs: &[[u8; 20]]) -> Result<Vec<bool>> {
    let mut st = c.prepare_cached("SELECT 1 FROM emitter WHERE chain_id = ? AND address = ?")?;
    addrs.iter().map(|a| Ok(st.exists(params![chain as i64, &a[..]])?)).collect()
}

/// A contract, the block of the log that named it, and that log's topic0.
pub type Named = ([u8; 20], u64, [u8; 32]);

/// Contracts that emitted one of `via` and whose code was never read, each with the first
/// such log's block and topic0, the earliest first.
pub fn unread_emitters(c: &Connection, chain: u64, via: &[[u8; 32]]) -> Result<Vec<Named>> {
    let mut first: std::collections::HashMap<[u8; 20], (u64, [u8; 32])> = Default::default();
    let mut st = c.prepare_cached(
        "SELECT address, min(block_num) FROM log INDEXED BY log_s0 WHERE chain_id = ?1 AND topic0 = ?2
           AND NOT EXISTS (SELECT 1 FROM emitter WHERE emitter.chain_id = ?1 AND emitter.address = log.address)
           AND NOT EXISTS (SELECT 1 FROM watch WHERE watch.chain_id = ?1 AND watch.address = log.address)
         GROUP BY address",
    )?;
    for t in via {
        let rows = st.query_map(params![chain as i64, &t[..]], |r| Ok((arr::<20>(r.get(0)?), r.get::<_, i64>(1)? as u64)))?;
        for r in rows {
            let (a, b) = r?;
            let e = first.entry(a).or_insert((b, *t));
            if b < e.0 {
                *e = (b, *t);
            }
        }
    }
    let mut v: Vec<_> = first.into_iter().map(|(a, (b, t))| (a, b, t)).collect();
    v.sort_by_key(|(a, b, _)| (*b, *a));
    Ok(v)
}

/// Start a mention entry earlier, to be read again from there. False when it already starts
/// that early.
pub fn lower_mention(c: &Connection, chain: u64, topic0: &[u8; 32], pos: u8, address: &[u8; 20], from_block: u64) -> Result<bool> {
    Ok(c.execute(
        "UPDATE mention SET from_block = ?1, covered_to = ?2
         WHERE chain_id = ?3 AND topic0 = ?4 AND pos = ?5 AND address = ?6 AND from_block > ?1",
        params![
            from_block as i64,
            from_block.saturating_sub(1) as i64,
            chain as i64,
            &topic0[..],
            pos as i64,
            &address[..]
        ],
    )? > 0)
}

pub fn add_emitter(c: &Connection, chain: u64, address: &[u8; 20], code_hash: &[u8; 32], first_block: u64) -> Result<()> {
    c.execute(
        "INSERT OR IGNORE INTO emitter (chain_id, address, code_hash, first_block) VALUES (?,?,?,?)",
        params![chain as i64, &address[..], &code_hash[..], first_block as i64],
    )?;
    Ok(())
}

pub fn audit(c: &Connection, chain: u64, kind: &str, detail: &str) -> Result<()> {
    c.execute(
        "INSERT INTO audit (at, chain_id, kind, detail) VALUES (?,?,?,?)",
        params![now(), chain as i64, kind, detail],
    )?;
    Ok(())
}

pub fn count_logs(c: &Connection, chain: u64) -> Result<u64> {
    Ok(
        c.query_row("SELECT count(*) FROM log INDEXED BY log_a WHERE chain_id = ?", [chain as i64], |r| {
            r.get::<_, i64>(0)
        })? as u64,
    )
}

// ------------------------------------------------------------------ queries

pub const ROW_CAP: usize = 100_000;
pub const BYTE_CAP: usize = 50 * 1024 * 1024;

pub enum QueryOut {
    Rows(Vec<Log>),
    TooMany,
}

/// Pick the index for a filter. Returns the index name and the columns it constrains.
pub fn index_for(f: &Filter) -> &'static str {
    let given = |i: usize| f.topics.get(i).map(|p| p.is_some()).unwrap_or(false);
    if !f.addresses.is_empty() {
        if given(0) && given(1) {
            "log_at1"
        } else if given(0) && given(2) {
            "log_at2"
        } else if given(0) {
            "log_at0"
        } else {
            "log_a"
        }
    } else if given(1) {
        "log_s1"
    } else if given(2) {
        "log_s2"
    } else if given(3) {
        "log_s3"
    } else {
        "log_s0"
    }
}

pub fn build_query(chain: u64, f: &Filter) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value as V;
    let idx = index_for(f);
    let mut sql = format!(
        "SELECT block_num, log_index, block_hash, block_ts, tx_hash, tx_index, address, ntopics, topic0, topic1, topic2, topic3, data FROM log INDEXED BY {idx} WHERE chain_id = ?"
    );
    let mut args: Vec<V> = vec![V::Integer(chain as i64)];
    let mut in_list = |sql: &mut String, col: &str, vals: Vec<Vec<u8>>| {
        sql.push_str(" AND ");
        sql.push_str(col);
        sql.push_str(" IN (");
        for (i, v) in vals.into_iter().enumerate() {
            if i > 0 {
                sql.push(',');
            }
            sql.push('?');
            args.push(V::Blob(v));
        }
        sql.push(')');
    };
    if !f.addresses.is_empty() {
        in_list(&mut sql, "address", f.addresses.iter().map(|a| a.to_vec()).collect());
    }
    let mut min_topics = 0;
    for (i, p) in f.topics.iter().enumerate() {
        if let Some(vals) = p {
            in_list(&mut sql, &format!("topic{i}"), vals.iter().map(|t| t.to_vec()).collect());
            min_topics = i + 1;
        }
    }
    if min_topics > 0 {
        sql.push_str(&format!(" AND ntopics >= {min_topics}"));
    }
    sql.push_str(" AND block_num BETWEEN ? AND ? ORDER BY block_num, log_index");
    args.push(V::Integer(f.from as i64));
    args.push(V::Integer(f.to as i64));
    sql.push_str(&format!(" LIMIT {}", ROW_CAP + 1));
    (sql, args)
}

pub fn query(c: &Connection, chain: u64, f: &Filter) -> Result<QueryOut> {
    let (sql, args) = build_query(chain, f);
    let mut st = c.prepare_cached(&sql)?;
    let mut rows = st.query(params_from_iter(args.iter()))?;
    let mut out = Vec::new();
    let mut bytes = 0usize;
    while let Some(r) = rows.next()? {
        let ntopics: i64 = r.get(7)?;
        let mut topics = Vec::with_capacity(ntopics as usize);
        for i in 0..ntopics as usize {
            topics.push(arr::<32>(r.get(8 + i)?));
        }
        let data: Vec<u8> = r.get(12)?;
        bytes += 400 + data.len() * 2;
        out.push(Log {
            block_num: r.get::<_, i64>(0)? as u64,
            log_index: r.get::<_, i64>(1)? as u64,
            block_hash: arr(r.get(2)?),
            block_ts: r.get::<_, Option<i64>>(3)?.map(|x| x as u64),
            tx_hash: arr(r.get(4)?),
            tx_index: r.get::<_, i64>(5)? as u64,
            address: arr(r.get(6)?),
            topics,
            data,
        });
        if out.len() > ROW_CAP || bytes > BYTE_CAP {
            return Ok(QueryOut::TooMany);
        }
    }
    Ok(QueryOut::Rows(out))
}

pub fn explain(c: &Connection, chain: u64, f: &Filter) -> Result<String> {
    let (sql, args) = build_query(chain, f);
    let mut st = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let rows = st.query_map(params_from_iter(args.iter()), |r| r.get::<_, String>(3))?;
    Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?.join(" | "))
}

/// Write a consistent copy of the database to `to`.
pub fn snapshot(path: &Path, to: &Path) -> Result<()> {
    let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    c.busy_timeout(std::time::Duration::from_secs(60))?;
    let _ = std::fs::remove_file(to);
    c.execute("VACUUM INTO ?", [to.to_string_lossy().to_string()])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hex;
    use std::path::PathBuf;

    fn store() -> (Arc<Store>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("galeed-logs-db-{}-{}", std::process::id(), rand_suffix()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.db");
        (Store::open(&p, 2).unwrap(), dir)
    }

    fn rand_suffix() -> u64 {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64
    }

    #[tokio::test]
    async fn logs_are_counted_by_time_whatever_the_pace_of_blocks() {
        let (s, dir) = store();
        // Blocks 1..=100 come every 10 s, then blocks 101..=1100 every second: a log in each.
        let time = |b: u64| if b <= 100 { b * 10 } else { 1000 + (b - 100) };
        let logs: Vec<Log> = (1..=1100u64)
            .map(|b| Log {
                block_num: b,
                log_index: 0,
                block_hash: [1; 32],
                block_ts: (b % 7 != 0).then(|| time(b)),
                tx_hash: [2; 32],
                tx_index: 0,
                address: [3; 20],
                topics: vec![],
                data: vec![],
            })
            .collect();
        s.write(move |c| insert_logs(c, 1, &logs)).await.unwrap();
        let (ends, slices) = s.read(|c| Ok((log_ends(c, 1)?, logs_over_time(c, 1, (1, 1100), 10, 498, 4)?))).await.unwrap();
        assert_eq!(ends, Some((10, 2000)));
        assert_eq!(slices.iter().sum::<u64>(), 1100);
        for (got, want) in slices.iter().zip([50, 57, 497, 496]) {
            assert!(got.abs_diff(want) <= 8, "{slices:?}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn every_filter_shape_uses_its_index() {
        let (s, dir) = store();
        let c = s.writer.lock().unwrap();
        let a = [1u8; 20];
        let t = [2u8; 32];
        let shapes: Vec<(Filter, &str)> = vec![
            (
                Filter {
                    addresses: vec![a],
                    topics: vec![],
                    from: 0,
                    to: 10,
                },
                "log_a",
            ),
            (
                Filter {
                    addresses: vec![a],
                    topics: vec![Some(vec![t])],
                    from: 0,
                    to: 10,
                },
                "log_at0",
            ),
            (
                Filter {
                    addresses: vec![a],
                    topics: vec![Some(vec![t]), Some(vec![t])],
                    from: 0,
                    to: 10,
                },
                "log_at1",
            ),
            (
                Filter {
                    addresses: vec![a],
                    topics: vec![Some(vec![t]), None, Some(vec![t])],
                    from: 0,
                    to: 10,
                },
                "log_at2",
            ),
            (
                Filter {
                    addresses: vec![],
                    topics: vec![Some(vec![t])],
                    from: 0,
                    to: 10,
                },
                "log_s0",
            ),
            (
                Filter {
                    addresses: vec![],
                    topics: vec![Some(vec![t]), Some(vec![t])],
                    from: 0,
                    to: 10,
                },
                "log_s1",
            ),
            (
                Filter {
                    addresses: vec![],
                    topics: vec![Some(vec![t]), None, Some(vec![t])],
                    from: 0,
                    to: 10,
                },
                "log_s2",
            ),
            (
                Filter {
                    addresses: vec![],
                    topics: vec![Some(vec![t]), None, None, Some(vec![t, [3u8; 32]])],
                    from: 0,
                    to: 10,
                },
                "log_s3",
            ),
        ];
        for (f, want) in shapes {
            let plan = explain(&c, 1, &f).unwrap();
            assert!(plan.contains(want), "{want}: {plan}");
            assert!(!plan.contains("SCAN log"), "{want} scans: {plan}");
        }
        drop(c);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn log(block: u64, idx: u64, address: [u8; 20], topics: Vec<[u8; 32]>) -> Log {
        Log {
            block_num: block,
            log_index: idx,
            block_hash: [block as u8; 32],
            block_ts: None,
            tx_hash: [1u8; 32],
            tx_index: 0,
            address,
            topics,
            data: vec![],
        }
    }

    #[test]
    fn mentions_advance_roll_back_and_answer() {
        let (s, dir) = store();
        let mut c = s.writer.lock().unwrap();
        let t0 = [7u8; 32];
        let (old, young, token) = ([1u8; 20], [2u8; 20], [9u8; 20]);
        insert_chain(
            &c,
            1,
            &ChainRow {
                start_block: 10,
                head_num: 100,
                head_hash: [0; 32],
                final_num: 50,
                final_hash: [0; 32],
                updated_at: 0,
            },
        )
        .unwrap();
        // An instance born at 40 and one born at 80, both held from 10.
        add_watch(&c, 1, &old, 40, "code", "k").unwrap();
        add_watch(&c, 1, &young, 80, "code", "k").unwrap();
        assert_eq!(watched_of_class(&c, 1, "k").unwrap().len(), 2);
        assert!(add_mention(&c, 1, &t0, 2, &old, 10, "m").unwrap());
        assert!(!add_mention(&c, 1, &t0, 2, &old, 10, "m").unwrap());
        add_mention(&c, 1, &t0, 2, &young, 10, "m").unwrap();
        let keys = Keys::Mention {
            topic0: t0,
            pos: 2,
            addrs: vec![old, young],
        };
        let into = |a: [u8; 20]| hex::address_topic(&a);
        let logs = vec![
            log(30, 0, token, vec![t0, into(token), into(old)]),
            log(70, 0, token, vec![t0, into(token), into(young)]),
        ];
        commit_backfill(&mut c, 1, &logs, &keys, 100).unwrap();
        // The follower leaves mentions alone; the mention lane commits them like a backfill.
        commit_follow(&mut c, 1, &[], 100, 101, &[0; 32]).unwrap();
        assert!(load_mentions(&c, 1).unwrap().iter().all(|r| r.covered_to == 100));
        commit_backfill(&mut c, 1, &[log(101, 0, token, vec![t0, into(token), into(young)])], &keys, 101).unwrap();
        let m = load_mentions(&c, 1).unwrap();
        assert!(m.iter().all(|r| r.covered_to == 101 && r.from_block == 10 && r.label == "m"));
        // An instance that emits Closed at 90 ends its entry there; a reorg below it reopens it.
        let closed = [3u8; 32];
        insert_logs(&c, 1, &[log(90, 1, young, vec![closed])]).unwrap();
        assert_eq!(end_mentions_from_log(&c, 1, &t0, 2, &closed).unwrap(), 1);
        assert_eq!(end_mentions_from_log(&c, 1, &t0, 2, &closed).unwrap(), 0);
        let until = |c: &Connection| load_mentions(c, 1).unwrap().into_iter().map(|m| (m.address, m.until)).collect::<Vec<_>>();
        assert_eq!(until(&c), vec![(old, None), (young, Some(90))]);
        assert!(!end_mention(&c, 1, &t0, 2, &young, 95).unwrap());
        assert!(end_mention(&c, 1, &t0, 2, &old, 99).unwrap());
        // A class collected by signature turns its contracts into members, births kept.
        assert_eq!(make_members(&c, 1, "k").unwrap(), 2);
        assert_eq!(watched_of_class(&c, 1, "k").unwrap(), vec![(old, 40), (young, 80)]);
        assert!(load_watch(&c, 1).unwrap().iter().all(|w| w.origin == "member"));
        let f = Filter {
            addresses: vec![],
            topics: vec![Some(vec![t0]), None, Some(vec![into(young)])],
            from: 10,
            to: 101,
        };
        match query(&c, 1, &f).unwrap() {
            QueryOut::Rows(r) => assert_eq!(r.iter().map(|l| l.block_num).collect::<Vec<_>>(), vec![70, 101]),
            QueryOut::TooMany => panic!(),
        }
        // A reorg back to 60 drops the instance born at 80 and its mentions; the other is cut back.
        rollback(&mut c, 1, 60, &[0; 32]).unwrap();
        let m = load_mentions(&c, 1).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!((m[0].address, m[0].covered_to, m[0].until), (old, 60, None));
        drop(c);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_older_mention_table_gains_its_until_column() {
        let dir = std::env::temp_dir().join(format!("galeed-logs-mig-{}-{}", std::process::id(), rand_suffix()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.db");
        {
            let c = Connection::open(&p).unwrap();
            c.execute_batch(
                "CREATE TABLE mention (chain_id INTEGER NOT NULL, topic0 BLOB NOT NULL, pos INTEGER NOT NULL, address BLOB NOT NULL,
                 from_block INTEGER NOT NULL, covered_to INTEGER NOT NULL, label TEXT NOT NULL, PRIMARY KEY (chain_id, topic0, pos, address)) WITHOUT ROWID;",
            )
            .unwrap();
            c.execute("INSERT INTO mention VALUES (1, x'07', 2, x'05', 10, 20, 'm')", []).unwrap();
        }
        let s = Store::open(&p, 1).unwrap();
        let c = s.writer.lock().unwrap();
        let m = load_mentions(&c, 1).unwrap();
        assert_eq!((m.len(), m[0].until), (1, None));
        drop(c);
        let _ = std::fs::remove_dir_all(dir);
    }
}
