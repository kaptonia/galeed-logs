//! Daily snapshot: VACUUM INTO a temporary file, zstd, keep one local copy, upload to an
//! S3-compatible bucket and prune it to N daily plus M weekly (Sunday) snapshots.

use anyhow::{anyhow, bail, Context, Result};
use rusty_s3::actions::{CreateMultipartUpload, ListObjectsV2};
use rusty_s3::{Bucket, Credentials, S3Action, UrlStyle};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::alarm::Alarms;
use crate::config::{parse_hhmm, BackupConfig, S3Config};

const PART: usize = 64 * 1024 * 1024;
const SIGN_FOR: Duration = Duration::from_secs(3600);

pub struct Backup {
    cfg: BackupConfig,
    db_path: PathBuf,
    dir: PathBuf,
    running: tokio::sync::Mutex<()>,
}

/// (year, month, day, weekday with Sunday = 0) of a unix time.
pub fn civil(unix: i64) -> (i64, u32, u32, u32) {
    let days = unix.div_euclid(86_400);
    let weekday = (days + 4).rem_euclid(7) as u32;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d, weekday)
}

fn snapshot_name(unix: i64) -> String {
    let (y, m, d, wd) = civil(unix);
    let kind = if wd == 0 { "weekly" } else { "daily" };
    format!("galeed-logs-{y:04}-{m:02}-{d:02}-{kind}.db.zst")
}

impl Backup {
    pub fn new(cfg: BackupConfig, db_path: PathBuf, data_dir: PathBuf) -> Backup {
        Backup {
            cfg,
            db_path,
            dir: data_dir.join("backup"),
            running: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn schedule(self: Arc<Self>, alarms: Arc<Alarms>) {
        let (h, m) = parse_hhmm(&self.cfg.at).unwrap_or((3, 30));
        loop {
            let now = crate::db::now();
            let today = now - now.rem_euclid(86_400);
            let mut next = today + (h as i64) * 3600 + (m as i64) * 60;
            if next <= now {
                next += 86_400;
            }
            tokio::time::sleep(Duration::from_secs((next - now) as u64)).await;
            match self.run().await {
                Ok(name) => tracing::info!("backup {name} done"),
                Err(e) => alarms.raise("backup", &format!("daily backup failed: {e:#}")).await,
            }
        }
    }

    /// Take a snapshot now. Returns the snapshot file name.
    pub async fn run(self: &Arc<Self>) -> Result<String> {
        let _g = self.running.lock().await;
        let name = snapshot_name(crate::db::now());
        let me = self.clone();
        let n2 = name.clone();
        let file = tokio::task::spawn_blocking(move || me.make_local(&n2)).await??;
        if let Some(s3) = &self.cfg.s3 {
            let key = format!("{}{}", s3.prefix, name);
            upload(s3, &key, &file).await.context("upload")?;
            prune(s3, self.cfg.keep_daily, self.cfg.keep_weekly).await.context("prune")?;
        }
        Ok(name)
    }

    fn make_local(&self, name: &str) -> Result<PathBuf> {
        lower_priority();
        std::fs::create_dir_all(&self.dir)?;
        let tmp = self.dir.join("snapshot.tmp.db");
        crate::db::snapshot(&self.db_path, &tmp).context("VACUUM INTO")?;
        let out = self.dir.join(name);
        let part = self.dir.join(format!("{name}.part"));
        {
            let input = std::fs::File::open(&tmp)?;
            let output = std::fs::File::create(&part)?;
            zstd::stream::copy_encode(input, output, self.cfg.zstd_level)?;
        }
        std::fs::remove_file(&tmp)?;
        std::fs::rename(&part, &out)?;
        // Keep only the newest local snapshot.
        for e in std::fs::read_dir(&self.dir)? {
            let p = e?.path();
            let is_snap = p
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("galeed-logs-") && n.ends_with(".db.zst"));
            if is_snap && p != out {
                let _ = std::fs::remove_file(&p);
            }
        }
        Ok(out)
    }
}

#[cfg(target_os = "linux")]
fn lower_priority() {
    // SAFETY: plain syscalls on the current thread.
    unsafe {
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, 15);
    }
}

#[cfg(not(target_os = "linux"))]
fn lower_priority() {}

fn bucket(s3: &S3Config) -> Result<(Bucket, Credentials)> {
    let url = s3.endpoint.parse().map_err(|e| anyhow!("backup.s3.endpoint: {e}"))?;
    let style = if s3.path_style { UrlStyle::Path } else { UrlStyle::VirtualHost };
    let b = Bucket::new(url, style, s3.bucket.clone(), s3.region.clone()).map_err(|e| anyhow!("backup.s3: {e}"))?;
    Ok((b, Credentials::new(s3.access_key.clone(), s3.secret_key.clone())))
}

fn status_err(e: reqwest::Error) -> anyhow::Error {
    anyhow!("{}", e.without_url())
}

async fn upload(s3: &S3Config, key: &str, file: &Path) -> Result<()> {
    let (b, creds) = bucket(s3)?;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(600)).build()?;
    let url = b.create_multipart_upload(Some(&creds), key).sign(SIGN_FOR);
    let resp = http.post(url).send().await.map_err(status_err)?.error_for_status().map_err(status_err)?;
    let created = CreateMultipartUpload::parse_response(&resp.text().await?)?;
    let upload_id = created.upload_id().to_string();
    let mut f = std::fs::File::open(file)?;
    let mut etags = Vec::new();
    let mut part_no: u16 = 1;
    loop {
        let mut buf = Vec::with_capacity(PART);
        (&mut f).take(PART as u64).read_to_end(&mut buf)?;
        if buf.is_empty() && part_no > 1 {
            break;
        }
        let last = buf.len() < PART;
        let url = b.upload_part(Some(&creds), key, part_no, &upload_id).sign(SIGN_FOR);
        let resp = http
            .put(url)
            .body(buf)
            .send()
            .await
            .map_err(status_err)?
            .error_for_status()
            .map_err(status_err)?;
        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| anyhow!("part {part_no} without ETag"))?
            .to_string();
        etags.push(etag);
        part_no = part_no.checked_add(1).ok_or_else(|| anyhow!("snapshot too large"))?;
        if last {
            break;
        }
    }
    let action = b.complete_multipart_upload(Some(&creds), key, &upload_id, etags.iter().map(String::as_str));
    let url = action.sign(SIGN_FOR);
    let body = action.body();
    http.post(url)
        .body(body)
        .send()
        .await
        .map_err(status_err)?
        .error_for_status()
        .map_err(status_err)?;
    Ok(())
}

async fn prune(s3: &S3Config, keep_daily: usize, keep_weekly: usize) -> Result<()> {
    let (b, creds) = bucket(s3)?;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(60)).build()?;
    let mut keys = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut action = b.list_objects_v2(Some(&creds));
        action.with_prefix(format!("{}galeed-logs-", s3.prefix));
        if let Some(t) = &token {
            action.with_continuation_token(t.clone());
        }
        let resp = http
            .get(action.sign(SIGN_FOR))
            .send()
            .await
            .map_err(status_err)?
            .error_for_status()
            .map_err(status_err)?;
        let list = ListObjectsV2::parse_response(&resp.text().await?)?;
        keys.extend(list.contents.into_iter().map(|c| c.key));
        match list.next_continuation_token {
            Some(t) => token = Some(t),
            None => break,
        }
    }
    for k in to_delete(&keys, keep_daily, keep_weekly) {
        let url = b.delete_object(Some(&creds), &k).sign(SIGN_FOR);
        let r = http.delete(url).send().await.map_err(status_err)?;
        if !r.status().is_success() {
            bail!("deleting {k}: HTTP {}", r.status());
        }
    }
    Ok(())
}

/// Keys to delete: all but the newest `daily` snapshots and the newest `weekly` Sunday snapshots.
pub fn to_delete(keys: &[String], daily: usize, weekly: usize) -> Vec<String> {
    let mut snaps: Vec<&String> = keys.iter().filter(|k| k.ends_with(".db.zst")).collect();
    snaps.sort();
    snaps.reverse();
    let keep_daily: Vec<&String> = snaps.iter().take(daily).copied().collect();
    let keep_weekly: Vec<&String> = snaps.iter().filter(|k| k.contains("-weekly.")).take(weekly).copied().collect();
    snaps
        .into_iter()
        .filter(|k| !keep_daily.contains(k) && !keep_weekly.contains(k))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_dates() {
        assert_eq!(civil(0), (1970, 1, 1, 4));
        // 2026-12-13 is a Sunday.
        assert_eq!(civil(1_797_120_000), (2026, 12, 13, 0));
        assert!(snapshot_name(1_797_120_000).ends_with("2026-12-13-weekly.db.zst"));
    }

    #[test]
    fn retention_keeps_daily_and_weekly() {
        let mut keys = Vec::new();
        for d in 0..60 {
            keys.push(snapshot_name(1_797_120_000 - 86_400 * d));
        }
        let kept = keys.len() - to_delete(&keys, 7, 12).len();
        // 7 newest days (one of them the Sunday 2026-12-13) plus 11 older Sundays.
        assert_eq!(kept, 7 + 8);
    }
}
