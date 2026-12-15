//! Alarms: a JSON POST to a webhook, each condition at most once an hour.

use serde_json::json;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::config::AlarmConfig;

pub struct Alarms {
    cfg: Option<AlarmConfig>,
    http: reqwest::Client,
    last: Mutex<HashMap<String, Instant>>,
    name: String,
}

const QUIET: Duration = Duration::from_secs(3600);

impl Alarms {
    pub fn new(cfg: Option<AlarmConfig>, name: String) -> Alarms {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().expect("http client");
        Alarms {
            cfg,
            http,
            last: Mutex::new(HashMap::new()),
            name,
        }
    }

    pub fn config(&self) -> Option<&AlarmConfig> {
        self.cfg.as_ref()
    }

    /// Raise an alarm for `key`. Repeats of the same key within an hour are dropped.
    pub async fn raise(&self, key: &str, text: &str) {
        {
            let mut last = self.last.lock().unwrap();
            if last.get(key).is_some_and(|t| t.elapsed() < QUIET) {
                return;
            }
            last.insert(key.to_string(), Instant::now());
        }
        tracing::warn!(alarm = key, "{text}");
        let Some(cfg) = &self.cfg else { return };
        let msg = format!("[{}] {text}", self.name);
        let body = json!({"text": msg, "content": msg});
        if let Err(e) = self.http.post(&cfg.webhook).json(&body).send().await.and_then(|r| r.error_for_status()) {
            tracing::warn!("alarm webhook failed: {}", e.without_url());
        }
    }
}
