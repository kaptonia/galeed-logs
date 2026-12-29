//! Deployment configuration (`config.toml`) and collection rules (`rules/*.toml`).
//!
//! Any string value written as `env:NAME` is read from the environment variable NAME,
//! so secrets (tokens, keys, webhook URLs, upstream URLs with keys) can live in an
//! environment file outside the config.

use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::hex;

pub const BUILTIN_RULES: &str = include_str!("../rules/galeed.toml");

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Address the JSON-RPC interface listens on.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Address the admin interface listens on. Keep it on loopback.
    #[serde(default = "default_admin")]
    pub admin_listen: String,
    /// Directory holding the database and local backups.
    pub data_dir: PathBuf,
    /// Access tokens. Empty: the interface is open at `/<chain id>`.
    /// Otherwise requests must use `/<token>/<chain id>`.
    #[serde(default)]
    pub tokens: Vec<String>,
    /// `builtin` for the Galeed family rules shipped in the binary, or a path to a rules file.
    #[serde(default = "default_rules")]
    pub rules: String,
    /// Number of read connections to the database.
    #[serde(default = "default_readers")]
    pub readers: usize,
    #[serde(rename = "chain", default)]
    pub chains: Vec<ChainConfig>,
    #[serde(default)]
    pub backup: Option<BackupConfig>,
    #[serde(default)]
    pub alarm: Option<AlarmConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainConfig {
    pub id: u64,
    /// Upstreams for backfill and following the head, in order of preference.
    pub upstreams: Vec<UpstreamConfig>,
    /// Upstreams used to bisect a contract's birth block (need archive state). Default: `upstreams`.
    #[serde(default)]
    pub archive: Vec<UpstreamConfig>,
    /// Upstreams used for log queries outside the index. Default: `upstreams`.
    #[serde(default)]
    pub forward: Vec<UpstreamConfig>,
    /// Milliseconds between head polls. Default 1000 for chains with fast blocks, else 4000.
    #[serde(default)]
    pub poll_ms: Option<u64>,
    /// Override the start block of event-signature collection on this chain.
    #[serde(default)]
    pub start_block: Option<u64>,
    /// Extra path names for this chain, besides its id and the built-in name.
    #[serde(default)]
    pub names: Vec<String>,
}

/// Built-in path names: `/<name>` works the same as `/<chain id>`.
pub fn builtin_name(id: u64) -> Option<&'static str> {
    Some(match id {
        1 => "mainnet",
        10 => "optimism",
        8453 => "base",
        42161 => "arbitrum",
        11155111 => "sepolia",
        11155420 => "op-sepolia",
        84532 => "base-sepolia",
        _ => return None,
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum UpstreamConfig {
    Url(String),
    Full {
        url: String,
        /// Largest block span this upstream answers in one eth_getLogs. Default 10000.
        #[serde(default)]
        max_blocks: Option<u64>,
        /// Asked only in a round where every other upstream failed; never checked for its
        /// head and never kept as the current upstream. For keyed upstreams with a small quota.
        #[serde(default)]
        standby: bool,
        /// Log calls a UTC day the 6-hourly comparison may spend on this standby upstream when
        /// every regular one refuses. Default 0: never.
        #[serde(default)]
        reconcile_calls: u64,
    },
}

impl UpstreamConfig {
    pub fn url(&self) -> Result<String> {
        match self {
            UpstreamConfig::Url(u) => resolve(u),
            UpstreamConfig::Full { url, .. } => resolve(url),
        }
    }
    pub fn max_blocks(&self) -> u64 {
        match self {
            UpstreamConfig::Url(_) => 10_000,
            UpstreamConfig::Full { max_blocks, .. } => max_blocks.unwrap_or(10_000).max(1),
        }
    }
    pub fn standby(&self) -> bool {
        matches!(self, UpstreamConfig::Full { standby: true, .. })
    }
    pub fn reconcile_calls(&self) -> u64 {
        match self {
            UpstreamConfig::Url(_) => 0,
            UpstreamConfig::Full { reconcile_calls, .. } => *reconcile_calls,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupConfig {
    /// UTC time of the daily snapshot, "HH:MM".
    #[serde(default = "default_backup_at")]
    pub at: String,
    /// Daily snapshots kept in the bucket.
    #[serde(default = "default_daily")]
    pub keep_daily: usize,
    /// Weekly (Sunday) snapshots kept in the bucket.
    #[serde(default = "default_weekly")]
    pub keep_weekly: usize,
    /// zstd level for the snapshot.
    #[serde(default = "default_zstd")]
    pub zstd_level: i32,
    /// Optional S3-compatible bucket (Cloudflare R2, Backblaze B2, MinIO, AWS S3).
    #[serde(default)]
    pub s3: Option<S3Config>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    #[serde(default = "default_region")]
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    #[serde(default)]
    pub prefix: String,
    /// Path-style URLs (`endpoint/bucket/key`). R2 and MinIO accept this.
    #[serde(default = "default_true")]
    pub path_style: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlarmConfig {
    /// URL that receives a JSON POST `{"text": ..., "content": ...}` (Slack, Discord and
    /// Telegram `sendMessage?chat_id=` URLs all accept this body).
    pub webhook: String,
    /// Seconds a chain may lag the upstream head before an alarm.
    #[serde(default = "default_lag")]
    pub lag_seconds: u64,
    /// Disk usage (percent) of the data directory that raises an alarm.
    #[serde(default = "default_disk")]
    pub disk_percent: u64,
}

fn default_listen() -> String {
    "127.0.0.1:8545".into()
}
fn default_admin() -> String {
    "127.0.0.1:8546".into()
}
fn default_rules() -> String {
    "builtin".into()
}
fn default_readers() -> usize {
    8
}
fn default_backup_at() -> String {
    "03:30".into()
}
fn default_daily() -> usize {
    7
}
fn default_weekly() -> usize {
    12
}
fn default_zstd() -> i32 {
    3
}
fn default_region() -> String {
    "auto".into()
}
fn default_true() -> bool {
    true
}
fn default_lag() -> u64 {
    60
}
fn default_disk() -> u64 {
    80
}

pub fn resolve(v: &str) -> Result<String> {
    match v.strip_prefix("env:") {
        Some(name) => std::env::var(name).map_err(|_| anyhow!("environment variable {name} is not set")),
        None => Ok(v.to_string()),
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut c: Config = toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        c.tokens = c.tokens.iter().map(|t| resolve(t)).collect::<Result<_>>()?;
        c.tokens.retain(|t| !t.is_empty());
        if let Some(a) = &mut c.alarm {
            a.webhook = resolve(&a.webhook)?;
        }
        if let Some(b) = &mut c.backup {
            if let Some(s) = &mut b.s3 {
                s.endpoint = resolve(&s.endpoint)?;
                s.bucket = resolve(&s.bucket)?;
                s.access_key = resolve(&s.access_key)?;
                s.secret_key = resolve(&s.secret_key)?;
            }
            parse_hhmm(&b.at)?;
        }
        if c.chains.is_empty() {
            bail!("no [[chain]] configured");
        }
        let mut seen = std::collections::HashSet::new();
        for ch in &c.chains {
            if !seen.insert(ch.id) {
                bail!("chain {} configured twice", ch.id);
            }
            if ch.upstreams.is_empty() {
                bail!("chain {} has no upstreams", ch.id);
            }
            for u in ch.upstreams.iter().chain(&ch.archive).chain(&ch.forward) {
                u.url()?;
                if u.reconcile_calls() > 0 && !u.standby() {
                    bail!("chain {}: reconcile_calls is for upstreams marked standby = true", ch.id);
                }
            }
        }
        c.readers = c.readers.clamp(1, 64);
        Ok(c)
    }

    pub fn rules_text(&self, config_path: &Path) -> Result<String> {
        if self.rules == "builtin" {
            return Ok(BUILTIN_RULES.to_string());
        }
        let p = Path::new(&self.rules);
        let p = if p.is_relative() {
            config_path.parent().unwrap_or(Path::new(".")).join(p)
        } else {
            p.to_path_buf()
        };
        std::fs::read_to_string(&p).with_context(|| format!("reading rules {}", p.display()))
    }
}

pub fn parse_hhmm(s: &str) -> Result<(u32, u32)> {
    let (h, m) = s.split_once(':').ok_or_else(|| anyhow!("backup.at must be HH:MM"))?;
    let h: u32 = h.parse()?;
    let m: u32 = m.parse()?;
    if h > 23 || m > 59 {
        bail!("backup.at must be HH:MM");
    }
    Ok((h, m))
}

// ------------------------------------------------------------------ rules

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RulesFile {
    #[serde(rename = "contract", default)]
    contracts: Vec<ContractRule>,
    #[serde(rename = "event", default)]
    events: Vec<EventRule>,
    #[serde(rename = "class", default)]
    classes: Vec<ClassRule>,
    #[serde(rename = "mention", default)]
    mentions: Vec<MentionRule>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContractRule {
    name: String,
    address: String,
    deploy: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct EventRule {
    signature: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClassRule {
    name: String,
    via: Vec<String>,
    #[serde(default)]
    eip1167: Vec<String>,
    #[serde(default)]
    code_hashes: Vec<String>,
    birth: String,
    /// Every event the class's code can emit. When given, these are collected by signature
    /// and a member's logs are answered from them: the follower carries no member addresses.
    #[serde(default)]
    events: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct MentionRule {
    name: String,
    signature: String,
    topic: u8,
    class: String,
    #[serde(default)]
    since: BTreeMap<String, u64>,
    #[serde(default)]
    lookback: BTreeMap<String, u64>,
    #[serde(default)]
    prove: Option<String>,
    #[serde(default)]
    until: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Birth {
    FirstLog,
    Bisect,
}

#[derive(Debug, Clone)]
pub struct Contract {
    pub name: String,
    pub address: [u8; 20],
    pub deploy: u64,
}

#[derive(Debug, Clone)]
pub struct Event {
    pub signature: String,
    pub topic0: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct Class {
    pub name: String,
    pub via: Vec<[u8; 32]>,
    pub code_hashes: Vec<[u8; 32]>,
    pub birth: Birth,
    /// The topic0 of every event a member can emit; empty when members are followed by address.
    pub events: Vec<[u8; 32]>,
}

/// Logs of `topic0` whose topic at `pos` names a contract of `class`, whoever emits them,
/// kept for each such contract from `since` (default: the chain's start block).
#[derive(Debug, Clone)]
pub struct Mention {
    pub name: String,
    pub signature: String,
    pub topic0: [u8; 32],
    pub pos: u8,
    pub class: String,
    /// Resolved for the chain by `rules_for`.
    pub since: Option<u64>,
    /// Blocks before a contract's birth its mentions are collected from; None: from `since`.
    pub lookback: Option<u64>,
    /// Earlier than that, a filter naming the token is answered once the contract is shown to
    /// have had no code and a zero `balanceOf` of that token at the block before.
    pub prove_balance: bool,
    /// An event the mentioned contract emits that ends its mentions: they are kept up to and
    /// including the block of the first one, and no further.
    pub until: Option<[u8; 32]>,
    since_by_chain: BTreeMap<u64, u64>,
    lookback_by_chain: BTreeMap<u64, u64>,
}

/// Rules resolved for one chain.
#[derive(Debug, Clone, Default)]
pub struct ChainRules {
    pub contracts: Vec<Contract>,
    pub events: Vec<Event>,
    pub classes: Vec<Class>,
    pub mentions: Vec<Mention>,
    /// First block of event-signature collection: the earliest deploy block on this chain.
    pub start_block: Option<u64>,
}

pub fn parse_rules(text: &str) -> Result<BTreeMap<u64, ChainRules>> {
    let f: RulesFile = toml::from_str(text).context("parsing rules")?;
    let mut contracts_by_chain: BTreeMap<u64, Vec<Contract>> = BTreeMap::new();
    for c in &f.contracts {
        let address: [u8; 20] = hex::fixed(&c.address).ok_or_else(|| anyhow!("bad address in rule {}", c.name))?;
        for (chain, block) in &c.deploy {
            let chain: u64 = chain.parse().with_context(|| format!("bad chain id in rule {}", c.name))?;
            contracts_by_chain.entry(chain).or_default().push(Contract {
                name: c.name.clone(),
                address,
                deploy: *block,
            });
        }
    }
    let events: Vec<Event> = f
        .events
        .iter()
        .map(|e| Event {
            signature: e.signature.clone(),
            topic0: hex::topic0_of(&e.signature),
        })
        .collect();
    let mut classes = Vec::new();
    for c in &f.classes {
        let mut hashes = Vec::new();
        for imp in &c.eip1167 {
            let a: [u8; 20] = hex::fixed(imp).ok_or_else(|| anyhow!("bad eip1167 address in class {}", c.name))?;
            hashes.push(hex::keccak(&hex::eip1167_code(&a)));
        }
        for h in &c.code_hashes {
            hashes.push(hex::fixed(h).ok_or_else(|| anyhow!("bad code hash in class {}", c.name))?);
        }
        let via: Vec<[u8; 32]> = c.via.iter().map(|s| hex::topic0_of(s)).collect();
        for v in &via {
            if !events.iter().any(|e| &e.topic0 == v) && !c.events.iter().any(|e| &hex::topic0_of(e) == v) {
                bail!("class {} names an event that is not in [[event]] or its own events", c.name);
            }
        }
        let mut class_events = Vec::new();
        for e in &c.events {
            class_events.push(hex::topic0_of(e));
        }
        for v in &via {
            if !c.events.is_empty() && !class_events.contains(v) {
                bail!("class {}: its events must include the events it is found by", c.name);
            }
        }
        let birth = match c.birth.as_str() {
            "first-log" => Birth::FirstLog,
            "bisect" => Birth::Bisect,
            other => bail!("class {}: birth must be first-log or bisect, not {other}", c.name),
        };
        classes.push(Class {
            name: c.name.clone(),
            via,
            code_hashes: hashes,
            birth,
            events: class_events,
        });
    }
    // A class's events are collected by signature.
    let mut events = events;
    for c in &f.classes {
        for e in &c.events {
            let t = hex::topic0_of(e);
            if !events.iter().any(|x| x.topic0 == t) {
                events.push(Event {
                    signature: e.clone(),
                    topic0: t,
                });
            }
        }
    }
    let mut mentions = Vec::new();
    for m in &f.mentions {
        if !(1..=3).contains(&m.topic) {
            bail!("mention {}: topic must be 1, 2 or 3", m.name);
        }
        if !classes.iter().any(|k| k.name == m.class) {
            bail!("mention {} names class {}, which is not in [[class]]", m.name, m.class);
        }
        let by_chain = |map: &BTreeMap<String, u64>| -> Result<BTreeMap<u64, u64>> {
            let mut out = BTreeMap::new();
            for (chain, v) in map {
                let chain: u64 = chain.parse().with_context(|| format!("bad chain id in mention {}", m.name))?;
                out.insert(chain, *v);
            }
            Ok(out)
        };
        let since_by_chain = by_chain(&m.since)?;
        let lookback_by_chain = by_chain(&m.lookback)?;
        let prove_balance = match m.prove.as_deref() {
            None => false,
            Some("erc20-balance") => true,
            Some(other) => bail!("mention {}: prove must be erc20-balance, not {other}", m.name),
        };
        if let Some(u) = &m.until {
            let k = classes.iter().find(|k| k.name == m.class).unwrap();
            if !k.events.contains(&hex::topic0_of(u)) {
                bail!("mention {}: until must be one of class {}'s events", m.name, m.class);
            }
        }
        if prove_balance && m.signature != "Transfer(address,address,uint256)" {
            bail!("mention {}: erc20-balance proves only Transfer(address,address,uint256)", m.name);
        }
        mentions.push(Mention {
            name: m.name.clone(),
            signature: m.signature.clone(),
            topic0: hex::topic0_of(&m.signature),
            pos: m.topic,
            class: m.class.clone(),
            since: None,
            lookback: None,
            prove_balance,
            until: m.until.as_deref().map(hex::topic0_of),
            since_by_chain,
            lookback_by_chain,
        });
    }
    let mut out = BTreeMap::new();
    for (chain, contracts) in contracts_by_chain {
        let start = contracts.iter().map(|c| c.deploy).min();
        out.insert(
            chain,
            ChainRules {
                contracts,
                events: events.clone(),
                classes: classes.clone(),
                mentions: mentions.clone(),
                start_block: start,
            },
        );
    }
    // Chains without fixed contracts still get events and classes; their start block
    // must come from the chain config.
    out.entry(0).or_insert_with(|| ChainRules {
        contracts: Vec::new(),
        events: events.clone(),
        classes: classes.clone(),
        mentions: mentions.clone(),
        start_block: None,
    });
    Ok(out)
}

pub fn rules_for(all: &BTreeMap<u64, ChainRules>, chain: &ChainConfig) -> Result<ChainRules> {
    let mut r = all.get(&chain.id).cloned().unwrap_or_else(|| all.get(&0).cloned().unwrap_or_default());
    if let Some(s) = chain.start_block {
        r.start_block = Some(s);
    }
    for m in &mut r.mentions {
        m.since = m.since_by_chain.get(&chain.id).copied();
        m.lookback = m.lookback_by_chain.get(&chain.id).copied();
    }
    if r.start_block.is_none() && !r.events.is_empty() {
        bail!("chain {}: no fixed contract in the rules, set start_block in its [[chain]]", chain.id);
    }
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_rules_parse() {
        let r = parse_rules(BUILTIN_RULES).unwrap();
        assert_eq!(r[&11155111].start_block, Some(11715660));
        assert_eq!(r[&8453].start_block, Some(52140621));
        assert_eq!(r[&8453].contracts.len(), 12);
        assert_eq!(r[&84532].start_block, Some(74004532));
        assert_eq!(r[&84532].contracts.len(), 12);
        let inst = r[&1].classes.iter().find(|c| c.name == "eravon-instance").unwrap();
        assert_eq!(
            hex::encode(&inst.code_hashes[0]),
            "0x9fcd87aa6d3f7b07234d4eba0cd8277506802498b41c377764ef05b3afb5583f"
        );
        assert_eq!(
            hex::encode(&inst.code_hashes[1]),
            "0xabf13145f75f09139e0ff2b1ad9f379869ca80fa93451e22ea6dde467938ed47"
        );
        assert_eq!(
            hex::encode(&inst.code_hashes[2]),
            "0x231091139f91a9d0914d6e477cb7b93aaac3dc3bbffd0cf452fe6f1fd0cf5519"
        );
    }

    /// The proxy code hashes and event counts are the ones the two standards state. The first
    /// generation of companies stays a class of its own, followed by address: its events differ.
    #[test]
    fn miknah_and_chelek_contracts_are_collected() {
        let r = parse_rules(BUILTIN_RULES).unwrap();
        for id in [1, 10, 8453, 11155111, 11155420, 84532] {
            let k = &r[&id];
            for (name, hash, events) in [
                ("miknah-instance", "0xda5d2dea137975e82a70010ac0f469e3ab7d075e7f9e06d6c8ed26c9e8b59281", 23),
                ("chelek-company", "0xe9f2d21cd3792d7d3b9ab101e17b6781cbfc32a24eb6cc3cebb66b88ea81cba3", 21),
                ("chelek-wallet", "0x19d6fcdf625bd9d350cffb4f4f50bdb3381e4c37556329f6d68cbfaf4731456b", 5),
                ("chelek-book", "0xbce388016d5b0c491da928175333765d6ad8ef4650a34215478f7806581adafe", 13),
                ("company", "0xd835290ef8e1e5d59fb0272ad79e6bc1ee710c1dcc1050874678e75a666bde6e", 0),
            ] {
                let c = k.classes.iter().find(|c| c.name == name).unwrap();
                assert_eq!(hex::encode(&c.code_hashes[0]), hash, "{name}");
                assert_eq!(c.events.len(), events, "{name}");
            }
            for name in ["miknah-logic", "miknah-panel", "chelek-copies"] {
                assert!(k.contracts.iter().any(|c| c.name == name), "{name} on {id}");
            }
            let flows: Vec<u8> = k.mentions.iter().filter(|m| m.class == "miknah-instance").map(|m| m.pos).collect();
            assert_eq!(flows, vec![2, 1]);
        }
    }

    fn chain_cfg(id: u64) -> ChainConfig {
        ChainConfig {
            id,
            upstreams: vec![UpstreamConfig::Url("http://x".into())],
            archive: vec![],
            forward: vec![],
            poll_ms: None,
            start_block: Some(5),
            names: vec![],
        }
    }

    #[test]
    fn mentions_resolve_their_start_per_chain() {
        let all = parse_rules(BUILTIN_RULES).unwrap();
        let m = |id| rules_for(&all, &chain_cfg(id)).unwrap().mentions;
        let base = m(8453);
        assert_eq!(base.len(), 3);
        assert_eq!(base[0].pos, 2);
        assert_eq!(base[0].class, "eravon-instance");
        assert_eq!(
            hex::encode(&base[0].topic0),
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        );
        assert_eq!(base[0].since, Some(70877371));
        assert_eq!(m(11155111)[0].since, Some(11998635));
        assert_eq!(base[0].lookback, Some(432000));
        assert_eq!(base[0].until, Some(hex::topic0_of("Closed(uint8,uint256,uint256,uint256,uint256)")));
        assert!(base[0].prove_balance);
        // The instance class is collected by signature: all its events are in [[event]].
        let r = &all[&8453];
        let inst = r.classes.iter().find(|c| c.name == "eravon-instance").unwrap();
        assert_eq!(inst.events.len(), 23);
        assert!(inst.events.iter().all(|t| r.events.iter().any(|e| e.topic0 == *t)));
        assert!(r.classes.iter().find(|c| c.name == "company").unwrap().events.is_empty());
        // Payments out of the public splits, on every chain.
        assert!(all.values().all(|r| r
            .events
            .iter()
            .any(|e| { hex::encode(&e.topic0) == "0x9def4e2802183d68ce90a6a226a2962b59298616c27165f12c4fbc5c84cdd778" })));
        // A chain the rules do not name: no start of its own, the chain's start block applies.
        assert_eq!(m(42161)[0].since, None);
        let five = [
            "ETHDepositInitiated",
            "ERC20DepositInitiated",
            "DepositForBurn",
            "MessagePassed",
            "WithdrawalInitiated",
        ];
        let ev = &all[&1].events;
        assert!(five.iter().all(|n| ev.iter().any(|e| e.signature.starts_with(&format!("{n}(")))));
    }

    #[test]
    fn mention_rules_are_checked() {
        let class =
            "[[event]]\nsignature = \"Opened(bytes32)\"\n[[class]]\nname = \"k\"\nvia = [\"Opened(bytes32)\"]\ncode_hashes = []\nbirth = \"first-log\"\n";
        let ok = format!("{class}[[mention]]\nname = \"m\"\nsignature = \"Transfer(address,address,uint256)\"\ntopic = 2\nclass = \"k\"\n");
        assert!(parse_rules(&ok).is_ok());
        assert!(parse_rules(&ok.replace("topic = 2", "topic = 0")).is_err());
        assert!(parse_rules(&ok.replace("topic = 2", "topic = 4")).is_err());
        assert!(parse_rules(&ok.replace("class = \"k\"", "class = \"nope\"")).is_err());
        assert!(parse_rules(&format!("{ok}prove = \"erc20-balance\"\n")).is_ok());
        assert!(parse_rules(&format!("{ok}prove = \"magic\"\n")).is_err());
        let not_transfer = ok.replace("Transfer(address,address,uint256)", "Sent(address,address,uint256)");
        assert!(parse_rules(&format!("{not_transfer}prove = \"erc20-balance\"\n")).is_err());
        // `until` must be an event of the class: here the class follows by address, no events.
        assert!(parse_rules(&format!("{ok}until = \"Opened(bytes32)\"\n")).is_err());
        let with_events = ok.replace("birth = \"first-log\"", "birth = \"first-log\"\nevents = [\"Opened(bytes32)\", \"Closed()\"]");
        assert!(parse_rules(&format!("{with_events}until = \"Closed()\"\n")).is_ok());
        assert!(parse_rules(&format!("{with_events}until = \"Other()\"\n")).is_err());
        // A class's own events must include the events it is found by.
        let bad = class.replace("birth = \"first-log\"", "birth = \"first-log\"\nevents = [\"Other()\"]");
        assert!(parse_rules(&bad).is_err());
    }
}
