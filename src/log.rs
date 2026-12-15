//! Log records and eth_getLogs filters.

use serde_json::Value;

use crate::hex;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Log {
    pub block_num: u64,
    pub log_index: u64,
    pub block_hash: [u8; 32],
    pub block_ts: Option<u64>,
    pub tx_hash: [u8; 32],
    pub tx_index: u64,
    pub address: [u8; 20],
    pub topics: Vec<[u8; 32]>,
    pub data: Vec<u8>,
}

impl Log {
    /// Parse one upstream log object, checking every field the products compare.
    pub fn from_json(v: &Value) -> Result<Log, String> {
        let o = v.as_object().ok_or("log is not an object")?;
        let s = |k: &str| o.get(k).and_then(Value::as_str).ok_or_else(|| format!("log field {k} missing"));
        let q = |k: &str| s(k).and_then(|x| hex::parse_quantity(x).ok_or_else(|| format!("log field {k} malformed")));
        if o.get("removed").and_then(Value::as_bool) == Some(true) {
            return Err("log marked removed".into());
        }
        let topics_v = o.get("topics").and_then(Value::as_array).ok_or("log field topics missing")?;
        if topics_v.len() > 4 {
            return Err("log has more than four topics".into());
        }
        let mut topics = Vec::with_capacity(topics_v.len());
        for t in topics_v {
            topics.push(t.as_str().and_then(hex::fixed::<32>).ok_or("log topic malformed")?);
        }
        let block_ts = match o.get("blockTimestamp").and_then(Value::as_str) {
            Some(t) => Some(hex::parse_quantity(t).ok_or("log field blockTimestamp malformed")?),
            None => None,
        };
        Ok(Log {
            block_num: q("blockNumber")?,
            log_index: q("logIndex")?,
            block_hash: hex::fixed(s("blockHash")?).ok_or("log field blockHash malformed")?,
            block_ts,
            tx_hash: hex::fixed(s("transactionHash")?).ok_or("log field transactionHash malformed")?,
            tx_index: q("transactionIndex")?,
            address: hex::fixed(s("address")?).ok_or("log field address malformed")?,
            topics,
            data: hex::decode(s("data")?).ok_or("log field data malformed")?,
        })
    }

    /// Append this log as JSON in geth's form.
    pub fn write_json(&self, out: &mut String) {
        out.push_str("{\"address\":\"0x");
        hex::push_hex(out, &self.address);
        out.push_str("\",\"topics\":[");
        for (i, t) in self.topics.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str("\"0x");
            hex::push_hex(out, t);
            out.push('"');
        }
        out.push_str("],\"data\":\"0x");
        hex::push_hex(out, &self.data);
        out.push_str("\",\"blockNumber\":\"");
        out.push_str(&hex::quantity(self.block_num));
        out.push_str("\",\"transactionHash\":\"0x");
        hex::push_hex(out, &self.tx_hash);
        out.push_str("\",\"transactionIndex\":\"");
        out.push_str(&hex::quantity(self.tx_index));
        out.push_str("\",\"blockHash\":\"0x");
        hex::push_hex(out, &self.block_hash);
        if let Some(ts) = self.block_ts {
            out.push_str("\",\"blockTimestamp\":\"");
            out.push_str(&hex::quantity(ts));
        }
        out.push_str("\",\"logIndex\":\"");
        out.push_str(&hex::quantity(self.log_index));
        out.push_str("\",\"removed\":false}");
    }

    pub fn matches(&self, f: &Filter) -> bool {
        if !f.addresses.is_empty() && !f.addresses.contains(&self.address) {
            return false;
        }
        for (i, pos) in f.topics.iter().enumerate() {
            if let Some(vals) = pos {
                match self.topics.get(i) {
                    Some(t) if vals.contains(t) => {}
                    _ => return false,
                }
            }
        }
        true
    }
}

/// Block selector before resolution against the index head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockRef {
    Number(u64),
    Latest,
    Finalized,
    Earliest,
}

impl BlockRef {
    fn parse(v: Option<&Value>) -> Result<BlockRef, String> {
        match v {
            None | Some(Value::Null) => Ok(BlockRef::Latest),
            Some(Value::String(s)) => match s.as_str() {
                "latest" | "pending" => Ok(BlockRef::Latest),
                "finalized" | "safe" => Ok(BlockRef::Finalized),
                "earliest" => Ok(BlockRef::Earliest),
                n => hex::parse_quantity(n).map(BlockRef::Number).ok_or_else(|| format!("invalid block number {n}")),
            },
            Some(_) => Err("invalid block number".into()),
        }
    }
}

/// An eth_getLogs filter as asked.
#[derive(Debug, Clone)]
pub struct Request {
    pub addresses: Vec<[u8; 20]>,
    /// One entry per topic position; `None` is a wildcard, `Some(v)` matches any of `v`.
    pub topics: Vec<Option<Vec<[u8; 32]>>>,
    pub from: BlockRef,
    pub to: BlockRef,
    pub block_hash: Option<[u8; 32]>,
}

/// A filter with a resolved block range.
#[derive(Debug, Clone)]
pub struct Filter {
    pub addresses: Vec<[u8; 20]>,
    pub topics: Vec<Option<Vec<[u8; 32]>>>,
    pub from: u64,
    pub to: u64,
}

impl Request {
    pub fn parse(params: &Value) -> Result<Request, String> {
        let obj = params.as_array().and_then(|a| a.first()).and_then(Value::as_object).ok_or("eth_getLogs takes one filter object")?;
        let mut addresses = Vec::new();
        match obj.get("address") {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) => addresses.push(hex::fixed(s).ok_or("invalid address")?),
            Some(Value::Array(a)) => {
                for x in a {
                    addresses.push(x.as_str().and_then(hex::fixed::<20>).ok_or("invalid address")?);
                }
            }
            Some(_) => return Err("invalid address".into()),
        }
        let mut topics = Vec::new();
        match obj.get("topics") {
            None | Some(Value::Null) => {}
            Some(Value::Array(a)) => {
                if a.len() > 4 {
                    return Err("too many topic positions".into());
                }
                for p in a {
                    topics.push(match p {
                        Value::Null => None,
                        Value::String(s) => Some(vec![hex::fixed(s).ok_or("invalid topic")?]),
                        Value::Array(vs) => {
                            if vs.iter().any(Value::is_null) {
                                None
                            } else {
                                let mut out = Vec::with_capacity(vs.len());
                                for t in vs {
                                    out.push(t.as_str().and_then(hex::fixed::<32>).ok_or("invalid topic")?);
                                }
                                // An empty list matches nothing at this position in geth;
                                // keep it as an empty alternative set.
                                Some(out)
                            }
                        }
                        _ => return Err("invalid topic".into()),
                    });
                }
            }
            Some(_) => return Err("invalid topics".into()),
        }
        while matches!(topics.last(), Some(None)) {
            topics.pop();
        }
        let block_hash = match obj.get("blockHash") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_str().and_then(hex::fixed::<32>).ok_or("invalid blockHash")?),
        };
        if block_hash.is_some() && (obj.contains_key("fromBlock") || obj.contains_key("toBlock")) {
            return Err("blockHash cannot be combined with fromBlock or toBlock".into());
        }
        Ok(Request { addresses, topics, from: BlockRef::parse(obj.get("fromBlock"))?, to: BlockRef::parse(obj.get("toBlock"))?, block_hash })
    }

    /// An empty alternative set at some position: nothing can match.
    pub fn matches_nothing(&self) -> bool {
        self.topics.iter().any(|p| matches!(p, Some(v) if v.is_empty()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trip_geth_form() {
        let v = json!({
            "address": "0x5da2894fc5260832330305f50f948401b3c904d8",
            "topics": ["0x8fceab7ac1d1542f1c820e270378e117f1de5e5002d3620c47f310e7f97e2a78", "0x0000000000000000000000001111111111111111111111111111111111111111"],
            "data": "0x",
            "blockNumber": "0xb62a43",
            "transactionHash": "0x1111111111111111111111111111111111111111111111111111111111111111",
            "transactionIndex": "0x0",
            "blockHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
            "logIndex": "0x1a",
            "removed": false
        });
        let l = Log::from_json(&v).unwrap();
        let mut s = String::new();
        l.write_json(&mut s);
        let back: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(back, v);
    }

    #[test]
    fn parses_filters() {
        let r = Request::parse(&json!([{"address": [], "topics": ["0xee1610244dfc4b116b1433dd4459fd7b1d3d2bf737a05fc3f6d8f173005d7147", null, ["0x0000000000000000000000001111111111111111111111111111111111111111"]], "fromBlock": "0x10", "toBlock": "latest"}])).unwrap();
        assert!(r.addresses.is_empty());
        assert_eq!(r.topics.len(), 3);
        assert!(r.topics[1].is_none());
        assert_eq!(r.from, BlockRef::Number(16));
        assert_eq!(r.to, BlockRef::Latest);
    }
}
