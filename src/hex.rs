//! Hex helpers. Output follows geth: lowercase, `0x` prefix, quantities without leading zeros.

use tiny_keccak::{Hasher, Keccak};

pub fn keccak(bytes: &[u8]) -> [u8; 32] {
    let mut k = Keccak::v256();
    k.update(bytes);
    let mut out = [0u8; 32];
    k.finalize(&mut out);
    out
}

pub fn topic0_of(signature: &str) -> [u8; 32] {
    keccak(signature.as_bytes())
}

/// An address as an indexed event topic: twelve zero bytes, then the address.
pub fn address_topic(a: &[u8; 20]) -> [u8; 32] {
    let mut t = [0u8; 32];
    t[12..].copy_from_slice(a);
    t
}

const DIGITS: &[u8; 16] = b"0123456789abcdef";

pub fn encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    push_hex(&mut s, bytes);
    s
}

pub fn push_hex(s: &mut String, bytes: &[u8]) {
    for b in bytes {
        s.push(DIGITS[(b >> 4) as usize] as char);
        s.push(DIGITS[(b & 15) as usize] as char);
    }
}

pub fn quantity(n: u64) -> String {
    format!("0x{n:x}")
}

pub fn decode(s: &str) -> Option<Vec<u8>> {
    let h = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))?;
    if h.len() % 2 != 0 {
        return None;
    }
    let b = h.as_bytes();
    let mut out = Vec::with_capacity(b.len() / 2);
    for pair in b.chunks(2) {
        out.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Some(out)
}

fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

pub fn fixed<const N: usize>(s: &str) -> Option<[u8; N]> {
    let v = decode(s)?;
    v.try_into().ok()
}

pub fn parse_quantity(s: &str) -> Option<u64> {
    let h = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))?;
    if h.is_empty() || h.len() > 16 {
        return None;
    }
    u64::from_str_radix(h, 16).ok()
}

/// Runtime code of an EIP-1167 minimal proxy pointing at `implementation`.
pub fn eip1167_code(implementation: &[u8; 20]) -> Vec<u8> {
    let mut c = Vec::with_capacity(45);
    c.extend_from_slice(&[0x36, 0x3d, 0x3d, 0x37, 0x3d, 0x3d, 0x3d, 0x36, 0x3d, 0x73]);
    c.extend_from_slice(implementation);
    c.extend_from_slice(&[0x5a, 0xf4, 0x3d, 0x82, 0x80, 0x3e, 0x90, 0x3d, 0x91, 0x60, 0x2b, 0x57, 0xfd, 0x5b, 0xf3]);
    c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic0_matches_known_values() {
        assert_eq!(
            encode(&topic0_of("Transfer(address,address,uint256)")),
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        );
        assert_eq!(
            encode(&topic0_of("Anchored(address,bytes32)")),
            "0xee1610244dfc4b116b1433dd4459fd7b1d3d2bf737a05fc3f6d8f173005d7147"
        );
    }

    #[test]
    fn eip1167_hash_matches_eravon_constant() {
        let logic: [u8; 20] = fixed("0x63c2C2a4b21Ad15d68F2A42e746feDB1D8470875").unwrap();
        assert_eq!(
            encode(&keccak(&eip1167_code(&logic))),
            "0x9fcd87aa6d3f7b07234d4eba0cd8277506802498b41c377764ef05b3afb5583f"
        );
    }

    #[test]
    fn quantities_are_minimal() {
        assert_eq!(quantity(0), "0x0");
        assert_eq!(quantity(255), "0xff");
        assert_eq!(parse_quantity("0x00ff"), Some(255));
        assert_eq!(parse_quantity("0x"), None);
    }
}
