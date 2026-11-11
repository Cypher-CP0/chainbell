//! Just enough Solidity ABI to turn `Transfer(address indexed from, address indexed to, uint256 value)`
//! into a topic hash and decoded arguments. No external ABI crate needed.

use anyhow::{Context, Result, bail};
use serde_json::{Map, Value, json};
use sha3::{Digest, Keccak256};

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    Keccak256::digest(data).into()
}

/// Decode `0x`-prefixed hex, tolerating odd lengths (JSON-RPC quantities).
pub fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if s.len() % 2 == 1 { hex::decode(format!("0{s}")).ok() } else { hex::decode(s).ok() }
}

pub fn quantity_u64(s: &str) -> Option<u64> {
    let s = s.strip_prefix("0x")?;
    u64::from_str_radix(s, 16).ok()
}

/// Big-endian unsigned integer of any width to a decimal string.
pub fn uint_to_dec(bytes: &[u8]) -> String {
    let pad = (4 - bytes.len() % 4) % 4;
    let mut padded = vec![0u8; pad];
    padded.extend_from_slice(bytes);
    let mut limbs: Vec<u32> = padded.chunks(4).map(|c| u32::from_be_bytes([c[0], c[1], c[2], c[3]])).collect();
    let mut parts: Vec<u32> = vec![];
    loop {
        let mut rem: u64 = 0;
        let mut zero = true;
        for l in limbs.iter_mut() {
            let cur = (rem << 32) | *l as u64;
            *l = (cur / 1_000_000_000) as u32;
            rem = cur % 1_000_000_000;
            zero &= *l == 0;
        }
        parts.push(rem as u32);
        if zero {
            break;
        }
    }
    let mut out = parts.pop().unwrap_or(0).to_string();
    for p in parts.iter().rev() {
        out.push_str(&format!("{p:09}"));
    }
    out
}

/// A hex quantity such as `0xde0b6b3a7640000` as a decimal string.
pub fn quantity_to_dec(s: &str) -> Option<String> {
    unhex(s).map(|b| uint_to_dec(&b))
}

#[derive(Debug, Clone, PartialEq)]
pub struct Param {
    pub ty: String,
    pub name: String,
    pub indexed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventSig {
    pub name: String,
    pub params: Vec<Param>,
    /// `Transfer(address,address,uint256)`
    pub canonical: String,
    /// keccak256 of the canonical form, 0x-prefixed.
    pub topic0: String,
}

fn split_top_level(s: &str) -> Vec<&str> {
    let (mut depth, mut start, mut out) = (0i32, 0usize, vec![]);
    for (i, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(&s[start..]);
    out
}

fn normalize_type(ty: &str) -> String {
    if ty.starts_with('(') {
        return ty.to_string();
    }
    let (base, suffix) = match ty.find('[') {
        Some(i) => ty.split_at(i),
        None => (ty, ""),
    };
    let base = match base {
        "uint" => "uint256",
        "int" => "int256",
        b => b,
    };
    format!("{base}{suffix}")
}

/// Parse a human-readable event signature. `indexed` markers and parameter
/// names are optional but needed for decoding to be useful.
pub fn parse_event(sig: &str) -> Result<EventSig> {
    let s = sig.trim().trim_end_matches(';').trim();
    let s = s.strip_prefix("event ").unwrap_or(s).trim();
    let open = s.find('(').context("event signature needs parentheses, e.g. Transfer(address,address,uint256)")?;
    if !s.ends_with(')') {
        bail!("event signature must end with ')'");
    }
    let name = s[..open].trim();
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$') {
        bail!("invalid event name {name:?}");
    }
    let inner = s[open + 1..s.len() - 1].trim();
    let mut params = vec![];
    if !inner.is_empty() {
        for (i, part) in split_top_level(inner).into_iter().enumerate() {
            let part = part.trim();
            if part.is_empty() {
                bail!("empty parameter in event signature");
            }
            // The type runs to the first whitespace outside parentheses.
            let mut depth = 0i32;
            let mut end = part.len();
            for (j, ch) in part.char_indices() {
                match ch {
                    '(' => depth += 1,
                    ')' => depth -= 1,
                    c if c.is_whitespace() && depth == 0 => {
                        end = j;
                        break;
                    }
                    _ => {}
                }
            }
            let (ty, rest) = part.split_at(end);
            let (mut indexed, mut pname) = (false, None);
            for tok in rest.split_whitespace() {
                if tok == "indexed" { indexed = true } else { pname = Some(tok.to_string()) }
            }
            params.push(Param { ty: normalize_type(ty), name: pname.unwrap_or_else(|| format!("arg{i}")), indexed });
        }
    }
    let canonical = format!("{name}({})", params.iter().map(|p| p.ty.as_str()).collect::<Vec<_>>().join(","));
    let topic0 = format!("0x{}", hex::encode(keccak256(canonical.as_bytes())));
    Ok(EventSig { name: name.to_string(), params, canonical, topic0 })
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Address,
    Bool,
    Uint,
    Int,
    FixedBytes(usize),
    Bytes,
    Str,
    Unsupported,
}

fn kind(ty: &str) -> Kind {
    if ty.contains('[') || ty.starts_with('(') {
        return Kind::Unsupported;
    }
    match ty {
        "address" => Kind::Address,
        "bool" => Kind::Bool,
        "bytes" => Kind::Bytes,
        "string" => Kind::Str,
        t if t.starts_with("uint") => Kind::Uint,
        t if t.starts_with("int") => Kind::Int,
        t if t.starts_with("bytes") => match t[5..].parse::<usize>() {
            Ok(n) if (1..=32).contains(&n) => Kind::FixedBytes(n),
            _ => Kind::Unsupported,
        },
        _ => Kind::Unsupported,
    }
}

fn decode_word(k: Kind, w: &[u8]) -> Value {
    match k {
        Kind::Address => json!(format!("0x{}", hex::encode(&w[12..32]))),
        Kind::Bool => json!(w[31] != 0),
        Kind::Uint => json!(uint_to_dec(w)),
        Kind::Int => {
            if w[0] & 0x80 == 0 {
                json!(uint_to_dec(w))
            } else {
                // Two's complement: invert and add one.
                let mut neg: Vec<u8> = w.iter().map(|b| !b).collect();
                for b in neg.iter_mut().rev() {
                    let (v, carry) = b.overflowing_add(1);
                    *b = v;
                    if !carry {
                        break;
                    }
                }
                json!(format!("-{}", uint_to_dec(&neg)))
            }
        }
        Kind::FixedBytes(n) => json!(format!("0x{}", hex::encode(&w[..n]))),
        _ => json!(format!("0x{}", hex::encode(w))),
    }
}

fn word_usize(w: &[u8]) -> Option<usize> {
    if w[..24].iter().any(|b| *b != 0) {
        return None;
    }
    Some(u64::from_be_bytes(w[24..32].try_into().ok()?) as usize)
}

/// Decode a log against a signature. Returns None if the log does not fit it.
///
/// Integers come back as decimal strings (they do not fit in JSON numbers).
/// Indexed dynamic values are only available as their hash, as on-chain.
/// If the event has array or tuple data, non-indexed arguments are left out
/// and the caller still has the raw `data`.
pub fn decode(sig: &EventSig, topics: &[String], data_hex: &str) -> Option<Value> {
    if topics.first().map(|t| t.to_lowercase()) != Some(sig.topic0.clone()) {
        return None;
    }
    let indexed: Vec<&Param> = sig.params.iter().filter(|p| p.indexed).collect();
    let plain: Vec<&Param> = sig.params.iter().filter(|p| !p.indexed).collect();
    if topics.len() != indexed.len() + 1 {
        return None;
    }
    let mut args = Map::new();
    for (p, topic) in indexed.iter().zip(&topics[1..]) {
        let w = unhex(topic).filter(|w| w.len() == 32)?;
        let k = match kind(&p.ty) {
            Kind::Bytes | Kind::Str | Kind::Unsupported => Kind::FixedBytes(32),
            k => k,
        };
        args.insert(p.name.clone(), decode_word(k, &w));
    }
    let data = unhex(data_hex)?;
    let mut complete = true;
    if plain.iter().all(|p| kind(&p.ty) != Kind::Unsupported) {
        if data.len() < 32 * plain.len() {
            return None;
        }
        for (i, p) in plain.iter().enumerate() {
            let w = &data[32 * i..32 * i + 32];
            let v = match kind(&p.ty) {
                k @ (Kind::Bytes | Kind::Str) => {
                    let off = word_usize(w)?;
                    let len = word_usize(data.get(off..off.checked_add(32)?)?)?;
                    let body = data.get(off + 32..(off + 32).checked_add(len)?)?;
                    if k == Kind::Str { json!(String::from_utf8_lossy(body)) } else { json!(format!("0x{}", hex::encode(body))) }
                }
                k => decode_word(k, w),
            };
            args.insert(p.name.clone(), v);
        }
    } else {
        complete = false;
    }
    Some(json!({"name": sig.name, "signature": sig.canonical, "args": args, "complete": complete}))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

    #[test]
    fn well_known_topic_hashes() {
        let t = parse_event("event Transfer(address indexed from, address indexed to, uint256 value);").unwrap();
        assert_eq!(t.canonical, "Transfer(address,address,uint256)");
        assert_eq!(t.topic0, TRANSFER);
        let a = parse_event("Approval(address,address,uint)").unwrap();
        assert_eq!(a.topic0, "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925");
        // Uniswap V2 Sync(uint112,uint112)
        let s = parse_event("Sync(uint112 reserve0, uint112 reserve1)").unwrap();
        assert_eq!(s.topic0, "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1");
    }

    #[test]
    fn decimal_conversion() {
        assert_eq!(uint_to_dec(&[]), "0");
        assert_eq!(uint_to_dec(&[0; 32]), "0");
        assert_eq!(quantity_to_dec("0xde0b6b3a7640000").unwrap(), "1000000000000000000");
        assert_eq!(quantity_to_dec("0x3b9aca00").unwrap(), "1000000000");
        assert_eq!(uint_to_dec(&[0xff; 32]), "115792089237316195423570985008687907853269984665640564039457584007913129639935");
    }

    #[test]
    fn decodes_erc20_transfer() {
        let sig = parse_event("Transfer(address indexed from, address indexed to, uint256 value)").unwrap();
        let topics = vec![
            TRANSFER.to_string(),
            "0x000000000000000000000000a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48".to_string(),
            "0x000000000000000000000000dac17f958d2ee523a2206206994597c13d831ec7".to_string(),
        ];
        let data = "0x00000000000000000000000000000000000000000000000000000000000f4240";
        let d = decode(&sig, &topics, data).unwrap();
        assert_eq!(d["args"]["from"], "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48");
        assert_eq!(d["args"]["to"], "0xdac17f958d2ee523a2206206994597c13d831ec7");
        assert_eq!(d["args"]["value"], "1000000");
        assert_eq!(d["complete"], true);
    }

    #[test]
    fn decodes_dynamic_and_signed_values() {
        let sig = parse_event("Note(int256 delta, string memo, bool ok)").unwrap();
        // delta = -2, memo offset = 0x60, ok = true, then len 2 + "hi"
        let words = ["f".repeat(63) + "e", format!("{:064x}", 0x60), format!("{:064x}", 1), format!("{:064x}", 2), format!("{:0<64}", "6869")];
        let data = format!("0x{}", words.concat());
        let d = decode(&sig, std::slice::from_ref(&sig.topic0), &data).unwrap();
        assert_eq!(d["args"]["delta"], "-2");
        assert_eq!(d["args"]["memo"], "hi");
        assert_eq!(d["args"]["ok"], true);
    }

    #[test]
    fn mismatched_or_truncated_logs_do_not_decode() {
        let sig = parse_event("Transfer(address indexed from, address indexed to, uint256 value)").unwrap();
        // ERC-721 Transfer has the same topic0 but four topics.
        let t = "0x0000000000000000000000000000000000000000000000000000000000000001".to_string();
        assert!(decode(&sig, &[TRANSFER.to_string(), t.clone(), t.clone(), t.clone()], "0x").is_none());
        assert!(decode(&sig, &[TRANSFER.to_string(), t.clone(), t], "0x00").is_none());
        // Out-of-range string offset must not panic.
        let s = parse_event("M(string memo)").unwrap();
        assert!(decode(&s, std::slice::from_ref(&s.topic0), &format!("0x{}", "f".repeat(64))).is_none());
    }

    #[test]
    fn arrays_are_hashed_canonically_but_not_decoded() {
        let sig = parse_event("Batch(address indexed op, uint[] ids)").unwrap();
        assert_eq!(sig.canonical, "Batch(address,uint256[])");
        let d = decode(&sig, &[sig.topic0.clone(), format!("0x{:064x}", 7)], "0x").unwrap();
        assert_eq!(d["complete"], false);
        assert_eq!(d["args"]["op"], "0x0000000000000000000000000000000000000007");
    }
}
