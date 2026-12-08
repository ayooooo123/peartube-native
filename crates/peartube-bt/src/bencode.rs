use std::collections::BTreeMap;

use anyhow::{Context, bail};

const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BVal<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<BVal<'a>>),
    Dict(Vec<(&'a [u8], BVal<'a>)>),
}

impl<'a> BVal<'a> {
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(b) => Some(b),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&'a str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn as_list(&self) -> Option<&[BVal<'a>]> {
        match self {
            Self::List(l) => Some(l),
            _ => None,
        }
    }

    pub fn as_dict(&self) -> Option<&[(&'a [u8], BVal<'a>)]> {
        match self {
            Self::Dict(d) => Some(d),
            _ => None,
        }
    }

    pub fn dict_get(&self, key: &[u8]) -> Option<&BVal<'a>> {
        let entries = self.as_dict()?;
        entries.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
    }

    pub fn to_owned_val(&self) -> BValOwned {
        match self {
            Self::Int(v) => BValOwned::Int(*v),
            Self::Bytes(b) => BValOwned::Bytes(b.to_vec()),
            Self::List(items) => BValOwned::List(items.iter().map(BVal::to_owned_val).collect()),
            Self::Dict(entries) => {
                let mut map = BTreeMap::new();
                for (k, v) in entries {
                    map.insert((*k).to_vec(), v.to_owned_val());
                }
                BValOwned::Dict(map)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BValOwned {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<BValOwned>),
    Dict(BTreeMap<Vec<u8>, BValOwned>),
}

impl BValOwned {
    pub fn bytes(s: impl AsRef<[u8]>) -> Self {
        Self::Bytes(s.as_ref().to_vec())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Self::Int(v) => {
                out.push(b'i');
                out.extend_from_slice(v.to_string().as_bytes());
                out.push(b'e');
            }
            Self::Bytes(b) => {
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(b);
            }
            Self::List(items) => {
                out.push(b'l');
                for item in items {
                    item.encode_into(out);
                }
                out.push(b'e');
            }
            Self::Dict(map) => {
                out.push(b'd');
                for (k, v) in map {
                    out.extend_from_slice(k.len().to_string().as_bytes());
                    out.push(b':');
                    out.extend_from_slice(k);
                    v.encode_into(out);
                }
                out.push(b'e');
            }
        }
    }
}

pub fn decode(input: &[u8]) -> anyhow::Result<BVal<'_>> {
    let (val, rest, _) = parse_value(input, 0, false, false)?;
    if !rest.is_empty() {
        bail!("trailing bytes after bencode value ({} bytes)", rest.len());
    }
    Ok(val)
}

pub fn decode_strict(input: &[u8]) -> anyhow::Result<BVal<'_>> {
    let (val, rest, _) = parse_value(input, 0, true, false)?;
    if !rest.is_empty() {
        bail!("trailing bytes after bencode value ({} bytes)", rest.len());
    }
    Ok(val)
}

pub fn decode_prefix(input: &[u8]) -> anyhow::Result<(BVal<'_>, &[u8])> {
    let (val, rest, _) = parse_value(input, 0, false, false)?;
    Ok((val, rest))
}

pub fn decode_with_info_slice(input: &[u8]) -> anyhow::Result<(BVal<'_>, Option<&[u8]>)> {
    let (val, rest, info_slice) = parse_value(input, 0, false, true)?;
    if !rest.is_empty() {
        bail!(
            "trailing bytes after torrent bencode ({} bytes)",
            rest.len()
        );
    }
    Ok((val, info_slice))
}

type ParsedValue<'a> = (BVal<'a>, &'a [u8], Option<&'a [u8]>);

fn parse_value<'a>(
    input: &'a [u8],
    depth: usize,
    strict_dict_order: bool,
    capture_top_info: bool,
) -> anyhow::Result<ParsedValue<'a>> {
    if depth > MAX_DEPTH {
        bail!("bencode nesting depth exceeded");
    }
    let Some(&first) = input.first() else {
        bail!("unexpected end of bencode input");
    };
    match first {
        b'i' => {
            let (v, rest) = parse_int(&input[1..])?;
            Ok((BVal::Int(v), rest, None))
        }
        b'l' => parse_list(&input[1..], depth + 1, strict_dict_order),
        b'd' => parse_dict(
            &input[1..],
            depth + 1,
            strict_dict_order,
            capture_top_info && depth == 0,
        ),
        b'0'..=b'9' => {
            let (b, rest) = parse_bytes(input)?;
            Ok((BVal::Bytes(b), rest, None))
        }
        other => bail!("invalid bencode tag byte: 0x{other:02x}"),
    }
}

fn parse_int(input: &[u8]) -> anyhow::Result<(i64, &[u8])> {
    let end = input
        .iter()
        .position(|&b| b == b'e')
        .context("unterminated bencode integer")?;
    let raw = &input[..end];
    if raw.is_empty() {
        bail!("empty bencode integer");
    }
    if raw == b"-0" {
        bail!("invalid bencode integer -0");
    }
    let digits = raw.strip_prefix(b"-").unwrap_or(raw);
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        bail!("malformed bencode integer");
    }
    if digits.len() > 1 && digits[0] == b'0' {
        bail!("leading zero in bencode integer");
    }
    let s = std::str::from_utf8(raw).context("non-utf8 integer")?;
    let val = s.parse::<i64>().context("bencode integer overflow")?;
    Ok((val, &input[end + 1..]))
}

fn parse_bytes(input: &[u8]) -> anyhow::Result<(&[u8], &[u8])> {
    let colon = input
        .iter()
        .position(|&b| b == b':')
        .context("unterminated bencode byte-string length")?;
    let len_raw = &input[..colon];
    if len_raw.is_empty() || !len_raw.iter().all(u8::is_ascii_digit) {
        bail!("invalid bencode byte-string length");
    }
    if len_raw.len() > 1 && len_raw[0] == b'0' {
        bail!("leading zero in bencode byte-string length");
    }
    let len_str = std::str::from_utf8(len_raw).context("non-utf8 length")?;
    let len = len_str
        .parse::<usize>()
        .context("byte-string length overflow")?;
    let payload = &input[colon + 1..];
    if payload.len() < len {
        bail!(
            "truncated bencode byte-string: needed {len}, got {}",
            payload.len()
        );
    }
    Ok((&payload[..len], &payload[len..]))
}

fn parse_list<'a>(
    mut cur: &'a [u8],
    depth: usize,
    strict_dict_order: bool,
) -> anyhow::Result<ParsedValue<'a>> {
    let mut items = Vec::new();
    loop {
        let Some(&b) = cur.first() else {
            bail!("unterminated bencode list");
        };
        if b == b'e' {
            return Ok((BVal::List(items), &cur[1..], None));
        }
        let (val, rest, _) = parse_value(cur, depth, strict_dict_order, false)?;
        items.push(val);
        cur = rest;
    }
}

fn parse_dict<'a>(
    mut cur: &'a [u8],
    depth: usize,
    strict_dict_order: bool,
    capture_info: bool,
) -> anyhow::Result<ParsedValue<'a>> {
    let mut entries: Vec<(&'a [u8], BVal<'a>)> = Vec::new();
    let mut prev_key: Option<&'a [u8]> = None;
    let mut info_slice: Option<&'a [u8]> = None;

    loop {
        let Some(&b) = cur.first() else {
            bail!("unterminated bencode dictionary");
        };
        if b == b'e' {
            return Ok((BVal::Dict(entries), &cur[1..], info_slice));
        }
        let (key, after_key) = parse_bytes(cur)?;
        if let Some(prev) = prev_key
            && strict_dict_order
            && key <= prev
        {
            bail!("bencode dictionary keys are not strictly sorted");
        }
        prev_key = Some(key);

        let val_start = after_key;
        let (val, after_val, _) = parse_value(val_start, depth, strict_dict_order, false)?;
        if capture_info && key == b"info" {
            let consumed = val_start.len() - after_val.len();
            info_slice = Some(&val_start[..consumed]);
        }
        entries.push((key, val));
        cur = after_val;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_canonical_bencode() {
        let mut inner = BTreeMap::new();
        inner.insert(b"z".to_vec(), BValOwned::Int(-42));
        inner.insert(b"a".to_vec(), BValOwned::bytes("hello"));
        let mut root = BTreeMap::new();
        root.insert(
            b"list".to_vec(),
            BValOwned::List(vec![BValOwned::Int(0), BValOwned::bytes(b"xy")]),
        );
        root.insert(b"info".to_vec(), BValOwned::Dict(inner));

        let encoded = BValOwned::Dict(root).encode();
        let (decoded, info_slice) = decode_with_info_slice(&encoded).unwrap();
        let raw_info = info_slice.expect("info slice");
        assert_eq!(raw_info, b"d1:a5:hello1:zi-42ee");
        assert_eq!(decoded.to_owned_val().encode(), encoded);
    }

    #[test]
    fn rejects_malformed_and_unsorted_bencode() {
        assert!(decode_strict(b"").is_err());
        assert!(decode_strict(b"i-0e").is_err());
        assert!(decode_strict(b"i01e").is_err());
        assert!(decode_strict(b"01:a").is_err());
        assert!(decode_strict(b"5:abc").is_err());
        assert!(decode_strict(b"li1e").is_err());
        assert!(decode_strict(b"d1:bi1e1:ai2ee").is_err());
        assert!(decode_strict(b"d1:ai1e1:ai2ee").is_err());
        assert!(decode_strict(b"i1eEXTRA").is_err());

        // External wire decode tolerates unsorted dictionary keys
        let unsorted = decode(b"d1:bi1e1:ai2ee").unwrap();
        assert_eq!(unsorted.dict_get(b"a").and_then(BVal::as_int), Some(2));
        assert_eq!(unsorted.dict_get(b"b").and_then(BVal::as_int), Some(1));
    }

    #[test]
    fn decode_prefix_leaves_trailing_slice() {
        let (val, rest) = decode_prefix(b"d1:ai1eeTRAILING").unwrap();
        assert_eq!(val.dict_get(b"a").and_then(BVal::as_int), Some(1));
        assert_eq!(rest, b"TRAILING");
    }
}
