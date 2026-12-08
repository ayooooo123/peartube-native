use std::net::SocketAddr;

use anyhow::{Context, bail};
use url::Url;

use crate::metainfo::InfoHash;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MagnetLink {
    pub info_hash: InfoHash,
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
    pub peer_hints: Vec<SocketAddr>,
    pub web_seeds: Vec<String>,
}

pub fn parse_magnet(uri: &str) -> anyhow::Result<MagnetLink> {
    let parsed = Url::parse(uri).with_context(|| format!("invalid magnet URI: {uri}"))?;
    if parsed.scheme() != "magnet" {
        bail!("expected magnet scheme, got {}", parsed.scheme());
    }

    let mut info_hash: Option<InfoHash> = None;
    let mut display_name: Option<String> = None;
    let mut trackers: Vec<String> = Vec::new();
    let mut peer_hints: Vec<SocketAddr> = Vec::new();
    let mut web_seeds: Vec<String> = Vec::new();

    for (k, v) in parsed.query_pairs() {
        let val = v.trim();
        if k == "xt" {
            if let Some(rest) = val.strip_prefix("urn:btih:").or_else(|| {
                val.get(..9)
                    .filter(|p| p.eq_ignore_ascii_case("urn:btih:"))
                    .and_then(|_| val.get(9..))
            }) {
                let ih = if rest.len() == 40 {
                    InfoHash::from_hex(rest)?
                } else if rest.len() == 32 {
                    InfoHash::from_base32(rest)?
                } else {
                    bail!("unsupported btih length {}", rest.len());
                };
                if info_hash.is_none() {
                    info_hash = Some(ih);
                }
            }
        } else if k == "dn" && !val.is_empty() && display_name.is_none() {
            display_name = Some(val.to_owned());
        } else if k == "tr" && !val.is_empty() {
            if !trackers.iter().any(|t| t == val) {
                trackers.push(val.to_owned());
            }
        } else if k == "x.pe" {
            if let Ok(addr) = val.parse::<SocketAddr>()
                && !peer_hints.contains(&addr)
            {
                peer_hints.push(addr);
            }
        } else if k == "ws" && !val.is_empty() && !web_seeds.iter().any(|w| w == val) {
            web_seeds.push(val.to_owned());
        }
    }

    let info_hash = info_hash.context("magnet URI missing xt=urn:btih:...")?;
    Ok(MagnetLink {
        info_hash,
        display_name,
        trackers,
        peer_hints,
        web_seeds,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hex_and_base32_magnets() {
        let m1 = parse_magnet(
            "magnet:?xt=urn:btih:0123456789ABCDEF0123456789abcdef01234567&dn=Big%20Buck&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce&x.pe=127.0.0.1:6881&x.pe=[::1]:6882",
        )
        .unwrap();
        assert_eq!(
            m1.info_hash.to_hex(),
            "0123456789abcdef0123456789abcdef01234567"
        );
        assert_eq!(m1.display_name.as_deref(), Some("Big Buck"));
        assert_eq!(
            m1.trackers,
            vec!["udp://tracker.opentrackr.org:1337/announce"]
        );
        assert_eq!(m1.peer_hints.len(), 2);

        let m2 = parse_magnet("magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap();
        assert_eq!(m2.info_hash.0, [0u8; 20]);

        assert!(parse_magnet("http://example.com").is_err());
        assert!(parse_magnet("magnet:?dn=NoHash").is_err());
    }
}
