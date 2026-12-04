use std::net::SocketAddr;

use url::Url;

use crate::config::ResolveOpts;

const MEDIA_EXTS: &[&str] = &[
    "mkv", "mp4", "m4v", "webm", "mov", "avi", "ts", "m2ts", "mpg", "mpeg", "wmv", "flv", "ogv",
    "mp3", "flac", "aac", "m4a", "ogg", "opus", "wav",
];

const VIDEO_EXTS: &[&str] = &[
    "mkv", "mp4", "m4v", "webm", "mov", "avi", "ts", "m2ts", "mpg", "mpeg", "wmv", "flv", "ogv",
];

#[derive(Debug, Clone)]
pub struct TorrentFileCandidate {
    pub idx: usize,
    pub name: String,
    pub len: u64,
    pub padding: bool,
}

pub fn parse_magnet_peer_hints(magnet: &str) -> Vec<SocketAddr> {
    let Ok(parsed) = Url::parse(magnet) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (k, v) in parsed.query_pairs() {
        if k == "x.pe"
            && let Ok(addr) = v.trim().parse::<SocketAddr>()
            && !out.contains(&addr)
        {
            out.push(addr);
        }
    }
    out
}

pub fn parse_magnet_trackers(magnet: &str) -> Vec<String> {
    let Ok(parsed) = Url::parse(magnet) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (k, v) in parsed.query_pairs() {
        if k == "tr" {
            let trimmed = v.trim();
            if !trimmed.is_empty() && !out.iter().any(|t| t == trimmed) {
                out.push(trimmed.to_owned());
            }
        }
    }
    out
}

pub fn merge_trackers(a: &[String], b: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    for tr in a.iter().chain(b.iter()) {
        if !tr.is_empty() && !out.iter().any(|existing| existing == tr) {
            out.push(tr.clone());
        }
    }
    out
}

pub fn merge_peers(a: &[SocketAddr], b: &[SocketAddr]) -> Vec<SocketAddr> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    for addr in a.iter().chain(b.iter()) {
        if !out.contains(addr) {
            out.push(*addr);
        }
    }
    out
}

fn extension_lower(name: &str) -> Option<String> {
    let (_, ext) = name.rsplit_once('.')?;
    Some(ext.to_ascii_lowercase())
}

pub fn is_media_file(name: &str) -> bool {
    extension_lower(name).is_some_and(|e| MEDIA_EXTS.contains(&e.as_str()))
}

pub fn is_video_file(name: &str) -> bool {
    extension_lower(name).is_some_and(|e| VIDEO_EXTS.contains(&e.as_str()))
}

pub fn guess_mime(filename: &str) -> &'static str {
    match extension_lower(filename).as_deref() {
        Some("mp4" | "m4v") => "video/mp4",
        Some("webm") => "video/webm",
        Some("mov") => "video/quicktime",
        Some("avi") => "video/x-msvideo",
        Some("ts" | "m2ts") => "video/mp2t",
        Some("mpg" | "mpeg") => "video/mpeg",
        Some("mp3") => "audio/mpeg",
        Some("flac") => "audio/flac",
        Some("aac" | "m4a") => "audio/mp4",
        Some("ogg" | "opus") => "audio/ogg",
        Some("wav") => "audio/wav",
        _ => "video/x-matroska",
    }
}

fn is_sample_name(name: &str) -> bool {
    let low = name.to_ascii_lowercase();
    low.contains("sample") || low.contains("trailer") || low.contains("rarbg")
}

fn parse_uint_prefix(bytes: &[u8], start: usize) -> Option<(u32, usize)> {
    let mut i = start;
    if i >= bytes.len() || !bytes[i].is_ascii_digit() {
        return None;
    }
    let mut val: u32 = 0;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        val = val
            .checked_mul(10)?
            .checked_add(u32::from(bytes[i] - b'0'))?;
        i += 1;
    }
    Some((val, i))
}

fn skip_seps(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && matches!(bytes[i], b' ' | b'.' | b'_' | b'-') {
        i += 1;
    }
    i
}

fn matches_season_episode(name: &str, season: u32, episode: u32) -> bool {
    let b = name.as_bytes();
    for i in 0..b.len() {
        if i > 0 && b[i - 1].is_ascii_alphanumeric() {
            continue;
        }
        // Pattern 1: s0*{season}[ ._-]*e0*{episode}
        if matches!(b[i], b's' | b'S')
            && let Some((s, after_s)) = parse_uint_prefix(b, i + 1)
            && s == season
        {
            let j = skip_seps(b, after_s);
            if j < b.len()
                && matches!(b[j], b'e' | b'E')
                && let Some((e, end)) = parse_uint_prefix(b, j + 1)
                && e == episode
                && (end == b.len() || !b[end].is_ascii_digit())
            {
                return true;
            }
        }
        // Pattern 2: 0*{season}x0*{episode}
        if let Some((s, after_s)) = parse_uint_prefix(b, i)
            && s == season
            && after_s < b.len()
            && matches!(b[after_s], b'x' | b'X')
            && let Some((e, end)) = parse_uint_prefix(b, after_s + 1)
            && e == episode
            && (end == b.len() || !b[end].is_ascii_digit())
        {
            return true;
        }
        // Pattern 3: season[ ._-]*0*{season}[ ._-]*episode[ ._-]*0*{episode}
        if b.get(i..i + 6)
            .is_some_and(|w| w.eq_ignore_ascii_case(b"season"))
        {
            let after_kw = skip_seps(b, i + 6);
            if let Some((s, after_s)) = parse_uint_prefix(b, after_kw)
                && s == season
            {
                let before_ep = skip_seps(b, after_s);
                if b.get(before_ep..before_ep + 7)
                    .is_some_and(|w| w.eq_ignore_ascii_case(b"episode"))
                {
                    let after_ep_kw = skip_seps(b, before_ep + 7);
                    if let Some((e, end)) = parse_uint_prefix(b, after_ep_kw)
                        && e == episode
                        && (end == b.len() || !b[end].is_ascii_digit())
                    {
                        return true;
                    }
                }
            }
        }
    }
    false
}

pub fn pick_file<'a>(
    files: &'a [TorrentFileCandidate],
    opts: &ResolveOpts,
) -> anyhow::Result<&'a TorrentFileCandidate> {
    if files.is_empty() {
        anyhow::bail!("Torrent has no files");
    }

    if let Some(explicit) = opts.file_idx {
        let cand = files
            .iter()
            .find(|f| f.idx == explicit && !f.padding)
            .ok_or_else(|| anyhow::anyhow!("Requested fileIdx {explicit} is out of range"))?;
        return Ok(cand);
    }

    if let (Some(season), Some(episode)) = (opts.season, opts.episode) {
        let mut ep_matches: Vec<&TorrentFileCandidate> = files
            .iter()
            .filter(|f| !f.padding && f.len > 0 && is_media_file(&f.name))
            .filter(|f| matches_season_episode(&f.name, season, episode))
            .collect();
        if !ep_matches.is_empty() {
            ep_matches.sort_by_key(|f| (is_video_file(&f.name), !is_sample_name(&f.name), f.len));
            if let Some(best) = ep_matches.last() {
                return Ok(*best);
            }
        }
    }

    let non_padding_media: Vec<&TorrentFileCandidate> = files
        .iter()
        .filter(|f| !f.padding && f.len > 0 && is_media_file(&f.name))
        .collect();
    if !non_padding_media.is_empty()
        && let Some(best) = non_padding_media
            .iter()
            .copied()
            .max_by_key(|f| (is_video_file(&f.name), !is_sample_name(&f.name), f.len))
    {
        return Ok(best);
    }

    anyhow::bail!("Torrent contains no playable media files")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn magnet_peer_hints_parsed() {
        let mag = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Test&x.pe=127.0.0.1:6881&x.pe=127.0.0.1:6881&x.pe=bad&x.pe=[::1]:6882";
        let peers = parse_magnet_peer_hints(mag);
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0], "127.0.0.1:6881".parse().unwrap());
        assert_eq!(peers[1], "[::1]:6882".parse().unwrap());
    }

    #[test]
    fn magnet_trackers_parsed_and_merged() {
        let mag = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce&tr=udp%3A%2F%2Fopen.stealth.si%3A80%2Fannounce&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce";
        let trs = parse_magnet_trackers(mag);
        assert_eq!(
            trs,
            vec![
                "udp://tracker.opentrackr.org:1337/announce".to_owned(),
                "udp://open.stealth.si:80/announce".to_owned(),
            ]
        );
        let merged = merge_trackers(
            &trs,
            &[
                "udp://open.stealth.si:80/announce".to_owned(),
                "udp://tracker.torrent.eu.org:451/announce".to_owned(),
            ],
        );
        assert_eq!(merged.len(), 3);
    }

    #[test]
    fn pick_file_explicit_episode_and_largest_media() {
        let files = vec![
            TorrentFileCandidate {
                idx: 0,
                name: "readme.txt".to_owned(),
                len: 10_000_000,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 1,
                name: "Show.S01E01.1080p.mkv".to_owned(),
                len: 2_000_000,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 2,
                name: "Show.S01E02.1080p.mkv".to_owned(),
                len: 1_500_000,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 3,
                name: "Sample/Show.S01E02.sample.mkv".to_owned(),
                len: 500_000,
                padding: false,
            },
        ];

        let by_idx = pick_file(
            &files,
            &ResolveOpts {
                file_idx: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(by_idx.idx, 1);

        let by_ep = pick_file(
            &files,
            &ResolveOpts {
                season: Some(1),
                episode: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(by_ep.idx, 2);

        let largest_media = pick_file(&files, &ResolveOpts::default()).unwrap();
        assert_eq!(largest_media.idx, 1);
    }

    #[test]
    fn pick_file_zero_padded_nxmm_and_rejects_partial_number() {
        assert!(matches_season_episode("Show.01x02.720p.mkv", 1, 2));
        assert!(matches_season_episode("Show.1x02.720p.mkv", 1, 2));
        assert!(!matches_season_episode("Show.101x02.720p.mkv", 1, 2));
        assert!(!matches_season_episode("Show.01x20.720p.mkv", 1, 2));

        let files = vec![
            TorrentFileCandidate {
                idx: 0,
                name: "Show.101x02.720p.mkv".to_owned(),
                len: 5_000_000,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 1,
                name: "Show.01x02.720p.mkv".to_owned(),
                len: 2_000_000,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 2,
                name: "Sample/Show.S01E02.sample.mkv".to_owned(),
                len: 500_000,
                padding: false,
            },
        ];

        let picked = pick_file(
            &files,
            &ResolveOpts {
                season: Some(1),
                episode: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(picked.idx, 1);
    }

    #[test]
    fn pick_file_rejects_non_media_unless_explicit_idx() {
        let files = vec![
            TorrentFileCandidate {
                idx: 0,
                name: "readme.txt".to_owned(),
                len: 1024,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 1,
                name: "poster.jpg".to_owned(),
                len: 2048,
                padding: false,
            },
            TorrentFileCandidate {
                idx: 2,
                name: "release.nfo".to_owned(),
                len: 512,
                padding: false,
            },
        ];

        let auto_err = pick_file(&files, &ResolveOpts::default()).unwrap_err();
        assert!(
            auto_err.to_string().contains("no playable media"),
            "unexpected error: {auto_err}"
        );

        let explicit = pick_file(
            &files,
            &ResolveOpts {
                file_idx: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(explicit.idx, 1);
        assert_eq!(explicit.name, "poster.jpg");
    }
}
