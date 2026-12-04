//! Minimal `regex` shim for `librqbit`'s unused `only_files_regex` option, avoiding
//! ~1.5-2 MB of `regex-automata` / `regex-syntax` Unicode DFA tables in `peartube-native-ffi`.
//! Supports simple literal and `.*` wildcard matching (with optional `(?i)` prefix) so basic
//! file filters still work if ever passed.

use std::fmt;

#[derive(Debug, Clone)]
pub struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

#[derive(Debug, Clone)]
pub struct Regex {
    case_insensitive: bool,
    anchored_start: bool,
    anchored_end: bool,
    parts: Vec<String>,
}

impl Regex {
    pub fn new(pattern: &str) -> Result<Self, Error> {
        let mut pat = pattern;
        let mut case_insensitive = false;
        if let Some(rest) = pat.strip_prefix("(?i)") {
            case_insensitive = true;
            pat = rest;
        }
        let anchored_start = pat.starts_with('^');
        if anchored_start {
            pat = &pat[1..];
        }
        let anchored_end = pat.ends_with('$');
        if anchored_end {
            pat = &pat[..pat.len() - 1];
        }
        let raw_parts: Vec<String> = pat
            .split(".*")
            .map(|s| {
                let unescaped = s.replace("\\.", ".");
                if case_insensitive {
                    unescaped.to_ascii_lowercase()
                } else {
                    unescaped
                }
            })
            .collect();
        Ok(Self {
            case_insensitive,
            anchored_start,
            anchored_end,
            parts: raw_parts,
        })
    }

    pub fn is_match(&self, text: &str) -> bool {
        let hay = if self.case_insensitive {
            text.to_ascii_lowercase()
        } else {
            text.to_owned()
        };
        if self.parts.is_empty() {
            return true;
        }
        let mut pos = 0usize;
        for (idx, part) in self.parts.iter().enumerate() {
            if part.is_empty() {
                continue;
            }
            let is_first = idx == 0;
            let is_last = idx + 1 == self.parts.len();
            if is_first && self.anchored_start {
                if !hay[pos..].starts_with(part.as_str()) {
                    return false;
                }
                pos += part.len();
            } else if is_last && self.anchored_end {
                return hay[pos..].ends_with(part.as_str());
            } else if let Some(found) = hay[pos..].find(part.as_str()) {
                pos += found + part.len();
            } else {
                return false;
            }
        }
        if self.anchored_end
            && let Some(last) = self.parts.last()
            && !last.is_empty()
        {
            return hay.ends_with(last.as_str());
        }
        true
    }
}

pub mod bytes {
    use super::Error;

    #[derive(Debug, Clone)]
    pub struct Regex(super::Regex);

    impl Regex {
        pub fn new(pattern: &str) -> Result<Self, Error> {
            super::Regex::new(pattern).map(Self)
        }

        pub fn is_match(&self, text: &[u8]) -> bool {
            std::str::from_utf8(text).is_ok_and(|s| self.0.is_match(s))
        }
    }
}
