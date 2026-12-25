//! The title a save gets (`src/save-title.js`). Everybody with the channel link reads the title of every entry, private
//! ones too, and a link can hold a token: a title never contains one.

use serde_json::{Value, json};
use url::Url;

use crate::diagnostics::iso_date;
use crate::identify::{decode_uri_component, host_of};
use crate::protocol::{Music, clean_music, is_js_space, js_trim};

/// Where the first link of `word` starts: a scheme with `://` (plain or percent-encoded), `magnet:?` or
/// `peartube:…/`.
fn link_start(word: &str) -> Option<usize> {
    // ASCII only, so every offset below is also an offset in `word`.
    let lower = word.to_ascii_lowercase();
    let is_scheme = |b: u8| b.is_ascii_alphanumeric() || b"+.-".contains(&b);
    let scheme = lower
        .match_indices([':', '%'])
        .filter(|(at, _)| {
            let rest = lower.get(*at..).unwrap_or_default();
            rest.strip_prefix(':')
                .or_else(|| rest.strip_prefix("%3a"))
                .is_some_and(|rest| rest.starts_with("//") || rest.starts_with("%2f%2f"))
        })
        .find_map(|(at, _)| {
            let bytes = &lower.as_bytes()[..at];
            let run = bytes.iter().rev().take(16).take_while(|b| is_scheme(**b));
            let from = at - run.count();
            (from..at).find(|&i| bytes[i].is_ascii_alphabetic())
        });
    let peartube = lower
        .match_indices("peartube:")
        .find(|(at, name)| {
            let rest = lower.get(at + name.len()..).unwrap_or_default();
            rest.trim_start_matches(|c: char| c.is_ascii_lowercase())
                .starts_with('/')
        })
        .map(|(at, _)| at);
    [scheme, lower.find("magnet:?"), peartube]
        .into_iter()
        .flatten()
        .min()
}

/// The ways to write the link of a save without its scheme, longest first. A bare host is not one: it says nothing
/// secret.
fn forms_of(link: &str) -> Vec<String> {
    let Ok(url) = Url::parse(link) else {
        return Vec::new();
    };
    let href = url.as_str();
    let mut forms = Vec::new();
    for full in [js_trim(link), href, href.split('#').next().unwrap_or(href)] {
        for text in [Some(full.to_owned()), decode_uri_component(full)]
            .into_iter()
            .flatten()
        {
            let rest = match text.find('/') {
                Some(at) => text[at..].strip_prefix("//").unwrap_or(&text),
                None => &text,
            };
            let rest = rest.strip_suffix('/').unwrap_or(rest);
            let no_user = match rest.find(['/', '@']) {
                Some(at) => rest[at..].strip_prefix('@').unwrap_or(rest),
                None => rest,
            };
            for form in [rest, no_user] {
                if form.contains(['/', '?']) {
                    forms.push(form.to_owned());
                }
            }
        }
    }
    forms.sort_by_key(|form| std::cmp::Reverse(form.len()));
    forms.dedup();
    forms
}

/// Cuts every link out of `text`: `link` in each way to write it, then whatever starts with a scheme, up to the next
/// space. Text without a link comes back as it was; empty when the rest has no letter or digit.
pub(crate) fn without_links(text: &str, link: &str) -> String {
    let mut out = text.to_owned();
    for form in forms_of(link) {
        while let Some(at) = out.find(&form) {
            let after = at + form.len();
            let end = out[after..]
                .find(is_js_space)
                .map_or(out.len(), |space| after + space);
            out.replace_range(at..end, "");
        }
    }
    let cut: String = out
        .split_inclusive(is_js_space)
        .map(|part| {
            let word = part.trim_end_matches(is_js_space);
            match link_start(word) {
                Some(at) => format!("{}{}", &word[..at], &part[word.len()..]),
                None => part.to_owned(),
            }
        })
        .collect();
    let out = if cut == text {
        cut
    } else {
        let words: Vec<&str> = cut.split(is_js_space).filter(|w| !w.is_empty()).collect();
        words
            .join(" ")
            .trim_matches(|c: char| is_js_space(c) || "-–—:|·,([<{\"'“‘".contains(c))
            .to_owned()
    };
    if out.contains(char::is_alphanumeric) {
        out
    } else {
        String::new()
    }
}

/// An address or a name of the home network is not a host to show.
fn is_site(host: &str) -> bool {
    host.contains('.')
        && !host.starts_with('[')
        && !host.chars().all(|c| c.is_ascii_digit() || c == '.')
        && ![".internal", ".local", ".lan", ".home.arpa"]
            .iter()
            .any(|end| host.ends_with(end))
}

/// `title` without its links; without a title "Private video", else the host of `link` (or of the link that was the
/// title) and the date of the save (`at`, in milliseconds), else "Untitled".
pub(crate) fn save_title(title: &str, link: &str, private: bool, at: u64) -> String {
    let clean = without_links(title, link);
    if !clean.is_empty() {
        return clean;
    }
    if private {
        return "Private video".to_owned();
    }
    let host = match host_of(link) {
        host if host.is_empty() => host_of(js_trim(title)),
        host => host,
    };
    if is_site(&host) {
        format!("{host} {}", iso_date(at))
    } else {
        "Untitled".to_owned()
    }
}

/// The music fields of a save are as public as its title.
pub(crate) fn save_music(music: Option<&Value>, link: &str) -> Option<Music> {
    let mut music = music.filter(|music| music.is_object())?.clone();
    for key in ["title", "artist"] {
        if let Some(text) = music.get(key).and_then(Value::as_str) {
            music[key] = json!(without_links(text, link));
        }
    }
    clean_music(Some(&music))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINK: &str =
        "https://user:tok3nZq81@cdn.example.com/dl/tok3nZq81/movie.mp4?sig=tok3nZq81#t";
    // 2026-12-25T07:00:00Z
    const AT: u64 = 1_798_182_000_000;

    fn title(text: &str) -> String {
        save_title(text, LINK, false, AT)
    }

    #[test]
    fn a_link_is_never_a_title() {
        let named = "cdn.example.com 2026-12-25";
        for text in [
            "",
            LINK,
            &LINK[8..],
            "cdn.example.com/dl/tok3nZq81/movie.mp4?sig=tok3nZq81",
            "HTTPS%3A%2F%2Fcdn.example.com%2Fdl%2Ftok3nZq81",
            "https://other.example/tok3nZq81",
            "magnet:?xt=urn:btih:tok3nZq81",
            "peartube://watch/tok3nZq81",
        ] {
            assert_eq!(title(text), named, "{text}");
        }
        assert_eq!(save_title(LINK, "", false, AT), named);
        assert_eq!(save_title(LINK, LINK, true, AT), "Private video");
        for local in [
            "http://10.0.0.5/x",
            "http://nas.local/x",
            "http://[::1]/x",
            "",
        ] {
            assert_eq!(save_title("", local, false, AT), "Untitled", "{local}");
        }
    }

    #[test]
    fn a_link_inside_a_title_is_cut_and_the_rest_stays() {
        assert_eq!(title(&format!("Look {LINK} now")), "Look now");
        assert_eq!(title(&format!("Holiday ({LINK})")), "Holiday");
        for text in ["Film: 24/7", "Größe  2x", "AC/DC - T.N.T.", "What? 3%"] {
            assert_eq!(title(text), text);
        }
    }

    #[test]
    fn the_music_fields_hold_no_link() {
        let music = json!({ "title": LINK, "artist": format!("Band {LINK}"), "dzAlbum": "7" });
        let clean = save_music(Some(&music), LINK).expect("music");
        assert_eq!(clean.title, None);
        assert_eq!(clean.artist.as_deref(), Some("Band"));
        assert_eq!(clean.dz_album.as_deref(), Some("7"));
    }
}
