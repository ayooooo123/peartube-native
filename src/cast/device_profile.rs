//! Device capability profiles for Google Cast (Chromecast) targets.
//!
//! Measured hardware envelope:
//! - Legacy / 2nd-gen Cast (e.g., firmware 1.56.500000, Chromium 90.0.4430.225, armv7l):
//!   MP4 H.264/AAC up to 1080p passes; VP9 WebM fails (media code 4 / CAF 104/905);
//!   HLS `.m3u8` stalls in BUFFERING.
//! - Ultra / 4K / Google TV / Shield:
//!   MP4 + MPEG-TS/HLS, H.264/VP9/AV1, AAC/Opus up to 2160p.

use serde::{Deserialize, Serialize};

/// Playback capabilities for a Cast receiver target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceProfile {
    pub id: String,
    pub label: String,
    pub containers: Vec<String>,
    pub video: Vec<String>,
    pub audio: Vec<String>,
    pub max_height: u32,
    pub hls: bool,
}

impl DeviceProfile {
    /// Conservative 2nd-gen / default Cast profile (MP4 H.264/AAC up to 1080p, no HLS).
    pub fn legacy_cast() -> Self {
        Self {
            id: "chromecast-legacy".to_owned(),
            label: "Chromecast (H.264/AAC 1080p)".to_owned(),
            containers: vec!["mp4".to_owned()],
            video: vec!["h264".to_owned()],
            audio: vec!["aac".to_owned()],
            max_height: 1080,
            hls: false,
        }
    }

    /// Ultra / 4K / Google TV / Shield profile (MP4 & TS/HLS, H.264/VP9/AV1, AAC/Opus up to 2160p).
    pub fn ultra_4k() -> Self {
        Self {
            id: "chromecast-4k".to_owned(),
            label: "Chromecast 4K / Google TV".to_owned(),
            containers: vec!["mp4".to_owned(), "ts".to_owned()],
            video: vec!["h264".to_owned(), "vp9".to_owned(), "av1".to_owned()],
            audio: vec!["aac".to_owned(), "opus".to_owned()],
            max_height: 2160,
            hls: true,
        }
    }

    pub fn supports_container(&self, container: &str) -> bool {
        let norm = container.trim().to_ascii_lowercase();
        self.containers
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&norm))
    }

    pub fn supports_video(&self, codec: &str) -> bool {
        let norm = codec.trim().to_ascii_lowercase();
        self.video.iter().any(|c| c.eq_ignore_ascii_case(&norm))
    }

    pub fn supports_audio(&self, codec: &str) -> bool {
        let norm = codec.trim().to_ascii_lowercase();
        self.audio.iter().any(|c| c.eq_ignore_ascii_case(&norm))
    }

    pub fn allows_height(&self, height: u32) -> bool {
        height == 0 || height <= self.max_height
    }
}

impl Default for DeviceProfile {
    fn default() -> Self {
        Self::legacy_cast()
    }
}

fn contains_token(haystack: &str, token: &str) -> bool {
    haystack
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|part| part.eq_ignore_ascii_case(token))
}

fn is_high_tier_text(raw: &str) -> bool {
    let low = raw.to_ascii_lowercase();
    low.contains("google tv")
        || low.contains("googletv")
        || low.contains("chromecast ultra")
        || low.contains("android tv")
        || low.contains("shield")
        || contains_token(&low, "ultra")
        || contains_token(&low, "4k")
        || contains_token(&low, "uhd")
        || contains_token(&low, "2160p")
}

fn is_legacy_ua(ua: &str) -> bool {
    let low = ua.to_ascii_lowercase();
    low.contains("crkey/1.56")
        || (low.contains("armv7l") && low.contains("chrome/90."))
        || low.contains("eureka dongle")
}

/// Select the playback capability profile for a Cast device from its mDNS model,
/// optional receiver user-agent, and friendly name.
///
/// Defaults conservatively to the 2nd-gen H.264/AAC 1080p profile when uncertain so
/// legacy Cast hardware never receives unplayable VP9 WebM or HLS manifests.
pub fn profile_for_device(
    model: Option<&str>,
    user_agent: Option<&str>,
    friendly_name: Option<&str>,
) -> DeviceProfile {
    let model_text = model.unwrap_or("").trim();
    let ua_text = user_agent.unwrap_or("").trim();
    let name_text = friendly_name.unwrap_or("").trim();

    if !model_text.is_empty() && is_high_tier_text(model_text) {
        return DeviceProfile::ultra_4k();
    }
    if !ua_text.is_empty() && is_legacy_ua(ua_text) {
        return DeviceProfile::legacy_cast();
    }
    if !ua_text.is_empty() && is_high_tier_text(ua_text) {
        return DeviceProfile::ultra_4k();
    }
    if !name_text.is_empty() && is_high_tier_text(name_text) {
        return DeviceProfile::ultra_4k();
    }
    DeviceProfile::legacy_cast()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gen2_chromecast_uses_legacy_profile() {
        let profile = profile_for_device(
            Some("Chromecast"),
            Some(
                "Mozilla/5.0 (X11; Linux armv7l) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/90.0.4430.225 Safari/537.36 CrKey/1.56.500000",
            ),
            Some("Living Room TV"),
        );
        assert_eq!(profile.containers, vec!["mp4"]);
        assert_eq!(profile.video, vec!["h264"]);
        assert_eq!(profile.audio, vec!["aac"]);
        assert_eq!(profile.max_height, 1080);
        assert!(!profile.hls);
    }

    #[test]
    fn unknown_device_defaults_conservatively_to_legacy_profile() {
        let profile = profile_for_device(None, None, None);
        assert_eq!(profile, DeviceProfile::legacy_cast());
        assert!(!profile.hls);
        assert_eq!(profile.max_height, 1080);
    }

    #[test]
    fn ultra_and_google_tv_and_shield_use_4k_profile() {
        for (model, ua, name) in [
            (Some("Chromecast Ultra"), None, Some("Bedroom TV")),
            (Some("Chromecast with Google TV"), None, Some("Den TV")),
            (Some("SHIELD Android TV"), None, Some("Theater")),
            (None, None, Some("Office 4K TV")),
            (Some("Google TV Streamer"), None, None),
        ] {
            let profile = profile_for_device(model, ua, name);
            assert_eq!(profile.containers, vec!["mp4", "ts"]);
            assert_eq!(profile.video, vec!["h264", "vp9", "av1"]);
            assert_eq!(profile.audio, vec!["aac", "opus"]);
            assert_eq!(profile.max_height, 2160);
            assert!(profile.hls);
        }
    }

    #[test]
    fn legacy_ua_wins_over_4k_friendly_name_on_gen2_dongle() {
        let profile = profile_for_device(
            Some("Chromecast"),
            Some("Mozilla/5.0 (X11; Linux armv7l) Chrome/90.0.4430.225 CrKey/1.56.500000"),
            Some("4K Living Room TV"),
        );
        assert_eq!(profile, DeviceProfile::legacy_cast());
    }
}
