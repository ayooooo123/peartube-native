//! The receiver identity file (`receiver.json`), pair codes and the pairing rate limit, ported
//! from `createReceiver`'s identity block plus `normalizePairCode`, `generatePairCode`,
//! `randomHex`, `safeEqual` and `checkPairRateLimit` in `src/cast.js`.

use std::fs;
use std::io;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use peeroxide::KeyPair;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::{clean_name, is_hex64};

use super::{CODE_ALPHABET, CastError};

/// Failures the pairing store can report.
#[derive(Debug)]
pub enum PairingError {
    Io(io::Error),
    Json(serde_json::Error),
    /// The identity file exists but holds no usable seed.
    Identity(String),
}

impl std::fmt::Display for PairingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PairingError::Io(e) => write!(f, "io: {e}"),
            PairingError::Json(e) => write!(f, "json: {e}"),
            PairingError::Identity(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for PairingError {}

impl From<io::Error> for PairingError {
    fn from(e: io::Error) -> Self {
        PairingError::Io(e)
    }
}

impl From<serde_json::Error> for PairingError {
    fn from(e: serde_json::Error) -> Self {
        PairingError::Json(e)
    }
}

/// `storage/receiver.json`; the field order is the file's own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiverIdentity {
    pub device_id: String,
    pub name: String,
    pub seed: String,
    pub pair_token: String,
    pub pair_code: String,
}

impl ReceiverIdentity {
    fn generate(name: &str) -> Self {
        Self {
            device_id: random_hex(16),
            name: clean_name(Some(name), "PearTube TV"),
            seed: random_hex(32),
            pair_token: random_hex(16),
            pair_code: generate_pair_code(),
        }
    }

    fn is_valid(&self) -> bool {
        is_hex64(&self.seed)
    }

    /// The seed as a 32-byte key, when the file holds a valid one.
    pub fn seed_bytes(&self) -> Option<[u8; 32]> {
        if !is_hex64(&self.seed) {
            return None;
        }
        let mut out = [0u8; 32];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&self.seed[i * 2..i * 2 + 2], 16).ok()?;
        }
        Some(out)
    }

    pub fn file(dir: &Path) -> PathBuf {
        dir.join("receiver.json")
    }

    /// Reads `receiver.json`, creating it when absent or invalid, and syncing a changed name —
    /// exactly what `createReceiver` does before it serves anything.
    pub fn load_or_create(dir: &Path, name: &str) -> Result<Self, PairingError> {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        let file = Self::file(dir);
        let existing = match fs::read(&file) {
            Ok(bytes) => match serde_json::from_slice::<Self>(&bytes) {
                Ok(id) if ReceiverIdentity::is_valid(&id) => Some(id),
                _ => {
                    crate::external::store::quarantine_corrupt_file(&file);
                    return Err(PairingError::Identity(
                        "corrupt receiver.json quarantined; never silently generates new identity/seed on first read, repeat read, or fresh restart".to_owned(),
                    ));
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                match crate::external::store::find_quarantine_backup(&file) {
                    Ok(None) => None,
                    Ok(Some(_)) => {
                        return Err(PairingError::Identity(
                            "receiver.json was quarantined earlier; refusing to regenerate identity/seed on repeat read or fresh restart".to_owned(),
                        ));
                    }
                    Err(err) => {
                        return Err(PairingError::Identity(format!(
                            "cannot check receiver.json backups ({err}); never silently generates new identity/seed"
                        )));
                    }
                }
            }
            // The file stays in place: it may hold the only copy of the seed.
            Err(err) => {
                return Err(PairingError::Identity(format!(
                    "unreadable receiver.json ({err}); never silently generates new identity/seed on first read, repeat read, or fresh restart"
                )));
            }
        };
        let identity = match existing {
            Some(mut identity) => {
                let clean = clean_name(Some(name), "PearTube TV");
                if !name.is_empty() && identity.name != clean {
                    identity.name = clean;
                    write_json_atomic(&file, &serde_json::to_value(&identity)?)?;
                }
                identity
            }
            None => {
                let identity = Self::generate(name);
                write_json_atomic(&file, &serde_json::to_value(&identity)?)?;
                identity
            }
        };
        Ok(identity)
    }
}

/// `writeJsonAtomic`: pretty JSON through `<file>.tmp`, mode 0600, then rename.
pub fn write_json_atomic(file: &Path, value: &Value) -> Result<(), PairingError> {
    let tmp = PathBuf::from(format!("{}.tmp", file.display()));
    let mut text = serde_json::to_string_pretty(value)?;
    // `writeJsonState` appends a trailing newline; keep the bytes byte-equal to the app's.
    text.push('\n');
    {
        use std::io::Write;
        let mut handle = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        handle.write_all(text.as_bytes())?;
        handle.sync_all()?;
    }
    fs::rename(&tmp, file)?;
    Ok(())
}

/// `normalizePairCode`: strip everything but ASCII alphanumerics, then upper-case.
pub fn normalize_pair_code(raw: Option<&str>) -> String {
    raw.unwrap_or_default()
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_uppercase)
        .collect()
}

/// `generatePairCode` over an already-drawn 6-byte buffer.
pub fn code_from_bytes(bytes: &[u8; 6]) -> String {
    bytes
        .iter()
        .map(|b| CODE_ALPHABET[usize::from(*b) % CODE_ALPHABET.len()] as char)
        .collect()
}

/// `generatePairCode`.
pub fn generate_pair_code() -> String {
    let mut bytes = [0u8; 6];
    rand::thread_rng().fill_bytes(&mut bytes);
    code_from_bytes(&bytes)
}

/// `randomHex(bytes)`.
pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buf);
    let mut out = String::with_capacity(bytes * 2);
    for byte in buf {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// `safeEqual`: equal length, non-empty, and compared without an early exit.
pub fn safe_equal(a: Option<&str>, b: Option<&str>) -> bool {
    let (a, b) = (
        a.unwrap_or_default().as_bytes(),
        b.unwrap_or_default().as_bytes(),
    );
    if a.is_empty() || a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// `failedPairings`: six failures per peer inside 15 s, or 24 across LAN / far peers.
#[derive(Debug, Default)]
pub struct PairLimiter {
    failures: Vec<u64>,
    peers: Vec<(String, Vec<u64>)>,
}

impl PairLimiter {
    const WINDOW_MS: u64 = 15_000;
    const MAX_PEER_FAILURES: usize = 6;
    const MAX_GLOBAL_FAILURES: usize = 24;

    pub fn check(&mut self, now_ms: u64) -> Result<(), CastError> {
        self.check_peer("", now_ms)
    }

    pub fn check_peer(&mut self, peer: &str, now_ms: u64) -> Result<(), CastError> {
        self.failures
            .retain(|at| now_ms.saturating_sub(*at) < Self::WINDOW_MS);
        let mut peer_count = 0usize;
        if let Some(pos) = self.peers.iter().position(|(k, _)| k == peer) {
            self.peers[pos]
                .1
                .retain(|at| now_ms.saturating_sub(*at) < Self::WINDOW_MS);
            peer_count = self.peers[pos].1.len();
            if peer_count == 0 {
                self.peers.remove(pos);
            }
        }
        if peer_count >= Self::MAX_PEER_FAILURES || self.failures.len() >= Self::MAX_GLOBAL_FAILURES
        {
            return Err(CastError::too_many(
                "Too many pairing attempts; wait 15 seconds",
            ));
        }
        Ok(())
    }

    pub fn record_failure(&mut self, now_ms: u64) {
        self.record_peer_failure("", now_ms);
    }

    pub fn record_peer_failure(&mut self, peer: &str, now_ms: u64) {
        self.failures.push(now_ms);
        if let Some((_, list)) = self.peers.iter_mut().find(|(k, _)| k == peer) {
            list.push(now_ms);
        } else {
            if self.peers.len() >= 256 {
                self.peers.remove(0);
            }
            self.peers.push((peer.to_owned(), vec![now_ms]));
        }
    }
}

/// `receiverKeyPair(storage)`: the key a receiver's node runs under, from the saved seed. A host
/// opens that node with it, so the key senders paired with stays the same after a restart.
pub fn receiver_key_pair(storage: &Path) -> Result<KeyPair, PairingError> {
    let identity = ReceiverIdentity::load_or_create(storage, "")?;
    let seed = identity
        .seed_bytes()
        .ok_or_else(|| PairingError::Identity("receiver.json holds no seed".into()))?;
    Ok(KeyPair::from_seed(seed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_codes_keep_the_alphabet_order_and_normalize() {
        assert_eq!(code_from_bytes(&[0, 1, 2, 3, 4, 5]), "234567");
        assert_eq!(normalize_pair_code(Some(" ab-c d1_2! ")), "ABCD12");
        assert_eq!(normalize_pair_code(None), "");
    }

    #[test]
    fn safe_equal_rejects_empty_and_differing_lengths() {
        assert!(!safe_equal(None, Some("")), "empty codes never match");
        assert!(!safe_equal(Some("abc"), Some("ab")));
        assert!(safe_equal(Some("ab"), Some("ab")));
        assert!(!safe_equal(Some("ab"), Some("ac")));
    }

    #[test]
    fn limiter_locks_out_after_six_failures_inside_the_window() {
        let mut limiter = PairLimiter::default();
        for at in 0..6 {
            limiter.check(at).unwrap();
            limiter.record_failure(at);
        }
        let err = limiter.check(5_000).unwrap_err();
        assert_eq!(err.status, 429);
        // A later window forgets the failures.
        assert!(limiter.check(16_000).is_ok());
    }

    #[test]
    fn the_receiver_key_pair_comes_from_the_saved_seed() {
        let dir = std::env::temp_dir().join(format!("cast-keypair-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let identity = ReceiverIdentity::load_or_create(&dir, "Kitchen TV").unwrap();
        let pair = receiver_key_pair(&dir).unwrap();
        assert_eq!(
            pair.public_key.to_vec(),
            KeyPair::from_seed(identity.seed_bytes().unwrap())
                .public_key
                .to_vec()
        );
        assert_eq!(receiver_key_pair(&dir).unwrap().public_key, pair.public_key);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn identity_round_trips_through_the_identity_file() {
        let dir = std::env::temp_dir().join(format!("cast-pairing-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let identity = ReceiverIdentity::load_or_create(&dir, "Kitchen TV").unwrap();
        assert_eq!(identity.name, "Kitchen TV");
        assert!(identity.is_valid());
        let again = ReceiverIdentity::load_or_create(&dir, "Kitchen TV").unwrap();
        assert_eq!(again, identity, "second open reuses the stored identity");
        let renamed = ReceiverIdentity::load_or_create(&dir, "Den TV").unwrap();
        assert_eq!(renamed.name, "Den TV");
        assert_eq!(renamed.pair_token, identity.pair_token);
        let mode = fs::metadata(ReceiverIdentity::file(&dir))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_receiver_quarantines_and_never_regenerates_on_first_repeat_or_fresh_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = ReceiverIdentity::file(dir.path());
        let corrupt = b"{ this is not valid receiver json ";
        fs::write(&file, corrupt).expect("write corrupt receiver");

        // First read, repeat read, and fresh open all fail loudly instead of minting a new seed.
        assert!(
            ReceiverIdentity::load_or_create(dir.path(), "Kitchen TV").is_err(),
            "first read must fail"
        );
        assert!(
            ReceiverIdentity::load_or_create(dir.path(), "Kitchen TV").is_err(),
            "repeat read must fail"
        );
        assert!(
            ReceiverIdentity::load_or_create(dir.path(), "Den TV").is_err(),
            "fresh open must fail"
        );

        // No live receiver.json was regenerated; the corrupt bytes are preserved in a backup.
        assert!(
            !file.exists(),
            "corrupt receiver.json must not be silently overwritten"
        );
        let backups: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("corrupt"))
            .collect();
        assert!(
            !backups.is_empty(),
            "a .corrupt-* backup must preserve the original bytes"
        );
        assert_eq!(fs::read(backups[0].path()).expect("read backup"), corrupt);
    }
}
