//! BIP-39 12/24-word vault and XSalsa20 epoch key wrapping, ported from the app's
//! `src/mnemonic.js`: a recovery phrase deterministically breeds one genesis writer, a detached
//! owner claim signer, a paid-epoch vault, private account sync keys, and a write-only sealed-box
//! keypair without the devices sharing a writer Hypercore.

use std::fmt;
use std::sync::LazyLock;

use compact_encoding::hypercore::{HashAlgo, Manifest, SignatureAlgo, Signer};
use curve25519_dalek::montgomery::MontgomeryPoint;
use hypercore::crypto::{self, KeyPair};
use sha2::{Digest, Sha256, Sha512};
use xsalsa20poly1305::aead::{Aead, KeyInit};
use xsalsa20poly1305::{Nonce, XSalsa20Poly1305};
use zeroize::Zeroize;

use crate::protocol::{hex_decode, hex_encode, is_hex64, is_hex128, is_js_space, js_trim};

/// Libsodium `crypto_box_SEALBYTES`: 32-byte ephemeral public key + 16-byte Poly1305 MAC.
pub const SEAL_BYTES: usize = 48;

/// BIP-39 English words, copied from `src/mnemonic.js`.
static WORDS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    let words: Vec<&'static str> = include_str!("wordlist.txt").lines().collect();
    assert_eq!(words.len(), 2048, "BIP-39 English list");
    words
});

/// The phrase was not a valid 12- or 24-word BIP-39 mnemonic (or a seal public key was invalid).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MnemonicError;

impl fmt::Display for MnemonicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Invalid 12- or 24-word recovery phrase")
    }
}

impl std::error::Error for MnemonicError {}

/// A seed-derived identity: the 32-byte master seed, genesis writer, the channel key it signs,
/// the detached owner signer, the vault root epoch keys are derived from, private account sync
/// keys, and the write-only X25519 sealed-box keypair. The 12/24-word recovery phrase is never
/// retained in this struct.
#[derive(Debug, Clone)]
pub struct Identity {
    pub master_seed: [u8; 32],
    pub genesis_key_pair: KeyPair,
    pub channel_key: String,
    pub owner_public_key: String,
    pub vault_key: [u8; 32],
    pub account_key_pair: KeyPair,
    pub account_key: String,
    pub account_encryption_key: [u8; 32],
    pub account_auth_key: [u8; 32],
    pub seal_public_key: [u8; 32],
    pub seal_secret_key: [u8; 32],
    pub seal_public_key_hex: String,
    owner_key_pair: KeyPair,
}

impl Identity {
    /// `masterSeedHex`: lowercase 64-hex encoding of the 32-byte master seed.
    pub fn master_seed_hex(&self) -> String {
        hex_encode(&self.master_seed)
    }

    /// `signClaim`.
    pub fn sign_claim(&self, target_channel_hex: &str, writer_hex: &str) -> String {
        let message = format!("peartube:claim:{target_channel_hex}:{writer_hex}");
        hex_encode(&self.owner_key_pair.sign(message.as_bytes()))
    }

    /// `epochKey`.
    pub fn epoch_key(&self, channel_hex: &str, epoch: u64) -> [u8; 32] {
        derive_epoch_key(&self.vault_key, channel_hex, epoch)
    }

    /// `zeroize`: wipe every secret key buffer in RAM.
    pub fn zeroize(&mut self) {
        self.master_seed.zeroize();
        self.vault_key.zeroize();
        self.account_encryption_key.zeroize();
        self.account_auth_key.zeroize();
        self.seal_secret_key.zeroize();
        self.genesis_key_pair.secret_key.zeroize();
        self.owner_key_pair.secret_key.zeroize();
        self.account_key_pair.secret_key.zeroize();
    }
}

/// `generateMnemonic`: 12 words unless `word_count == 24`.
pub fn generate_mnemonic(word_count: usize) -> String {
    let entropy: [u8; 32] = rand::random();
    if word_count == 24 {
        entropy_to_mnemonic(&entropy).expect("32-byte entropy")
    } else {
        entropy_to_mnemonic(&entropy[..16]).expect("16-byte entropy")
    }
}

/// `normalizeMnemonic`.
pub fn normalize_mnemonic(phrase: &str) -> String {
    js_trim(phrase)
        .to_lowercase()
        .split(is_js_space)
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// `validateMnemonic`.
pub fn validate_mnemonic(phrase: &str) -> bool {
    let normalized = normalize_mnemonic(phrase);
    let words: Vec<&str> = normalized.split(' ').collect();
    if words.len() != 12 && words.len() != 24 {
        return false;
    }
    let mut bits = Vec::with_capacity(words.len() * 11);
    for word in &words {
        let Ok(index) = WORDS.binary_search(word) else {
            return false;
        };
        push_bits(&mut bits, index as u32, 11);
    }
    let entropy_bits = if words.len() == 12 { 128 } else { 256 };
    let checksum_bits = entropy_bits / 32;
    let entropy = bits_to_bytes(&bits[..entropy_bits]);
    let digest = Sha256::digest(entropy);
    (0..checksum_bits).all(|i| bits[entropy_bits + i] == (digest[0] >> (7 - i)) & 1)
}

fn manifest_channel_key(public_key: [u8; 32]) -> String {
    hex_encode(&crypto::manifest_hash(&Manifest {
        version: 1,
        hash: HashAlgo::Blake2b,
        allow_patch: false,
        quorum: 1,
        signers: vec![Signer {
            signature: SignatureAlgo::Ed25519,
            namespace: crypto::default_namespace(),
            public_key,
        }],
        prologue: None,
        linked: None,
        user_data: None,
    }))
}

/// `mnemonicToMasterSeed`: one-way 32-byte master seed derived from a validated 12/24-word BIP-39
/// recovery phrase. After initial show-once backup, devices keep only this derived seed and discard
/// the English words forever.
pub fn mnemonic_to_master_seed(phrase: &str) -> Result<[u8; 32], MnemonicError> {
    let mut mnemonic = normalize_mnemonic(phrase);
    if !validate_mnemonic(&mnemonic) {
        mnemonic.zeroize();
        return Err(MnemonicError);
    }
    let seed = sha256(&[b"peartube:mnemonic:v1:", mnemonic.as_bytes()]);
    mnemonic.zeroize();
    Ok(seed)
}

/// `deriveIdentityFromSeed`: derives the deterministic genesis keypair, detached owner-claim
/// signer, paid-epoch vault root, private account sync keys, and write-only sealed-box keypair
/// from a 32-byte master seed.
pub fn derive_identity_from_seed(master_seed: [u8; 32]) -> Identity {
    let mut genesis_seed = sha256(&[b"peartube:genesis:v1:", &master_seed]);
    let genesis_key_pair = KeyPair::from_seed(&genesis_seed);
    genesis_seed.zeroize();
    let channel_key = manifest_channel_key(genesis_key_pair.public_key);
    let mut owner_seed = sha256(&[b"peartube:owner:v1:", &master_seed]);
    let owner_key_pair = KeyPair::from_seed(&owner_seed);
    owner_seed.zeroize();
    let owner_public_key = hex_encode(&owner_key_pair.public_key);
    let vault_key = sha256(&[b"peartube:vault:v1:", &master_seed]);
    let mut account_seed = sha256(&[b"peartube:account-genesis:v1:", &master_seed]);
    let account_key_pair = KeyPair::from_seed(&account_seed);
    account_seed.zeroize();
    let account_key = manifest_channel_key(account_key_pair.public_key);
    let account_encryption_key = sha256(&[b"peartube:account-enc:v1:", &master_seed]);
    let account_auth_key = sha256(&[b"peartube:account-auth:v1:", &master_seed]);
    let mut seal_seed = sha256(&[b"peartube:seal:v1:", &master_seed]);
    let mut seal_hash: [u8; 64] = Sha512::digest(seal_seed).into();
    let mut seal_secret_key = [0u8; 32];
    seal_secret_key.copy_from_slice(&seal_hash[..32]);
    seal_hash.zeroize();
    seal_seed.zeroize();
    let seal_public_key = MontgomeryPoint::mul_base_clamped(seal_secret_key).to_bytes();
    let seal_public_key_hex = hex_encode(&seal_public_key);
    Identity {
        master_seed,
        genesis_key_pair,
        channel_key,
        owner_public_key,
        vault_key,
        account_key_pair,
        account_key,
        account_encryption_key,
        account_auth_key,
        seal_public_key,
        seal_secret_key,
        seal_public_key_hex,
        owner_key_pair,
    }
}

/// `deriveIdentityFromSeed` for a 64-hex string.
pub fn derive_identity_from_seed_hex(seed_hex: &str) -> Result<Identity, MnemonicError> {
    let clean = js_trim(seed_hex).to_lowercase();
    if !is_hex64(&clean) {
        return Err(MnemonicError);
    }
    let mut raw = hex_decode(&clean).ok_or(MnemonicError)?;
    let mut seed = match <[u8; 32]>::try_from(raw.as_slice()) {
        Ok(seed) => seed,
        Err(_) => {
            raw.zeroize();
            return Err(MnemonicError);
        }
    };
    raw.zeroize();
    let id = derive_identity_from_seed(seed);
    seed.zeroize();
    Ok(id)
}

/// `deriveIdentity`: derives identity deterministically from a validated 12/24-word recovery
/// phrase without retaining the words.
pub fn derive_identity(phrase: &str) -> Result<Identity, MnemonicError> {
    let mut seed = mnemonic_to_master_seed(phrase)?;
    let id = derive_identity_from_seed(seed);
    seed.zeroize();
    Ok(id)
}

/// `generateRecoveryPhrase`: generates a fresh show-once 12/24-word recovery phrase and returns
/// `(mnemonic, channel_key, account_key)` without storing anything.
pub fn generate_recovery_phrase(word_count: usize) -> (String, String, String) {
    let mnemonic = generate_mnemonic(word_count);
    let mut derived = derive_identity(&mnemonic).expect("generated mnemonic is valid");
    let channel_key = derived.channel_key.clone();
    let account_key = derived.account_key.clone();
    derived.zeroize();
    (mnemonic, channel_key, account_key)
}

/// `sealForPublicKey`: libsodium `crypto_box_seal` (`epk || XSalsa20Poly1305(HSalsa20(X25519), BLAKE2b-192(epk || pk), pt)`).
pub fn seal_for_public_key(plaintext: &[u8], seal_pub_hex: &str) -> Result<String, MnemonicError> {
    let pub_hex = seal_pub_hex.trim().to_lowercase();
    if !is_hex64(&pub_hex) {
        return Err(MnemonicError);
    }
    let recipient_pk: [u8; 32] = hex_decode(&pub_hex)
        .and_then(|v| <[u8; 32]>::try_from(v).ok())
        .ok_or(MnemonicError)?;
    let mut esk: [u8; 32] = rand::random();
    let epk = MontgomeryPoint::mul_base_clamped(esk).to_bytes();
    let nonce = seal_nonce(&epk, &recipient_pk);
    let mut shared_point = MontgomeryPoint(recipient_pk).mul_clamped(esk).to_bytes();
    esk.zeroize();
    if is_all_zero(&shared_point) {
        shared_point.zeroize();
        return Err(MnemonicError);
    }
    let mut shared_key = hsalsa20(&shared_point, &[0u8; 16]);
    shared_point.zeroize();
    let cipher = XSalsa20Poly1305::new_from_slice(&shared_key).expect("32-byte key");
    let boxed = cipher
        .encrypt(Nonce::from_slice(&nonce), plaintext)
        .expect("seal encrypt");
    shared_key.zeroize();
    let mut out = Vec::with_capacity(32 + boxed.len());
    out.extend_from_slice(&epk);
    out.extend_from_slice(&boxed);
    Ok(hex_encode(&out))
}

/// `unsealWithKeyPair`: libsodium `crypto_box_seal_open`, or `None` if authentication fails.
pub fn unseal_with_keypair(
    sealed_hex: &str,
    seal_pub: &[u8; 32],
    seal_sec: &[u8; 32],
) -> Option<Vec<u8>> {
    if sealed_hex.len() < SEAL_BYTES * 2 || !sealed_hex.len().is_multiple_of(2) {
        return None;
    }
    if !sealed_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let raw = hex_decode(&sealed_hex.to_lowercase())?;
    let epk: [u8; 32] = raw[..32].try_into().ok()?;
    let boxed = &raw[32..];
    let nonce = seal_nonce(&epk, seal_pub);
    let mut shared_point = MontgomeryPoint(epk).mul_clamped(*seal_sec).to_bytes();
    if is_all_zero(&shared_point) {
        shared_point.zeroize();
        return None;
    }
    let mut shared_key = hsalsa20(&shared_point, &[0u8; 16]);
    shared_point.zeroize();
    let opened = XSalsa20Poly1305::new_from_slice(&shared_key)
        .ok()
        .and_then(|cipher| cipher.decrypt(Nonce::from_slice(&nonce), boxed).ok());
    shared_key.zeroize();
    opened
}

fn seal_nonce(epk: &[u8; 32], recipient_pk: &[u8; 32]) -> [u8; 24] {
    let hash = blake2b_simd::Params::new()
        .hash_length(24)
        .to_state()
        .update(epk)
        .update(recipient_pk)
        .finalize();
    let mut out = [0u8; 24];
    out.copy_from_slice(hash.as_bytes());
    out
}

fn is_all_zero(bytes: &[u8]) -> bool {
    bytes.iter().fold(0u8, |acc, &b| acc | b) == 0
}

/// Exact 20-round HSalsa20 (`crypto_core_hsalsa20` with sigma `"expand 32-byte k"`).
fn hsalsa20(key: &[u8; 32], input: &[u8; 16]) -> [u8; 32] {
    let le = |slice: &[u8]| u32::from_le_bytes(slice.try_into().expect("4 bytes"));
    let mut x = [
        0x6170_7865u32,
        le(&key[0..4]),
        le(&key[4..8]),
        le(&key[8..12]),
        le(&key[12..16]),
        0x3320_646eu32,
        le(&input[0..4]),
        le(&input[4..8]),
        le(&input[8..12]),
        le(&input[12..16]),
        0x7962_2d32u32,
        le(&key[16..20]),
        le(&key[20..24]),
        le(&key[24..28]),
        le(&key[28..32]),
        0x6b20_6574u32,
    ];
    let qr = |s: &mut [u32; 16], i0: usize, i1: usize, i2: usize, i3: usize| {
        s[i1] ^= s[i0].wrapping_add(s[i3]).rotate_left(7);
        s[i2] ^= s[i1].wrapping_add(s[i0]).rotate_left(9);
        s[i3] ^= s[i2].wrapping_add(s[i1]).rotate_left(13);
        s[i0] ^= s[i3].wrapping_add(s[i2]).rotate_left(18);
    };
    for _ in 0..10 {
        qr(&mut x, 0, 4, 8, 12);
        qr(&mut x, 5, 9, 13, 1);
        qr(&mut x, 10, 14, 2, 6);
        qr(&mut x, 15, 3, 7, 11);
        qr(&mut x, 0, 1, 2, 3);
        qr(&mut x, 5, 6, 7, 4);
        qr(&mut x, 10, 11, 8, 9);
        qr(&mut x, 15, 12, 13, 14);
    }
    let words = [x[0], x[5], x[10], x[15], x[6], x[7], x[8], x[9]];
    let mut out = [0u8; 32];
    for (i, word) in words.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    x.zeroize();
    out
}

/// `verifyClaim`.
pub fn verify_claim(
    channel_hex: &str,
    writer_hex: &str,
    owner_pub_hex: &str,
    sig_hex: &str,
) -> bool {
    if !is_hex64(channel_hex)
        || !is_hex64(writer_hex)
        || !is_hex64(owner_pub_hex)
        || !is_hex128(sig_hex)
    {
        return false;
    }
    let Some(owner) = hex_decode(owner_pub_hex).and_then(|v| <[u8; 32]>::try_from(v).ok()) else {
        return false;
    };
    let Some(signature) = hex_decode(sig_hex).and_then(|v| <[u8; 64]>::try_from(v).ok()) else {
        return false;
    };
    crypto::verify(
        format!("peartube:claim:{channel_hex}:{writer_hex}").as_bytes(),
        &signature,
        &owner,
    )
}

fn derive_epoch_key(vault_key: &[u8; 32], channel_hex: &str, epoch: u64) -> [u8; 32] {
    sha256(&[
        b"peartube:epoch:v1:",
        vault_key,
        b":",
        channel_hex.to_lowercase().as_bytes(),
        b":",
        epoch.to_string().as_bytes(),
    ])
}

/// `wrapVideoKey`: `nonce || MAC || ciphertext`, hex encoded, with a random nonce.
pub fn wrap_video_key(video_key: &[u8], epoch_key: &[u8; 32]) -> String {
    let nonce: [u8; 24] = rand::random();
    let cipher = XSalsa20Poly1305::new_from_slice(epoch_key).expect("32-byte key");
    // This crate's `encrypt` is libsodium's secretbox layout: MAC || ciphertext.
    let sealed = cipher
        .encrypt(Nonce::from_slice(&nonce), video_key)
        .expect("secretbox encrypt");
    let mut out = Vec::with_capacity(24 + sealed.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    hex_encode(&out)
}

/// `unwrapVideoKey`: the inverse of [`wrap_video_key`], or `None` if the box does not
/// authenticate.
pub fn unwrap_video_key(wrapped_hex: &str, epoch_key: &[u8; 32]) -> Option<Vec<u8>> {
    if !crate::protocol::is_hex144(wrapped_hex) {
        return None;
    }
    let raw = hex_decode(wrapped_hex)?;
    XSalsa20Poly1305::new_from_slice(epoch_key)
        .ok()?
        .decrypt(Nonce::from_slice(&raw[..24]), &raw[24..])
        .ok()
}

/// `formatAccessUri`.
pub fn format_access_uri(channel_hex: &str, epoch: u64, epoch_key_hex: &str) -> String {
    format!(
        "peartube://access/{}:{epoch}:{}",
        channel_hex.to_lowercase(),
        epoch_key_hex.to_lowercase()
    )
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

fn push_bits(out: &mut Vec<u8>, value: u32, width: u32) {
    for shift in (0..width).rev() {
        out.push(((value >> shift) & 1) as u8);
    }
}

fn bits_to_bytes(bits: &[u8]) -> Vec<u8> {
    bits.chunks(8)
        .map(|chunk| chunk.iter().fold(0u8, |byte, bit| (byte << 1) | bit))
        .collect()
}

fn entropy_to_mnemonic(entropy: &[u8]) -> Option<String> {
    if entropy.len() != 16 && entropy.len() != 32 {
        return None;
    }
    let checksum_bits = entropy.len() / 4;
    let digest = Sha256::digest(entropy);
    let mut bits = Vec::with_capacity(entropy.len() * 8 + checksum_bits);
    for &byte in entropy {
        push_bits(&mut bits, u32::from(byte), 8);
    }
    push_bits(&mut bits, u32::from(digest[0]), 8);
    bits.truncate(entropy.len() * 8 + checksum_bits);
    let words: Vec<&str> = bits
        .chunks(11)
        .map(|chunk| {
            WORDS[chunk
                .iter()
                .fold(0usize, |n, bit| (n << 1) | usize::from(*bit))]
        })
        .collect();
    Some(words.join(" "))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PHRASE: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";

    #[test]
    fn wordlist_is_sorted_bip39() {
        assert_eq!(WORDS.len(), 2048);
        assert!(WORDS.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(WORDS[0], "abandon");
        assert_eq!(WORDS[2047], "zoo");
    }

    #[test]
    fn all_zero_vectors() {
        let phrase = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
        assert!(validate_mnemonic(phrase));
        assert_eq!(
            normalize_mnemonic(&format!("  {}\n", phrase.to_uppercase())),
            phrase
        );

        let phrase24 = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art";
        assert!(validate_mnemonic(phrase24));
    }

    #[test]
    fn rejects_bad_checksum_and_counts() {
        assert!(!validate_mnemonic(""));
        assert!(!validate_mnemonic("abandon abandon abandon"));
        let bad = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon";
        assert!(!validate_mnemonic(bad));
        assert!(!validate_mnemonic(
            "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon notaword"
        ));
    }

    #[test]
    fn generated_phrases_validate() {
        for count in [12, 24, 0, 13] {
            let phrase = generate_mnemonic(count);
            assert!(validate_mnemonic(&phrase), "{phrase}");
            assert_eq!(phrase.split(' ').count(), if count == 24 { 24 } else { 12 });
        }
        assert_eq!(generate_mnemonic(24).split(' ').count(), 24);
    }

    #[test]
    fn wrap_roundtrip() {
        let epoch = sha256(&[b"epoch"]);
        let key = sha256(&[b"video"]);
        let wrapped = wrap_video_key(&key, &epoch);
        assert_eq!(wrapped.len(), 144);
        assert_eq!(
            unwrap_video_key(&wrapped, &epoch).as_deref(),
            Some(key.as_slice())
        );
        let other = sha256(&[b"other"]);
        assert_eq!(unwrap_video_key(&wrapped, &other), None);
        assert_eq!(unwrap_video_key(&wrapped[..142], &epoch), None);
    }

    #[test]
    fn js_parity_identity_and_sealed_box_vectors() {
        // Vectors generated directly from peartube/src/mnemonic.js with sodium-native.
        let mut id = derive_identity(PHRASE).expect("derive");
        assert_eq!(
            id.channel_key,
            "e44795e4446ef14ae85595220ac288a02c520b49263d71f40b978c5890999395"
        );
        assert_eq!(
            id.owner_public_key,
            "322bfd1b1fd51d5dcd6af75943b3a60721574705ff1a8c003a1fe081b116befc"
        );
        assert_eq!(
            hex_encode(&id.vault_key),
            "88d38a195e2cbbf33c1e0151af462e13545f6aae15e6aa51c48b412ed6b376d7"
        );
        assert_eq!(
            id.account_key,
            "7b762e5c18f6851383328bfc0a610f1a65eeee221d4552cd626049bfde22549e"
        );
        assert_eq!(
            hex_encode(&id.account_key_pair.public_key),
            "1981c5437fcce12a80dba564afc15cbdf3b7e0eb8f1a85c588444a938076780b"
        );
        assert_eq!(
            hex_encode(&id.account_encryption_key),
            "33dd51d166e4f9e1c3b3e7ff97a712914ca2bc15bec5abc2df08c06a64005458"
        );
        assert_eq!(
            hex_encode(&id.account_auth_key),
            "2775a4a3549bb9905a767eeba523d9377733f6cbe61e1c2fcaa24d72c69717d4"
        );
        assert_eq!(
            id.seal_public_key_hex,
            "76452bfc2df8a31b27c80592d64bd12e595b6de9325aafe57fcbe28179353d3b"
        );
        assert_eq!(
            hex_encode(&id.seal_secret_key),
            "38fb85e48e528d37f01732846bcd1abe403a9ee3270cf092d5a859958aae456c"
        );

        // Sealed by JS sodium.crypto_box_seal("{\"pos\":42}", id.sealPublicKey):
        let js_sealed = "44e6f820c9ef3b9dd1afe2ade84f6410e36357cf2c2f300d300b541f7614961a08b92154495005405da6588931f17debbe3993e0d141daff2355";
        let opened = unseal_with_keypair(js_sealed, &id.seal_public_key, &id.seal_secret_key)
            .expect("unseal JS box");
        assert_eq!(opened, br#"{"pos":42}"#);

        // Rust seal -> Rust unseal roundtrip.
        let rust_sealed =
            seal_for_public_key(br#"{"type":"history","pos":99}"#, &id.seal_public_key_hex)
                .expect("seal");
        assert_eq!(
            unseal_with_keypair(&rust_sealed, &id.seal_public_key, &id.seal_secret_key).as_deref(),
            Some(&br#"{"type":"history","pos":99}"#[..])
        );
        assert_eq!(
            unseal_with_keypair("deadbeef", &id.seal_public_key, &id.seal_secret_key),
            None
        );

        // master_seed derivation parity with derive_identity_from_seed / derive_identity_from_seed_hex.
        let seed = mnemonic_to_master_seed(PHRASE).expect("master seed");
        assert_eq!(id.master_seed, seed);
        let seed_hex = id.master_seed_hex();
        assert_eq!(seed_hex, hex_encode(&seed));
        let from_seed = derive_identity_from_seed(seed);
        assert_eq!(from_seed.channel_key, id.channel_key);
        assert_eq!(from_seed.account_key, id.account_key);
        let from_hex = derive_identity_from_seed_hex(&seed_hex.to_uppercase()).expect("from hex");
        assert_eq!(from_hex.channel_key, id.channel_key);
        assert_eq!(from_hex.owner_public_key, id.owner_public_key);
        assert!(derive_identity_from_seed_hex("not-hex").is_err());

        let (gen_phrase, gen_channel, gen_account) = generate_recovery_phrase(12);
        assert!(validate_mnemonic(&gen_phrase));
        assert_eq!(gen_phrase.split(' ').count(), 12);
        let gen_id = derive_identity(&gen_phrase).expect("derive generated");
        assert_eq!(gen_channel, gen_id.channel_key);
        assert_eq!(gen_account, gen_id.account_key);

        // Zeroize wipes every secret buffer in RAM.
        id.zeroize();
        assert!(id.master_seed.iter().all(|&b| b == 0));
        assert!(id.vault_key.iter().all(|&b| b == 0));
        assert!(id.account_encryption_key.iter().all(|&b| b == 0));
        assert!(id.account_auth_key.iter().all(|&b| b == 0));
        assert!(id.seal_secret_key.iter().all(|&b| b == 0));
        assert!(id.genesis_key_pair.secret_key.iter().all(|&b| b == 0));
        assert!(id.owner_key_pair.secret_key.iter().all(|&b| b == 0));
        assert!(id.account_key_pair.secret_key.iter().all(|&b| b == 0));
    }
}
