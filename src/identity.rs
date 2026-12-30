//! Port of the app's `src/node/identity.js`: a private `identity.json` (or encrypted `vault.enc`)
//! beside `settings.json` that holds ONLY the derived 32-byte `masterSeed` (64-hex) and subscriber
//! epoch keys — never the 12/24-word recovery phrase — plus the owner claim, epoch rotation, and
//! at-rest vault lifecycle the apps and relay call.
//!
//! Files are `0600`, written to `.tmp` and renamed so a crash leaves the old one whole, and never
//! go into the Corestore. An explicit `masterSeed` or `mnemonic` option wins over the saved one
//! and is fatal when invalid; a saved legacy `mnemonic` is auto-migrated to `masterSeed` on save
//! or unlock, and an invalid saved value is ignored.

use std::fmt;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};
use zeroize::Zeroize;

use crate::app_settings::{js_number, js_string, js_string_or_empty, js_truthy};
use crate::mnemonic::{
    Identity as Vault, MnemonicError, derive_identity_from_seed_hex, format_access_uri,
    generate_mnemonic, mnemonic_to_master_seed, normalize_mnemonic, validate_mnemonic,
};
use crate::protocol::{clean_text, hex_encode, is_hex64, js_trim};
use crate::storage_format::{StorageError, assert_storage_format, mark_storage_format};
use crate::vault::{
    PublicVaultSlot, SealedPending, VaultError, VaultManager, VaultMetadata, VaultRemoveSlotResult,
    VaultSealPendingResult, VaultSetupResult, VaultStatus, VaultUnlockResult,
};

/// The slice of `ctx.channel` and `ctx.update` this module reads.
pub trait Channel {
    /// `ctx.channel.primaryKey`.
    fn primary_key(&self) -> String;

    /// `ctx.channel.channel.writable`.
    fn writable(&self) -> bool;

    /// `b4a.toString(ctx.channel.channel.local.key, 'hex')`.
    fn local_key(&self) -> String;

    /// `ctx.channel.append(op)`. An append failure must surface, never be swallowed.
    fn append(&mut self, op: Value) -> impl Future<Output = Result<(), String>>;

    /// `ctx.channel.currentChannelEpoch()`.
    fn current_channel_epoch(&mut self) -> impl Future<Output = u64>;

    /// `ctx.channel.localRole()`.
    fn local_role(&mut self) -> impl Future<Output = Option<String>>;

    /// `ctx.channel.listWriters()`.
    fn list_writers(&mut self) -> impl Future<Output = Vec<Value>>;

    /// `ctx.channel.isGuest`: the node booted into a throwaway `channel:guest`.
    fn is_guest(&self) -> bool {
        false
    }

    /// `ctx.update()`.
    fn update(&mut self);
}

/// What `createIdentity(ctx)` reads.
pub struct IdentityContext<C> {
    /// `ctx.opts.storage`: the folder holding `identity.json` and `vault.enc`.
    pub storage: PathBuf,
    /// `ctx.opts.mnemonic`: an explicit phrase wins over the saved one.
    pub mnemonic: Option<String>,
    /// `ctx.opts.masterSeed`: an explicit 64-hex master seed wins over `mnemonic` and saved state.
    pub master_seed: Option<String>,
    /// `ctx.opts.vaultKey`: optional 64-hex VMK to unlock an existing `vault.enc` at boot.
    pub vault_key: Option<String>,
    /// `ctx.opts.bestEffortVaultKey`: if `vault_key` fails to unlock, leave the vault locked instead of erroring.
    pub best_effort_vault_key: bool,
    /// `ctx.opts.guest`: ephemeral guest session that does not mint a seed or founder.
    pub guest: bool,
    pub channel: C,
}

/// The message `identity.js` throws, as an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityError {
    message: String,
    code: Option<&'static str>,
}

impl IdentityError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: None,
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The app error's `code` for a refused folder (`STORAGE_FORMAT_TOO_NEW`,
    /// `STORAGE_FORMAT_UNREADABLE`, `IDENTITY_UNREADABLE`); `None` for any other error.
    pub fn code(&self) -> Option<&'static str> {
        self.code
    }
}

impl From<StorageError> for IdentityError {
    fn from(error: StorageError) -> Self {
        Self {
            message: error.message().to_owned(),
            code: Some(error.code()),
        }
    }
}

/// The `identity.json` fields this engine reads. Any other field belongs to a newer engine and is
/// written back as found.
const IDENTITY_FIELDS: [&str; 5] = [
    "masterSeed",
    "mnemonic",
    "founded",
    "formerFounded",
    "accessKeys",
];

/// `identityUnreadable`: the open fails and mints nothing.
fn identity_unreadable(detail: impl fmt::Display) -> IdentityError {
    StorageError::new(
        "IDENTITY_UNREADABLE",
        format_args!("{detail}; refusing to create a new identity beside it"),
    )
    .into()
}

/// `vaultSeed`: the seed of an unlocked vault payload. A payload with no seed this engine reads is
/// a newer engine's: the vault locks again and nothing mints a seed over it.
fn vault_seed(vault_mgr: &mut VaultManager, payload: &Value) -> Result<String, IdentityError> {
    let seed = parse_optional_seed_from_json(payload, false)?;
    if !seed.is_empty() {
        return Ok(seed);
    }
    vault_mgr.lock();
    Err(identity_unreadable(format_args!(
        "{} holds no identity this engine can read",
        vault_mgr.vault_file().display()
    )))
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IdentityError {}

impl From<MnemonicError> for IdentityError {
    fn from(error: MnemonicError) -> Self {
        Self::new(error.to_string())
    }
}

impl From<VaultError> for IdentityError {
    fn from(error: VaultError) -> Self {
        Self::new(error.to_string())
    }
}

/// A `rotateEpoch` whose checks passed, with its epoch op still to append.
///
/// It holds no identity: on a device with no grant the append waits for one with no limit (app
/// #871), and in JS the vault calls go on meanwhile.
pub struct EpochRotation<C> {
    channel: C,
    epoch: u64,
}

impl<C: Channel> EpochRotation<C> {
    /// Appends the epoch op; the epoch once it landed.
    pub async fn append(mut self) -> Result<u64, IdentityError> {
        let mut op = Map::new();
        op.insert("type".to_owned(), Value::String("epoch".to_owned()));
        op.insert("epoch".to_owned(), Value::from(self.epoch));
        self.channel
            .append(Value::Object(op))
            .await
            .map_err(IdentityError::new)?;
        Ok(self.epoch)
    }
}

/// The rest of `finalizeClaim` once the seed switched: the claim op, when this device is not a
/// writer yet, and the reply.
///
/// It holds no identity, as `finalizeClaim` takes no lock: a claim whose owner record no peer
/// serves yet waits for it with no limit, and in JS the vault calls go on meanwhile.
pub struct DeviceClaim<C> {
    channel: C,
    op: Option<Value>,
    /// The vault's channel, when it is not the open one: the claim needs a reopen there.
    reopen: Option<String>,
}

impl<C: Channel> DeviceClaim<C> {
    /// Appends the claim op, if any; the `claimWithSeed` reply once it landed.
    pub async fn append(mut self) -> Result<Value, IdentityError> {
        let mut out = Map::new();
        if let Some(channel) = self.reopen {
            out.insert("claimed".to_owned(), Value::Bool(false));
            out.insert("reopenNeeded".to_owned(), Value::Bool(true));
            out.insert("channel".to_owned(), Value::String(channel));
            return Ok(Value::Object(out));
        }
        if let Some(op) = self.op {
            self.channel.append(op).await.map_err(IdentityError::new)?;
        }
        self.channel.update();
        out.insert("claimed".to_owned(), Value::Bool(true));
        out.insert("reopenNeeded".to_owned(), Value::Bool(false));
        out.insert(
            "channel".to_owned(),
            Value::String(self.channel.primary_key()),
        );
        out.insert("writer".to_owned(), Value::String(self.channel.local_key()));
        Ok(Value::Object(out))
    }
}

/// `createIdentity(ctx)`: the vault, the saved subscriber keys and the channel calls that use them.
pub struct Identity<C: Channel> {
    channel: C,
    storage: PathBuf,
    file: PathBuf,
    vault_mgr: VaultManager,
    access_keys: Map<String, Value>,
    current_seed_hex: String,
    vault: Option<Vault>,
    founded_key: String,
    /// Channels this device founded before `founded_key` replaced them, in the order they were
    /// replaced; same-store migration still imports their items.
    former_founded: Vec<String>,
    /// The `identity.json` fields this engine does not read, written back as found.
    extra_fields: Map<String, Value>,
    guest: bool,
    dirty: bool,
    /// `identity.json` holds a readable seed, or the write that empties it is not surely on disk.
    seed_readable: bool,
}

impl<C: Channel> Drop for Identity<C> {
    fn drop(&mut self) {
        if let Some(mut v) = self.vault.take() {
            v.zeroize();
        }
        self.current_seed_hex.zeroize();
    }
}

/// `beginSeedSwitch()`: what a pairing switch replaces, kept until
/// [`Identity::rollback_seed_switch`] restores it or [`Identity::commit_seed_switch`] drops it.
/// Every secret in it is zeroized when it is dropped.
pub struct SeedSwitch {
    identity_path: PathBuf,
    vault_path: PathBuf,
    identity_file: Option<Vec<u8>>,
    vault_file: Option<Vec<u8>>,
    seed_hex: String,
    founded: String,
    former_founded: Vec<String>,
    seed_readable: bool,
}

impl SeedSwitch {
    /// Puts `vault.enc` and `identity.json` back with no identity loaded: the rollback on
    /// disk for a node that closed while its switch ran, so that it starts on the old vault.
    pub fn restore_files(&self) -> Result<(), IdentityError> {
        if self.vault_file.is_some() {
            restore_file(&self.vault_path, self.vault_file.as_deref())?;
        }
        restore_file(&self.identity_path, self.identity_file.as_deref())?;
        // A vault made during the switch holds the only other copy of the seed: it goes after
        // identity.json is back.
        if self.vault_file.is_none() {
            restore_file(&self.vault_path, None)?;
        }
        Ok(())
    }
}

impl Drop for SeedSwitch {
    fn drop(&mut self) {
        if let Some(bytes) = self.identity_file.as_mut() {
            bytes.zeroize();
        }
        if let Some(bytes) = self.vault_file.as_mut() {
            bytes.zeroize();
        }
        self.seed_hex.zeroize();
    }
}

fn locked_error() -> IdentityError {
    IdentityError::new("vault_locked")
}

/// Puts a file back as a snapshot saw it: its bytes, or no file.
fn restore_file(path: &Path, bytes: Option<&[u8]>) -> Result<(), IdentityError> {
    crate::external::store::restore_state_file(path, bytes)
        .map_err(|error| IdentityError::new(error.message()))
}

/// A file's bytes, or `None` when there is no file.
fn read_if_present(path: &Path) -> Result<Option<Vec<u8>>, IdentityError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(IdentityError::new(e.to_string())),
    }
}

fn seed_hex_from_mnemonic(phrase: &str) -> Result<String, IdentityError> {
    let mut seed = mnemonic_to_master_seed(phrase)?;
    let hex = hex_encode(&seed);
    seed.zeroize();
    Ok(hex)
}

fn parse_optional_seed(
    master_seed: Option<&str>,
    mnemonic: Option<&str>,
    strict: bool,
) -> Result<String, IdentityError> {
    let clean_seed = master_seed
        .map(|s| js_trim(s).to_lowercase())
        .unwrap_or_default();
    if !clean_seed.is_empty() {
        if is_hex64(&clean_seed) {
            return Ok(clean_seed);
        }
        if strict {
            return Err(IdentityError::new("Master seed must be 64 hex characters"));
        }
        return Ok(String::new());
    }
    let clean_phrase = mnemonic.map(normalize_mnemonic).unwrap_or_default();
    if clean_phrase.is_empty() {
        return Ok(String::new());
    }
    if !validate_mnemonic(&clean_phrase) {
        if strict {
            return Err(MnemonicError.into());
        }
        return Ok(String::new());
    }
    seed_hex_from_mnemonic(&clean_phrase)
}

fn parse_optional_seed_from_json(value: &Value, strict: bool) -> Result<String, IdentityError> {
    let master_seed = value
        .get("masterSeed")
        .filter(|v| js_truthy(v))
        .map(js_string);
    let mnemonic = value
        .get("mnemonic")
        .filter(|v| js_truthy(v))
        .map(js_string);
    parse_optional_seed(master_seed.as_deref(), mnemonic.as_deref(), strict)
}

/// `validatePersistedIdentity`: a saved `identity.json` that fails is quarantined and the open
/// fails loudly — never read as empty, which would mint a fresh key pair over the saved one.
fn validate_persisted_identity(value: &Value) -> bool {
    let Value::Object(map) = value else {
        return false;
    };
    if let Some(seed) = map.get("masterSeed") {
        let Value::String(seed) = seed else {
            return false;
        };
        let clean = js_trim(seed).to_lowercase();
        if !clean.is_empty() && !is_hex64(&clean) {
            return false;
        }
    }
    if let Some(mnemonic) = map.get("mnemonic") {
        let Value::String(mnemonic) = mnemonic else {
            return false;
        };
        let clean = normalize_mnemonic(mnemonic);
        if !clean.is_empty() && !validate_mnemonic(&clean) {
            return false;
        }
    }
    if let Some(founded) = map.get("founded") {
        let Value::String(founded) = founded else {
            return false;
        };
        let clean = js_trim(founded).to_lowercase();
        if !clean.is_empty() && !is_hex64(&clean) {
            return false;
        }
    }
    if let Some(former) = map.get("formerFounded") {
        let Value::Array(keys) = former else {
            return false;
        };
        if !keys
            .iter()
            .all(|key| key.as_str().is_some_and(is_lower_hex64))
        {
            return false;
        }
    }
    if let Some(keys) = map.get("accessKeys") {
        let Value::Object(keys) = keys else {
            return false;
        };
        for key in keys.values() {
            let Value::String(key) = key else {
                return false;
            };
            let clean = js_trim(key).to_lowercase();
            if !is_hex64(&clean) {
                return false;
            }
        }
    }
    true
}

/// `HEX64.test(key)`: lowercase only, as a saved key is written.
fn is_lower_hex64(key: &str) -> bool {
    key.len() == 64 && key.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn load_access_map(target: &mut Map<String, Value>, entries: Option<&Value>) {
    target.clear();
    let Some(entries) = entries else {
        return;
    };
    for (key, value) in entries_of(entries) {
        let Value::String(hex) = value else { continue };
        let hex = hex.to_lowercase();
        if is_hex64(&hex) {
            target.insert(key.to_lowercase(), Value::String(hex));
        }
    }
}

fn resolve_setup_slot(opts: &Value) -> Value {
    if let Some(slot) = opts.get("slot").filter(|v| js_truthy(v)) {
        return slot.clone();
    }
    if opts.get("passphrase").is_some_and(js_truthy) {
        let mut map = Map::new();
        map.insert("kind".to_owned(), Value::String("passphrase".to_owned()));
        map.insert(
            "label".to_owned(),
            opts.get("slotLabel")
                .filter(|v| js_truthy(v))
                .cloned()
                .unwrap_or_else(|| Value::String("Passphrase".to_owned())),
        );
        if let Some(v) = opts.get("passphrase") {
            map.insert("passphrase".to_owned(), v.clone());
        }
        if let Some(v) = opts.get("saltHex") {
            map.insert("saltHex".to_owned(), v.clone());
        }
        if let Some(v) = opts.get("iterations") {
            map.insert("iterations".to_owned(), v.clone());
        }
        return Value::Object(map);
    }
    if opts.get("credentialId").is_some_and(js_truthy) {
        let mut map = Map::new();
        map.insert("kind".to_owned(), Value::String("passkey".to_owned()));
        map.insert(
            "label".to_owned(),
            opts.get("slotLabel")
                .filter(|v| js_truthy(v))
                .cloned()
                .unwrap_or_else(|| Value::String("Passkey".to_owned())),
        );
        if let Some(v) = opts.get("credentialId") {
            map.insert("credentialId".to_owned(), v.clone());
        }
        map.insert(
            "rpId".to_owned(),
            opts.get("rpId")
                .filter(|v| js_truthy(v))
                .cloned()
                .unwrap_or_else(|| Value::String(String::new())),
        );
        if let Some(v) = opts.get("saltHex") {
            map.insert("saltHex".to_owned(), v.clone());
        }
        if let Some(v) = opts.get("prfOutputHex") {
            map.insert("prfOutputHex".to_owned(), v.clone());
        }
        return Value::Object(map);
    }
    json!({
        "kind": opts.get("slotKind").filter(|v| js_truthy(v)).cloned().unwrap_or_else(|| Value::String("keychain".to_owned())),
        "label": opts.get("slotLabel").filter(|v| js_truthy(v)).cloned().unwrap_or_else(|| Value::String("Device Keychain".to_owned())),
        "rawKeyHex": opts.get("rawKeyHex").filter(|v| js_truthy(v)).cloned().unwrap_or_else(|| Value::String(String::new())),
    })
}

impl<C: Channel> Identity<C> {
    /// Refuses a folder a newer engine wrote, an `identity.json` or `vault.enc` it cannot read
    /// (left byte for byte), then reads `vault.enc` (if configured) and records the folder format.
    pub fn new(ctx: IdentityContext<C>) -> Result<Self, IdentityError> {
        let file = ctx.storage.join("identity.json");
        // A folder a newer engine wrote is refused before anything here reads or writes it.
        let folder_format = assert_storage_format(&ctx.storage)?;
        let mut vault_mgr = VaultManager::new(&ctx.storage);
        let saved = crate::external::store::load_json_state_in_place(
            &file,
            || Value::Object(Map::new()),
            |bytes| {
                let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
                if !validate_persisted_identity(&value) {
                    return Err("state file failed schema validation".to_owned());
                }
                Ok(value)
            },
        )
        .map_err(|err| {
            identity_unreadable(format_args!(
                "cannot read {} ({})",
                file.display(),
                err.message()
            ))
        })?;
        if !vault_mgr.is_configured() && vault_mgr.vault_file().exists() {
            return Err(identity_unreadable(format_args!(
                "cannot read {}",
                vault_mgr.vault_file().display()
            )));
        }
        let extra_fields = crate::storage_format::unknown_fields(&saved, &IDENTITY_FIELDS);

        let mut access_keys = Map::new();
        let vault_meta = vault_mgr.metadata();
        let founded_key = match saved.get("founded") {
            Some(Value::String(hex)) if is_hex64(hex) => hex.clone(),
            _ => match vault_meta.as_ref() {
                Some(meta) if is_hex64(&meta.founded) => meta.founded.clone(),
                _ => String::new(),
            },
        };
        let mut former_founded: Vec<String> = Vec::new();
        for key in saved
            .get("formerFounded")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if !former_founded.iter().any(|seen| seen == key) {
                former_founded.push(key.to_owned());
            }
        }

        let mut readable = parse_optional_seed_from_json(&saved, false)?;
        let seed_readable = !readable.is_empty();
        readable.zeroize();
        let option_seed = ctx.master_seed.filter(|seed| !seed.is_empty());
        let option_phrase = ctx.mnemonic.filter(|phrase| !phrase.is_empty());
        let has_opt = option_seed.is_some() || option_phrase.is_some();
        let mut current_seed_hex = String::new();
        let mut vault: Option<Vault> = None;
        let mut dirty = false;

        if vault_mgr.is_configured() {
            if let Some(vk) = ctx.vault_key.filter(|k| !k.is_empty()) {
                match vault_mgr.unlock(&json!({ "vmkHex": vk })) {
                    Ok(unlocked) => {
                        current_seed_hex = vault_seed(&mut vault_mgr, &unlocked)?;
                        vault = Some(derive_identity_from_seed_hex(&current_seed_hex)?);
                        load_access_map(&mut access_keys, unlocked.get("accessKeys"));
                        // Auto-migrate legacy vault payloads that still contained plaintext
                        // `mnemonic`, and empty a readable seed.
                        if unlocked.get("mnemonic").is_some_and(js_truthy) || seed_readable {
                            dirty = true;
                        }
                    }
                    Err(err) if ctx.best_effort_vault_key => {
                        let _ = err;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            if has_opt {
                let mut opt_seed =
                    parse_optional_seed(option_seed.as_deref(), option_phrase.as_deref(), true)?;
                if !vault_mgr.is_locked() {
                    if let Some(mut old) = vault.take() {
                        old.zeroize();
                    }
                    current_seed_hex.zeroize();
                    current_seed_hex = opt_seed;
                    vault = if current_seed_hex.is_empty() {
                        None
                    } else {
                        Some(derive_identity_from_seed_hex(&current_seed_hex)?)
                    };
                    dirty = true;
                } else {
                    opt_seed.zeroize();
                }
            }
        } else {
            load_access_map(&mut access_keys, saved.get("accessKeys"));
            if has_opt {
                current_seed_hex =
                    parse_optional_seed(option_seed.as_deref(), option_phrase.as_deref(), true)?;
            } else {
                current_seed_hex = parse_optional_seed_from_json(&saved, false)?;
            }
            vault = if current_seed_hex.is_empty() {
                None
            } else {
                Some(derive_identity_from_seed_hex(&current_seed_hex)?)
            };
            let saved_seed = parse_optional_seed(
                saved
                    .get("masterSeed")
                    .filter(|v| js_truthy(v))
                    .map(js_string)
                    .as_deref(),
                None,
                false,
            )?;
            // Mark dirty when adopting a new seed OR migrating away from a legacy saved `mnemonic`.
            dirty = (!current_seed_hex.is_empty() && current_seed_hex != saved_seed)
                || (saved.get("mnemonic").is_some_and(js_truthy) && !current_seed_hex.is_empty());
        }
        mark_storage_format(&ctx.storage, folder_format)?;
        if vault_mgr.is_locked() && seed_readable {
            eprintln!("identity.json still holds a readable seed; the next unlock checks it");
        }

        Ok(Self {
            channel: ctx.channel,
            storage: ctx.storage,
            file,
            vault_mgr,
            access_keys,
            current_seed_hex,
            vault,
            founded_key,
            former_founded,
            extra_fields,
            guest: ctx.guest,
            dirty,
            seed_readable,
        })
    }

    /// `isGuest`: true when opened in guest mode with no seed and no configured vault.
    pub fn is_guest(&self) -> bool {
        self.guest && self.current_seed_hex.is_empty() && !self.vault_mgr.is_configured()
    }

    /// `idVault`.
    pub fn id_vault(&self) -> Option<&Vault> {
        self.vault.as_ref()
    }

    /// `ensureVault`: derives a fresh master seed when none is configured; returns `None` while the
    /// encrypted vault is locked.
    pub fn ensure_vault(&mut self) -> Option<&Vault> {
        if self.vault_mgr.is_locked() {
            return None;
        }
        if self.vault.is_none() {
            let mut phrase = generate_mnemonic(12);
            if let Ok(seed_hex) = seed_hex_from_mnemonic(&phrase) {
                self.current_seed_hex.zeroize();
                self.current_seed_hex = seed_hex;
                self.vault = derive_identity_from_seed_hex(&self.current_seed_hex).ok();
                self.dirty = true;
            }
            phrase.zeroize();
        }
        self.vault.as_ref()
    }

    /// `foundedKey`.
    pub fn founded_key(&self) -> &str {
        &self.founded_key
    }

    /// `formerFoundedKeys()`.
    pub fn former_founded_keys(&self) -> &[String] {
        &self.former_founded
    }

    /// `markFounded`: the key it replaces joins the former founded keys.
    pub fn mark_founded(&mut self, key: &str) {
        if self.founded_key == key {
            return;
        }
        let previous = std::mem::replace(&mut self.founded_key, key.to_owned());
        if !previous.is_empty() && !self.former_founded.contains(&previous) {
            self.former_founded.push(previous);
        }
        self.former_founded.retain(|former| former != key);
        self.dirty = true;
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn is_vault_configured(&self) -> bool {
        self.vault_mgr.is_configured()
    }

    pub fn is_vault_locked(&self) -> bool {
        self.vault_mgr.is_locked()
    }

    pub fn vault_metadata(&self) -> Option<VaultMetadata> {
        self.vault_mgr.metadata()
    }

    pub fn vault_status(&self) -> VaultStatus {
        let mut status = self.vault_mgr.status();
        status.seed_on_disk = status.configured && self.seed_readable;
        status
    }

    /// The saved subscriber epoch keys, keyed `channel:epoch` in insertion order.
    pub fn access_keys(&self) -> &Map<String, Value> {
        &self.access_keys
    }

    fn write_plaintext_identity(
        &mut self,
        master_seed: String,
        access_keys: Map<String, Value>,
    ) -> Result<(), IdentityError> {
        let readable = !master_seed.is_empty();
        self.seed_readable |= readable;
        let mut payload = Map::new();
        payload.insert("masterSeed".to_owned(), Value::String(master_seed));
        payload.insert(
            "founded".to_owned(),
            Value::String(self.founded_key.clone()),
        );
        payload.insert(
            "formerFounded".to_owned(),
            Value::Array(
                self.former_founded
                    .iter()
                    .map(|key| Value::String(key.clone()))
                    .collect(),
            ),
        );
        payload.insert("accessKeys".to_owned(), Value::Object(access_keys));
        payload.extend(self.extra_fields.clone());
        let mut text = serde_json::to_string_pretty(&Value::Object(payload))
            .map_err(|e| IdentityError::new(e.to_string()))?;
        // `writeJsonState` writes a trailing newline; keep the bytes byte-equal to the app's.
        text.push('\n');
        crate::external::store::write_json_state(&self.file, text.as_bytes())
            .map_err(|error| IdentityError::new(error.message()))?;
        self.seed_readable = readable;
        Ok(())
    }

    /// `emptyReadableSeed`: empties the readable seed that the open vault holds too. Another seed
    /// has no other copy, so it stays.
    fn empty_readable_seed(&mut self) -> Result<(), IdentityError> {
        let mut seed = String::new();
        let mut access_keys = Map::new();
        if self.seed_readable {
            let left = crate::external::store::load_json_state_in_place(
                &self.file,
                || Value::Object(Map::new()),
                |bytes| serde_json::from_slice::<Value>(bytes).map_err(|err| err.to_string()),
            )
            .map_err(|error| IdentityError::new(error.message()))?;
            seed = parse_optional_seed_from_json(&left, false)?;
            if seed == self.current_seed_hex {
                seed.zeroize();
            }
            if !seed.is_empty() {
                eprintln!("identity.json keeps a readable seed that is not in the vault");
                if let Some(Value::Object(keys)) = left.get("accessKeys") {
                    access_keys = keys.clone();
                }
            }
        }
        self.write_plaintext_identity(seed, access_keys)
    }

    /// `saveIdentity`: tmp then rename with mode `0600`; throws when `identity.json` or
    /// `vault.enc` cannot be written.
    pub fn save_identity(&mut self) -> Result<(), IdentityError> {
        if self.vault_mgr.is_configured() {
            if self.vault_mgr.is_locked() {
                return Err(IdentityError::new("Vault is locked"));
            }
            let existing = self.vault_mgr.metadata().unwrap_or_default();
            let meta = VaultMetadata {
                channel_key: self
                    .vault
                    .as_ref()
                    .map(|v| v.channel_key.clone())
                    .unwrap_or(existing.channel_key),
                owner_public_key: self
                    .vault
                    .as_ref()
                    .map(|v| v.owner_public_key.clone())
                    .unwrap_or(existing.owner_public_key),
                founded: self.founded_key.clone(),
                seal_public_key: self
                    .vault
                    .as_ref()
                    .map(|v| v.seal_public_key_hex.clone())
                    .unwrap_or(existing.seal_public_key),
            };
            let payload = json!({
                "masterSeed": self.current_seed_hex,
                "accessKeys": Value::Object(self.access_keys.clone()),
            });
            self.vault_mgr.save_unlocked(&payload, Some(meta))?;
            self.empty_readable_seed()?;
            self.dirty = false;
            return Ok(());
        }
        self.write_plaintext_identity(self.current_seed_hex.clone(), self.access_keys.clone())?;
        self.dirty = false;
        Ok(())
    }

    /// `setupVault`: migrates/encrypts current `masterSeed` + access keys into `vault.enc` and
    /// scrubs plaintext secrets from `identity.json`.
    pub fn setup_vault(&mut self, opts: &Value) -> Result<VaultSetupResult, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new(
                "Unlock the existing vault before changing it",
            ));
        }
        let had_identity = self.vault.is_some();
        let was_dirty = self.dirty;
        self.ensure_vault();
        let slot = resolve_setup_slot(opts);
        let payload = json!({
            "masterSeed": self.current_seed_hex,
            "accessKeys": Value::Object(self.access_keys.clone()),
        });
        let meta = VaultMetadata {
            channel_key: self
                .vault
                .as_ref()
                .map(|v| v.channel_key.clone())
                .unwrap_or_default(),
            owner_public_key: self
                .vault
                .as_ref()
                .map(|v| v.owner_public_key.clone())
                .unwrap_or_default(),
            founded: self.founded_key.clone(),
            seal_public_key: self
                .vault
                .as_ref()
                .map(|v| v.seal_public_key_hex.clone())
                .unwrap_or_default(),
        };
        let vmk_hex = js_string_or_empty(opts.get("vmkHex"));
        let mut res = self
            .vault_mgr
            .setup(&payload, meta, &vmk_hex, Some(&slot))
            .inspect_err(|_| {
                // A guest stays a guest: the identity made for this vault goes with it.
                if !had_identity {
                    if let Some(mut made) = self.vault.take() {
                        made.zeroize();
                    }
                    self.current_seed_hex.zeroize();
                    self.dirty = was_dirty;
                }
            })?;
        let emptied = match res.flush_error.take() {
            Some(error) => Err(error.into()),
            None => self.empty_readable_seed(),
        };
        match emptied {
            Ok(()) => self.dirty = false,
            // The vault is in place, so setup succeeded. The next save, unlock or start with the
            // key tries again.
            Err(error) => eprintln!("could not finish emptying identity.json: {error}"),
        }
        self.channel.update();
        res.status = self.vault_status();
        Ok(res)
    }

    /// `unlockVault`: unlocks `vault.enc` in RAM, auto-migrating legacy `mnemonic` payloads to
    /// `masterSeed`-only, and reads `sealed-pending.ndjson`. The records stay queued until the
    /// account flush has written them.
    pub fn unlock_vault(&mut self, creds: &Value) -> Result<VaultUnlockResult, IdentityError> {
        let payload = self.vault_mgr.unlock(creds)?;
        let next_seed = vault_seed(&mut self.vault_mgr, &payload)?;
        if let Some(mut old) = self.vault.take() {
            old.zeroize();
        }
        self.current_seed_hex.zeroize();
        self.current_seed_hex = next_seed;
        self.vault = derive_identity_from_seed_hex(&self.current_seed_hex).ok();
        load_access_map(&mut self.access_keys, payload.get("accessKeys"));
        // Migrate legacy vault.enc payloads that stored `mnemonic` to `masterSeed`-only, and empty
        // a readable seed.
        if (payload.get("mnemonic").is_some_and(js_truthy) || self.seed_readable)
            && let Err(error) = self.save_identity()
        {
            eprintln!("could not save the identity at unlock: {error}");
        }
        let pending = self
            .sealed_pending()
            .into_iter()
            .map(|sealed| sealed.item)
            .collect();
        self.channel.update();
        Ok(VaultUnlockResult {
            status: self.vault_status(),
            pending,
        })
    }

    /// `lockVault`: zeroizes all secret key material in RAM and locks `vault.enc`.
    pub fn lock_vault(&mut self) -> VaultStatus {
        if !self.vault_mgr.is_configured() {
            return self.vault_status();
        }
        if let Some(mut old) = self.vault.take() {
            old.zeroize();
        }
        self.current_seed_hex.zeroize();
        self.current_seed_hex.clear();
        self.access_keys.clear();
        self.vault_mgr.lock();
        self.channel.update();
        self.vault_status()
    }

    /// Returns the live unlocked VMK so an in-session node restart can reopen the same vault.
    pub fn reopen_vault_key(&self) -> Option<String> {
        self.vault_mgr.vmk_hex()
    }

    /// `addVaultSlot`.
    pub fn add_vault_slot(&mut self, slot_opts: &Value) -> Result<PublicVaultSlot, IdentityError> {
        let added = self.vault_mgr.add_slot(slot_opts)?;
        self.channel.update();
        Ok(added)
    }

    /// `removeVaultSlot`.
    pub fn remove_vault_slot(
        &mut self,
        slot_id: &str,
        force: bool,
    ) -> Result<VaultRemoveSlotResult, IdentityError> {
        let res = self.vault_mgr.remove_slot(slot_id, force)?;
        self.channel.update();
        Ok(res)
    }

    /// `sealPending`: works while locked or unlocked with zero secret keys in RAM.
    pub fn seal_pending(&self, record: &Value) -> Result<VaultSealPendingResult, IdentityError> {
        let fallback = self
            .vault
            .as_ref()
            .map(|v| v.seal_public_key_hex.as_str())
            .unwrap_or("");
        Ok(self.vault_mgr.seal_pending(record, fallback)?)
    }

    /// `readSealedPending`: the queued records that the open identity unseals.
    pub fn sealed_pending(&self) -> Vec<SealedPending> {
        self.vault.as_ref().map_or_else(Vec::new, |v| {
            self.vault_mgr
                .read_sealed_pending(&v.seal_public_key, &v.seal_secret_key)
        })
    }

    /// `clearSealedPending`.
    pub fn clear_sealed_pending(&self, lines: &[String]) -> Result<(), IdentityError> {
        Ok(self.vault_mgr.clear_sealed_pending(lines)?)
    }

    /// `switchMasterSeed`: adopt a 64-hex master seed and persist it atomically.
    pub fn switch_master_seed(&mut self, seed_hex: &str) -> Result<&Vault, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new("Vault is locked"));
        }
        let clean_seed = js_trim(seed_hex).to_lowercase();
        if !is_hex64(&clean_seed) {
            return Err(IdentityError::new("Master seed must be 64 hex characters"));
        }
        let next = derive_identity_from_seed_hex(&clean_seed)?;
        let mut prev_seed = std::mem::replace(&mut self.current_seed_hex, clean_seed);
        let mut prev_vault = self.vault.replace(next);
        if let Err(err) = self.save_identity() {
            self.current_seed_hex.zeroize();
            self.current_seed_hex = prev_seed;
            if let Some(mut failed) = self.vault.take() {
                failed.zeroize();
            }
            self.vault = prev_vault;
            return Err(err);
        }
        prev_seed.zeroize();
        if let Some(mut old) = prev_vault.take() {
            old.zeroize();
        }
        Ok(self.vault.as_ref().expect("just installed"))
    }

    /// `switchMnemonic`: convert a validated 12/24-word recovery phrase into its one-way
    /// `masterSeed` and adopt it without retaining the phrase.
    pub fn switch_mnemonic(&mut self, phrase: &str) -> Result<&Vault, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new("Vault is locked"));
        }
        let mut seed_hex = seed_hex_from_mnemonic(phrase)?;
        let res = self.switch_master_seed(&seed_hex);
        seed_hex.zeroize();
        res
    }

    /// `finalizeClaim` up to its append: the claim op, signed by the vault just switched to, that
    /// [`DeviceClaim::append`] writes.
    fn finalize_claim(&self, alias: &str) -> DeviceClaim<C>
    where
        C: Clone,
    {
        let vault = self.vault.as_ref().expect("just derived");
        let primary = self.channel.primary_key();
        let channel = self.channel.clone();
        if vault.channel_key != primary {
            return DeviceClaim {
                channel,
                op: None,
                reopen: Some(vault.channel_key.clone()),
            };
        }
        let op = (!self.channel.writable()).then(|| {
            let writer = self.channel.local_key();
            let mut op = Map::new();
            op.insert("type".to_owned(), Value::String("claim".to_owned()));
            op.insert(
                "sig".to_owned(),
                Value::String(vault.sign_claim(&primary, &writer)),
            );
            op.insert(
                "alias".to_owned(),
                Value::String(clean_text(Some(alias), "")),
            );
            Value::Object(op)
        });
        DeviceClaim {
            channel,
            op,
            reopen: None,
        }
    }

    /// `claimWithSeed` up to its append: adopt a 64-hex master seed, then claim the open channel
    /// for it when it matches, through [`DeviceClaim::append`].
    pub fn claim_with_seed(
        &mut self,
        seed_hex: &str,
        alias: &str,
    ) -> Result<DeviceClaim<C>, IdentityError>
    where
        C: Clone,
    {
        self.switch_master_seed(seed_hex)?;
        Ok(self.finalize_claim(alias))
    }

    /// `claimWithMnemonic` up to its append: adopt a phrase (converting to `masterSeed`), then
    /// claim the open channel for it when it matches, through [`DeviceClaim::append`].
    pub fn claim_with_mnemonic(
        &mut self,
        phrase: &str,
        alias: &str,
    ) -> Result<DeviceClaim<C>, IdentityError>
    where
        C: Clone,
    {
        self.switch_mnemonic(phrase)?;
        Ok(self.finalize_claim(alias))
    }

    /// `rotateEpoch` up to its append: the next epoch, appended by [`EpochRotation::append`];
    /// [`Self::rotated_epoch`] then hands back its access link.
    pub async fn rotate_epoch(&mut self) -> Result<EpochRotation<C>, IdentityError>
    where
        C: Clone,
    {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new("Vault is locked"));
        }
        if self.vault.is_none() {
            return Err(IdentityError::new(
                "Account vault required to rotate subscriber epochs",
            ));
        }
        let epoch = self.channel.current_channel_epoch().await + 1;
        Ok(EpochRotation {
            channel: self.channel.clone(),
            epoch,
        })
    }

    /// The rest of `rotateEpoch` once `epoch` landed: its access link, from the vault as it is
    /// now; a vault that locked while the append waited gives none.
    pub fn rotated_epoch(&mut self, epoch: u64) -> Result<Value, IdentityError> {
        let Some(vault) = self.vault.as_ref() else {
            return Err(IdentityError::new(
                "Vault locked while rotating subscriber epochs",
            ));
        };
        let primary = self.channel.primary_key();
        let epoch_key = hex_encode(&vault.epoch_key(&primary, epoch));
        self.channel.update();
        let mut out = Map::new();
        out.insert("epoch".to_owned(), Value::from(epoch));
        out.insert("epochKey".to_owned(), Value::String(epoch_key.clone()));
        out.insert(
            "accessUri".to_owned(),
            Value::String(format_access_uri(&primary, epoch, &epoch_key)),
        );
        Ok(Value::Object(out))
    }

    /// `addAccessKey`: remember a paid epoch key from a `peartube://access/` link.
    pub async fn add_access_key(&mut self, request: &Value) -> Result<Value, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new("Vault is locked"));
        }
        let channel = js_trim(&js_string_or_empty(request.get("channel"))).to_lowercase();
        let key = js_trim(&js_string_or_empty(request.get("key"))).to_lowercase();
        let epoch = js_number_of(request.get("epoch"));
        if !is_hex64(&channel) || !is_hex64(&key) || !is_safe_integer(epoch) || epoch < 1.0 {
            return Err(IdentityError::new("Invalid subscriber access key"));
        }
        let epoch = epoch as i64;
        let key_id = format!("{channel}:{epoch}");
        let prev = self.access_keys.insert(key_id.clone(), Value::String(key));
        if let Err(err) = self.save_identity() {
            match prev {
                Some(old) => {
                    self.access_keys.insert(key_id, old);
                }
                None => {
                    self.access_keys.shift_remove(&key_id);
                }
            }
            return Err(err);
        }
        self.channel.update();
        let mut out = Map::new();
        out.insert("channel".to_owned(), Value::String(channel));
        out.insert("epoch".to_owned(), Value::from(epoch));
        Ok(Value::Object(out))
    }

    /// `epochAccess(epoch)`: returns `(epochKey, accessUri)` when this device manages the channel's epoch.
    pub fn epoch_access(&self, epoch: u64) -> Option<(String, String)> {
        let vault = self.vault.as_ref()?;
        let primary = self.channel.primary_key();
        let can_manage = primary == self.founded_key || vault.channel_key == primary;
        if !can_manage {
            return None;
        }
        let epoch_key = hex_encode(&vault.epoch_key(&primary, epoch));
        let access_uri = format_access_uri(&primary, epoch, &epoch_key);
        Some((epoch_key, access_uri))
    }

    /// `beginSeedSwitch()`: snapshots `identity.json`, `vault.enc`, the seed and the founded key
    /// before a pairing switch, so that a failed switch can put them back.
    pub fn begin_seed_switch(&self) -> Result<SeedSwitch, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(locked_error());
        }
        // The snapshot exists before the reads, so that its drop wipes a file read in before a
        // later read fails.
        let mut snapshot = SeedSwitch {
            identity_path: self.file.clone(),
            vault_path: self.vault_mgr.vault_file().to_path_buf(),
            identity_file: None,
            vault_file: None,
            seed_hex: self.current_seed_hex.clone(),
            founded: self.founded_key.clone(),
            former_founded: self.former_founded.clone(),
            seed_readable: self.seed_readable,
        };
        snapshot.identity_file = read_if_present(&snapshot.identity_path)?;
        snapshot.vault_file = read_if_present(&snapshot.vault_path)?;
        Ok(snapshot)
    }

    /// `commit()` of a [`SeedSwitch`]: keeps the new seed and wipes the snapshot.
    pub fn commit_seed_switch(&mut self, snapshot: SeedSwitch) {
        drop(snapshot);
    }

    /// `rollback()` of a [`SeedSwitch`]. When the vault is locked now, it puts the sealed
    /// `vault.enc` bytes back and reloads the vault locked, with no seed in RAM; else it derives
    /// the old seed again and saves it. Then it puts `identity.json` back.
    pub fn rollback_seed_switch(&mut self, mut snapshot: SeedSwitch) -> Result<(), IdentityError> {
        if let Some(mut failed) = self.vault.take() {
            failed.zeroize();
        }
        self.founded_key = std::mem::take(&mut snapshot.founded);
        self.former_founded = std::mem::take(&mut snapshot.former_founded);
        self.current_seed_hex.zeroize();
        self.current_seed_hex.clear();
        if self.vault_mgr.is_locked() {
            let restored = snapshot.restore_files();
            self.vault_mgr = VaultManager::new(&self.storage);
            self.access_keys.clear();
            restored?;
        } else {
            self.current_seed_hex = std::mem::take(&mut snapshot.seed_hex);
            if !self.current_seed_hex.is_empty() {
                self.vault = Some(derive_identity_from_seed_hex(&self.current_seed_hex)?);
            }
            if self.vault_mgr.is_configured() {
                self.save_identity()?;
            }
            restore_file(&self.file, snapshot.identity_file.as_deref())?;
        }
        self.seed_readable = snapshot.seed_readable;
        self.dirty = false;
        self.channel.update();
        Ok(())
    }

    /// `ensureVaultPersisted()`: derive a master seed when there is none and save it.
    pub fn ensure_vault_persisted(&mut self) -> Result<&Vault, IdentityError> {
        if self.vault_mgr.is_locked() || self.ensure_vault().is_none() {
            return Err(locked_error());
        }
        if self.dirty {
            self.save_identity()?;
        }
        self.channel.update();
        self.vault.as_ref().ok_or_else(locked_error)
    }

    /// `identity`: the channel, this device's writer, role and epoch key for the apps.
    /// The 12-word recovery phrase is shown strictly once at generation and never returned here.
    /// A guest node shows no channel, no writers and no epoch access.
    pub async fn identity(&mut self, _reveal_mnemonic: bool) -> Result<Value, IdentityError> {
        let guest = self.channel.is_guest();
        let epoch = self.channel.current_channel_epoch().await;
        let role = self.channel.local_role().await;
        let primary = self.channel.primary_key();
        let access = if guest {
            None
        } else {
            self.epoch_access(epoch)
        };
        let writable = !guest && (self.channel.writable() || role.as_deref() == Some("owner"));
        let writers = if guest {
            Vec::new()
        } else {
            self.channel.list_writers().await
        };
        let configured = self.vault_mgr.is_configured();
        let locked = self.vault_mgr.is_locked();
        let mut out = Map::new();
        let channel = if guest { String::new() } else { primary };
        out.insert("channel".to_owned(), Value::String(channel));
        out.insert(
            "founded".to_owned(),
            Value::String(self.founded_key.clone()),
        );
        out.insert("writer".to_owned(), Value::String(self.channel.local_key()));
        out.insert("role".to_owned(), role.map_or(Value::Null, Value::String));
        out.insert("writable".to_owned(), Value::Bool(writable));
        out.insert("guest".to_owned(), Value::Bool(guest));
        out.insert(
            "mnemonicSet".to_owned(),
            Value::Bool(!self.current_seed_hex.is_empty() || configured),
        );
        out.insert("vaultConfigured".to_owned(), Value::Bool(configured));
        out.insert("vaultLocked".to_owned(), Value::Bool(locked));
        out.insert("writers".to_owned(), Value::Array(writers));
        out.insert("epoch".to_owned(), Value::from(epoch));
        if let Some((epoch_key, access_uri)) = access {
            out.insert("epochKey".to_owned(), Value::String(epoch_key));
            out.insert("accessUri".to_owned(), Value::String(access_uri));
        }
        Ok(Value::Object(out))
    }
}

/// `Object.entries(value)` for the forms a hand-written `accessKeys` can hold.
fn entries_of(value: &Value) -> Vec<(String, Value)> {
    match value {
        Value::Object(map) => map.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .map(|(index, value)| (index.to_string(), value.clone()))
            .collect(),
        Value::String(text) => text
            .chars()
            .enumerate()
            .map(|(index, c)| (index.to_string(), Value::String(c.to_string())))
            .collect(),
        _ => Vec::new(),
    }
}

/// `Number(value)` for a field that arrives as JSON.
fn js_number_of(value: Option<&Value>) -> f64 {
    let Some(value) = value else { return f64::NAN };
    match value {
        Value::Null => 0.0,
        Value::Bool(flag) => f64::from(u8::from(*flag)),
        Value::Number(number) => number.as_f64().unwrap_or(f64::NAN),
        Value::String(text) => js_number(text),
        Value::Array(_) => js_number(&js_string(value)),
        Value::Object(_) => f64::NAN,
    }
}

/// `Number.isSafeInteger`.
fn is_safe_integer(number: f64) -> bool {
    number.is_finite() && number.fract() == 0.0 && number.abs() <= 9_007_199_254_740_991.0
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::external::store::write_steps;
    use std::cell::RefCell;
    use std::path::Path;
    use std::rc::Rc;

    #[derive(Clone)]
    struct MockChannel;

    impl Channel for MockChannel {
        fn primary_key(&self) -> String {
            String::new()
        }
        fn writable(&self) -> bool {
            false
        }
        fn local_key(&self) -> String {
            String::new()
        }
        fn append(&mut self, _op: Value) -> impl Future<Output = Result<(), String>> {
            std::future::ready(Ok(()))
        }
        fn current_channel_epoch(&mut self) -> impl Future<Output = u64> {
            std::future::ready(0)
        }
        fn local_role(&mut self) -> impl Future<Output = Option<String>> {
            std::future::ready(None)
        }
        fn list_writers(&mut self) -> impl Future<Output = Vec<Value>> {
            std::future::ready(Vec::new())
        }
        fn update(&mut self) {}
    }

    fn context(dir: &Path) -> IdentityContext<MockChannel> {
        IdentityContext {
            storage: dir.to_path_buf(),
            mnemonic: None,
            master_seed: None,
            vault_key: None,
            best_effort_vault_key: false,
            guest: false,
            channel: MockChannel,
        }
    }

    #[derive(Clone)]
    struct FailingChannel;

    impl Channel for FailingChannel {
        fn primary_key(&self) -> String {
            String::new()
        }
        fn writable(&self) -> bool {
            false
        }
        fn local_key(&self) -> String {
            String::new()
        }
        fn append(&mut self, _op: Value) -> impl Future<Output = Result<(), String>> {
            std::future::ready(Err("append failed".to_owned()))
        }
        fn current_channel_epoch(&mut self) -> impl Future<Output = u64> {
            std::future::ready(0)
        }
        fn local_role(&mut self) -> impl Future<Output = Option<String>> {
            std::future::ready(None)
        }
        fn list_writers(&mut self) -> impl Future<Output = Vec<Value>> {
            std::future::ready(Vec::new())
        }
        fn update(&mut self) {}
    }

    fn failing_context(dir: &Path) -> IdentityContext<FailingChannel> {
        IdentityContext {
            storage: dir.to_path_buf(),
            mnemonic: None,
            master_seed: None,
            vault_key: None,
            best_effort_vault_key: false,
            guest: false,
            channel: FailingChannel,
        }
    }

    /// Polls a future that never parks: the mock channel answers immediately.
    fn block_on<F: Future>(future: F) -> F::Output {
        use std::pin::pin;
        use std::task::{Context, Poll, Waker};
        let mut future = pin!(future);
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(value) => return value,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    /// App #894 (`test/new-channel-after-first-launch.test.js`): "Create channel" after a first
    /// launch founds the phrase's channel; identity.json then names it `founded` and keeps the
    /// first launch's channel in `formerFounded`, which the next start reads back.
    #[test]
    fn a_replaced_founded_channel_stays_in_former_founded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let first_launch = "11".repeat(32);
        let created = crate::mnemonic::derive_identity(
            "legal winner thank year wave sausage worth useful legal winner thank yellow",
        )
        .expect("derive")
        .channel_key
        .clone();
        let read = || -> Value {
            serde_json::from_slice(&std::fs::read(dir.path().join("identity.json")).expect("read"))
                .expect("identity.json")
        };
        {
            let mut identity = Identity::new(context(dir.path())).expect("identity");
            identity.mark_founded(&first_launch);
            identity.save_identity().expect("save");
            identity.mark_founded(&created);
            identity.save_identity().expect("save");
        }
        let saved = read();
        assert_eq!(saved["founded"], created.as_str());
        assert_eq!(saved["formerFounded"], json!([first_launch]));

        // The next start reads the list back; founding the first channel again swaps them.
        let mut identity = Identity::new(context(dir.path())).expect("reopen");
        identity.mark_founded(&first_launch);
        identity.save_identity().expect("save");
        let saved = read();
        assert_eq!(saved["founded"], first_launch.as_str());
        assert_eq!(saved["formerFounded"], json!([created]));
    }

    /// App #894: a `formerFounded` that is not a list of channel keys stops the start, as a
    /// malformed `founded` does, and its bytes are kept aside.
    #[test]
    fn a_malformed_former_founded_list_refuses_the_start() {
        for former in [
            json!("11".repeat(32)),
            json!(["XYZ"]),
            json!(["AB".repeat(32)]),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            {
                let mut identity = Identity::new(context(dir.path())).expect("identity");
                identity.mark_founded(&"22".repeat(32));
                identity.save_identity().expect("save");
            }
            let file = dir.path().join("identity.json");
            let mut saved: Value =
                serde_json::from_slice(&std::fs::read(&file).expect("read")).expect("json");
            saved["formerFounded"] = former.clone();
            let bytes = serde_json::to_vec(&saved).expect("encode");
            std::fs::write(&file, &bytes).expect("write");
            assert!(
                Identity::new(context(dir.path())).is_err(),
                "formerFounded {former} must refuse the start"
            );
            let kept = std::fs::read_dir(dir.path())
                .expect("read dir")
                .filter_map(Result::ok)
                .any(|entry| std::fs::read(entry.path()).is_ok_and(|kept| kept == bytes));
            assert!(kept, "the malformed bytes stay on disk");
        }
    }

    #[test]
    fn corrupt_identity_stays_in_place_and_never_regenerates_on_first_or_repeat_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("identity.json");
        let corrupt = b"{ this is not valid identity json ";
        std::fs::write(&file, corrupt).expect("write corrupt identity");

        // First and repeat reads both fail loudly instead of minting new keys.
        for attempt in ["first", "repeat"] {
            let error = Identity::new(context(dir.path()))
                .err()
                .expect("a corrupt identity must fail on every read");
            assert_eq!(error.code(), Some("IDENTITY_UNREADABLE"), "{attempt} read");
        }

        // The corrupt bytes stay where they were, and the folder gains no file.
        assert_eq!(std::fs::read(&file).expect("identity bytes"), corrupt);
        assert_eq!(
            std::fs::read_dir(dir.path()).expect("read dir").count(),
            1,
            "nothing is written beside a corrupt identity.json"
        );
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
    }

    /// Opens the identity in `dir`, persists its vault, and returns the owner public key.
    fn persisted_owner_key(dir: &Path) -> String {
        let mut identity = Identity::new(context(dir)).expect("identity opens");
        identity
            .ensure_vault_persisted()
            .expect("persisted vault")
            .owner_public_key
            .clone()
    }

    #[test]
    fn a_fresh_folder_creates_one_identity_and_a_reopen_keeps_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let first = persisted_owner_key(dir.path());
        assert!(dir.path().join("identity.json").exists());
        assert_eq!(persisted_owner_key(dir.path()), first);
    }

    #[cfg(unix)]
    #[test]
    fn a_missing_identity_in_an_unlistable_folder_never_regenerates_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("identity.json");
        let backup = dir.path().join("identity.json.corrupt-1");
        std::fs::write(&backup, b"{ kept }").expect("write backup");
        set_mode(dir.path(), 0o300);
        // Control: the folder refuses a listing (a root runner would list it and prove nothing).
        let listing = std::fs::read_dir(dir.path()).map(|_| ());
        // An open that wrongly succeeds goes on to mint and persist a new key.
        let opened = Identity::new(context(dir.path()))
            .and_then(|mut identity| identity.ensure_vault_persisted().map(|_| ()));
        set_mode(dir.path(), 0o700);
        assert!(
            listing.is_err(),
            "control: the folder must refuse a listing"
        );
        assert!(
            opened.is_err(),
            "a failed backup check must refuse the open"
        );
        assert!(!file.exists(), "no new identity.json may be written");
        assert_eq!(std::fs::read(&backup).expect("backup"), b"{ kept }");
    }

    #[cfg(unix)]
    #[test]
    fn an_unreadable_identity_stays_in_place_and_opens_after_repair() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("identity.json");
        let key = persisted_owner_key(dir.path());
        let bytes = std::fs::read(&file).expect("identity bytes");
        set_mode(&file, 0o000);
        let control = std::fs::read(&file).map(|_| ());
        let opened = Identity::new(context(dir.path())).map(|_| ());
        set_mode(&file, 0o600);
        assert!(control.is_err(), "control: the file must refuse a read");
        assert!(
            opened.is_err(),
            "an unreadable identity must refuse the open"
        );
        assert_eq!(std::fs::read(&file).expect("identity bytes"), bytes);
        assert_eq!(persisted_owner_key(dir.path()), key);
    }

    #[test]
    fn a_restored_backup_opens_with_the_original_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("identity.json");
        let backup = dir.path().join("identity.json.corrupt-1");
        let key = persisted_owner_key(dir.path());
        std::fs::rename(&file, &backup).expect("move aside");
        assert!(
            Identity::new(context(dir.path())).is_err(),
            "control: a backup alone refuses a new identity"
        );
        assert!(!file.exists());
        std::fs::copy(&backup, &file).expect("restore backup");
        assert_eq!(persisted_owner_key(dir.path()), key);
    }

    #[test]
    fn rotate_epoch_surfaces_an_append_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = Identity::new(failing_context(dir.path())).expect("identity");
        identity.ensure_vault().expect("unlocked vault");
        let rotation = block_on(identity.rotate_epoch()).expect("an unlocked vault rotates");
        let error = block_on(rotation.append()).expect_err("append failure must surface");
        assert_eq!(error.message(), "append failed");
    }

    /// An account whose seed is readable in identity.json, as every device has it before a vault.
    fn seeded(dir: &Path) -> Identity<MockChannel> {
        let mut ctx = context(dir);
        ctx.master_seed = Some("5a".repeat(32));
        let mut identity = Identity::new(ctx).expect("identity");
        identity.save_identity().expect("save");
        assert_eq!(readable_seed(dir), "5a".repeat(32), "control");
        identity
    }

    fn readable_seed(dir: &Path) -> String {
        let bytes = std::fs::read(dir.join("identity.json")).expect("identity.json");
        let saved: Value = serde_json::from_slice(&bytes).expect("json");
        saved["masterSeed"].as_str().expect("masterSeed").to_owned()
    }

    /// The seed that a fresh start reads from vault.enc with these credentials.
    fn seed_in_vault(dir: &Path, creds: &Value) -> Option<String> {
        let payload = VaultManager::new(dir).unlock(creds).ok()?;
        Some(payload["masterSeed"].as_str()?.to_owned())
    }

    fn passphrase(text: &str) -> Value {
        json!({ "passphrase": text, "iterations": 10_000 })
    }

    fn keychain() -> Value {
        json!({ "vmkHex": "c1".repeat(32), "slotKind": "keychain" })
    }

    fn file_name(path: &Path) -> String {
        path.file_name()
            .expect("file name")
            .to_string_lossy()
            .into_owned()
    }

    fn files_starting_with(dir: &Path, start: &str) -> Vec<String> {
        std::fs::read_dir(dir)
            .expect("read dir")
            .map(|entry| file_name(&entry.expect("entry").path()))
            .filter(|name| name.starts_with(start))
            .collect()
    }

    /// `seedOnDisk` as the apps get it.
    fn seed_on_disk(status: &VaultStatus) -> Value {
        serde_json::to_value(status).expect("json")["seedOnDisk"].clone()
    }

    /// "step file" for each step on a state file, and "flush folder".
    fn label(step: &str, path: &Path) -> String {
        match step {
            "flush folder" => step.to_owned(),
            _ => format!("{step} {}", file_name(path)),
        }
    }

    type Change = fn(&str) -> String;

    fn emptied(_: &str) -> String {
        String::new()
    }

    fn without_slots(text: &str) -> String {
        let mut envelope: Value = serde_json::from_str(text).expect("envelope");
        envelope["slots"] = json!([]);
        envelope.to_string()
    }

    /// A bad disk: the new vault.enc changes once it is flushed, before anything reads it back.
    fn spoil(
        dir: std::path::PathBuf,
        change: Change,
    ) -> impl FnMut(&str, &Path) -> std::io::Result<()> + 'static {
        move |step, path| {
            if step == "flush" && file_name(path) == "vault.enc" {
                for name in files_starting_with(&dir, "vault.enc.tmp") {
                    let file = dir.join(name);
                    let text = std::fs::read_to_string(&file)?;
                    std::fs::write(&file, change(&text))?;
                }
            }
            Ok(())
        }
    }

    /// Fails `step` of the save of `file`.
    fn fail_at(
        step: &'static str,
        file: &'static str,
    ) -> impl FnMut(&str, &Path) -> std::io::Result<()> + 'static {
        let mut saving = String::new();
        move |seen, path| {
            if seen != "flush folder" {
                saving = file_name(path);
            }
            if seen == step && saving == file {
                return Err(std::io::Error::other("bad disk"));
            }
            Ok(())
        }
    }

    /// Each point where setup can no longer fail: vault.enc is in place, and the readable seed is
    /// not surely gone.
    const WIPE_FAILS: [(&str, &str); 3] = [
        ("flush", "identity.json"),
        ("flush folder", "identity.json"),
        ("flush folder", "vault.enc"),
    ];

    /// A setup that could not finish emptying identity.json.
    fn half_wiped(dir: &Path, step: &'static str, file: &'static str) -> Identity<MockChannel> {
        let mut identity = seeded(dir);
        let result = write_steps::watch(fail_at(step, file), || identity.setup_vault(&keychain()));
        assert!(
            result.is_ok(),
            "{step} {file}: the vault is saved, so setup succeeded"
        );
        let made = result.expect("setup");
        assert_eq!(made.vmk_hex, "c1".repeat(32));
        assert!(made.status.configured);
        assert_eq!(seed_on_disk(&made.status), json!(true), "{step} {file}");
        identity
    }

    #[test]
    fn setup_empties_the_readable_seed_only_after_the_vault_is_on_disk_and_opens() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = seeded(dir.path());
        let steps = Rc::new(RefCell::new(Vec::new()));
        let (log, root) = (Rc::clone(&steps), dir.path().to_owned());
        write_steps::watch(
            move |step, path| {
                let label = label(step, path);
                if label == "write identity.json" {
                    let opens = seed_in_vault(&root, &keychain()) == Some("5a".repeat(32));
                    log.borrow_mut().push(format!("vault opens: {opens}"));
                }
                log.borrow_mut().push(label);
                Ok(())
            },
            || identity.setup_vault(&keychain()),
        )
        .expect("setup");
        assert_eq!(
            *steps.borrow(),
            [
                "write vault.enc",
                "flush vault.enc",
                "read back vault.enc",
                "rename vault.enc",
                "flush folder",
                "vault opens: true",
                "write identity.json",
                "flush identity.json",
                "rename identity.json",
                "flush folder",
            ]
        );
        assert_eq!(readable_seed(dir.path()), "");
    }

    #[test]
    fn a_spoiled_first_vault_keeps_the_readable_seed() {
        for change in [emptied as Change, without_slots as Change] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut identity = seeded(dir.path());
            let result = write_steps::watch(spoil(dir.path().to_owned(), change), || {
                identity.setup_vault(&passphrase("first passphrase"))
            });
            assert_eq!(
                readable_seed(dir.path()),
                "5a".repeat(32),
                "the only good copy of the seed stays"
            );
            assert!(result.is_err(), "setup says that it failed");
            assert!(!identity.is_vault_configured());
            assert!(files_starting_with(dir.path(), "vault.enc").is_empty());
            identity
                .setup_vault(&passphrase("first passphrase"))
                .expect("a retry works");
            assert_eq!(
                seed_in_vault(dir.path(), &passphrase("first passphrase")),
                Some("5a".repeat(32))
            );
        }
    }

    #[test]
    fn a_spoiled_later_save_leaves_the_old_vault_the_only_copy_of_the_seed() {
        for change in [emptied as Change, without_slots as Change] {
            for name in ["the same setup sent again", "a new slot", "a slot removed"] {
                let dir = tempfile::tempdir().expect("tempdir");
                let mut identity = seeded(dir.path());
                let mut setup = passphrase("first passphrase");
                setup["vmkHex"] = json!("c1".repeat(32));
                identity.setup_vault(&setup).expect("setup");
                let mut slot = passphrase("second one");
                slot["kind"] = json!("passphrase");
                slot["id"] = json!("two");
                identity.add_vault_slot(&slot).expect("slot");
                assert_eq!(readable_seed(dir.path()), "", "control");
                let slots = identity.vault_status().slots;

                slot["id"] = json!("three");
                let result =
                    write_steps::watch(spoil(dir.path().to_owned(), change), || match name {
                        "the same setup sent again" => identity.setup_vault(&setup).map(drop),
                        "a new slot" => identity.add_vault_slot(&slot).map(drop),
                        _ => identity.remove_vault_slot("two", false).map(drop),
                    });
                assert_eq!(
                    seed_in_vault(dir.path(), &passphrase("first passphrase")),
                    Some("5a".repeat(32)),
                    "{name}: the old slot still opens it"
                );
                assert!(result.is_err(), "{name}: the save says that it failed");
                assert_eq!(identity.vault_status().slots, slots, "{name}");
                assert!(files_starting_with(dir.path(), "vault.enc.tmp").is_empty());
            }
        }
    }

    #[test]
    fn a_setup_that_cannot_empty_the_readable_seed_succeeds_and_the_next_unlock_empties_it() {
        for (step, file) in WIPE_FAILS {
            let dir = tempfile::tempdir().expect("tempdir");
            let made = half_wiped(dir.path(), step, file);
            let channel = made.id_vault().expect("identity").channel_key.clone();
            let mut next = Identity::new(context(dir.path())).expect("restart");
            assert!(next.is_vault_locked());
            assert_eq!(
                seed_on_disk(&next.vault_status()),
                json!(!readable_seed(dir.path()).is_empty()),
                "{step} {file}: a locked start says it too"
            );
            let status = next.unlock_vault(&keychain()).expect("unlock").status;
            assert_eq!(next.id_vault().expect("identity").channel_key, channel);
            assert_eq!(readable_seed(dir.path()), "", "{step} {file}");
            assert_eq!(seed_on_disk(&status), json!(false), "{step} {file}");
        }
    }

    #[test]
    fn a_setup_that_cannot_empty_the_readable_seed_leaves_it_to_the_next_save_or_start() {
        for (step, file) in WIPE_FAILS {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut identity = half_wiped(dir.path(), step, file);
            let mut ctx = context(dir.path());
            ctx.vault_key = Some("c1".repeat(32));
            let started = Identity::new(ctx).expect("a start with the key");
            assert_eq!(
                started.is_dirty(),
                !readable_seed(dir.path()).is_empty(),
                "{step} {file}: the start saves what is dirty"
            );
            identity.save_identity().expect("save");
            assert_eq!(readable_seed(dir.path()), "", "{step} {file}");
            assert_eq!(seed_on_disk(&identity.vault_status()), json!(false));
            assert_eq!(
                seed_in_vault(dir.path(), &keychain()),
                Some("5a".repeat(32))
            );
        }
    }

    #[test]
    fn a_readable_seed_that_the_vault_does_not_hold_stays_with_its_access_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        seeded(dir.path()).setup_vault(&keychain()).expect("setup");
        let file = dir.path().join("identity.json");
        let mut access_keys = Map::new();
        access_keys.insert(format!("{}:1", "ab".repeat(32)), json!("cd".repeat(32)));
        let other = json!({ "masterSeed": "6b".repeat(32), "accessKeys": access_keys });
        std::fs::write(&file, other.to_string()).expect("write");
        let mut next = Identity::new(context(dir.path())).expect("restart");
        next.unlock_vault(&keychain()).expect("unlock");
        next.save_identity().expect("save");
        let kept: Value =
            serde_json::from_slice(&std::fs::read(&file).expect("read")).expect("json");
        assert_eq!(kept["masterSeed"], other["masterSeed"]);
        assert_eq!(kept["accessKeys"], other["accessKeys"]);
        assert_eq!(seed_on_disk(&next.vault_status()), json!(true));
        assert_eq!(
            seed_in_vault(dir.path(), &keychain()),
            Some("5a".repeat(32))
        );
    }

    #[test]
    fn an_account_that_was_never_saved_stays_unsaved_until_its_vault_is_flushed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut ctx = context(dir.path());
        ctx.master_seed = Some("5a".repeat(32));
        let mut identity = Identity::new(ctx).expect("identity");
        assert!(identity.is_dirty(), "control");
        let result = write_steps::watch(fail_at("flush folder", "vault.enc"), || {
            identity.setup_vault(&keychain())
        });
        assert!(result.is_ok(), "the vault is in place");
        assert!(identity.is_dirty());
        assert_eq!(
            seed_on_disk(&identity.vault_status()),
            json!(false),
            "no seed was ever readable"
        );
        identity.save_identity().expect("save");
        assert!(!identity.is_dirty());
        assert_eq!(
            seed_in_vault(dir.path(), &keychain()),
            Some("5a".repeat(32))
        );
    }

    #[test]
    fn a_new_slot_whose_folder_flush_fails_is_known_as_it_is_on_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = seeded(dir.path());
        identity.setup_vault(&keychain()).expect("setup");
        let slot = json!({ "kind": "passphrase", "passphrase": "second", "iterations": 10_000 });
        let result = write_steps::watch(fail_at("flush folder", "vault.enc"), || {
            identity.add_vault_slot(&slot)
        });
        assert!(result.is_err(), "the slot is not surely saved");
        let on_disk = VaultManager::new(dir.path()).status().slots;
        assert_eq!(on_disk.len(), 2, "control: the new file is in place");
        assert_eq!(identity.vault_status().slots, on_disk);
    }

    #[test]
    fn a_setup_with_the_same_key_replaces_the_slot_of_the_same_id() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = seeded(dir.path());
        let mut setup = json!({
            "vmkHex": "c1".repeat(32),
            "slot": { "id": "tv", "kind": "passphrase", "passphrase": "first one", "iterations": 10_000 },
        });
        identity.setup_vault(&setup).expect("setup");
        setup["slot"]["passphrase"] = json!("a newer one");
        let again = identity.setup_vault(&setup).expect("again");
        let ids: Vec<&str> = again.status.slots.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, ["tv"]);
        assert_eq!(
            seed_in_vault(dir.path(), &passphrase("a newer one")),
            Some("5a".repeat(32))
        );
        assert_eq!(seed_in_vault(dir.path(), &passphrase("first one")), None);
    }

    #[test]
    fn a_failed_flush_keeps_the_seed_readable_and_the_old_vault() {
        let dir = tempfile::tempdir().expect("tempdir");
        let vault_file = dir.path().join("vault.enc");
        let mut identity = seeded(dir.path());
        let no_flush = |step: &str, _: &Path| match step {
            "write" => Err(std::io::Error::other("fsync failed")),
            _ => Ok(()),
        };
        let first = write_steps::watch(no_flush, || {
            identity.setup_vault(&passphrase("first passphrase"))
        });
        assert!(first.is_err(), "the first setup says that it failed");
        assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
        assert!(!vault_file.exists());

        identity
            .setup_vault(&passphrase("first passphrase"))
            .expect("setup");
        let before = std::fs::read(&vault_file).expect("vault.enc");
        let slot = json!({ "kind": "passphrase", "passphrase": "second", "iterations": 10_000 });
        let second = write_steps::watch(no_flush, || identity.add_vault_slot(&slot));
        assert!(second.is_err(), "the later save says that it failed");
        assert_eq!(std::fs::read(&vault_file).expect("vault.enc"), before);
    }

    #[test]
    fn a_second_setup_without_the_key_or_with_another_one_changes_nothing() {
        for second in [
            passphrase("second passphrase"),
            json!({ "vmkHex": "d2".repeat(32), "slotKind": "keychain" }),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let vault_file = dir.path().join("vault.enc");
            let mut identity = seeded(dir.path());
            let first = identity
                .setup_vault(&passphrase("first passphrase"))
                .expect("setup");
            let before = std::fs::read(&vault_file).expect("vault.enc");
            let result = identity.setup_vault(&second);
            assert_eq!(
                std::fs::read(&vault_file).expect("vault.enc"),
                before,
                "vault.enc keeps its bytes"
            );
            let error = result.expect_err("a second setup is refused");
            assert!(error.message().contains("already has a vault"), "{error}");
            // Files sealed with this key open again after a lock and an unlock.
            identity.lock_vault();
            identity
                .unlock_vault(&passphrase("first passphrase"))
                .expect("unlock");
            assert_eq!(identity.reopen_vault_key(), Some(first.vmk_hex));
        }
    }

    #[test]
    fn a_second_setup_with_the_same_key_keeps_the_vault_and_adds_only_a_new_slot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = seeded(dir.path());
        let keychain = keychain();
        let first = identity.setup_vault(&keychain).expect("setup");
        let slot = json!({ "kind": "passphrase", "passphrase": "by hand", "iterations": 10_000 });
        identity.add_vault_slot(&slot).expect("slot");

        // The answer to the first call was lost, and the app sends the same call again.
        let again = identity.setup_vault(&keychain).expect("a retry");
        let kinds: Vec<&str> = again.status.slots.iter().map(|s| s.kind.as_str()).collect();
        assert_eq!(kinds, ["keychain", "passphrase"]);
        assert_eq!(again.status.slots[0].id, first.status.slots[0].id);

        let mut added = passphrase("added later");
        added["vmkHex"] = keychain["vmkHex"].clone();
        let added = identity.setup_vault(&added).expect("a new slot");
        assert_eq!(added.status.slots.len(), 3);
        for creds in [keychain, passphrase("by hand"), passphrase("added later")] {
            assert_eq!(
                seed_in_vault(dir.path(), &creds),
                Some("5a".repeat(32)),
                "{creds}"
            );
        }
    }

    #[test]
    fn setup_keeps_a_vault_file_that_it_cannot_read() {
        for text in [
            "",
            "{ \"v\": 1, \"nonce\": \"cut off he",
            r#"{"v":2,"nonce":"","ct":""}"#,
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let vault_file = dir.path().join("vault.enc");
            let mut identity = seeded(dir.path());
            std::fs::write(&vault_file, text).expect("write");
            let result = identity.setup_vault(&passphrase("first passphrase"));
            assert_eq!(std::fs::read_to_string(&vault_file).expect("read"), text);
            let error = result.expect_err("setup is refused");
            assert!(error.message().contains("cannot be read"), "{error}");
            assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
        }
    }

    #[test]
    fn a_refused_or_failed_setup_leaves_a_guest_without_an_identity() {
        for (opts, no_rename) in [
            (json!({ "passphrase": "abc" }), false),
            (json!({ "slotKind": "retina" }), false),
            (json!({ "vmkHex": "not a key" }), false),
            // Nobody could open this vault after a lost reply.
            (json!({ "slotKind": "keychain" }), false),
            (passphrase("first passphrase"), true),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut ctx = context(dir.path());
            ctx.guest = true;
            let mut identity = Identity::new(ctx).expect("identity");
            let result = write_steps::watch(
                move |step, _| match step {
                    "flush" if no_rename => Err(std::io::Error::other("rename failed")),
                    _ => Ok(()),
                },
                || identity.setup_vault(&opts),
            );
            assert!(result.is_err(), "{opts}");
            assert!(identity.is_guest(), "{opts}");
            assert!(identity.id_vault().is_none(), "{opts}");
            assert!(!identity.is_dirty(), "{opts}");
            identity.save_identity().expect("a later save");
            assert_eq!(readable_seed(dir.path()), "", "{opts}: writes no identity");
        }
    }

    fn channel_of(identity: &Identity<MockChannel>) -> String {
        identity.id_vault().expect("identity").channel_key.clone()
    }

    /// Setup could not empty identity.json, and then the account is switched: the old seed is
    /// readable until the commit.
    fn switched_after_failed_wipe(dir: &Path) -> (Identity<MockChannel>, SeedSwitch) {
        let mut identity = half_wiped(dir, "flush", "identity.json");
        let tx = identity.begin_seed_switch().expect("begin");
        identity
            .switch_master_seed(&"6b".repeat(32))
            .expect("switch");
        assert_eq!(
            readable_seed(dir),
            "5a".repeat(32),
            "a rollback still needs it"
        );
        (identity, tx)
    }

    #[test]
    fn a_committed_switch_empties_the_readable_seed_of_the_account_it_left_locked_or_not() {
        for lock in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (mut identity, tx) = switched_after_failed_wipe(dir.path());
            if lock {
                identity.lock_vault();
            }
            identity.commit_seed_switch(tx);
            assert_eq!(readable_seed(dir.path()), "", "locked: {lock}");
            assert_eq!(seed_on_disk(&identity.vault_status()), json!(false));
            assert_eq!(
                seed_in_vault(dir.path(), &keychain()),
                Some("6b".repeat(32))
            );
        }
    }

    #[test]
    fn a_rolled_back_switch_opens_the_old_account_whose_seed_is_still_readable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut identity, tx) = switched_after_failed_wipe(dir.path());
        identity.rollback_seed_switch(tx).expect("rollback");
        assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
        assert_eq!(seed_on_disk(&identity.vault_status()), json!(true));
        assert_eq!(
            seed_in_vault(dir.path(), &keychain()),
            Some("5a".repeat(32))
        );
    }

    #[test]
    fn a_committed_switch_keeps_a_readable_seed_of_a_third_account_with_its_access_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut identity, tx) = switched_after_failed_wipe(dir.path());
        let mut access_keys = Map::new();
        access_keys.insert(format!("{}:1", "ab".repeat(32)), json!("cd".repeat(32)));
        let third = json!({ "masterSeed": "7c".repeat(32), "accessKeys": access_keys });
        let file = dir.path().join("identity.json");
        std::fs::write(&file, third.to_string()).expect("write");
        identity.commit_seed_switch(tx);
        let kept: Value =
            serde_json::from_slice(&std::fs::read(&file).expect("read")).expect("json");
        assert_eq!(kept["masterSeed"], third["masterSeed"]);
        assert_eq!(kept["accessKeys"], third["accessKeys"]);
        assert_eq!(seed_on_disk(&identity.vault_status()), json!(true));
    }

    #[test]
    fn a_committed_switch_stands_when_the_old_readable_seed_cannot_be_emptied() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut identity, tx) = switched_after_failed_wipe(dir.path());
        let tried = Rc::new(RefCell::new(false));
        let seen = Rc::clone(&tried);
        write_steps::watch(
            move |step, path| {
                if step == "flush" && file_name(path) == "identity.json" {
                    *seen.borrow_mut() = true;
                    return Err(std::io::Error::other("bad disk"));
                }
                Ok(())
            },
            || identity.commit_seed_switch(tx),
        );
        assert!(*tried.borrow(), "the commit tried to empty it");
        assert_eq!(seed_on_disk(&identity.vault_status()), json!(true));
        assert_eq!(
            seed_in_vault(dir.path(), &keychain()),
            Some("6b".repeat(32))
        );
    }

    #[test]
    fn a_commit_keeps_the_old_readable_seed_while_the_new_account_is_not_surely_on_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = half_wiped(dir.path(), "flush", "identity.json");
        let tx = identity.begin_seed_switch().expect("begin");
        let switched = write_steps::watch(fail_at("flush folder", "vault.enc"), || {
            identity.switch_master_seed(&"6b".repeat(32)).map(|_| ())
        });
        assert!(switched.is_err(), "the new account is not surely saved");
        identity.commit_seed_switch(tx);
        assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
        assert_eq!(seed_on_disk(&identity.vault_status()), json!(true));
    }

    #[test]
    fn a_rollback_that_removes_a_vault_opens_the_old_account_again_with_its_access_keys() {
        for save_identity in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut identity = seeded(dir.path());
            let channel = channel_of(&identity);
            let access = json!({ "channel": "ab".repeat(32), "epoch": 1, "key": "cd".repeat(32) });
            block_on(identity.add_access_key(&access)).expect("access key");
            let access_keys = identity.access_keys().clone();
            assert_eq!(access_keys.len(), 1, "control");
            let tx = identity.begin_seed_switch().expect("begin");
            identity
                .switch_master_seed(&"6b".repeat(32))
                .expect("switch");
            identity
                .setup_vault(&passphrase("first passphrase"))
                .expect("setup");
            identity.lock_vault();
            identity.rollback_seed_switch(tx).expect("rollback");
            assert_eq!(readable_seed(dir.path()), "5a".repeat(32), "control");
            if save_identity {
                identity.save_identity().expect("save");
            } else {
                identity.ensure_vault_persisted().expect("save");
            }
            assert_eq!(
                readable_seed(dir.path()),
                "5a".repeat(32),
                "the save writes the account that is on disk"
            );
            let next = Identity::new(context(dir.path())).expect("restart");
            assert_eq!(channel_of(&next), channel);
            assert_eq!(next.access_keys(), &access_keys);
        }
    }

    #[test]
    fn a_rollback_that_cannot_flush_the_readable_seed_keeps_both_accounts() {
        for node_closed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let vault_file = dir.path().join("vault.enc");
            let pass = passphrase("first passphrase");
            let mut identity = seeded(dir.path());
            let channel = channel_of(&identity);
            let tx = identity.begin_seed_switch().expect("begin");
            identity
                .switch_master_seed(&"6b".repeat(32))
                .expect("switch");
            identity.setup_vault(&pass).expect("setup");
            identity.lock_vault();
            let result = write_steps::watch(fail_at("flush folder", "identity.json"), || {
                if node_closed {
                    tx.restore_files()
                } else {
                    identity.rollback_seed_switch(tx)
                }
            });
            assert!(result.is_err(), "the rollback says that it is not flushed");
            assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
            assert!(
                vault_file.exists(),
                "the vault goes only after a flushed identity.json"
            );
            if !node_closed {
                identity.unlock_vault(&pass).expect("unlock");
                identity.save_identity().expect("save");
                assert_eq!(
                    readable_seed(dir.path()),
                    "5a".repeat(32),
                    "the only copy of the first account stays"
                );
                assert_eq!(seed_on_disk(&identity.vault_status()), json!(true));
            }
            let mut next = Identity::new(context(dir.path())).expect("restart");
            next.unlock_vault(&pass).expect("unlock");
            next.save_identity().expect("save");
            assert_eq!(seed_in_vault(dir.path(), &pass), Some("6b".repeat(32)));
            std::fs::remove_file(&vault_file).expect("remove");
            let first = Identity::new(context(dir.path())).expect("restart");
            assert_eq!(channel_of(&first), channel);
        }
    }

    #[test]
    fn a_rollback_that_cannot_flush_the_vault_goes_on_with_the_files_it_put_back() {
        for (lock, node_closed) in [(true, false), (false, false), (true, true)] {
            let dir = tempfile::tempdir().expect("tempdir");
            let identity_file = dir.path().join("identity.json");
            let pass = passphrase("first passphrase");
            let mut identity = seeded(dir.path());
            let channel = channel_of(&identity);
            identity.setup_vault(&pass).expect("setup");
            std::fs::write(&identity_file, "not { JSON").expect("write");
            let tx = identity.begin_seed_switch().expect("begin");
            identity
                .switch_master_seed(&"6b".repeat(32))
                .expect("switch");
            if lock {
                identity.lock_vault();
            }
            let result = write_steps::watch(fail_at("flush folder", "vault.enc"), || {
                if node_closed {
                    tx.restore_files()
                } else {
                    identity.rollback_seed_switch(tx)
                }
            });
            assert!(result.is_err(), "the rollback says that it is not flushed");
            assert_eq!(
                std::fs::read(&identity_file).expect("read"),
                b"not { JSON",
                "locked: {lock}, node closed: {node_closed}"
            );
            if !node_closed {
                if lock {
                    identity.unlock_vault(&pass).expect("unlock");
                }
                assert_eq!(channel_of(&identity), channel);
                identity.save_identity().expect("save");
            }
            assert_eq!(seed_in_vault(dir.path(), &pass), Some("5a".repeat(32)));
        }
    }

    #[test]
    fn a_rollback_that_cannot_flush_the_removal_of_a_vault_knows_that_it_is_gone() {
        let dir = tempfile::tempdir().expect("tempdir");
        let vault_file = dir.path().join("vault.enc");
        let mut identity = seeded(dir.path());
        let channel = channel_of(&identity);
        let tx = identity.begin_seed_switch().expect("begin");
        identity
            .setup_vault(&passphrase("first passphrase"))
            .expect("setup");
        identity.lock_vault();
        let vault = vault_file.clone();
        let result = write_steps::watch(
            move |step, _| {
                if step == "flush folder" && !vault.exists() {
                    return Err(std::io::Error::other("bad disk"));
                }
                Ok(())
            },
            || identity.rollback_seed_switch(tx),
        );
        assert!(result.is_err(), "the rollback says that it is not flushed");
        assert!(!vault_file.exists());
        assert!(!identity.vault_status().configured);
        assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
        assert_eq!(
            identity.id_vault().map(|vault| &vault.channel_key),
            Some(&channel),
            "the old account is open again"
        );
    }

    #[test]
    fn a_direct_switch_that_fails_leaves_the_engine_with_the_account_that_is_on_disk() {
        for vaulted in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let pass = passphrase("first passphrase");
            let mut identity = seeded(dir.path());
            let channel = channel_of(&identity);
            if vaulted {
                identity.setup_vault(&pass).expect("setup");
            }
            let file = if vaulted {
                "vault.enc"
            } else {
                "identity.json"
            };
            let on_disk = || {
                if vaulted {
                    seed_in_vault(dir.path(), &pass)
                } else {
                    Some(readable_seed(dir.path()))
                }
            };
            let other = "6b".repeat(32);

            let early = write_steps::watch(fail_at("flush", file), || {
                identity.switch_master_seed(&other).map(|_| ())
            });
            assert!(early.is_err(), "{file}");
            assert_eq!(channel_of(&identity), channel, "{file}");
            assert_eq!(on_disk(), Some("5a".repeat(32)), "{file}");

            let late = write_steps::watch(fail_at("flush folder", file), || {
                identity.switch_master_seed(&other).map(|_| ())
            });
            assert!(late.is_err(), "{file}");
            assert_eq!(on_disk().as_ref(), Some(&other), "control: it is in place");
            let next = channel_of(&identity);
            assert_ne!(next, channel, "{file}: memory follows the disk");
            assert!(identity.is_dirty(), "{file}");
            identity.switch_master_seed(&other).expect("a second try");
            assert!(!identity.is_dirty(), "{file}");
            if vaulted {
                identity.lock_vault();
                identity.unlock_vault(&pass).expect("unlock");
            }
            assert_eq!(channel_of(&identity), next, "{file}");
            let mut restarted = Identity::new(context(dir.path())).expect("restart");
            if vaulted {
                restarted.unlock_vault(&pass).expect("unlock");
            }
            assert_eq!(channel_of(&restarted), next, "{file}");
        }
    }

    #[test]
    fn a_setup_that_names_a_slot_without_a_wrapped_key_removes_no_slot() {
        for with_keychain in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut identity = seeded(dir.path());
            let slot = json!({
                "id": "B", "kind": "passphrase", "passphrase": "by hand", "iterations": 10_000,
            });
            if with_keychain {
                identity.setup_vault(&keychain()).expect("setup");
                identity.add_vault_slot(&slot).expect("slot");
            } else {
                identity
                    .setup_vault(&json!({ "vmkHex": "c1".repeat(32), "slot": slot }))
                    .expect("setup");
            }
            let slots = identity.vault_status().slots;
            let named = json!({
                "vmkHex": "c1".repeat(32),
                "slot": { "id": "B", "kind": "keychain" },
            });
            let again = identity.setup_vault(&named).expect("again");
            assert_eq!(
                seed_in_vault(dir.path(), &passphrase("by hand")),
                Some("5a".repeat(32)),
                "with a keychain slot: {with_keychain}"
            );
            assert_eq!(again.status.slots, slots);
        }
    }

    #[test]
    fn a_switch_to_the_same_account_or_without_a_vault_keeps_the_readable_seed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = seeded(dir.path());
        for seed in ["5a".repeat(32), "6b".repeat(32)] {
            let tx = identity.begin_seed_switch().expect("begin");
            identity.switch_master_seed(&seed).expect("switch");
            identity.commit_seed_switch(tx);
            assert_eq!(readable_seed(dir.path()), seed);
        }
    }

    /// A vault made during a switch holds the only other copy of the seed.
    #[test]
    fn a_failed_switch_drops_a_new_vault_only_after_the_readable_seed_is_back() {
        for node_closed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let vault_file = dir.path().join("vault.enc");
            let mut identity = seeded(dir.path());
            let snapshot = identity.begin_seed_switch().expect("begin");
            identity
                .setup_vault(&passphrase("first passphrase"))
                .expect("setup");
            identity.lock_vault();
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (log, vault) = (Rc::clone(&seen), vault_file.clone());
            write_steps::watch(
                move |step, _| {
                    if step == "flush folder" {
                        log.borrow_mut().push(vault.exists());
                    }
                    Ok(())
                },
                || {
                    if node_closed {
                        snapshot.restore_files()
                    } else {
                        identity.rollback_seed_switch(snapshot)
                    }
                },
            )
            .expect("rollback");
            assert_eq!(
                *seen.borrow(),
                [true, false],
                "the vault is still there when identity.json is flushed, and its removal is flushed"
            );
            assert!(!vault_file.exists());
            assert_eq!(readable_seed(dir.path()), "5a".repeat(32));
        }
    }

    #[test]
    fn a_failed_switch_flushes_both_files_that_it_puts_back_byte_for_byte() {
        let dir = tempfile::tempdir().expect("tempdir");
        let vault_file = dir.path().join("vault.enc");
        let mut identity = seeded(dir.path());
        identity
            .setup_vault(&passphrase("first passphrase"))
            .expect("setup");
        std::fs::write(dir.path().join("identity.json"), "not { JSON").expect("write");
        let before = std::fs::read(&vault_file).expect("vault.enc");
        let snapshot = identity.begin_seed_switch().expect("begin");
        identity
            .switch_master_seed(&"6b".repeat(32))
            .expect("switch");
        identity.lock_vault();
        let flushed = Rc::new(RefCell::new(Vec::new()));
        let log = Rc::clone(&flushed);
        write_steps::watch(
            move |step, path| {
                if step.starts_with("flush") {
                    log.borrow_mut().push(label(step, path));
                }
                Ok(())
            },
            || identity.rollback_seed_switch(snapshot),
        )
        .expect("rollback");
        assert_eq!(
            *flushed.borrow(),
            [
                "flush vault.enc",
                "flush folder",
                "flush identity.json",
                "flush folder"
            ]
        );
        assert_eq!(std::fs::read(&vault_file).expect("vault.enc"), before);
        let identity_file = std::fs::read(dir.path().join("identity.json")).expect("read");
        assert_eq!(identity_file, b"not { JSON");
    }
}
