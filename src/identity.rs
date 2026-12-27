//! Port of the app's `src/node/identity.js`: a private `identity.json` (or encrypted `vault.enc`)
//! beside `settings.json` that holds ONLY the derived 32-byte `masterSeed` (64-hex) and subscriber
//! epoch keys — never the 12/24-word recovery phrase — plus the owner claim, epoch rotation, and
//! at-rest vault lifecycle the apps and relay call.
//!
//! Files are `0600`, written to `.tmp` and renamed so a crash leaves the old one whole, and never
//! go into the Corestore. A saved account wins over a `masterSeed` or `mnemonic` option, which is
//! fatal when invalid; a saved legacy `mnemonic` is auto-migrated to `masterSeed` on save
//! or unlock, and an invalid saved value is ignored.

use std::fmt;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use serde::Deserialize;
use serde_json::{Map, Value, json};
use zeroize::{Zeroize, Zeroizing};

use crate::app_settings::{js_number, js_string, js_string_or_empty, js_truthy};
use crate::mnemonic::{
    Identity as Vault, MnemonicError, derive_identity_from_seed_hex, format_access_uri,
    generate_mnemonic, mnemonic_to_master_seed, normalize_mnemonic, validate_mnemonic,
};
use crate::protocol::{clean_text, hex_encode, is_hex64, js_trim};
use crate::saved_account::{AccountChannels, SavedAccount, channel_of_seed};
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
    /// `ctx.opts.mnemonic`: the phrase of the settings. A saved account wins over it, unless
    /// `replace_account` or `found` says that the person asked for a change.
    pub mnemonic: Option<String>,
    /// `ctx.opts.masterSeed`: a 64-hex master seed, likewise; it wins over `mnemonic`.
    pub master_seed: Option<String>,
    /// `ctx.opts.replaceAccount`: the person asked for this account; the saved one is kept aside.
    pub replace_account: bool,
    /// `ctx.opts.found`: "Create channel". It replaces only an account that nobody used.
    pub found: bool,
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
    /// `STORAGE_FORMAT_UNREADABLE`, `IDENTITY_UNREADABLE`) or account change (`ACCOUNT_EXISTS`,
    /// `VAULT_LOCKED`); `None` for any other error.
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
const IDENTITY_FIELDS: [&str; 10] = [
    "masterSeed",
    "mnemonic",
    "founded",
    "formerFounded",
    "newChannel",
    "autoAccount",
    "openChannel",
    "leftChannels",
    "previousSeeds",
    "accessKeys",
];

fn account_error(code: &'static str, message: &str) -> IdentityError {
    IdentityError {
        message: format!("{code}: {message}"),
        code: Some(code),
    }
}

fn account_exists() -> IdentityError {
    account_error(
        "ACCOUNT_EXISTS",
        "this device already has an account; nothing was changed",
    )
}

/// `accountStatus()`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountStatus {
    /// What the words in the settings are to the saved account: empty without words, else `same`,
    /// `kept`, `different`, `locked` or `unsaved`. An app removes them on `same` and `kept` only.
    pub settings_account: &'static str,
    /// The account's own channel; a follower has another one open.
    pub account_channel: String,
}

/// `openIdentityFolder` after the format check: the saved `identity.json`, or an empty object when
/// there is none. A file that cannot be read is an error, never an empty identity.
fn read_saved_identity(
    file: &Path,
    vault_mgr: &VaultManager,
) -> Result<(Value, bool), IdentityError> {
    let mut missing = false;
    let saved = crate::external::store::load_json_state_in_place(
        file,
        || {
            missing = true;
            Value::Object(Map::new())
        },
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
    Ok((saved, missing))
}

/// `assertRoomForNewAccount`: fails when Create would refuse new words for this folder: it holds
/// an account that somebody used, a vault, or an identity that this engine cannot read. Reads
/// only, so that an app can ask before it shows any words.
pub fn assert_room_for_new_account(storage: &Path) -> Result<(), IdentityError> {
    assert_storage_format(storage)?;
    let vault_mgr = VaultManager::new(storage);
    let (saved, _) = read_saved_identity(&storage.join("identity.json"), &vault_mgr)?;
    let field = |name: &str| saved.get(name).and_then(Value::as_str).unwrap_or_default();
    let (seed, auto) = (field("masterSeed"), field("autoAccount"));
    let unused = !seed.is_empty() && !auto.is_empty() && auto == channel_of_seed(seed)?;
    let used = (!seed.is_empty() || !field("mnemonic").is_empty()) && !unused;
    if vault_mgr.is_configured() || used {
        return Err(account_exists());
    }
    Ok(())
}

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
    /// The channel of an account that this engine made by itself and nobody used yet: Create may
    /// replace only that one. A vault never holds it, and once cleared it never comes back.
    auto_account: String,
    /// The channel of a seed that this device made and has not founded yet: only such a seed is
    /// known to have no other device. Saved, because a guest makes its seed in one start and
    /// founds the channel in the next. Empty when there is none.
    new_channel: String,
    account: SavedAccount,
    /// The channel of the words in the settings; empty without words.
    words_channel: String,
    /// The `identity.json` fields this engine does not read, written back as found.
    extra_fields: Map<String, Value>,
    // A guest's marker exists before vault enrollment. Its presence alone is not a plaintext account.
    has_plain_seed: bool,
    has_plain_extras: bool,
    guest: bool,
    dirty: bool,
    /// The words of this start are not on disk yet: the open must save them or fail.
    words_unsaved: bool,
    replacement: Weak<Mutex<StartReplacement>>,
}

impl<C: Channel> Drop for Identity<C> {
    fn drop(&mut self) {
        if let Some(mut v) = self.vault.take() {
            v.zeroize();
        }
        self.current_seed_hex.zeroize();
    }
}

/// `startReplacement`: only a rejected open undoes the writes. Keep no backup on disk.
#[derive(Default)]
pub struct StartReplacement {
    records: std::collections::BTreeMap<PathBuf, ReplacementRecord>,
}

type SavedBytes = Zeroizing<Vec<u8>>;

struct ReplacementRecord {
    before: Option<SavedBytes>,
    expected: Option<SavedBytes>,
    pending: Option<SavedBytes>,
}

impl ReplacementRecord {
    fn check(&self, path: &Path) -> Result<Option<SavedBytes>, IdentityError> {
        let current = read_if_present(path)?.map(Zeroizing::new);
        if current != self.expected && (self.pending.is_none() || current != self.pending) {
            return Err(account_error(
                "ACCOUNT_CHANGED",
                "The saved account changed during startup",
            ));
        }
        Ok(current)
    }
}

impl StartReplacement {
    pub fn begin(&mut self, identity: &Path, vault: &Path) -> Result<(), IdentityError> {
        for path in [identity, vault] {
            let expected = read_if_present(path)?.map(Zeroizing::new);
            self.records.insert(
                path.to_owned(),
                ReplacementRecord {
                    before: expected.clone(),
                    expected,
                    pending: None,
                },
            );
        }
        // A vault enrollment cut short can leave plaintext copies. Never restore them.
        if self.records[vault].before.is_some()
            && let Some(bytes) = self
                .records
                .get_mut(identity)
                .and_then(|r| r.before.as_mut())
        {
            let mut value: Map<String, Value> =
                serde_json::from_slice(bytes).map_err(identity_unreadable)?;
            value.insert("masterSeed".into(), Value::String(String::new()));
            value.insert("accessKeys".into(), Value::Object(Map::new()));
            value.remove("mnemonic");
            value.remove("previousSeeds");
            bytes.zeroize();
            serde_json::to_writer_pretty(&mut **bytes, &value).map_err(identity_unreadable)?;
            bytes.push(b'\n');
        }
        Ok(())
    }

    pub fn stage(&mut self, path: &Path, bytes: &[u8]) -> Result<(), IdentityError> {
        if let Some(record) = self.records.get_mut(path) {
            record.expected = record.check(path)?;
            record.pending = Some(Zeroizing::new(bytes.to_vec()));
        }
        Ok(())
    }

    pub fn rollback(&mut self) -> Result<(), IdentityError> {
        // Check both records before restoring either, including a rename that reported an error.
        let mut restore = Vec::new();
        for (path, record) in &self.records {
            let current = record.check(path)?;
            if record.pending.is_some() && current != record.before {
                restore.push((path, record.before.as_ref().map(|bytes| bytes.as_slice())));
            }
        }
        for (path, bytes) in restore {
            restore_file(path, bytes)?;
        }
        self.clear();
        Ok(())
    }

    pub fn clear(&mut self) {
        self.records.clear();
    }
}

/// `beginSeedSwitch()`: what a pairing switch replaces, kept until
/// [`Identity::rollback_seed_switch`] restores it or [`SeedSwitch::commit`] drops it. Every
/// secret in it is zeroized when it is dropped.
pub struct SeedSwitch {
    identity_path: PathBuf,
    vault_path: PathBuf,
    identity_file: Option<Vec<u8>>,
    vault_file: Option<Vec<u8>>,
    seed_hex: String,
    founded: String,
    former_founded: Vec<String>,
    auto_account: String,
    account: SavedAccount,
}

impl SeedSwitch {
    /// `commit()`: keep the new seed and wipe the snapshot.
    pub fn commit(self) {}

    /// Puts `vault.enc`, then `identity.json`, back with no identity loaded: the rollback on
    /// disk for a node that closed while its switch ran, so that it starts on the old vault.
    pub fn restore_files(self) -> Result<(), IdentityError> {
        restore_file(&self.vault_path, self.vault_file.as_deref())?;
        restore_file(&self.identity_path, self.identity_file.as_deref())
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

/// Writes `bytes` to `path` through `.tmp` and a rename, mode `0600`.
fn write_file_0600(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut handle = options.open(&tmp)?;
    handle.write_all(bytes)?;
    drop(handle);
    fs::rename(&tmp, path)
}

/// Puts a file back as a snapshot saw it: its bytes, or no file.
fn restore_file(path: &Path, bytes: Option<&[u8]>) -> Result<(), IdentityError> {
    let restored = match bytes {
        Some(bytes) => write_file_0600(path, bytes),
        None => match fs::remove_file(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        },
    };
    restored.map_err(|e| IdentityError::new(e.to_string()))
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
    for name in ["autoAccount", "openChannel"] {
        if map.get(name).is_some_and(|key| {
            !key.as_str()
                .is_some_and(|key| key.is_empty() || is_lower_hex64(key))
        }) {
            return false;
        }
    }
    for name in ["leftChannels", "previousSeeds"] {
        if map.get(name).is_some_and(|list| {
            !list.as_array().is_some_and(|list| {
                list.iter()
                    .all(|key| key.as_str().is_some_and(is_lower_hex64))
            })
        }) {
            return false;
        }
    }
    if let Some(key) = map.get("newChannel")
        && !key.as_str().is_some_and(is_lower_hex64)
    {
        return false;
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
        Self::new_with_replacement(ctx, None)
    }

    pub(crate) fn new_with_replacement(
        ctx: IdentityContext<C>,
        replacement: Option<&Arc<Mutex<StartReplacement>>>,
    ) -> Result<Self, IdentityError> {
        let file = ctx.storage.join("identity.json");
        // A folder a newer engine wrote is refused before anything here reads or writes it.
        let folder_format = assert_storage_format(&ctx.storage)?;
        let mut vault_mgr = VaultManager::new(&ctx.storage);
        let (saved, missing) = read_saved_identity(&file, &vault_mgr)?;
        let extra_fields = crate::storage_format::unknown_fields(&saved, &IDENTITY_FIELDS);
        let has_plain_seed = ["masterSeed", "mnemonic"].iter().any(|field| {
            saved
                .get(field)
                .and_then(Value::as_str)
                .is_some_and(|s| !js_trim(s).is_empty())
        });
        let has_plain_extras = saved
            .get("previousSeeds")
            .and_then(Value::as_array)
            .is_some_and(|v| !v.is_empty())
            || saved
                .get("accessKeys")
                .and_then(Value::as_object)
                .is_some_and(|v| !v.is_empty());
        // Certain that no account was ever here. A store without an identity can be what is left of one.
        let no_account = missing
            && !vault_mgr.is_configured()
            && !["corestore", "account-store"]
                .iter()
                .any(|name| ctx.storage.join(name).exists());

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
        let new_channel = saved
            .get("newChannel")
            .and_then(Value::as_str)
            .filter(|key| *key != founded_key)
            .unwrap_or_default()
            .to_owned();

        let auto_account = if vault_mgr.is_configured() {
            String::new()
        } else {
            js_string_or_empty(saved.get("autoAccount"))
        };
        let channels = match vault_meta {
            Some(meta) => meta.account,
            None => AccountChannels::deserialize(&saved).map_err(identity_unreadable)?,
        };
        let mut account = SavedAccount::new(ctx.storage.clone(), channels);

        let words = Zeroizing::new(parse_optional_seed(
            ctx.master_seed.as_deref(),
            ctx.mnemonic.as_deref(),
            true,
        )?);
        let words_channel = if words.is_empty() {
            String::new()
        } else {
            channel_of_seed(&words)?
        };
        let mut current_seed_hex = String::new();
        // The seed this folder held before the start options replaced it.
        let mut held_seed = String::new();
        let mut vault: Option<Vault> = None;
        let mut dirty = false;

        if vault_mgr.is_configured() {
            if let Some(vk) = ctx.vault_key.filter(|k| !k.is_empty()) {
                match vault_mgr.unlock(&json!({ "vmkHex": vk })) {
                    Ok(unlocked) => {
                        current_seed_hex = vault_seed(&mut vault_mgr, &unlocked)?;
                        held_seed.clone_from(&current_seed_hex);
                        vault = Some(derive_identity_from_seed_hex(&current_seed_hex)?);
                        load_access_map(&mut access_keys, unlocked.get("accessKeys"));
                        account.load_seeds(unlocked.get("previousSeeds"))?;
                        dirty = unlocked.get("mnemonic").is_some_and(js_truthy);
                    }
                    Err(err) if ctx.best_effort_vault_key => {
                        let _ = err;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
        } else {
            load_access_map(&mut access_keys, saved.get("accessKeys"));
            account.load_seeds(saved.get("previousSeeds"))?;
            held_seed = parse_optional_seed_from_json(&saved, false)?;
            current_seed_hex = if held_seed.is_empty() {
                words.to_string()
            } else {
                held_seed.clone()
            };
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
        // Never change the saved account while the vault is locked.
        let other_account = !words.is_empty() && *words != current_seed_hex;
        let change = other_account && (ctx.found || ctx.replace_account);
        if change && vault_mgr.is_locked() {
            return Err(account_error(
                "vault_locked",
                "Vault is locked; nothing was changed",
            ));
        }
        let unused = !auto_account.is_empty()
            && vault
                .as_ref()
                .is_some_and(|vault| vault.channel_key == auto_account);
        let words_unsaved = !words.is_empty() && *words != held_seed && (change || !other_account);
        held_seed.zeroize();

        let mut identity = Self {
            channel: ctx.channel,
            storage: ctx.storage,
            file,
            vault_mgr,
            access_keys,
            current_seed_hex,
            vault,
            founded_key,
            former_founded,
            new_channel,
            auto_account,
            account,
            words_channel,
            extra_fields,
            has_plain_seed,
            has_plain_extras,
            guest: ctx.guest,
            dirty,
            words_unsaved,
            replacement: Weak::new(),
        };
        // Finish authenticated enrollment even if Create is about to be refused.
        if identity.vault_mgr.is_configured() && identity.vault.is_some() {
            identity.scrub_plaintext()?;
        }
        if change && !ctx.replace_account && !unused {
            return Err(account_exists());
        }
        mark_storage_format(&identity.storage, folder_format)?;
        if ctx.found && words_unsaved && identity.words_channel != identity.founded_key {
            identity.new_channel.clone_from(&identity.words_channel);
        }
        if change {
            if let Some(replacement) = replacement {
                replacement
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .begin(&identity.file, identity.vault_mgr.vault_file())?;
                identity.replacement = Arc::downgrade(replacement);
            }
            identity.switch_master_seed(&words)?;
        } else if words_unsaved && no_account {
            identity.save_identity()?;
        }
        Ok(identity)
    }

    /// `startChannel(tracker)`: the channel to open for the settings' `tracker`. The account's own
    /// one, when another account left that key behind.
    pub fn start_channel(&mut self, tracker: &str) -> String {
        let key = js_trim(tracker).to_lowercase();
        let own = self.account_channel();
        if key.is_empty() || own.is_empty() || key == own {
            return key;
        }
        if self.account.is_leftover(&key) || key == self.words_channel {
            return own;
        }
        if self.account.settings_caught_up() && !self.vault_mgr.is_locked() {
            self.dirty = true;
        }
        key
    }

    /// `noteOpened(channel)`: the channel that this account has open now.
    pub fn note_opened(&mut self, channel: &str) {
        if let Some(vault) = &self.vault
            && self.account.opened(channel, &vault.channel_key)
        {
            self.dirty = true;
        }
    }

    fn account_channel(&self) -> String {
        match &self.vault {
            Some(vault) => vault.channel_key.clone(),
            None => self
                .vault_mgr
                .metadata()
                .map(|meta| meta.channel_key)
                .unwrap_or_default(),
        }
    }

    /// `usesWords()`: the open account is the one of the words in the settings.
    pub fn uses_words(&self) -> bool {
        !self.words_channel.is_empty()
            && self
                .vault
                .as_ref()
                .is_some_and(|vault| vault.channel_key == self.words_channel)
    }

    /// `accountStatus()`.
    pub fn account_status(&self) -> AccountStatus {
        let settings_account = if self.words_channel.is_empty() {
            ""
        } else if self.vault_mgr.is_locked() {
            "locked"
        } else if self.account.previous().any(|c| c == self.words_channel) {
            "kept"
        } else if !self.uses_words() {
            "different"
        } else if self.on_disk() {
            "same"
        } else {
            "unsaved"
        };
        AccountStatus {
            settings_account,
            account_channel: self.account_channel(),
        }
    }

    /// Read back from the file: a failed first save must not cost the only copy of the words.
    fn on_disk(&self) -> bool {
        if self.dirty {
            return false;
        }
        self.vault_mgr.is_configured()
            || read_saved_identity(&self.file, &self.vault_mgr)
                .and_then(|(saved, _)| parse_optional_seed_from_json(&saved, false))
                .is_ok_and(|seed| *Zeroizing::new(seed) == self.current_seed_hex)
    }

    /// Whether [`Self::mark_account_used`] has something to write.
    pub fn is_account_unused(&self) -> bool {
        !self.auto_account.is_empty()
    }

    /// `markAccountUsed()`: called before the first use of the account: a record, or a pairing
    /// answer with the seed. The caller must not go on when the change cannot be saved.
    pub fn mark_account_used(&mut self) -> Result<(), IdentityError> {
        if self.auto_account.is_empty() {
            return Ok(());
        }
        let before = std::mem::take(&mut self.auto_account);
        self.save_identity()
            .inspect_err(|_| self.auto_account = before)
    }

    pub(crate) fn new_channel_key(&self) -> &str {
        &self.new_channel
    }

    pub(crate) fn drop_new_channel(&mut self) {
        self.new_channel.clear();
        self.dirty = true;
    }

    /// `seedIsNew`: this device made the active seed and has not founded its channel yet.
    pub fn seed_is_new(&self) -> bool {
        !self.new_channel.is_empty()
            && self
                .vault
                .as_ref()
                .is_some_and(|vault| vault.channel_key == self.new_channel)
    }

    /// `wordsUnsaved`: the words of this start did not reach the disk yet.
    pub fn words_unsaved(&self) -> bool {
        self.words_unsaved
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
                if let Some(vault) = &self.vault {
                    self.new_channel.clone_from(&vault.channel_key);
                    self.auto_account.clone_from(&vault.channel_key);
                }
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
        if self.new_channel == key {
            self.new_channel.clear();
            self.dirty = true;
        }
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
        self.vault_mgr.status()
    }

    /// The saved subscriber epoch keys, keyed `channel:epoch` in insertion order.
    pub fn access_keys(&self) -> &Map<String, Value> {
        &self.access_keys
    }

    /// `sealedFields()`: the secrets, for `vault.enc` or, without a vault, for `identity.json`.
    fn sealed_fields(&self) -> Map<String, Value> {
        let mut fields = Map::new();
        fields.insert(
            "masterSeed".to_owned(),
            Value::String(self.current_seed_hex.clone()),
        );
        if let Some(seeds) = self.account.seeds() {
            fields.insert("previousSeeds".to_owned(), seeds);
        }
        fields.insert(
            "accessKeys".to_owned(),
            Value::Object(self.access_keys.clone()),
        );
        fields
    }

    /// Writes `identity.json`: with the secrets, or, when `vault.enc` holds them, without.
    fn write_plaintext_identity(&mut self, sealed: bool) -> Result<(), IdentityError> {
        let mut payload = Map::new();
        payload.insert("masterSeed".to_owned(), Value::String(String::new()));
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
        if !self.new_channel.is_empty() {
            payload.insert(
                "newChannel".to_owned(),
                Value::String(self.new_channel.clone()),
            );
        }
        if !self.auto_account.is_empty() {
            payload.insert(
                "autoAccount".to_owned(),
                Value::String(self.auto_account.clone()),
            );
        }
        if sealed {
            payload.insert("accessKeys".to_owned(), Value::Object(Map::new()));
        } else {
            if let Ok(Value::Object(channels)) = serde_json::to_value(self.account.channels()) {
                payload.extend(channels);
            }
            payload.extend(self.sealed_fields());
        }
        payload.extend(self.extra_fields.clone());
        let mut text = serde_json::to_string_pretty(&Value::Object(payload))
            .map_err(|e| IdentityError::new(e.to_string()))?;
        // `writeJsonState` writes a trailing newline; keep the bytes byte-equal to the app's.
        text.push('\n');
        if let Some(replacement) = self.replacement.upgrade() {
            replacement
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .stage(&self.file, text.as_bytes())?;
        }
        crate::external::store::write_json_state(&self.file, text.as_bytes())
            .map_err(|error| IdentityError::new(error.message()))?;
        self.has_plain_seed = !sealed && !self.current_seed_hex.is_empty();
        self.has_plain_extras =
            !sealed && (!self.access_keys.is_empty() || self.account.previous().next().is_some());
        Ok(())
    }

    fn scrub_plaintext(&mut self) -> Result<(), IdentityError> {
        if self.has_plain_seed || self.has_plain_extras {
            self.write_plaintext_identity(true).inspect_err(|_| {
                self.vault_mgr.lock();
            })?;
        }
        Ok(())
    }

    /// `readSavedSeed`: the seed that the files hold now, not the one in memory.
    fn read_saved_seed(&self) -> Result<String, IdentityError> {
        let mut saved = match self.vault_mgr.vmk_hex() {
            Some(mut vmk) => {
                let unlocked = VaultManager::new(&self.storage).unlock(&json!({ "vmkHex": vmk }));
                vmk.zeroize();
                unlocked?
            }
            None => {
                let bytes = std::fs::read(&self.file)
                    .map_err(|error| IdentityError::new(error.to_string()))?;
                serde_json::from_slice(&bytes)
                    .map_err(|error| IdentityError::new(error.to_string()))?
            }
        };
        // Taken out, not copied, so that the caller can wipe it.
        Ok(match saved.get_mut("masterSeed").map(Value::take) {
            Some(Value::String(seed)) => seed,
            _ => String::new(),
        })
    }

    /// `saveIdentity`: tmp then rename with mode `0600`; throws when `identity.json` or
    /// `vault.enc` cannot be written, or when the words of this start cannot be read back.
    pub fn save_identity(&mut self) -> Result<(), IdentityError> {
        self.write_identity()?;
        if self.words_unsaved {
            let mut saved = self.read_saved_seed()?;
            let same = saved == self.current_seed_hex;
            saved.zeroize();
            if !same {
                return Err(StorageError::new(
                    "WORDS_NOT_SAVED",
                    "the recovery words did not reach the disk",
                )
                .into());
            }
            self.words_unsaved = false;
        }
        Ok(())
    }

    fn write_identity(&mut self) -> Result<(), IdentityError> {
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
                account: self.account.channels().clone(),
            };
            let payload = Value::Object(self.sealed_fields());
            // The founder record first: after a kill between the two files, a new seed without its mark founds nothing.
            self.write_plaintext_identity(true)?;
            if let Some(replacement) = self.replacement.upgrade() {
                let mut replacement = replacement.lock().unwrap_or_else(|e| e.into_inner());
                self.vault_mgr
                    .save_staged(&payload, Some(meta), |path, bytes| {
                        replacement.stage(path, bytes)
                    })?;
            } else {
                self.vault_mgr.save_unlocked(&payload, Some(meta))?;
            }
            self.dirty = false;
            return Ok(());
        }
        self.write_plaintext_identity(false)?;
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
        if self.vault.is_none() {
            self.ensure_vault();
        }
        let slot = resolve_setup_slot(opts);
        // Preserve an existing seed until the vault is durable. A guest must never
        // put a new seed in the clear, even on a retry after writing only the marker.
        if self.has_plain_seed {
            self.mark_account_used()?;
            if self.dirty {
                self.save_identity()?;
            }
        } else {
            self.auto_account.clear();
            self.write_plaintext_identity(true)?;
        }
        let payload = Value::Object(self.sealed_fields());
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
            account: self.account.channels().clone(),
        };
        let vmk_hex = js_string_or_empty(opts.get("vmkHex"));
        let res = self
            .vault_mgr
            .setup(&payload, meta, &vmk_hex, Some(&slot))?;
        self.write_plaintext_identity(true)?;
        self.dirty = false;
        self.channel.update();
        Ok(res)
    }

    /// `unlockVault`: unlocks `vault.enc` in RAM, auto-migrating legacy `mnemonic` payloads to
    /// `masterSeed`-only, and reads `sealed-pending.ndjson`. The records stay queued until the
    /// account flush has written them.
    pub fn unlock_vault(&mut self, creds: &Value) -> Result<VaultUnlockResult, IdentityError> {
        let payload = self.vault_mgr.unlock(creds)?;
        let mut next_seed = Zeroizing::new(vault_seed(&mut self.vault_mgr, &payload)?);
        self.scrub_plaintext()?;
        self.account.load_seeds(payload.get("previousSeeds"))?;
        if let Some(mut old) = self.vault.take() {
            old.zeroize();
        }
        self.current_seed_hex.zeroize();
        self.current_seed_hex = std::mem::take(&mut *next_seed);
        self.vault = derive_identity_from_seed_hex(&self.current_seed_hex).ok();
        load_access_map(&mut self.access_keys, payload.get("accessKeys"));
        // A locked by-key open can discard a stale newChannel but cannot persist it until now.
        if self.dirty || payload.get("mnemonic").is_some_and(js_truthy) {
            let _ = self.save_identity();
        }
        let pending = self
            .sealed_pending()
            .into_iter()
            .map(|sealed| sealed.item)
            .collect();
        self.channel.update();
        Ok(VaultUnlockResult {
            status: self.vault_mgr.status(),
            pending,
        })
    }

    /// `lockVault`: zeroizes all secret key material in RAM and locks `vault.enc`.
    pub fn lock_vault(&mut self) -> VaultStatus {
        if !self.vault_mgr.is_configured() {
            return self.vault_mgr.status();
        }
        if let Some(mut old) = self.vault.take() {
            old.zeroize();
        }
        self.current_seed_hex.zeroize();
        self.current_seed_hex.clear();
        self.access_keys.clear();
        self.account.forget_seeds();
        let st = self.vault_mgr.lock();
        self.channel.update();
        st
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
        if self.vault.is_some() && clean_seed == self.current_seed_hex {
            if self.dirty {
                self.save_identity()?;
            }
            return Ok(self.vault.as_ref().expect("just checked"));
        }
        let next = derive_identity_from_seed_hex(&clean_seed)?;
        let prev_account = self.account.clone();
        if !self.current_seed_hex.is_empty() {
            self.account.replace(&self.current_seed_hex, &clean_seed)?;
        }
        let prev_auto = std::mem::take(&mut self.auto_account);
        let mut prev_seed = std::mem::replace(&mut self.current_seed_hex, clean_seed);
        let mut prev_vault = self.vault.replace(next);
        if let Err(err) = self.save_identity() {
            self.account = prev_account;
            self.auto_account = prev_auto;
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
        self.mark_account_used()?;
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
            auto_account: self.auto_account.clone(),
            account: self.account.clone(),
        };
        snapshot.identity_file = read_if_present(&snapshot.identity_path)?;
        snapshot.vault_file = read_if_present(&snapshot.vault_path)?;
        Ok(snapshot)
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
        self.auto_account = std::mem::take(&mut snapshot.auto_account);
        std::mem::swap(&mut self.account, &mut snapshot.account);
        self.current_seed_hex.zeroize();
        self.current_seed_hex.clear();
        if self.vault_mgr.is_locked() {
            restore_file(self.vault_mgr.vault_file(), snapshot.vault_file.as_deref())?;
            self.vault_mgr = VaultManager::new(&self.storage);
            self.access_keys.clear();
            self.account.forget_seeds();
        } else {
            self.current_seed_hex = std::mem::take(&mut snapshot.seed_hex);
            if !self.current_seed_hex.is_empty() {
                self.vault = Some(derive_identity_from_seed_hex(&self.current_seed_hex)?);
            }
            if self.vault_mgr.is_configured() {
                self.save_identity()?;
            }
        }
        restore_file(&self.file, snapshot.identity_file.as_deref())?;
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
        let status = self.account_status();
        out.insert(
            "previousAccounts".to_owned(),
            self.account.previous().map(Value::from).collect(),
        );
        out.insert(
            "settingsAccount".to_owned(),
            Value::from(status.settings_account),
        );
        out.insert(
            "accountChannel".to_owned(),
            Value::String(status.account_channel),
        );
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
    use std::path::Path;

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
            replace_account: false,
            found: false,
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
            replace_account: false,
            found: false,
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

    fn identity_text(dir: &Path) -> String {
        std::fs::read_to_string(dir.join("identity.json")).expect("identity.json")
    }

    fn identity_json(dir: &Path) -> Value {
        serde_json::from_str(&identity_text(dir)).expect("identity json")
    }

    /// App #1116: a seed made here is saved with its channel as `newChannel`, in the app's bytes.
    /// The mark lasts over a restart, because a guest founds the channel in a later start, and
    /// founding the channel removes it.
    #[test]
    fn a_seed_made_here_is_marked_until_its_channel_is_founded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (seed, channel) = {
            let mut identity = Identity::new(context(dir.path())).expect("identity");
            let vault = identity.ensure_vault_persisted().expect("persisted");
            (vault.master_seed_hex(), vault.channel_key.clone())
        };
        let marked = format!(
            "{{\n  \"masterSeed\": \"{seed}\",\n  \"founded\": \"\",\n  \"formerFounded\": [],\n  \
             \"newChannel\": \"{channel}\",\n  \"autoAccount\": \"{channel}\",\n  \"accessKeys\": {{}}\n}}\n"
        );
        assert_eq!(identity_text(dir.path()), marked);

        let mut identity = Identity::new(context(dir.path())).expect("restart");
        identity.save_identity().expect("save");
        assert_eq!(identity_text(dir.path()), marked, "after a restart");

        identity.mark_founded(&"11".repeat(32));
        identity.save_identity().expect("save");
        assert_eq!(
            identity_json(dir.path())["newChannel"],
            channel.as_str(),
            "founding another channel keeps the mark"
        );

        identity.mark_founded(&channel);
        identity.save_identity().expect("save");
        let saved = identity_json(dir.path());
        assert_eq!(saved["founded"], channel.as_str());
        assert_eq!(saved["autoAccount"], channel.as_str());
        assert_eq!(
            saved.get("newChannel"),
            None,
            "the founded channel is not new"
        );
    }

    const WORDS: &str =
        "legal winner thank year wave sausage worth useful legal winner thank yellow";

    /// The start of "Create channel".
    fn create_context(dir: &Path) -> IdentityContext<MockChannel> {
        IdentityContext {
            mnemonic: Some(WORDS.to_owned()),
            found: true,
            ..context(dir)
        }
    }

    /// A fresh folder saves both Create and link words immediately. Only Create marks a founder.
    /// A store without an identity may still hold an account, so the save waits for the open.
    #[test]
    fn create_saves_its_words_before_any_store_opens() {
        let created = crate::mnemonic::derive_identity(WORDS).expect("derive");
        let dir = tempfile::tempdir().expect("tempdir");
        let identity = Identity::new(create_context(dir.path())).expect("identity");
        assert!(!identity.words_unsaved());
        let saved = identity_json(dir.path());
        assert!(
            saved["masterSeed"] == identity.current_seed_hex.as_str(),
            "the words are on disk"
        );
        assert_eq!(saved["newChannel"], created.channel_key.as_str());

        let link = tempfile::tempdir().expect("tempdir");
        let identity = Identity::new(IdentityContext {
            found: false,
            ..create_context(link.path())
        })
        .expect("identity");
        assert!(!identity.words_unsaved());
        let saved = identity_json(link.path());
        assert!(saved["masterSeed"] == identity.current_seed_hex.as_str());
        assert!(saved.get("newChannel").is_none());

        let left = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(left.path().join("corestore")).expect("store folder");
        let identity = Identity::new(create_context(left.path())).expect("identity");
        assert!(identity.words_unsaved() && identity.seed_is_new());
        assert!(!left.path().join("identity.json").exists());
    }

    /// App `test/create-keeps-words.test.js`: the mark counts only for words that are new here.
    #[test]
    fn a_create_mark_sent_again_founds_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut linked = Identity::new(IdentityContext {
            found: false,
            ..create_context(dir.path())
        })
        .expect("identity");
        linked.save_identity().expect("save");
        assert!(!linked.words_unsaved());
        drop(linked);
        let again = Identity::new(create_context(dir.path())).expect("identity");
        assert!(!again.seed_is_new());
        assert_eq!(identity_json(dir.path()).get("newChannel"), None);
    }

    /// App `test/create-keeps-words.test.js`: a locked vault takes no words. Create fails; a start
    /// with typed words opens locked, as older settings send their words at every launch.
    #[test]
    fn create_over_a_locked_vault_fails() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut identity = Identity::new(context(dir.path())).expect("identity");
        identity.ensure_vault_persisted().expect("persisted");
        identity
            .setup_vault(&json!({ "vmkHex": "ab".repeat(32) }))
            .expect("vault");
        drop(identity);
        let vault = std::fs::read(dir.path().join("vault.enc")).expect("vault.enc");
        let error = Identity::new(create_context(dir.path()))
            .err()
            .expect("Create fails");
        assert_eq!(error.code(), Some("vault_locked"));
        assert_eq!(
            error.message(),
            "vault_locked: Vault is locked; nothing was changed"
        );
        let typed = Identity::new(IdentityContext {
            found: false,
            ..create_context(dir.path())
        })
        .expect("typed words open locked");
        assert!(typed.is_vault_locked());
        assert_eq!(
            std::fs::read(dir.path().join("vault.enc")).expect("vault.enc"),
            vault
        );
    }

    /// App `test/create-keeps-words.test.js`: Create fails when its words cannot be saved.
    #[cfg(unix)]
    #[test]
    fn create_fails_when_its_words_cannot_be_saved() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("storage-format.json"), "{\"format\":1}\n").expect("format");
        let mode = |mode| {
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(mode))
                .expect("folder mode");
        };
        mode(0o500);
        let created = Identity::new(create_context(dir.path()));
        mode(0o700);
        assert!(created.is_err(), "the words are not on disk");
        assert!(!dir.path().join("identity.json").exists());
    }

    /// App #1116: words that a person typed can be on another device already, so only a seed made
    /// here gets the mark.
    #[test]
    fn typed_words_are_not_marked_as_new() {
        let made = tempfile::tempdir().expect("tempdir");
        let mut identity = Identity::new(context(made.path())).expect("identity");
        identity.ensure_vault_persisted().expect("persisted");
        assert!(identity_json(made.path()).get("newChannel").is_some());

        let typed = tempfile::tempdir().expect("tempdir");
        let mut identity = Identity::new(IdentityContext {
            mnemonic: Some(WORDS.to_owned()),
            ..context(typed.path())
        })
        .expect("identity");
        identity.ensure_vault_persisted().expect("persisted");
        identity.save_identity().expect("save");
        assert_eq!(identity_json(typed.path()).get("newChannel"), None);
    }

    /// App #1116: an engine that does not know `newChannel` keeps the field when it founds the
    /// channel. The next save here drops a mark that names the founded channel.
    #[test]
    fn a_mark_on_a_channel_founded_since_is_dropped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let channel = {
            let mut identity = Identity::new(context(dir.path())).expect("identity");
            let vault = identity.ensure_vault_persisted().expect("persisted");
            vault.channel_key.clone()
        };
        let mut saved = identity_json(dir.path());
        saved["founded"] = json!(channel);
        saved["newChannel"] = json!(channel);
        std::fs::write(dir.path().join("identity.json"), saved.to_string()).expect("write");

        let mut identity = Identity::new(context(dir.path())).expect("reopen");
        identity.save_identity().expect("save");
        let saved = identity_json(dir.path());
        assert_eq!(saved["founded"], channel.as_str());
        assert_eq!(saved.get("newChannel"), None);
    }

    /// App #1116: a `newChannel` that is not a channel key refuses the start and keeps every byte.
    #[test]
    fn a_malformed_new_channel_refuses_the_start() {
        for mark in [
            json!("b4cf12c4"),
            json!(""),
            json!("AB".repeat(32)),
            json!(1),
            Value::Null,
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let text = json!({ "masterSeed": "a1".repeat(32), "newChannel": mark }).to_string();
            std::fs::write(dir.path().join("identity.json"), &text).expect("write");
            let error = Identity::new(context(dir.path())).err();
            assert_eq!(
                error.as_ref().and_then(IdentityError::code),
                Some("IDENTITY_UNREADABLE"),
                "newChannel {mark}"
            );
            assert_eq!(identity_text(dir.path()), text);
            assert_eq!(
                std::fs::read_dir(dir.path()).expect("read dir").count(),
                1,
                "a refused folder gains no file"
            );
        }
    }

    #[test]
    fn recovery_guest_retry_never_writes_plaintext() {
        let dir = tempfile::tempdir().expect("folder");
        let guest = || {
            let mut ctx = context(dir.path());
            ctx.guest = true;
            Identity::new(ctx).expect("guest")
        };
        let mut id = guest();
        for attempt in 0..3 {
            if attempt == 2 {
                id = guest();
            }
            assert!(id.setup_vault(&json!({ "vmkHex": "bad" })).is_err());
            assert!(!dir.path().join("vault.enc").exists());
            let saved = identity_json(dir.path());
            assert_eq!(
                saved["newChannel"],
                id.id_vault().expect("seed").channel_key
            );
            assert!(saved["masterSeed"] == "" && saved.get("mnemonic").is_none());
        }
        let key = "ab".repeat(32);
        id.setup_vault(&json!({ "rawKeyHex": key, "vmkHex": key }))
            .expect("retry");
        let mut opened = guest();
        opened
            .unlock_vault(&json!({ "vmkHex": key }))
            .expect("unlock");
        assert_eq!(
            identity_json(dir.path())["newChannel"],
            opened.id_vault().expect("vault").channel_key
        );
    }

    #[test]
    fn authenticated_create_scrubs_plaintext_before_refusing_an_existing_account() {
        let dir = tempfile::tempdir().expect("folder");
        let key = "ab".repeat(32);
        let mut id = Identity::new(context(dir.path())).expect("identity");
        id.ensure_vault_persisted().expect("seed");
        let plaintext = identity_text(dir.path());
        id.setup_vault(&json!({ "rawKeyHex": key, "vmkHex": key }))
            .expect("vault");
        let marker = identity_json(dir.path());
        std::fs::write(dir.path().join("identity.json"), plaintext)
            .expect("interrupted enrollment");
        let mut ctx = context(dir.path());
        ctx.vault_key = Some(key);
        ctx.found = true;
        ctx.master_seed = Some("cd".repeat(32));
        let error = Identity::new(ctx).err();
        assert_eq!(
            error.as_ref().and_then(IdentityError::code),
            Some("ACCOUNT_EXISTS")
        );
        let saved = identity_json(dir.path());
        assert!(saved["masterSeed"] == "" && saved.get("mnemonic").is_none());
        assert_eq!(saved, marker);
    }

    #[test]
    fn recovery_interrupted_plaintext_scrub_on_both_unlock_paths() {
        let dir = tempfile::tempdir().expect("folder");
        let key = "ab".repeat(32);
        let mut id = Identity::new(context(dir.path())).expect("identity");
        let channel = id
            .ensure_vault_persisted()
            .expect("seed")
            .channel_key
            .clone();
        let seed = identity_json(dir.path())["masterSeed"].clone();
        id.setup_vault(&json!({ "rawKeyHex": key, "vmkHex": key }))
            .expect("vault");
        for at_start in [false, true] {
            for field in ["masterSeed", "mnemonic"] {
                let mut leftover = json!({ "newChannel": channel, "extra": "keep" });
                leftover[field] = if field == "masterSeed" {
                    seed.clone()
                } else {
                    json!(
                        "legal winner thank year wave sausage worth useful legal winner thank yellow"
                    )
                };
                std::fs::write(dir.path().join("identity.json"), leftover.to_string())
                    .expect("leftover");
                let mut ctx = context(dir.path());
                ctx.vault_key = at_start.then(|| key.clone());
                let mut opened = Identity::new(ctx).expect("open");
                if !at_start {
                    assert!(
                        opened
                            .unlock_vault(&json!({ "vmkHex": "ff".repeat(32) }))
                            .is_err()
                    );
                    assert_eq!(identity_json(dir.path()), leftover);
                    opened
                        .unlock_vault(&json!({ "vmkHex": key }))
                        .expect("unlock");
                }
                let saved = identity_json(dir.path());
                assert!(saved["masterSeed"] == "" && saved.get("mnemonic").is_none());
                assert_eq!(saved["newChannel"], channel);
                assert_eq!(saved["extra"], "keep");
            }
        }
    }

    #[test]
    fn a_failed_scrub_leaves_the_vault_locked() {
        let dir = tempfile::tempdir().expect("folder");
        let key = "ab".repeat(32);
        let mut id = Identity::new(context(dir.path())).expect("identity");
        id.ensure_vault_persisted().expect("seed");
        let plaintext = identity_text(dir.path());
        id.setup_vault(&json!({ "rawKeyHex": key, "vmkHex": key }))
            .expect("setup");
        let file = dir.path().join("identity.json");
        std::fs::write(&file, plaintext).expect("leftover");
        let mut opened = Identity::new(context(dir.path())).expect("open");
        // Make rename fail even for a privileged test process.
        let saved = dir.path().join("interrupted");
        std::fs::rename(&file, &saved).expect("keep original");
        std::fs::create_dir(&file).expect("obstruct marker");
        let creds = json!({ "vmkHex": key });
        let result = opened.unlock_vault(&creds);
        assert!(result.is_err());
        assert!(opened.is_vault_locked());
        assert!(opened.id_vault().is_none());
        std::fs::remove_dir(&file).expect("unblock marker");
        std::fs::rename(saved, &file).expect("restore original");
        // The invalid file blocked writes. Reopening validates the restored identity.
        drop(opened);
        let mut recovered = Identity::new(context(dir.path())).expect("reopen");
        recovered.unlock_vault(&creds).expect("retry");
        assert_eq!(identity_json(dir.path())["masterSeed"], "");
    }

    /// App #1116: a vault encrypts the seed, and the mark stays in identity.json beside it.
    #[test]
    fn a_vault_keeps_the_new_channel_mark() {
        let dir = tempfile::tempdir().expect("tempdir");
        let vault_key = "5a".repeat(32);
        let mut identity = Identity::new(context(dir.path())).expect("identity");
        let channel = identity
            .ensure_vault_persisted()
            .expect("persisted")
            .channel_key
            .clone();
        identity
            .setup_vault(&json!({ "rawKeyHex": vault_key }))
            .expect("setup vault");
        let saved = identity_json(dir.path());
        assert_eq!(saved["masterSeed"], "");
        assert_eq!(saved["newChannel"], channel.as_str());

        identity.mark_founded(&channel);
        identity.save_identity().expect("save");
        assert_eq!(identity_json(dir.path()).get("newChannel"), None);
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
}
