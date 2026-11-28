//! Port of the app's `src/node/identity.js`: a private `identity.json` (or encrypted `vault.enc`)
//! beside `settings.json` that holds the recovery phrase and subscriber epoch keys, the owner
//! claim, epoch rotation, and at-rest vault lifecycle the apps and relay call.
//!
//! Files are `0600`, written to `.tmp` and renamed so a crash leaves the old one whole, and never
//! go into the Corestore. A phrase option wins over the saved one and is fatal when invalid; a
//! saved phrase that no longer validates is ignored.

use std::fmt;
use std::fs;
use std::future::Future;
use std::path::PathBuf;

use serde_json::{Map, Value, json};
use zeroize::Zeroize;

use crate::app_settings::{js_number, js_string, js_string_or_empty, js_truthy};
use crate::mnemonic::{
    Identity as Vault, MnemonicError, derive_identity, format_access_uri, generate_mnemonic,
    normalize_mnemonic, validate_mnemonic,
};
use crate::protocol::{clean_text, hex_encode, is_hex64, js_trim};
use crate::vault::{
    PublicVaultSlot, VaultError, VaultManager, VaultMetadata, VaultRemoveSlotResult,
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

    /// `ctx.channel.append(op)`.
    fn append(&mut self, op: Value) -> impl Future<Output = ()>;

    /// `ctx.channel.currentChannelEpoch()`.
    fn current_channel_epoch(&mut self) -> impl Future<Output = u64>;

    /// `ctx.channel.localRole()`.
    fn local_role(&mut self) -> impl Future<Output = Option<String>>;

    /// `ctx.channel.listWriters()`.
    fn list_writers(&mut self) -> impl Future<Output = Vec<Value>>;

    /// `ctx.update()`.
    fn update(&mut self);
}

/// What `createIdentity(ctx)` reads.
pub struct IdentityContext<C> {
    /// `ctx.opts.storage`: the folder holding `identity.json` and `vault.enc`.
    pub storage: PathBuf,
    /// `ctx.opts.mnemonic`: an explicit phrase wins over the saved one.
    pub mnemonic: Option<String>,
    /// `ctx.opts.vaultKey`: optional 64-hex VMK to unlock an existing `vault.enc` at boot.
    pub vault_key: Option<String>,
    pub channel: C,
}

/// The message `identity.js` throws, as an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityError {
    message: String,
}

impl IdentityError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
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

/// `createIdentity(ctx)`: the vault, the saved subscriber keys and the channel calls that use them.
pub struct Identity<C: Channel> {
    channel: C,
    file: PathBuf,
    vault_mgr: VaultManager,
    access_keys: Map<String, Value>,
    current_mnemonic: String,
    vault: Option<Vault>,
    founded_key: String,
    dirty: bool,
}

impl<C: Channel> Drop for Identity<C> {
    fn drop(&mut self) {
        if let Some(mut v) = self.vault.take() {
            v.zeroize();
        }
        self.current_mnemonic.zeroize();
    }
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
    /// Reads `vault.enc` (if configured) and `identity.json`; an unreadable or nonsensical
    /// `identity.json` is treated as empty.
    pub fn new(ctx: IdentityContext<C>) -> Result<Self, IdentityError> {
        let file = ctx.storage.join("identity.json");
        let mut vault_mgr = VaultManager::new(&ctx.storage);
        let saved = fs::read_to_string(&file)
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .unwrap_or(Value::Object(Map::new()));

        let mut access_keys = Map::new();
        let vault_meta = vault_mgr.metadata();
        let founded_key = match saved.get("founded") {
            Some(Value::String(hex)) if is_hex64(hex) => hex.clone(),
            _ => match vault_meta.as_ref() {
                Some(meta) if is_hex64(&meta.founded) => meta.founded.clone(),
                _ => String::new(),
            },
        };

        let option_phrase = ctx.mnemonic.filter(|phrase| !phrase.is_empty());
        let mut current_mnemonic = String::new();
        let mut vault: Option<Vault> = None;
        let mut dirty = false;

        if vault_mgr.is_configured() {
            if let Some(vk) = ctx.vault_key.filter(|k| !k.is_empty()) {
                let unlocked = vault_mgr.unlock(&json!({ "vmkHex": vk }))?;
                current_mnemonic = unlocked
                    .get("mnemonic")
                    .filter(|v| js_truthy(v))
                    .map(|v| normalize_mnemonic(&js_string(v)))
                    .unwrap_or_default();
                if !current_mnemonic.is_empty() && validate_mnemonic(&current_mnemonic) {
                    vault = Some(derive_identity(&current_mnemonic)?);
                }
                load_access_map(&mut access_keys, unlocked.get("accessKeys"));
            }
            if let Some(phrase) = option_phrase {
                let normalized_opt = normalize_mnemonic(&phrase);
                if !validate_mnemonic(&normalized_opt) {
                    return Err(MnemonicError.into());
                }
                if !vault_mgr.is_locked() {
                    if let Some(mut old) = vault.take() {
                        old.zeroize();
                    }
                    current_mnemonic = normalized_opt;
                    vault = Some(derive_identity(&current_mnemonic)?);
                    dirty = true;
                }
            }
        } else {
            load_access_map(&mut access_keys, saved.get("accessKeys"));
            let saved_phrase = saved
                .get("mnemonic")
                .filter(|value| js_truthy(value))
                .map(|value| normalize_mnemonic(&js_string(value)))
                .unwrap_or_default();
            current_mnemonic = match &option_phrase {
                Some(phrase) => normalize_mnemonic(phrase),
                None => saved_phrase.clone(),
            };
            if !current_mnemonic.is_empty() && !validate_mnemonic(&current_mnemonic) {
                if option_phrase.is_some() {
                    return Err(MnemonicError.into());
                }
                current_mnemonic.clear();
            }
            vault = if current_mnemonic.is_empty() {
                None
            } else {
                Some(derive_identity(&current_mnemonic)?)
            };
            dirty = option_phrase.is_some()
                && !current_mnemonic.is_empty()
                && current_mnemonic != saved_phrase;
        }

        Ok(Self {
            channel: ctx.channel,
            file,
            vault_mgr,
            access_keys,
            current_mnemonic,
            vault,
            founded_key,
            dirty,
        })
    }

    /// `idVault`.
    pub fn id_vault(&self) -> Option<&Vault> {
        self.vault.as_ref()
    }

    /// `ensureVault`: a fresh 12-word phrase when none is configured; returns `None` while the
    /// encrypted vault is locked.
    pub fn ensure_vault(&mut self) -> Option<&Vault> {
        if self.vault_mgr.is_locked() {
            return None;
        }
        if self.vault.is_none() {
            self.current_mnemonic = generate_mnemonic(12);
            self.vault = derive_identity(&self.current_mnemonic).ok();
            self.dirty = true;
        }
        self.vault.as_ref()
    }

    /// `foundedKey`.
    pub fn founded_key(&self) -> &str {
        &self.founded_key
    }

    /// `markFounded`.
    pub fn mark_founded(&mut self, key: &str) {
        if self.founded_key != key {
            self.founded_key = key.to_owned();
            self.dirty = true;
        }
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

    fn write_plaintext_identity(
        &self,
        mnemonic: &str,
        founded: &str,
        access_keys: &Map<String, Value>,
    ) -> Result<(), IdentityError> {
        let mut payload = Map::new();
        payload.insert("mnemonic".to_owned(), Value::String(mnemonic.to_owned()));
        payload.insert("founded".to_owned(), Value::String(founded.to_owned()));
        payload.insert("accessKeys".to_owned(), Value::Object(access_keys.clone()));
        let text = serde_json::to_string_pretty(&Value::Object(payload))
            .map_err(|e| IdentityError::new(e.to_string()))?;
        let mut tmp = self.file.clone().into_os_string();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let write = || -> std::io::Result<()> {
            use std::io::Write;
            let mut handle = options.open(&tmp)?;
            handle.write_all(text.as_bytes())?;
            drop(handle);
            fs::rename(&tmp, &self.file)
        };
        write().map_err(|e| IdentityError::new(e.to_string()))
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
                "mnemonic": self.current_mnemonic,
                "accessKeys": Value::Object(self.access_keys.clone()),
            });
            self.vault_mgr.save_unlocked(&payload, Some(meta))?;
            self.write_plaintext_identity("", &self.founded_key, &Map::new())?;
            self.dirty = false;
            return Ok(());
        }
        self.write_plaintext_identity(&self.current_mnemonic, &self.founded_key, &self.access_keys)?;
        self.dirty = false;
        Ok(())
    }

    /// `setupVault`: migrates/encrypts current mnemonic + access keys into `vault.enc` and scrubs
    /// plaintext secrets from `identity.json`.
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
        let payload = json!({
            "mnemonic": self.current_mnemonic,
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
        let res = self.vault_mgr.setup(&payload, meta, &vmk_hex, Some(&slot))?;
        self.write_plaintext_identity("", &self.founded_key, &Map::new())?;
        self.dirty = false;
        self.channel.update();
        Ok(res)
    }

    /// `unlockVault`: unlocks `vault.enc` in RAM and drains `sealed-pending.ndjson`.
    pub fn unlock_vault(&mut self, creds: &Value) -> Result<VaultUnlockResult, IdentityError> {
        let payload = self.vault_mgr.unlock(creds)?;
        if let Some(mut old) = self.vault.take() {
            old.zeroize();
        }
        self.current_mnemonic.zeroize();
        self.current_mnemonic = payload
            .get("mnemonic")
            .filter(|v| js_truthy(v))
            .map(|v| normalize_mnemonic(&js_string(v)))
            .unwrap_or_default();
        self.vault =
            if !self.current_mnemonic.is_empty() && validate_mnemonic(&self.current_mnemonic) {
                derive_identity(&self.current_mnemonic).ok()
            } else {
                None
            };
        load_access_map(&mut self.access_keys, payload.get("accessKeys"));
        let pending = match &self.vault {
            Some(v) => self
                .vault_mgr
                .drain_sealed_pending(&v.seal_public_key, &v.seal_secret_key),
            None => Vec::new(),
        };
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
        self.current_mnemonic.zeroize();
        self.current_mnemonic.clear();
        self.access_keys.clear();
        let st = self.vault_mgr.lock();
        self.channel.update();
        st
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

    /// `claimWithMnemonic`: adopt a phrase, then claim the open channel for it when it matches.
    pub async fn claim_with_mnemonic(
        &mut self,
        phrase: &str,
        alias: &str,
    ) -> Result<Value, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new("Vault is locked"));
        }
        let next = derive_identity(phrase)?;
        let prev_mnemonic = self.current_mnemonic.clone();
        let mut prev_vault = self.vault.take();
        self.current_mnemonic = next.mnemonic.clone();
        let channel_key = next.channel_key.clone();
        let primary = self.channel.primary_key();
        self.vault = Some(next);
        if let Err(err) = self.save_identity() {
            self.current_mnemonic.zeroize();
            self.current_mnemonic = prev_mnemonic;
            if let Some(mut failed) = self.vault.take() {
                failed.zeroize();
            }
            self.vault = prev_vault;
            return Err(err);
        }
        if let Some(mut old) = prev_vault.take() {
            old.zeroize();
        }
        let mut out = Map::new();
        if channel_key != primary {
            out.insert("claimed".to_owned(), Value::Bool(false));
            out.insert("reopenNeeded".to_owned(), Value::Bool(true));
            out.insert("channel".to_owned(), Value::String(channel_key));
            return Ok(Value::Object(out));
        }
        if !self.channel.writable() {
            let writer = self.channel.local_key();
            let vault = self.vault.as_ref().expect("just derived");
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
            self.channel.append(Value::Object(op)).await;
        }
        self.channel.update();
        out.insert("claimed".to_owned(), Value::Bool(true));
        out.insert("reopenNeeded".to_owned(), Value::Bool(false));
        out.insert("channel".to_owned(), Value::String(primary));
        out.insert("writer".to_owned(), Value::String(self.channel.local_key()));
        Ok(Value::Object(out))
    }

    /// `rotateEpoch`: append the next epoch and hand back its access link.
    pub async fn rotate_epoch(&mut self) -> Result<Value, IdentityError> {
        if self.vault_mgr.is_locked() {
            return Err(IdentityError::new("Vault is locked"));
        }
        if self.vault.is_none() {
            return Err(IdentityError::new(
                "12-word recovery vault required to rotate subscriber epochs",
            ));
        }
        let next_epoch = self.channel.current_channel_epoch().await + 1;
        let mut op = Map::new();
        op.insert("type".to_owned(), Value::String("epoch".to_owned()));
        op.insert("epoch".to_owned(), Value::from(next_epoch));
        self.channel.append(Value::Object(op)).await;
        let primary = self.channel.primary_key();
        let epoch_key = hex_encode(
            &self
                .vault
                .as_ref()
                .expect("checked above")
                .epoch_key(&primary, next_epoch),
        );
        self.channel.update();
        let mut out = Map::new();
        out.insert("epoch".to_owned(), Value::from(next_epoch));
        out.insert("epochKey".to_owned(), Value::String(epoch_key.clone()));
        out.insert(
            "accessUri".to_owned(),
            Value::String(format_access_uri(&primary, next_epoch, &epoch_key)),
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

    /// `identity`: the channel, this device's writer, role and epoch key for the apps.
    pub async fn identity(&mut self, reveal_mnemonic: bool) -> Result<Value, IdentityError> {
        let epoch = self.channel.current_channel_epoch().await;
        let role = self.channel.local_role().await;
        let primary = self.channel.primary_key();
        let access = self.epoch_access(epoch);
        let writable = self.channel.writable() || role.as_deref() == Some("owner");
        let writers = self.channel.list_writers().await;
        let configured = self.vault_mgr.is_configured();
        let locked = self.vault_mgr.is_locked();
        let mut out = Map::new();
        out.insert("channel".to_owned(), Value::String(primary));
        out.insert("writer".to_owned(), Value::String(self.channel.local_key()));
        out.insert("role".to_owned(), role.map_or(Value::Null, Value::String));
        out.insert("writable".to_owned(), Value::Bool(writable));
        out.insert(
            "mnemonicSet".to_owned(),
            Value::Bool(!self.current_mnemonic.is_empty() || configured),
        );
        out.insert("vaultConfigured".to_owned(), Value::Bool(configured));
        out.insert("vaultLocked".to_owned(), Value::Bool(locked));
        if reveal_mnemonic && !locked {
            out.insert(
                "mnemonic".to_owned(),
                Value::String(self.current_mnemonic.clone()),
            );
        }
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
