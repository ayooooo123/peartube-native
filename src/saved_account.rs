//! Port of the app's `src/node/saved-account.js`. The account saved on this device outranks what an
//! app's settings still say: settings are written after the engine, so a crash can leave the words
//! or the channel key of the account before. This keeps what tells them apart: the seeds of earlier
//! accounts, so that a change can be undone, and the channels that those accounts had open.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use zeroize::Zeroize;

use crate::mnemonic::{MnemonicError, derive_identity_from_seed_hex};

/// Folders whose account changed in this process: the app may not have saved its settings since.
static CHANGED_HERE: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

fn changed_here() -> MutexGuard<'static, BTreeSet<PathBuf>> {
    CHANGED_HERE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The channel of a 64-hex master seed.
pub fn channel_of_seed(seed_hex: &str) -> Result<String, MnemonicError> {
    let mut derived = derive_identity_from_seed_hex(seed_hex)?;
    let channel = derived.channel_key.clone();
    derived.zeroize();
    Ok(channel)
}

/// The public half, in `identity.json` or in the clear part of `vault.enc`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AccountChannels {
    /// The channel this account last opened, when it is not its own (a granted writer, a follower).
    #[serde(skip_serializing_if = "String::is_empty")]
    pub open_channel: String,
    /// The channels of the accounts before it, until the app is seen to have saved newer settings.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub left_channels: Vec<String>,
}

#[derive(Clone)]
struct EarlierSeed {
    channel: String,
    seed: String,
}

impl Drop for EarlierSeed {
    fn drop(&mut self) {
        self.seed.zeroize();
    }
}

/// `createSavedAccount(storage, fields)`.
#[derive(Clone)]
pub struct SavedAccount {
    storage: PathBuf,
    channels: AccountChannels,
    seeds: Vec<EarlierSeed>,
}

impl SavedAccount {
    pub fn new(storage: PathBuf, channels: AccountChannels) -> Self {
        Self {
            storage,
            channels,
            seeds: Vec::new(),
        }
    }

    pub fn channels(&self) -> &AccountChannels {
        &self.channels
    }

    /// `previousSeeds`, or `None` when no seed is kept.
    pub fn seeds(&self) -> Option<Value> {
        (!self.seeds.is_empty()).then(|| {
            self.seeds
                .iter()
                .map(|kept| Value::String(kept.seed.clone()))
                .collect()
        })
    }

    pub fn load_seeds(&mut self, list: Option<&Value>) -> Result<(), MnemonicError> {
        self.seeds.clear();
        for seed in list
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            self.seeds.push(EarlierSeed {
                channel: channel_of_seed(seed)?,
                seed: seed.to_owned(),
            });
        }
        Ok(())
    }

    pub fn forget_seeds(&mut self) {
        self.seeds.clear();
    }

    /// The channels of the kept seeds.
    pub fn previous(&self) -> impl Iterator<Item = &str> {
        self.seeds.iter().map(|kept| kept.channel.as_str())
    }

    /// The account changes: the old seed is kept until it is the account again.
    pub fn replace(&mut self, old_seed: &str, next_seed: &str) -> Result<(), MnemonicError> {
        let old = channel_of_seed(old_seed)?;
        let next = channel_of_seed(next_seed)?;
        self.seeds
            .retain(|kept| kept.channel != next && kept.channel != old);
        self.seeds.push(EarlierSeed {
            channel: old.clone(),
            seed: old_seed.to_owned(),
        });
        let open = std::mem::take(&mut self.channels.open_channel);
        for channel in [old, open] {
            if !channel.is_empty() && !self.channels.left_channels.contains(&channel) {
                self.channels.left_channels.push(channel);
            }
        }
        self.channels.left_channels.retain(|left| *left != next);
        changed_here().insert(self.storage.clone());
        Ok(())
    }

    /// The settings' channel key was left behind by an earlier account. A relay, a follower or a
    /// granted writer names another channel on purpose.
    pub fn is_leftover(&self, tracker: &str) -> bool {
        self.channels
            .left_channels
            .iter()
            .any(|left| left == tracker)
    }

    /// Settings read by a new process that name another channel were saved after the change:
    /// nothing is left behind. True when that is news.
    pub fn settings_caught_up(&mut self) -> bool {
        if self.channels.left_channels.is_empty() || changed_here().contains(&self.storage) {
            return false;
        }
        self.channels.left_channels.clear();
        true
    }

    /// Notes the channel that opened; true when it is another one than before.
    pub fn opened(&mut self, channel: &str, own: &str) -> bool {
        let next = if channel == own { "" } else { channel };
        if next == self.channels.open_channel {
            return false;
        }
        self.channels.open_channel = next.to_owned();
        true
    }
}
