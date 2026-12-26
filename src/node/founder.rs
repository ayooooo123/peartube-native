//! `src/node/founder.js`: who created a channel or an account.
//!
//! Every device of an account can derive the creator's key pair. A linked device that wrote with it
//! would give the creator's log a second history, which stops the channel for everyone. So only the
//! store decides, never the words, the settings or a flag.

use std::fmt::Display;

use autobee::Autobee;
use corestore::{Corestore, GetOptions};
use hypercore::core::Session;
use hypercore::crypto;
use hypercore::storage::Alias;
use hypercore::verifier::default_signer_manifest;

use super::core::parse_hex32;

/// User data on the genesis core: this store founded the base.
const CREATED: &str = "peartube/created";
/// User data on a log that has two signed histories.
const DAMAGED: &str = "peartube/damaged";
const MARK: &[u8] = &[1];
/// Where Autobee records the log this store writes in.
const LOCAL: &str = "autobee/local";
const OWN_LOG: &str = "local";

fn text(error: impl Display) -> String {
    error.to_string()
}

fn parse_key(key_hex: &str) -> Result<[u8; 32], String> {
    parse_hex32(key_hex).ok_or_else(|| "Core key must be 64 hex characters".to_owned())
}

/// The namespaces that hold a channel's own log: today's, v0.5.0's, and that of a first launch.
pub(super) fn channel_namespaces(key_hex: &str) -> Vec<String> {
    vec![
        format!("channel:{key_hex}"),
        "tracker".to_owned(),
        "channel:primary".to_owned(),
    ]
}

/// Opens the log `key` only when the store has it: a probe must not create it, because a core
/// created by key never learns its signer.
async fn open_stored(store: &Corestore, key: [u8; 32]) -> Result<Option<Session>, String> {
    let stored = store
        .storage()
        .has_core(&crypto::discovery_key(&key))
        .map_err(text)?;
    if !stored {
        return Ok(None);
    }
    let mut opts = GetOptions::key(key);
    opts.inactive = true;
    store.get(opts).await.map(Some).map_err(text)
}

/// What this store knows about a base's genesis core, as `storeSignsGenesis` in
/// `src/node/founder.js` answers it: `signs_genesis` (the base's genesis core is this store's own
/// writer) and `joined` (a log of this store opened the base by key after a join). A bare false
/// cannot tell a channel this store only follows from one it never opened, and a caller that cannot
/// tell them apart founds the channel the person joined, which gives that channel a second writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StoreGenesis {
    pub signs_genesis: bool,
    pub joined: bool,
}

/// `unopened` in the JS: a base this store holds no core of.
const UNOPENED: StoreGenesis = StoreGenesis {
    signs_genesis: false,
    joined: false,
};

/// `storeSignsGenesis`: whether this store created the base `key_hex`, and whether it joined it. A
/// store that joined the base records its own log there instead.
///
/// Opening as the creator also replaced the record of a linked device's own log, so such a store is
/// repaired here: an own log that refers to this base outranks the record, unless this store founded
/// the base (`CREATED`). When nothing is proven, the base opens by key with an own log: that can
/// never fork, and it waits until the base admits it.
///
/// `store` is the root corestore. `unproven` decides for a store that wrote in the genesis core and
/// has neither a log of its own nor a mark; it is awaited only then.
pub(super) async fn store_signs_genesis(
    store: &Corestore,
    namespaces: &[String],
    key_hex: &str,
    unproven: impl Future<Output = Result<bool, String>> + Send,
) -> Result<StoreGenesis, String> {
    let key = parse_key(key_hex)?;
    let Some(genesis) = open_stored(store, key).await? else {
        return Ok(UNOPENED);
    };
    let signs = signs_or_repair(store, namespaces, &key, &genesis, unproven).await;
    genesis.close();
    signs
}

async fn signs_or_repair(
    store: &Corestore,
    namespaces: &[String],
    key: &[u8; 32],
    genesis: &Session,
    unproven: impl Future<Output = Result<bool, String>> + Send,
) -> Result<StoreGenesis, String> {
    // `storeSignsGenesis` in `src/node/founder.js`: only a record that names the genesis core itself
    // lets this store found the base. A record that names another log is this store's own joined
    // device log: it decides nothing here, and the JS twin writes nothing then either.
    match genesis.user_data(LOCAL).map_err(text)? {
        Some(local) if local[..] == key[..] => {}
        Some(_) => {
            let joined = joined_log(store, namespaces, key).await?.is_some();
            return Ok(StoreGenesis {
                signs_genesis: false,
                joined,
            });
        }
        // No record. The JS corestore keeps no signer for a log that a faulty start opened by key,
        // so its Autobee falls back to an own log; ours keeps the signer, and Autobee would take
        // that writable genesis core as this store's local writer. Record the own log that refers to
        // this base instead, as the repair below does, and decide nothing: the JS writes nothing
        // here, and a store with no own log of its own keeps the core Autobee would have taken.
        None => {
            let joined = if genesis.writable() {
                joined_log(store, namespaces, key).await?
            } else {
                None
            };
            if let Some(own) = &joined {
                genesis
                    .set_user_data(LOCAL, Some(own))
                    .await
                    .map_err(text)?;
                // `logger.event('warn', 'channel', 'own log restored', { joined: true })`.
                eprintln!("channel own log restored: joined=true");
            }
            return Ok(StoreGenesis {
                signs_genesis: false,
                joined: joined.is_some(),
            });
        }
    }
    if genesis.user_data(CREATED).map_err(text)?.is_some() {
        return Ok(StoreGenesis {
            signs_genesis: true,
            joined: false,
        });
    }
    let joined = joined_log(store, namespaces, key).await?;
    if joined.is_none() && genesis.length() > 0 && unproven.await? {
        return Ok(StoreGenesis {
            signs_genesis: true,
            joined: false,
        });
    }
    let own = match joined {
        Some(own) => own,
        None => fresh_log(store, namespaces).await?,
    };
    genesis
        .set_user_data(LOCAL, Some(&own))
        .await
        .map_err(text)?;
    // `logger.event('warn', 'channel', 'own log restored', { joined })` in the JS.
    eprintln!("channel own log restored: joined={}", joined.is_some());
    Ok(StoreGenesis {
        signs_genesis: false,
        joined: joined.is_some(),
    })
}

/// The log this store used after it opened the base by key, the longest when there are more. None
/// when there is none or when the named log is the genesis core itself (channels from before the 12
/// words).
async fn joined_log(
    store: &Corestore,
    namespaces: &[String],
    key: &[u8; 32],
) -> Result<Option<[u8; 32]>, String> {
    let mut longest: Option<([u8; 32], u64)> = None;
    for name in namespaces {
        let ns = store.namespace(name);
        if !has_own_log(&ns)? {
            continue;
        }
        let log = own_log(&ns).await?;
        let referrer = log.user_data("referrer").map_err(text);
        let (log_key, length) = (*log.key(), log.length());
        log.close();
        let refers = referrer?.is_some_and(|referrer| referrer[..] == key[..]);
        if refers && log_key != *key && longest.is_none_or(|(_, most)| length > most) {
            longest = Some((log_key, length));
        }
    }
    Ok(longest.map(|(log_key, _)| log_key))
}

/// `fresh` in the JS `ownLogs`: the log a first open by key would use, the `local` core of the first
/// namespace, created there when the store has none.
async fn fresh_log(store: &Corestore, namespaces: &[String]) -> Result<[u8; 32], String> {
    let Some(name) = namespaces.first() else {
        return Err("no namespace for the own log".to_owned());
    };
    let log = own_log(&store.namespace(name)).await?;
    let log_key = *log.key();
    log.close();
    Ok(log_key)
}

async fn own_log(ns: &Corestore) -> Result<Session, String> {
    let mut opts = GetOptions::name(OWN_LOG);
    opts.inactive = true;
    ns.get(opts).await.map_err(text)
}

/// Whether the namespace has its `local` log, by its alias or, without one, by its derived key.
fn has_own_log(ns: &Corestore) -> Result<bool, String> {
    let alias = Alias {
        namespace: *ns.namespace_key(),
        name: OWN_LOG.to_owned(),
    };
    if ns.storage().get_alias(&alias).map_err(text)?.is_some() {
        return Ok(true);
    }
    let mut manifest = default_signer_manifest(ns.create_key_pair(OWN_LOG).public_key);
    manifest.version = ns.manifest_version;
    let key = crypto::manifest_hash(&manifest);
    ns.storage()
        .has_core(&crypto::discovery_key(&key))
        .map_err(text)
}

/// `holdsBlocks`: a log that already has blocks here was founded somewhere, and founding it again
/// would give it a second history.
pub(super) async fn holds_blocks(store: &Corestore, key_hex: &str) -> Result<bool, String> {
    let Some(log) = open_stored(store, parse_key(key_hex)?).await? else {
        return Ok(false);
    };
    let length = log.length();
    log.close();
    Ok(length > 0)
}

/// `holdsWritableBootstrap`: a core of the base that this store can sign but never recorded itself as
/// the writer of. A start opened the base with the creator's key pair and left no record of it (a kill
/// between the open and the record), so founding it again would give the creator's log a second history
/// here. Only the store can see this: every device of the account can derive that key pair.
async fn holds_writable_bootstrap(store: &Corestore, key_hex: &str) -> Result<bool, String> {
    let Some(log) = open_stored(store, parse_key(key_hex)?).await? else {
        return Ok(false);
    };
    let writable = log.writable();
    log.close();
    Ok(writable)
}

/// `canFoundHere`: this start may found the base here. The caller adds that the words are new to this
/// folder. A store that already took the base once, with the creator's key pair and no record, keeps it
/// read-only instead: the store decides, never the words or the mark.
pub(super) async fn can_found_here(store: &Corestore, key_hex: &str) -> Result<bool, String> {
    if holds_blocks(store, key_hex).await? {
        return Ok(false);
    }
    Ok(!holds_writable_bootstrap(store, key_hex).await?)
}

/// `recordCreator`: this store founded the base, because the seed was made on this device or the
/// person chose "Create channel".
pub(super) async fn record_creator(bee: &Autobee) -> Result<(), String> {
    bee.local
        .set_user_data(CREATED, Some(MARK))
        .await
        .map_err(text)
}

/// Whether the log `key_hex` is known to have two signed histories. Hypercore closes such a log but
/// does not remember it after a restart, so the store does.
pub(super) async fn is_marked_damaged(store: &Corestore, key_hex: &str) -> Result<bool, String> {
    let Some(log) = open_stored(store, parse_key(key_hex)?).await? else {
        return Ok(false);
    };
    let mark = log.user_data(DAMAGED).map_err(text);
    log.close();
    Ok(mark?.is_some())
}

pub(super) async fn mark_damaged(store: &Corestore, key_hex: &str) -> Result<(), String> {
    let mut opts = GetOptions::key(parse_key(key_hex)?);
    opts.inactive = true;
    let log = store.get(opts).await.map_err(text)?;
    let saved = log.set_user_data(DAMAGED, Some(MARK)).await.map_err(text);
    log.close();
    saved
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::hex_encode;
    use hypercore::crypto::KeyPair;
    use std::future::ready;

    fn store() -> (tempfile::TempDir, Corestore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Corestore::open_with_primary_key(dir.path(), [7; 32]).expect("store");
        (dir, store)
    }

    /// A genesis core opened with the key pair that the 12 words give, holding `blocks` blocks.
    async fn genesis(store: &Corestore, blocks: usize) -> [u8; 32] {
        let core = store
            .get(GetOptions {
                key_pair: Some(KeyPair::from_seed(&[9; 32])),
                inactive: true,
                ..Default::default()
            })
            .await
            .expect("genesis");
        for _ in 0..blocks {
            core.append(&[b"block"]).await.expect("append");
        }
        let key = *core.key();
        core.close();
        key
    }

    async fn set(store: &Corestore, key: [u8; 32], name: &str, value: &[u8]) {
        let core = store.get(GetOptions::key(key)).await.expect("core");
        core.set_user_data(name, Some(value))
            .await
            .expect("user data");
        core.close();
    }

    async fn record(store: &Corestore, key: [u8; 32]) -> Option<Vec<u8>> {
        let core = store.get(GetOptions::key(key)).await.expect("core");
        let local = core.user_data(LOCAL).expect("user data");
        core.close();
        local.map(|local| local.to_vec())
    }

    /// The own log of a device that joined `key` under the namespace `name`.
    async fn joined(store: &Corestore, name: &str, key: [u8; 32], blocks: usize) -> [u8; 32] {
        let log = own_log(&store.namespace(name)).await.expect("own log");
        log.set_user_data("referrer", Some(&key))
            .await
            .expect("referrer");
        for _ in 0..blocks {
            log.append(&[b"block"]).await.expect("append");
        }
        let own = *log.key();
        log.close();
        own
    }

    /// The answer of a store that created the base.
    const SIGNS_GENESIS: StoreGenesis = StoreGenesis {
        signs_genesis: true,
        joined: false,
    };
    /// The answer of a store that opened the base by key after a join.
    const JOINED_ONLY: StoreGenesis = StoreGenesis {
        signs_genesis: false,
        joined: true,
    };

    /// `store_signs_genesis` that must not ask `unproven`: asking ends in this error.
    async fn signs(store: &Corestore, key: [u8; 32]) -> Result<StoreGenesis, String> {
        let hex = hex_encode(&key);
        let asked = ready(Err("unproven was asked".to_owned()));
        store_signs_genesis(store, &channel_namespaces(&hex), &hex, asked).await
    }

    #[tokio::test]
    async fn the_longest_joined_log_repairs_the_record() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        set(&store, key, LOCAL, &key).await;
        joined(&store, &format!("channel:{}", hex_encode(&key)), key, 0).await;
        let longest = joined(&store, "tracker", key, 2).await;
        joined(&store, "channel:primary", [3; 32], 3).await;
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
        assert_eq!(record(&store, key).await, Some(longest.to_vec()));
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
    }

    /// A record that names another log is this store's joined device log. Without an own log that
    /// refers back to the base, the store answers that it neither signs nor joined it, and it leaves
    /// the record alone.
    #[tokio::test]
    async fn a_record_that_names_another_log_reports_no_join() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        set(&store, key, LOCAL, &[4; 32]).await;
        assert_eq!(signs(&store, key).await, Ok(UNOPENED));
        assert_eq!(record(&store, key).await, Some(vec![4; 32]));
    }

    /// The join is visible with no block of the base here, which is the case a caller cannot tell
    /// from a store that never opened the base: `holds_blocks` is false for both.
    #[tokio::test]
    async fn a_joined_store_with_no_blocks_reports_the_join() {
        let (_dir, store) = store();
        let key = genesis(&store, 0).await;
        let own = joined(&store, &format!("channel:{}", hex_encode(&key)), key, 0).await;
        set(&store, key, LOCAL, &own).await;
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
        assert_eq!(record(&store, key).await, Some(own.to_vec()));
    }

    #[tokio::test]
    async fn the_created_mark_wins_over_a_joined_log() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        set(&store, key, LOCAL, &key).await;
        set(&store, key, CREATED, MARK).await;
        joined(&store, "tracker", key, 1).await;
        assert_eq!(signs(&store, key).await, Ok(SIGNS_GENESIS));
        assert_eq!(record(&store, key).await, Some(key.to_vec()));
    }

    #[tokio::test]
    async fn a_probe_creates_no_core() {
        let (_dir, store) = store();
        let hex = "ab".repeat(32);
        assert_eq!(signs(&store, [0xab; 32]).await, Ok(UNOPENED));
        assert_eq!(holds_blocks(&store, &hex).await, Ok(false));
        assert_eq!(is_marked_damaged(&store, &hex).await, Ok(false));
        assert!(store.list().expect("cores").is_empty());

        // A proven creator gets no unused own log either.
        let key = genesis(&store, 1).await;
        set(&store, key, LOCAL, &key).await;
        let hex = hex_encode(&key);
        let names = channel_namespaces(&hex);
        let signs = store_signs_genesis(&store, &names, &hex, ready(Ok(true))).await;
        assert_eq!(signs, Ok(SIGNS_GENESIS));
        assert_eq!(store.list().expect("cores").len(), 1);
    }

    #[tokio::test]
    async fn an_unproven_genesis_with_blocks_asks() {
        for answer in [true, false] {
            let (_dir, store) = store();
            let key = genesis(&store, 1).await;
            set(&store, key, LOCAL, &key).await;
            assert!(signs(&store, key).await.is_err(), "it asks");
            assert_eq!(record(&store, key).await, Some(key.to_vec()));
            let hex = hex_encode(&key);
            let names = channel_namespaces(&hex);
            let signs = store_signs_genesis(&store, &names, &hex, ready(Ok(answer))).await;
            assert_eq!(signs, Ok(if answer { SIGNS_GENESIS } else { UNOPENED }));
            let own = if answer {
                key
            } else {
                fresh_log(&store, &names).await.expect("own log")
            };
            assert_eq!(record(&store, key).await, Some(own.to_vec()));
        }
    }

    /// A record is what the JS twin repairs, and without one the store founds nothing here.
    #[tokio::test]
    async fn a_saved_key_pair_without_a_record_proves_nothing() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        assert_eq!(signs(&store, key).await, Ok(UNOPENED));
        assert_eq!(record(&store, key).await, None);

        // Without a secret key there is nothing to repair.
        let followed = [5; 32];
        store
            .get(GetOptions::key(followed))
            .await
            .expect("followed")
            .close();
        assert_eq!(signs(&store, followed).await, Ok(UNOPENED));
        assert_eq!(record(&store, followed).await, None);
    }

    /// The signer this port keeps for a base a faulty start opened by key would make Autobee take
    /// that core as the local writer; the own log that refers to the base is recorded instead. The
    /// store still signs nothing.
    #[tokio::test]
    async fn a_saved_key_pair_without_a_record_keeps_the_joined_own_log() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        let own = joined(&store, &format!("channel:{}", hex_encode(&key)), key, 1).await;
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
        assert_eq!(record(&store, key).await, Some(own.to_vec()));
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
    }

    #[tokio::test]
    async fn only_a_log_with_blocks_holds_blocks() {
        for blocks in [0, 1] {
            let (_dir, store) = store();
            let key = genesis(&store, blocks).await;
            let holds = holds_blocks(&store, &hex_encode(&key)).await;
            assert_eq!(holds, Ok(blocks > 0));
        }
    }

    #[tokio::test]
    async fn the_damage_mark_is_kept() {
        let (_dir, store) = store();
        let hex = hex_encode(&genesis(&store, 1).await);
        assert_eq!(is_marked_damaged(&store, &hex).await, Ok(false));
        mark_damaged(&store, &hex).await.expect("mark");
        assert_eq!(is_marked_damaged(&store, &hex).await, Ok(true));
    }
}
