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
/// The decision to create, durable before the genesis core itself is opened.
const FOUNDING: &str = "peartube/founding";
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

/// An empty core still exists. Never create a missing one by probing it with `get`.
pub(super) fn has_core(store: &Corestore, key: &[u8; 32]) -> Result<bool, String> {
    store
        .storage()
        .has_core(&crypto::discovery_key(key))
        .map_err(text)
}

async fn open_stored(store: &Corestore, key: [u8; 32]) -> Result<Option<Session>, String> {
    if !has_core(store, &key)? {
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
/// `founding` outranks `joined`: a store that joined first never gets that record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StoreGenesis {
    pub signs_genesis: bool,
    pub joined: bool,
    pub founding: bool,
}

/// `unopened` in the JS: a base this store holds no core of.
const UNOPENED: StoreGenesis = StoreGenesis {
    signs_genesis: false,
    joined: false,
    founding: false,
};

/// `storeSignsGenesis`: whether this store created the base `key_hex`, and whether it joined it. A
/// store that joined the base records its own log there instead.
///
/// Opening as the creator also replaced the record of a linked device's own log, so such a store is
/// repaired here: an own log that refers to this base outranks the record, unless this store founded
/// the base (`CREATED` or `FOUNDING`). A creator can have such a log: a start that opened the base
/// by key, before the Create went on, left it.
/// When nothing is proven, the base opens by key with an own log: that can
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
        let logs = own_logs(store, namespaces, &key).await?;
        return Ok(StoreGenesis {
            joined: logs.joined.is_some() && !logs.founding,
            founding: logs.founding,
            ..UNOPENED
        });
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
    if genesis.user_data(CREATED).map_err(text)?.is_some() {
        return Ok(StoreGenesis {
            signs_genesis: true,
            ..UNOPENED
        });
    }
    let logs = own_logs(store, namespaces, key).await?;
    let local = genesis.user_data(LOCAL).map_err(text)?;
    let legacy = genesis.user_data("autobase/local").map_err(text)?;
    let tracker = genesis.user_data("tracker/local").map_err(text)?;
    let recorded = local.as_deref().or(legacy.as_deref());
    let other = [recorded, legacy.as_deref(), tracker.as_deref()]
        .into_iter()
        .flatten()
        .find(|writer| *writer != key);
    let writable = genesis.writable();
    let evidence = logs.joined.is_some() || other.is_some() || !writable;
    if recorded.is_some_and(|writer| writer != key) || (recorded.is_none() && !writable) {
        // Only a durable decision that predates the by-key open outranks this evidence.
        return Ok(StoreGenesis {
            joined: !logs.founding,
            founding: logs.founding,
            ..UNOPENED
        });
    }
    if local.is_none() && legacy.is_some() && !evidence {
        // Autobee moves the older Autobase pointer itself when it opens the base.
        return Ok(UNOPENED);
    }
    if logs.founding && !writable && genesis.length() == 0 {
        // A signerless self-pointer is neither a usable signer nor a by-key recovery target.
        return Ok(UNOPENED);
    }
    if logs.founding || (!evidence && local.is_some() && genesis.length() > 0 && unproven.await?) {
        return Ok(StoreGenesis {
            signs_genesis: true,
            founding: logs.founding,
            ..UNOPENED
        });
    }
    // A saved signer without proof must not become Autobee's default local writer.
    let fresh;
    let own = match logs.joined.as_ref().map(<[u8; 32]>::as_slice).or(other) {
        Some(own) => own,
        None => {
            fresh = fresh_log(store, namespaces).await?;
            &fresh
        }
    };
    genesis
        .set_user_data(LOCAL, Some(own))
        .await
        .map_err(text)?;
    Ok(StoreGenesis {
        joined: true,
        ..UNOPENED
    })
}

struct OwnLogs {
    joined: Option<[u8; 32]>,
    founding: bool,
}

/// Inspect every namespace even if the bootstrap disappeared. Prefer the longest referring writer.
async fn own_logs(
    store: &Corestore,
    namespaces: &[String],
    key: &[u8; 32],
) -> Result<OwnLogs, String> {
    let mut longest: Option<([u8; 32], u64)> = None;
    let mut founding = false;
    for name in namespaces {
        let ns = store.namespace(name);
        if !has_own_log(&ns)? {
            continue;
        }
        let log = own_log(&ns).await?;
        let referrer = log.user_data("referrer").map_err(text);
        let decision = log.user_data(FOUNDING).map_err(text);
        let (log_key, length) = (*log.key(), log.length());
        log.close();
        founding |= decision?.is_some_and(|mark| mark[..] == key[..]);
        let refers = referrer?.is_some_and(|referrer| referrer[..] == key[..]);
        if refers && log_key != *key && longest.is_none_or(|(_, most)| length > most) {
            longest = Some((log_key, length));
        }
    }
    Ok(OwnLogs {
        joined: longest.map(|(log_key, _)| log_key),
        founding,
    })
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

/// Record the pending channel even when this start opens a third-party tracker.
/// A saved mark cannot establish ownership of a core already in the store.
async fn record_new_channel<C: crate::identity::Channel>(
    store: &Corestore,
    identity: &mut crate::identity::Identity<C>,
) -> Result<(), String> {
    let hex = identity.new_channel_key();
    if hex.is_empty() {
        return Ok(());
    }
    let key = parse_key(hex)?;
    let names = channel_namespaces(hex);
    let logs = own_logs(store, &names, &key).await?;
    if logs.founding {
        return Ok(());
    }
    if logs.joined.is_some() || has_core(store, &key)? {
        // A join, or a bootstrap already here, stands on its own store records, never a settings mark.
        identity.drop_new_channel();
        return Ok(());
    }
    let log = own_log(&store.namespace(&names[0])).await?;
    let saved = log.set_user_data(FOUNDING, Some(&key)).await.map_err(text);
    log.close();
    saved
}

pub(super) async fn decide_channel_founder<C: crate::identity::Channel>(
    store: &Corestore,
    identity: &mut crate::identity::Identity<C>,
    hex: &str,
    joining: bool,
) -> Result<(bool, Option<crypto::KeyPair>), String> {
    record_new_channel(store, identity).await?;
    let opened = store_signs_genesis(
        store,
        &channel_namespaces(hex),
        hex,
        std::future::ready(Ok(true)),
    )
    .await?;
    let Some(vault) = identity.id_vault().filter(|vault| vault.channel_key == hex) else {
        return Ok((opened.signs_genesis, None));
    };
    if opened.signs_genesis {
        return Ok((
            true,
            (!joining || opened.founding).then(|| vault.genesis_key_pair.clone()),
        ));
    }
    if !opened.founding || holds_blocks(store, hex).await? {
        return Ok((false, None));
    }
    // An empty bootstrap once opened by key cannot learn its signer. Only the
    // pre-existing store decision plus matching words can authorize its removal.
    let disc = crypto::discovery_key(&parse_key(hex)?);
    if store.storage().has_core(&disc).map_err(text)? {
        store.purge(&disc).await.map_err(text)?;
    }
    Ok((true, Some(vault.genesis_key_pair.clone())))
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
        ..UNOPENED
    };
    /// The answer of a store that opened the base by key after a join.
    const JOINED_ONLY: StoreGenesis = StoreGenesis {
        joined: true,
        ..UNOPENED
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

    /// A kill can leave the bootstrap pointer before Autobee writes the own log's referrer.
    #[tokio::test]
    async fn a_record_that_names_another_log_proves_a_join() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        set(&store, key, LOCAL, &[4; 32]).await;
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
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
        for blocks in [0, 1] {
            let (_dir, store) = store();
            let key = genesis(&store, blocks).await;
            set(&store, key, LOCAL, &key).await;
            set(&store, key, CREATED, MARK).await;
            joined(&store, "tracker", key, 1).await;
            assert_eq!(signs(&store, key).await, Ok(SIGNS_GENESIS));
            assert_eq!(record(&store, key).await, Some(key.to_vec()));
        }
    }

    #[tokio::test]
    async fn the_founding_record_wins_over_a_joined_log() {
        let (_dir, store) = store();
        let key = genesis(&store, 1).await;
        set(&store, key, LOCAL, &key).await;
        let own = joined(&store, "tracker", key, 1).await;
        set(&store, own, FOUNDING, &key).await;
        let founder = StoreGenesis {
            founding: true,
            ..SIGNS_GENESIS
        };
        assert_eq!(signs(&store, key).await, Ok(founder));
        assert_eq!(record(&store, key).await, Some(key.to_vec()));
    }

    /// Autobee moves the pointer on open, so a channel from before Autobee keeps its writer.
    #[tokio::test]
    async fn a_legacy_self_pointer_is_left_for_autobee() {
        for blocks in [0, 1] {
            let (_dir, store) = store();
            let key = genesis(&store, blocks).await;
            set(&store, key, "autobase/local", &key).await;
            assert_eq!(signs(&store, key).await, Ok(UNOPENED));
            assert_eq!(record(&store, key).await, None);
        }
    }

    #[tokio::test]
    async fn a_probe_creates_no_core() {
        let (_dir, store) = store();
        let hex = "ab".repeat(32);
        assert_eq!(signs(&store, [0xab; 32]).await, Ok(UNOPENED));
        assert_eq!(holds_blocks(&store, &hex).await, Ok(false));
        assert_eq!(is_marked_damaged(&store, &hex).await, Ok(false));
        assert!(store.list().expect("cores").is_empty());
    }

    #[tokio::test]
    async fn an_unmarked_signing_self_pointer_with_blocks_is_a_creator() {
        let (_dir, store) = store();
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
            assert_eq!(signs, Ok(if answer { SIGNS_GENESIS } else { JOINED_ONLY }));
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
        assert_eq!(signs(&store, key).await, Ok(JOINED_ONLY));
        let own = fresh_log(&store, &channel_namespaces(&hex_encode(&key)))
            .await
            .expect("log");
        assert_eq!(record(&store, key).await, Some(own.to_vec()));

        // Without a secret key there is nothing to repair.
        let followed = [5; 32];
        store
            .get(GetOptions::key(followed))
            .await
            .expect("followed")
            .close();
        assert_eq!(signs(&store, followed).await, Ok(JOINED_ONLY));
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
