//! Writes to the private account, ported from `src/node/account-write.js` and
//! `src/node/account-flush.js`: stamps each entry with its time, queues what the account cannot
//! take yet, and sends the waiting rows later.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use autobee::Autobee;
use autobee::types::Link;
use corestore::GetOptions as StoreGetOptions;
use hypercore::core::Core;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{Instant, timeout, timeout_at};

use super::{
    APPLIED_TIMEOUT, AccountMaps, AccountSync, AccountWriteResult, Flush, NOT_DURABLE, applied,
    lock, now_ms, parse_hex32,
};
use crate::account_apply::{
    SlotViewRecord, decrypt_account_value, derive_account_slot_key, encrypt_account_value,
};
use crate::account_queue::{
    AccountRow, WaitingRows, WatchClear, canonical_key, canonical_write, entry_time,
    newest_per_key, plan_waiting, seen_times, stamp_time, watch_clear_of, watch_clear_time,
    watch_clear_value,
};
use crate::external::store::{clear_state_file_block, load_json_state, write_json_state};
use crate::mnemonic::Identity as VaultIdentity;
use crate::protocol::hex_encode;

/// How long a write waits for the account's answer before the app hears that it is queued.
const SEND_NOW: Duration = Duration::from_secs(5);
const VIEW_READ_TIMEOUT: Duration = Duration::from_secs(5);
const PEER_POLL: Duration = Duration::from_millis(50);
const REVOKED: &str = "Account write rejected: writer_revoked";

/// `watch-cleared.json`: the newest history clear this device knows, kept on disk so that it also
/// counts while the vault is locked. It holds no time of a watched row, because it is not sealed.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct SavedClear {
    owner: String,
    at: u64,
    first_seen: BTreeMap<u64, u64>,
}

/// The record that the account holds now; `value` is `None` for a delete.
#[derive(Default)]
struct Version {
    rev: u64,
    at: u64,
    value: Option<Value>,
}

/// The account that a write belongs to.
struct Target<'a> {
    bee: Arc<Autobee>,
    id_vault: &'a VaultIdentity,
    account_key: String,
    expected_gen: Option<u64>,
}

fn cleared(key: String) -> AccountWriteResult {
    AccountWriteResult {
        reason: Some("cleared".to_owned()),
        ..skipped(key)
    }
}

/// The account holds this value already, or a newer entry: nothing is written.
fn not_newer(key: String) -> AccountWriteResult {
    AccountWriteResult {
        reason: Some("newer".to_owned()),
        ..skipped(key)
    }
}

fn skipped(key: String) -> AccountWriteResult {
    AccountWriteResult {
        key,
        skipped: true,
        ok: true,
        changed: Some(false),
        ..AccountWriteResult::default()
    }
}

/// Whether the account is known to have removed this device. A view that is not here yet says
/// nothing.
async fn is_revoked(bee: &Autobee) -> bool {
    let key = format!("revoked/{}", hex_encode(bee.local.key()));
    let read = bee.view.view().get(key.as_bytes());
    matches!(
        timeout(Duration::from_millis(500), read).await,
        Ok(Ok(Some(_)))
    )
}

impl AccountSync {
    fn owner_key(&self) -> Option<String> {
        self.host.vault().map(|mut vault| {
            let key = std::mem::take(&mut vault.account_key);
            vault.zeroize();
            key
        })
    }

    fn is_open_bee(&self, bee: &Arc<Autobee>) -> bool {
        lock(&self.state)
            .bee
            .as_ref()
            .is_some_and(|open| Arc::ptr_eq(open, bee))
    }

    fn watch_clear_file(&self) -> std::path::PathBuf {
        self.opts.storage.join("watch-cleared.json")
    }

    async fn saved_clear(&self) -> SavedClear {
        let owner = self.host.seal_public_key().await;
        let mut saved = lock(&self.saved_clear);
        let saved = saved.get_or_insert_with(|| {
            let file = self.watch_clear_file();
            load_json_state(&file, SavedClear::default, |bytes| {
                serde_json::from_slice(bytes).map_err(|err| err.to_string())
            })
            .unwrap_or_else(|_| {
                // The damaged file is set aside, and a new one may take its place.
                eprintln!("reading the last history clear failed");
                clear_state_file_block(&file);
                SavedClear::default()
            })
        });
        if saved.owner == owner {
            saved.clone()
        } else {
            SavedClear {
                owner,
                ..SavedClear::default()
            }
        }
    }

    async fn note_clear(&self, right_at: u64, first_seen: &BTreeMap<u64, u64>) {
        let before = self.saved_clear().await;
        let mut next = before.clone();
        next.at = right_at;
        next.first_seen.extend(first_seen);
        if next == before {
            return;
        }
        let saved = serde_json::to_vec(&next)
            .map_err(|err| err.to_string())
            .and_then(|mut bytes| {
                bytes.push(b'\n');
                write_json_state(&self.watch_clear_file(), &bytes).map_err(|err| err.message())
            });
        if saved.is_err() {
            eprintln!("saving the last history clear failed");
        }
        *lock(&self.saved_clear) = Some(next);
    }

    async fn waiting_rows(&self) -> Vec<AccountRow> {
        newest_per_key(&self.host.sealed_pending().await).0
    }

    /// The account's records, and the rows that still wait. Every reader takes this way, so a clear
    /// counts for all of them. Watch rows that a clear removes leave the queue here, before any row
    /// is sent.
    pub(super) async fn read_account(
        &self,
        expected_gen: Option<u64>,
    ) -> Result<(AccountMaps, WaitingRows), String> {
        let maps = self.read_maps(expected_gen).await?;
        let now = now_ms();
        let known = WatchClear {
            first_seen: self.saved_clear().await.first_seen,
            ..WatchClear::default()
        };
        let account_clear = watch_clear_of(
            maps.records
                .iter()
                .map(|(key, rec)| (key.as_str(), &rec.value)),
            now,
            known,
        );
        let mut waiting = plan_waiting(&self.host.sealed_pending().await, account_clear, now);
        if !waiting.gone.is_empty() {
            self.host
                .clear_sealed_pending(std::mem::take(&mut waiting.gone))
                .await;
            self.host.update();
        }
        self.note_clear(waiting.clear.right_at, &waiting.clear.first_seen)
            .await;
        Ok((maps, waiting))
    }

    /// Seals the write into the queue; it is on disk when this returns.
    async fn queue_write(&self, row: &AccountRow) -> Result<AccountWriteResult, String> {
        let sealed = self.host.seal_pending(row.record()).await?;
        self.queue_changes.fetch_add(1, Ordering::AcqRel);
        self.host.update();
        Ok(AccountWriteResult {
            key: row.key.clone(),
            queued: sealed.queued,
            pending_count: Some(sealed.pending_count),
            deleted: row.value.is_none(),
            ..AccountWriteResult::default()
        })
    }

    /// The write with the time it counts from, or `None` for a watch row that a clear already
    /// removed.
    async fn stamped(&self, key: &str, value: Option<&Value>, floor: u64) -> Option<AccountRow> {
        let now = now_ms();
        let mut row = AccountRow {
            key: key.to_owned(),
            value: value.cloned(),
            at: entry_time(key, value, now),
            queued_at: now,
            line: String::new(),
        };
        // A clear keeps the time the app gave it: a later time would also remove what was watched
        // after the tap.
        if row.clear_time() > 0 {
            return Some(row);
        }
        let cleared_at = if row.is_watch() {
            self.saved_clear().await.at
        } else {
            0
        };
        let deleted = row.value.is_none();
        let at = stamp_time(row.at, deleted, floor.max(cleared_at), now);
        if !deleted && at <= cleared_at {
            return None;
        }
        if at != row.at {
            row.set_time(at);
        }
        Some(row)
    }

    /// The revision and the entry time of the record that holds `key` now, deletes included.
    async fn read_version(&self, target: &Target<'_>, key: &str) -> Result<Version, String> {
        let slot_key = derive_account_slot_key(&target.id_vault.account_encryption_key, key)
            .map_err(|err| err.to_string())?;
        let path = format!("a/{slot_key}");
        let read = target.bee.view.view().get(path.as_bytes());
        let entry = timeout(VIEW_READ_TIMEOUT, read)
            .await
            .map_err(|_| "Timed out reading the account".to_owned())?
            .map_err(|err| err.to_string())?;
        let Some(rec) =
            entry.and_then(|entry| serde_json::from_slice::<SlotViewRecord>(&entry.value).ok())
        else {
            return Ok(Version::default());
        };
        let opened = decrypt_account_value(
            &target.id_vault.account_encryption_key,
            &target.account_key,
            &slot_key,
            rec.rev,
            rec.ts,
            &rec.nonce,
            &rec.ct,
        );
        let Some(opened) = opened else {
            return Ok(Version {
                rev: rec.rev,
                ..Version::default()
            });
        };
        let value = (!opened.d).then_some(opened.v);
        Ok(Version {
            rev: rec.rev,
            at: entry_time(key, value.as_ref(), rec.ts),
            value,
        })
    }

    async fn append_row(
        &self,
        target: &Target<'_>,
        row: &AccountRow,
        rev: u64,
    ) -> Result<AccountWriteResult, String> {
        let op = encrypt_account_value(
            &target.id_vault.account_encryption_key,
            &target.account_key,
            &row.key,
            row.value.is_none(),
            row.value.as_ref(),
            rev,
            row.at,
            None,
        )
        .map_err(|err| err.to_string())?;
        let slot_key = op.slot_key.clone();
        let op = serde_json::to_value(&op).map_err(|err| err.to_string())?;
        self.append_op_with_generation(op, target.expected_gen)
            .await?;
        Ok(AccountWriteResult {
            key: row.key.clone(),
            slot_key: Some(slot_key),
            rev: Some(rev),
            ts: Some(row.at),
            deleted: row.value.is_none(),
            ..AccountWriteResult::default()
        })
    }

    /// Sends one waiting row with its own time. The row may leave the queue only when the account
    /// holds it, or an entry of the same time or newer.
    async fn replay(&self, row: &AccountRow) -> Result<AccountWriteResult, String> {
        let (bee, account_key) = {
            let st = lock(&self.state);
            (st.bee.clone(), st.account_key.clone())
        };
        let (Some(bee), Some(mut id_vault)) = (bee, self.host.vault()) else {
            return Err("Account sync unavailable while locked or suspended".to_owned());
        };
        let result = async {
            let target = Target {
                bee,
                id_vault: &id_vault,
                account_key,
                expected_gen: None,
            };
            if !target.bee.writable() && is_revoked(&target.bee).await {
                return Err(REVOKED.to_owned());
            }
            let known = self.read_version(&target, &row.key).await?;
            if !self.is_open_bee(&target.bee)
                || self.owner_key().as_ref() != Some(&id_vault.account_key)
            {
                return Err("Account changed during the write".to_owned());
            }
            let Some(row) = row.to_send(known.at, known.value.as_ref(), now_ms()) else {
                return Ok(not_newer(row.key.clone()));
            };
            let result = self.append_row(&target, &row, known.rev + 1).await?;
            applied(&target.bee).await;
            if self.read_version(&target, &row.key).await?.at < row.at {
                return Err("Account did not take the write".to_owned());
            }
            Ok(result)
        }
        .await;
        id_vault.zeroize();
        result
    }

    /// Brings `core` up to date and waits until the account has applied it. A log has no peer for a
    /// moment after the sign-in, and `update` does not wait for the first one. The view shows a log
    /// only after its blocks arrive, which `bee.update` does not wait for either. False when that
    /// did not happen before `end`.
    async fn newest_log(&self, bee: &Arc<Autobee>, core: Core, end: Instant) -> bool {
        while !core.writable() && core.peer_count() == 0 {
            if Instant::now() >= end || !self.is_open_bee(bee) {
                return false;
            }
            tokio::time::sleep(PEER_POLL).await;
        }
        let left = end.saturating_duration_since(Instant::now());
        if core.update(Some(left)).await.is_err() || core.length() == 0 {
            return false;
        }
        let log = Link {
            key: *core.key(),
            length: core.length(),
        };
        drop(timeout_at(end, bee.update()).await);
        loop {
            let applied = timeout_at(end, async { bee.system.lock().await.has(&log).await }).await;
            if matches!(applied, Ok(Ok(true))) {
                return true;
            }
            if Instant::now() >= end || !self.is_open_bee(bee) {
                return false;
            }
            tokio::time::sleep(PEER_POLL).await;
        }
    }

    /// Asks the other devices for the newest account log, so that a waiting row meets the newest
    /// entry of its key.
    async fn catch_up(&self) -> Result<(), String> {
        let (bee, store, account_key) = {
            let st = lock(&self.state);
            let (Some(bee), Some(store)) = (st.bee.clone(), st.store.clone()) else {
                return Ok(());
            };
            if st.auth_peers.is_empty() {
                return Ok(());
            }
            (bee, store, st.account_key.clone())
        };
        let end = Instant::now() + SEND_NOW;
        let mut found = false;
        if let Some(key) = parse_hex32(&account_key)
            && let Ok(head) = store.get(StoreGetOptions::key(key)).await
        {
            found = self.newest_log(&bee, head.core().clone(), end).await;
            head.close();
        }
        // A device that never wrote has no other way to know what the account holds: its rows go
        // on waiting.
        if !found && !bee.writable() {
            return Err("The account log did not arrive".to_owned());
        }
        self.sync_writer_cores().await;
        let cores: Vec<Core> = lock(&self.state)
            .writer_cores
            .values()
            .map(|session| session.core().clone())
            .collect();
        futures_util::future::join_all(
            cores
                .into_iter()
                .map(|core| self.newest_log(&bee, core, end)),
        )
        .await;
        drop(timeout(APPLIED_TIMEOUT, bee.update()).await);
        Ok(())
    }

    /// The clear with the times of the watch rows that this device knows now. A time that a clear
    /// in the account has already is left out, so clears in a row stay small.
    async fn with_seen(&self, mut row: AccountRow) -> Result<AccountRow, String> {
        let maps = self.read_maps(None).await?;
        let mut seen = BTreeSet::new();
        for waiting in self.waiting_rows().await {
            if waiting.is_watch() {
                seen.insert(waiting.at);
            } else if waiting.clear_time() > 0 {
                seen.extend(
                    waiting
                        .value
                        .as_ref()
                        .and_then(seen_times)
                        .unwrap_or_default(),
                );
            }
        }
        for (key, rec) in &maps.records {
            if key.starts_with("watch:") {
                seen.insert(entry_time(key, Some(&rec.value), rec.ts));
            }
        }
        for (key, rec) in &maps.records {
            if watch_clear_time(key) > 0 {
                for at in seen_times(&rec.value).unwrap_or_default() {
                    seen.remove(&at);
                }
            }
        }
        row.value = Some(watch_clear_value(row.at, Some(seen)));
        Ok(row)
    }

    /// Completes the waiting clears, before other devices can add rows that this device did not
    /// know at the clear.
    async fn add_seen(&self) -> Result<(), String> {
        let owner = self.owner_key();
        for row in self.waiting_rows().await {
            let at = row.clear_time();
            if at == 0 || row.value.as_ref().and_then(seen_times).is_some() {
                continue;
            }
            let complete = self.with_seen(row).await?;
            if self.owner_key() != owner {
                return Ok(());
            }
            self.queue_write(&complete).await?;
            // It holds what the earlier waiting clears held, so they need not wait any more.
            let older: Vec<String> = self
                .waiting_rows()
                .await
                .into_iter()
                .filter(|other| (1..at).contains(&other.clear_time()))
                .map(|other| other.line)
                .collect();
            if !older.is_empty() {
                self.host.clear_sealed_pending(older).await;
            }
        }
        Ok(())
    }

    /// `write(logicalKey, value, deleted)`: a put (`value`) or a delete (`None`). The write belongs
    /// to the identity that is current when it starts; a close, a lock or a replaced identity that
    /// lands during a wait refuses it, or leaves it in the queue of that identity.
    pub(super) async fn write(
        &self,
        logical_key: &str,
        value: Option<Value>,
        expected_gen: Option<u64>,
    ) -> Result<AccountWriteResult, String> {
        if self.host.closing() {
            return Err("Node closing".to_owned());
        }
        self.check_generation(expected_gen)?;
        let (key, value) = match value {
            Some(value) => {
                let (key, value) = canonical_write(logical_key, value, now_ms())?;
                (key, Some(value))
            }
            None => (canonical_key(logical_key)?, None),
        };
        if self.host.is_vault_locked() {
            let Some(row) = self.stamped(&key, value.as_ref(), 0).await else {
                return Ok(cleared(key));
            };
            let queued = self.queue_write(&row).await?;
            if row.clear_time() > 0 {
                let saved = self.saved_clear().await;
                self.note_clear(saved.at.max(row.at), &saved.first_seen)
                    .await;
            }
            return Ok(queued);
        }
        let Some(mut id_vault) = self.host.vault() else {
            return Err("Vault is locked".to_owned());
        };
        let result = self
            .write_open(&id_vault, &key, value.as_ref(), expected_gen)
            .await;
        id_vault.zeroize();
        let mut result = result?;
        // After the clear itself is safe: a stop between the two steps leaves rows that the next
        // read removes.
        if value.is_some() && watch_clear_time(&key) > 0 && !result.skipped {
            let removed = self.read_account(None).await;
            if removed.is_ok() && result.queued {
                result.pending_count = Some(self.host.pending_count().await);
            }
        }
        Ok(result)
    }

    fn ensure_open(&self, target: &Target<'_>) -> Result<(), String> {
        if self.host.closing() {
            return Err("Node closing".to_owned());
        }
        let owner = (!self.host.is_vault_locked())
            .then(|| self.owner_key())
            .flatten();
        let Some(owner) = owner.filter(|_| self.is_open_bee(&target.bee)) else {
            return Err("Account sync unavailable while locked or suspended".to_owned());
        };
        if owner != target.id_vault.account_key {
            return Err("Account changed during the write".to_owned());
        }
        self.check_generation(target.expected_gen)
    }

    async fn write_open(
        &self,
        id_vault: &VaultIdentity,
        key: &str,
        value: Option<&Value>,
        expected_gen: Option<u64>,
    ) -> Result<AccountWriteResult, String> {
        self.open().await?;
        let (bee, account_key) = {
            let st = lock(&self.state);
            (st.bee.clone(), st.account_key.clone())
        };
        let Some(bee) = bee else {
            return Err("Account sync unavailable while locked or suspended".to_owned());
        };
        let target = Target {
            bee,
            id_vault,
            account_key,
            expected_gen,
        };
        self.ensure_open(&target)?;
        if target.bee.writable() {
            self.write_direct(&target, key, value).await
        } else {
            self.write_waiting(&target, key, value).await
        }
    }

    async fn current_version(&self, target: &Target<'_>, key: &str) -> Result<Version, String> {
        applied(&target.bee).await;
        let version = self.read_version(target, key).await?;
        self.ensure_open(target)?;
        Ok(version)
    }

    async fn write_direct(
        &self,
        target: &Target<'_>,
        key: &str,
        value: Option<&Value>,
    ) -> Result<AccountWriteResult, String> {
        let known = self.current_version(target, key).await?;
        let Some(mut row) = self.stamped(key, value, known.at).await else {
            return Ok(cleared(key.to_owned()));
        };
        if !row.replaces(known.at, known.value.as_ref()) {
            return Ok(not_newer(row.key));
        }
        if row.clear_time() > 0 {
            row = self.with_seen(row).await?;
            self.ensure_open(target)?;
        }
        match self.append_row(target, &row, known.rev + 1).await {
            Err(err) if err == NOT_DURABLE => self.queue_write(&row).await,
            result => result,
        }
    }

    /// The first write of a linked device needs another device of the account, so its row is on disk
    /// before any wait.
    async fn write_waiting(
        &self,
        target: &Target<'_>,
        key: &str,
        value: Option<&Value>,
    ) -> Result<AccountWriteResult, String> {
        if is_revoked(&target.bee).await {
            return Err(REVOKED.to_owned());
        }
        self.ensure_open(target)?;
        let Some(row) = self.stamped(key, value, 0).await else {
            return Ok(cleared(key.to_owned()));
        };
        let clears = row.clear_time() > 0;
        // A clear that is sent again keeps what it said the first time.
        let waits_already = clears && self.waiting_rows().await.iter().any(|w| w.key == key);
        let mut result = if waits_already {
            AccountWriteResult {
                key: key.to_owned(),
                queued: true,
                pending_count: Some(self.host.pending_count().await),
                ..AccountWriteResult::default()
            }
        } else {
            self.queue_write(&row).await?
        };
        if clears {
            self.add_seen().await?;
        }
        let Ok(Version { at: known_at, .. }) = self.current_version(target, key).await else {
            return Ok(result);
        };
        // Another device's clock is ahead: the row takes the later time.
        if known_at >= row.at
            && let Some(later) = self.stamped(key, value, known_at).await
            && later.at > row.at
        {
            result = self.queue_write(&later).await?;
        }
        if self.can_flush()
            && let Some(sent) = self.send_now(key).await
        {
            return Ok(sent);
        }
        Ok(result)
    }

    /// The account's answer for the waiting row of `key`, or `None` when it has none in time.
    async fn send_now(&self, key: &str) -> Option<AccountWriteResult> {
        use tokio::sync::broadcast::error::RecvError;
        let mut sent = self.sent.subscribe();
        self.schedule_flush();
        timeout(SEND_NOW, async {
            loop {
                match sent.recv().await {
                    Ok(result) if result.key == key => return Some(result),
                    Ok(_) | Err(RecvError::Lagged(_)) => {}
                    Err(RecvError::Closed) => return None,
                }
            }
        })
        .await
        .ok()
        .flatten()
    }

    /// `canFlush`: a waiting row can be written now.
    fn can_flush(&self) -> bool {
        let reachable = {
            let st = lock(&self.state);
            st.bee
                .as_ref()
                .is_some_and(|bee| bee.writable() || !st.auth_peers.is_empty())
        };
        reachable && !self.host.closing() && !self.host.is_vault_locked()
    }

    /// `scheduleFlush`: sends the waiting rows in the background when the account can take them.
    pub(super) fn schedule_flush(&self) {
        if !self.can_flush() {
            return;
        }
        let Some(acc) = self.weak.upgrade() else {
            return;
        };
        {
            let mut flush = lock(&self.flush);
            if *flush != Flush::Idle {
                *flush = Flush::Again;
                return;
            }
            *flush = Flush::Running;
        }
        tokio::spawn(async move {
            loop {
                let changes = acc.queue_changes.load(Ordering::Acquire);
                let progress = acc.flush_pending().await;
                let again = acc.can_flush()
                    && (progress || acc.queue_changes.load(Ordering::Acquire) != changes);
                let mut flush = lock(&acc.flush);
                if *flush != Flush::Again || !again {
                    *flush = Flush::Idle;
                    break;
                }
                *flush = Flush::Running;
            }
        });
    }

    /// Sends the waiting rows; each leaves the queue once the account holds it. A close or a
    /// replaced identity stops it, so the next row does not go to another account. True when a row
    /// was sent.
    async fn flush_pending(&self) -> bool {
        let owner = self.owner_key();
        if owner.is_none() || self.waiting_rows().await.is_empty() {
            return false;
        }
        let prepared = async {
            self.add_seen().await?;
            self.catch_up().await?;
            self.read_account(None).await
        };
        // The rows go on waiting until the account log is here.
        let Ok((_, waiting)) = prepared.await else {
            return false;
        };
        let mut lines = Vec::new();
        for row in waiting.rows {
            if !self.can_flush() || self.owner_key() != owner {
                break;
            }
            match self.replay(&row).await {
                Ok(result) => {
                    lines.push(row.line);
                    // No receiver: nobody waits for this answer.
                    drop(self.sent.send(result));
                }
                // The row stays, once and in its place. No later row can pass what stopped this one.
                Err(err) if err == NOT_DURABLE || err == REVOKED => break,
                Err(_) => {}
            }
        }
        let progress = !lines.is_empty();
        if progress {
            self.host.clear_sealed_pending(lines).await;
            self.host.update();
        }
        progress
    }
}
