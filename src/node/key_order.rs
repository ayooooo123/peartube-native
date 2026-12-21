//! Calls on one key, one after another in request order: a follow and an unfollow of a channel,
//! or an add and a removal of a metadata channel. A follow sent while an unfollow cleans up starts
//! once that cleanup ended, or the cleanup's topic leave and unregistering undo it; an unfollow
//! sent after that follow starts once the follow ended, or it finds nothing to remove and the
//! follow then subscribes the channel the user unfollowed last.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

type Queue = Arc<tokio::sync::Mutex<()>>;

/// The queue of the calls on each key with one in flight.
#[derive(Default)]
pub struct KeyOrder(Mutex<HashMap<String, Queue>>);

impl KeyOrder {
    /// Waits for the calls on `key` that took their place before this one. The place is taken
    /// at the first poll (tokio's lock serves its waiters first come, first served), so a caller
    /// awaits this before anything else: the backend polls each call once before the next one
    /// arrives, which makes the order of first polls the request order.
    pub async fn turn(&self, key: &str) -> KeyTurn<'_> {
        let queue = Arc::clone(self.queues().entry(key.to_owned()).or_default());
        let held = queue.lock_owned().await;
        KeyTurn {
            order: self,
            key: key.to_owned(),
            held: Some(held),
        }
    }

    fn queues(&self) -> MutexGuard<'_, HashMap<String, Queue>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A call's turn on its key. Dropped as the call ends, or as the call is dropped (a shutdown
/// answers a call beside the loop and drops it), it lets the next call on the key start.
pub struct KeyTurn<'a> {
    order: &'a KeyOrder,
    key: String,
    held: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for KeyTurn<'_> {
    fn drop(&mut self) {
        // Under the map's lock, so no call takes the queue between the release and the check.
        let mut queues = self.order.queues();
        drop(self.held.take());
        if queues
            .get(&self.key)
            .is_some_and(|queue| Arc::strong_count(queue) == 1)
        {
            queues.remove(&self.key);
        }
    }
}
