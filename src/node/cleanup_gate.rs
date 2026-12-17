//! Cleanups in flight, by key: a removal holds its key's gate until its cleanup ended, and a new
//! record of the key waits for it, or the old cleanup's topic leave and unregistering undo it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

/// The gate a new record of a key waits for.
pub type Gate = Arc<tokio::sync::Mutex<()>>;

/// The gates of the cleanups in flight, by key.
#[derive(Default)]
pub struct CleanupGates(Mutex<HashMap<String, Gate>>);

impl CleanupGates {
    /// Starts the cleanup of `key`. Called under the lock that takes the key's record, so a new
    /// record that finds no old one finds the gate.
    pub fn begin(&self, key: &str) -> Cleanup<'_> {
        let gate = Gate::default();
        let held = gate
            .clone()
            .try_lock_owned()
            .expect("a new gate has no holder");
        self.gates().insert(key.to_owned(), gate.clone());
        Cleanup {
            gates: self,
            key: key.to_owned(),
            gate,
            _held: held,
        }
    }

    /// The gate of `key`'s cleanup in flight. Called under the lock that holds the records.
    pub fn pending(&self, key: &str) -> Option<Gate> {
        self.gates().get(key).cloned()
    }

    fn gates(&self) -> MutexGuard<'_, HashMap<String, Gate>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Waits for the cleanup that `gate` belongs to.
pub async fn ended(gate: Gate) {
    drop(gate.lock().await);
}

/// A cleanup in flight. Dropped as it ends, or as its call is dropped (a shutdown answers a call
/// beside the loop and drops it), it takes its gate out of the map before it lets the waiters go.
pub struct Cleanup<'a> {
    gates: &'a CleanupGates,
    key: String,
    gate: Gate,
    _held: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let mut gates = self.gates.gates();
        if gates
            .get(&self.key)
            .is_some_and(|gate| Arc::ptr_eq(gate, &self.gate))
        {
            gates.remove(&self.key);
        }
    }
}
