//! `src/node/core-holds.js`: purges that peers cannot race.
//!
//! A peer that asks for a core by discovery key while this node purges it would open a second
//! session on the half-deleted storage. Each purge of a core that peers can request runs under a
//! [`CoreHold`]: from the moment it is taken, new weak opens of that core are refused, and the
//! hold is ready only once the weak opens already in flight have finished. Those then share the
//! core the purge closes, and [`CoreHolds::open_unheld`] tells their caller to close them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn add(map: &mut HashMap<[u8; 32], usize>, disc: [u8; 32]) {
    *map.entry(disc).or_default() += 1;
}

fn sub(map: &mut HashMap<[u8; 32], usize>, disc: &[u8; 32]) {
    if let Some(count) = map.get_mut(disc) {
        *count -= 1;
        if *count == 0 {
            map.remove(disc);
        }
    }
}

#[derive(Default)]
struct Counts {
    /// Discovery key -> holds taken.
    held: HashMap<[u8; 32], usize>,
    /// Discovery key -> weak opens in flight.
    opening: HashMap<[u8; 32], usize>,
}

/// `createCoreHolds()`.
#[derive(Default)]
pub(super) struct CoreHolds {
    counts: Mutex<Counts>,
    /// Woken each time a weak open finishes.
    opened: Notify,
}

/// One weak open in flight; dropping it (the open finished or was cancelled) wakes the holds
/// that wait for it.
struct Opening<'a> {
    holds: &'a CoreHolds,
    disc: [u8; 32],
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        sub(&mut lock(&self.holds.counts).opening, &self.disc);
        self.holds.opened.notify_waiters();
    }
}

/// A purge's hold on one core (`withCoreHeld`): weak opens of the core are refused until it is
/// dropped.
#[must_use = "the core is held only while the hold lives"]
pub struct CoreHold {
    holds: Arc<CoreHolds>,
    disc: [u8; 32],
}

impl Drop for CoreHold {
    fn drop(&mut self) {
        sub(&mut lock(&self.holds.counts).held, &self.disc);
    }
}

impl CoreHolds {
    pub(super) fn is_held(&self, disc: &[u8; 32]) -> bool {
        lock(&self.counts).held.contains_key(disc)
    }

    /// `openUnheld`: runs one weak open of `disc` and returns its result with whether no hold
    /// was taken on the core while it ran. A held core must not get a new session.
    pub(super) async fn open_unheld<T>(
        &self,
        disc: [u8; 32],
        open: impl Future<Output = T>,
    ) -> (T, bool) {
        add(&mut lock(&self.counts).opening, disc);
        let opening = Opening { holds: self, disc };
        let result = open.await;
        let unheld = !self.is_held(&disc);
        drop(opening);
        (result, unheld)
    }

    /// `withCoreHeld`: the hold refuses new weak opens from this call on; the returned future
    /// resolves once the opens already in flight have finished.
    pub(super) fn hold(
        self: &Arc<Self>,
        disc: [u8; 32],
    ) -> impl Future<Output = CoreHold> + Send + 'static {
        add(&mut lock(&self.counts).held, disc);
        let hold = CoreHold {
            holds: self.clone(),
            disc,
        };
        async move {
            loop {
                let notified = hold.holds.opened.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !lock(&hold.holds.counts).opening.contains_key(&hold.disc) {
                    break;
                }
                notified.await;
            }
            hold
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const DISC: [u8; 32] = [7; 32];

    /// A hold taken while a weak open runs waits for that open, and the open learns that the
    /// core is held, so its caller closes the session instead of serving it.
    #[tokio::test]
    async fn a_hold_waits_for_an_open_in_flight_and_the_open_sees_it() {
        let holds = Arc::new(CoreHolds::default());
        let (finish, finished) = tokio::sync::oneshot::channel::<()>();
        let open = {
            let holds = holds.clone();
            tokio::spawn(async move {
                holds
                    .open_unheld(DISC, async {
                        finished.await.expect("the test sends finish");
                    })
                    .await
                    .1
            })
        };
        tokio::task::yield_now().await;
        let hold = holds.hold(DISC);
        assert!(holds.is_held(&DISC), "the hold refuses opens at once");
        let mut hold = Box::pin(hold);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut hold)
                .await
                .is_err(),
            "the hold waits for the open in flight"
        );
        finish.send(()).expect("the open still waits for finish");
        let unheld = open.await.expect("open task");
        assert!(!unheld, "an open that finished under a hold must not serve");
        let held = hold.await;
        drop(held);
        assert!(!holds.is_held(&DISC), "dropping the hold releases the core");
    }

    /// Holds count: the core stays held until the last one is dropped, and an open of another
    /// core is not held up.
    #[tokio::test]
    async fn holds_nest_and_stay_per_core() {
        let holds = Arc::new(CoreHolds::default());
        let first = holds.hold(DISC).await;
        let second = holds.hold(DISC).await;
        drop(first);
        assert!(holds.is_held(&DISC));
        let ((), unheld) = holds.open_unheld([8; 32], async {}).await;
        assert!(unheld);
        drop(second);
        assert!(!holds.is_held(&DISC));
    }
}
