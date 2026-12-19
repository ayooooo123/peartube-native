//! The writer order across a change dropped before its turn came.

use std::time::Duration;

use futures_util::FutureExt;

use super::WriterOrder;

/// A revoke runs, a grant queued behind it is dropped (its client went away), and a rename
/// queued after the grant still waits for the revoke: started beside it, the rename reads the role
/// the revoke is taking away and grants it back. The grant is dropped once while it waits and
/// once before it ever waited, the two ways a request leaves the queue.
#[tokio::test]
async fn a_change_dropped_before_its_turn_keeps_the_next_one_waiting() {
    for waited in [true, false] {
        let order = WriterOrder::default();
        let mut revoke = order.turn();
        assert!(
            revoke.ready().now_or_never().is_some(),
            "the first change starts at once"
        );
        let mut grant = order.turn();
        let mut rename = order.turn();
        if waited {
            assert!(grant.ready().now_or_never().is_none());
        }
        drop(grant);
        assert!(
            rename.ready().now_or_never().is_none(),
            "the rename started while the revoke still ran (the grant had waited: {waited})"
        );
        drop(revoke);
        tokio::time::timeout(Duration::from_secs(5), rename.ready())
            .await
            .expect("the rename starts once the revoke ended");
    }
}
