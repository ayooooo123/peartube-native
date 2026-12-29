//! Play from the relays of the global search (`src/search.rs`), for one press of Play. App
//! `src/external/peer-play.js`.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::time::{Instant, sleep};

use super::{ExternalNode, PlayResponse};
use crate::node::api::OpenUri;
use crate::search::PlaySearch;

/// How long Play waits for a late relay once nothing else plays the title.
const LATE: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(50);
const LIMIT: usize = 24;

pub(super) struct PeerPlay {
    node: Arc<dyn ExternalNode>,
    id: String,
    search: Option<PlaySearch>,
    /// When `late` looks for new relays: once the search ended, or later if the caller moves it.
    pub(super) look_at: Instant,
}

impl PeerPlay {
    /// The search, and what it plays. A prewarm (`background`) has no search to go on with.
    pub(super) async fn first(
        node: Arc<dyn ExternalNode>,
        id: &str,
        title: &str,
        background: bool,
    ) -> (Option<PlayResponse>, Self) {
        let found = if background {
            let rows = node.search_global(title, Some(id), LIMIT, true).await;
            rows.map(|rows| (rows, None))
        } else {
            node.search_for_play(title, id, LIMIT).await
        };
        let (rows, search) = found.unwrap_or_default();
        let peers = Self {
            node,
            id: id.to_owned(),
            search,
            look_at: Instant::now(),
        };
        (peers.play(&rows).await, peers)
    }

    /// Goes on with the search of `first`: it still takes late answers and asks each relay that
    /// connects. This only reads it, and looks once more at `look_at`, `LATE` before it gives up.
    /// A newer search, a suspend and a close end the wait; so does a caller that has `gone`.
    pub(super) async fn late(
        mut self,
        gone: &(dyn Fn() -> bool + Send + Sync),
    ) -> Option<PlayResponse> {
        let mut search = self.search.take()?;
        let look_at = self.look_at.max(Instant::now());
        let until = look_at + LATE;
        loop {
            let rows = search.rows().filter(|_| !gone())?;
            if self.exact(&rows).is_some() || Instant::now() >= until {
                drop(search);
                return self.play(&rows).await;
            }
            search.ask_more();
            if Instant::now() >= look_at {
                search.look_again();
            }
            sleep(POLL).await;
        }
    }

    /// The watch link of the first row for this very title.
    fn exact<'a>(&self, rows: &'a [Value]) -> Option<&'a str> {
        rows.iter()
            .filter(|row| row["id"] == self.id.as_str())
            .find_map(|row| row["magnetUrl"].as_str().filter(|link| !link.is_empty()))
    }

    async fn play(&self, rows: &[Value]) -> Option<PlayResponse> {
        let link = self.exact(rows)?;
        let OpenUri::Watch { entry } = self.node.open_uri(link, false).await.ok()? else {
            return None;
        };
        let stream_url = entry.stream_url.clone();
        Some(PlayResponse::PearTube {
            mode: "peartube".to_owned(),
            kind: "peartube".to_owned(),
            source: "global".to_owned(),
            entry,
            stream_url,
            can_save_to_peartube: false,
            can_save: false,
            candidates: Vec::new(),
            prewarmed: None,
        })
    }
}
