//! The relay's view of its public swarm, sampled once for each heartbeat: whether the DHT reaches
//! this node, how many nodes it knows, when its topics last announced and how many connections
//! opened since the heartbeat before. A relay once announced for 6.8 days with no public peer and
//! printed nothing that said so. This only reports; it starts, stops and redials nothing.

use peeroxide_dht::hyperdht_messages::{
    FIREWALL_CONSISTENT, FIREWALL_OPEN, FIREWALL_RANDOM, FIREWALL_UNKNOWN,
};
use serde_json::{Value, json};

/// Heartbeats in a row with announced topics and no public peer before `publicDeafSince` is set.
pub const DEAF_AFTER_HEARTBEATS: u32 = 3;
/// The heartbeat line names at most this many topics, those that announced longest ago first.
const LISTED_TOPICS: usize = 16;

/// A topic the swarm announces, with the times (ms) of its last accepted and last failed announce.
pub struct Topic {
    pub key: [u8; 32],
    pub last_ok: Option<u64>,
    pub last_failed: Option<u64>,
}

/// What one heartbeat reads from the swarm and its DHT. The three counters only grow.
pub struct Observation {
    pub at: u64,
    pub public_peers: u64,
    pub topics: Vec<Topic>,
    pub dials_attempted: u64,
    pub dials_succeeded: u64,
    pub inbound_connections: u64,
    /// dht-rpc `!dht.firewalled`: other nodes reach this node's socket. `None`: the DHT is closed.
    pub reachable: Option<bool>,
    pub firewall: Option<u64>,
    pub routing_table_size: Option<usize>,
    pub relay_nodes: usize,
    pub bootstrap_nodes: usize,
}

/// The state kept between heartbeats: the counters of the heartbeat before, and how long the
/// relay has announced with no public peer.
#[derive(Default)]
pub struct HealthTracker {
    dials_attempted: u64,
    dials_succeeded: u64,
    inbound_connections: u64,
    deaf_heartbeats: u32,
    deaf_since: Option<u64>,
}

/// How far a counter grew since the heartbeat before.
fn grown(now: u64, before: &mut u64) -> u64 {
    now.saturating_sub(std::mem::replace(before, now))
}

impl HealthTracker {
    /// The `dht` object of the heartbeat line. Its `topics` are for the log only: `/v1/status`
    /// answers anyone who reaches the API and must not list what this relay announces.
    pub fn observe(&mut self, mut seen: Observation) -> Value {
        seen.topics.sort_by_key(|topic| (topic.last_ok, topic.key));
        // A relay that announces is deaf from the first heartbeat that counts no public peer.
        if seen.public_peers == 0 && !seen.topics.is_empty() {
            self.deaf_heartbeats = self.deaf_heartbeats.saturating_add(1);
            self.deaf_since.get_or_insert(seen.at);
        } else {
            self.deaf_heartbeats = 0;
            self.deaf_since = None;
        }
        let announced = || seen.topics.iter().filter_map(|topic| topic.last_ok);
        json!({
            "at": seen.at,
            "reachable": seen.reachable,
            "firewall": seen.firewall.map(|firewall| match firewall {
                FIREWALL_OPEN => "open",
                FIREWALL_CONSISTENT => "consistent",
                FIREWALL_RANDOM => "random",
                FIREWALL_UNKNOWN => "unknown",
                _ => "other",
            }),
            "routingTableSize": seen.routing_table_size,
            "relayNodes": seen.relay_nodes,
            "bootstrapNodes": seen.bootstrap_nodes,
            "announcedTopics": seen.topics.len(),
            "topicsNeverAnnounced": seen.topics.len() - announced().count(),
            "lastAnnounceAt": announced().max(),
            "stalestAnnounceAt": announced().min(),
            "lastAnnounceFailedAt": seen.topics.iter().filter_map(|topic| topic.last_failed).max(),
            "publicPeers": seen.public_peers,
            "connections": {
                "dialed": grown(seen.dials_attempted, &mut self.dials_attempted),
                "connected": grown(seen.dials_succeeded, &mut self.dials_succeeded),
                "inbound": grown(seen.inbound_connections, &mut self.inbound_connections),
            },
            "publicDeafSince": self
                .deaf_since
                .filter(|_| self.deaf_heartbeats >= DEAF_AFTER_HEARTBEATS),
            "topics": seen
                .topics
                .iter()
                .take(LISTED_TOPICS)
                .map(|topic| json!({
                    "topic": topic.key.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
                    "lastAnnounceAt": topic.last_ok,
                    "lastAnnounceFailedAt": topic.last_failed,
                }))
                .collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(at: u64, public_peers: u64, topics: Vec<Topic>) -> Observation {
        Observation {
            at,
            public_peers,
            topics,
            dials_attempted: 0,
            dials_succeeded: 0,
            inbound_connections: 0,
            reachable: Some(true),
            firewall: Some(FIREWALL_OPEN),
            routing_table_size: Some(20),
            relay_nodes: 3,
            bootstrap_nodes: 4,
        }
    }

    fn topic(key: u8, last_ok: Option<u64>, last_failed: Option<u64>) -> Topic {
        Topic {
            key: [key; 32],
            last_ok,
            last_failed,
        }
    }

    /// `publicDeafSince` is the first of `DEAF_AFTER_HEARTBEATS` heartbeats in a row with no
    /// public peer, and only a relay that announces can be deaf.
    #[test]
    fn deaf_sets_after_the_heartbeats_in_a_row_and_clears_on_a_public_peer() {
        let mut tracker = HealthTracker::default();
        let mut beat = |at, peers, announcing: bool| {
            let topics = announcing.then(|| topic(7, Some(at), None));
            tracker.observe(seen(at, peers, topics.into_iter().collect()))["publicDeafSince"]
                .clone()
        };
        assert_eq!(beat(1_000, 0, false), Value::Null, "nothing is announced");
        assert_eq!(beat(2_000, 0, true), Value::Null);
        assert_eq!(beat(3_000, 0, true), Value::Null);
        assert_eq!(beat(4_000, 0, true), json!(2_000));
        assert_eq!(beat(5_000, 0, true), json!(2_000));
        assert_eq!(beat(6_000, 1, true), Value::Null, "a public peer clears it");
        // A new silence starts its own count: two heartbeats are not enough again.
        assert_eq!(beat(7_000, 0, true), Value::Null);
        assert_eq!(beat(8_000, 0, true), Value::Null);
        assert_eq!(beat(9_000, 0, true), json!(7_000));
    }

    /// The counters are what happened since the heartbeat before, and the announce times name
    /// the newest and the stalest topic.
    #[test]
    fn a_heartbeat_counts_its_own_interval_and_lists_the_stalest_topic_first() {
        let mut tracker = HealthTracker::default();
        let mut first = seen(1_000, 2, Vec::new());
        (first.dials_attempted, first.dials_succeeded) = (5, 2);
        first.inbound_connections = 1;
        assert_eq!(
            tracker.observe(first)["connections"],
            json!({ "dialed": 5, "connected": 2, "inbound": 1 })
        );
        let topics = vec![
            topic(1, Some(900), None),
            topic(2, Some(400), Some(700)),
            topic(3, None, Some(800)),
        ];
        let mut second = seen(2_000, 2, topics);
        (second.dials_attempted, second.dials_succeeded) = (6, 2);
        second.inbound_connections = 4;
        let dht = tracker.observe(second);
        assert_eq!(
            dht["connections"],
            json!({ "dialed": 1, "connected": 0, "inbound": 3 })
        );
        assert_eq!(dht["announcedTopics"], 3);
        assert_eq!(dht["topicsNeverAnnounced"], 1);
        assert_eq!(dht["lastAnnounceAt"], 900);
        assert_eq!(dht["stalestAnnounceAt"], 400);
        assert_eq!(dht["lastAnnounceFailedAt"], 800);
        assert_eq!(dht["topics"][0]["topic"], "03".repeat(32));
        assert_eq!(dht["topics"][0]["lastAnnounceAt"], Value::Null);
        assert_eq!(dht["topics"][1]["topic"], "02".repeat(32));
    }
}
