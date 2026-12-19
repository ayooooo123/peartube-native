//! Every case in `fixtures/account-merge-reference.json` must match the app's own output: the account records
//! grouped (Liked Songs and followed artists), then the merge plan of a device's snapshot against them. Compares
//! serialized form, so field order is part of the fixture.

use peartube_native::account_merge::account_merge_plan;
use peartube_native::node::account::group_account_records;
use serde_json::{Map, Value};

const FIXTURES: &str = include_str!("../fixtures/account-merge-reference.json");

fn json(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).expect("json")
}

#[test]
fn account_merge_plans_match_the_app() {
    let fixtures: Value =
        serde_json::from_str(FIXTURES).expect("fixtures/account-merge-reference.json");
    let cases = fixtures["cases"].as_array().expect("cases");
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().expect("name");
        let records = case["records"]
            .as_object()
            .expect("records")
            .iter()
            .map(|(key, rec)| {
                (
                    key.clone(),
                    rec["value"].clone(),
                    rec["rev"].as_u64().expect("rev"),
                    rec["ts"].as_u64().expect("ts"),
                    rec["writer"].as_str().expect("writer").to_owned(),
                )
            })
            .collect();
        let tombstones: Map<String, Value> =
            case["tombstones"].as_object().expect("tombstones").clone();
        let state = group_account_records(records, tombstones);
        assert_eq!(
            json(&state.liked_songs),
            json(&case["state"]["likedSongs"]),
            "{name}: likedSongs"
        );
        assert_eq!(
            json(&state.followed_artists),
            json(&case["state"]["followedArtists"]),
            "{name}: followedArtists"
        );
        let plan = account_merge_plan(&case["local"], &state);
        assert_eq!(json(&plan), json(&case["plan"]), "{name}: plan");
    }
}
