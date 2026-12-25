//! Every case in `fixtures/account-sync-reference.json` must match the app's own output: the
//! canonical form of an account key and of the value written under it, the grouped state of
//! `accountState`, and the plan of `accountMergePlan`.

use peartube_native::account_sync::{
    DecryptedRecord, account_merge_plan, canonicalize_account_key, canonicalize_account_write,
    group_account_records, locale_compare,
};
use serde_json::{Map, Value, json};

const FIXTURES: &str = include_str!("../fixtures/account-sync-reference.json");

fn cases(key: &str) -> Vec<Value> {
    let fixtures: Value =
        serde_json::from_str(FIXTURES).expect("fixtures/account-sync-reference.json");
    fixtures[key]
        .as_array()
        .unwrap_or_else(|| panic!("{key} cases"))
        .clone()
}

/// Compares serialized form, so field order is part of the fixture.
fn same_json(actual: &Value, expected: &Value, context: &str) {
    assert_eq!(
        serde_json::to_string(actual).expect("json"),
        serde_json::to_string(expected).expect("json"),
        "{context}"
    );
}

#[test]
fn account_keys_match() {
    let cases = cases("keys");
    assert!(cases.len() >= 40, "expected 40+ key cases");
    for case in &cases {
        let actual = match canonicalize_account_key(&case["input"]) {
            Ok(key) => json!({ "input": case["input"], "key": key }),
            Err(error) => json!({ "input": case["input"], "error": error.to_string() }),
        };
        same_json(&actual, case, &format!("key {}", case["input"]));
    }
}

#[test]
fn account_writes_match() {
    let cases = cases("writes");
    assert!(cases.len() >= 30, "expected 30+ write cases");
    for case in &cases {
        let key = case["key"].as_str().expect("key");
        let now = case["now"].as_f64().expect("now");
        let context = format!("write {key} {}", case["value"]);
        match canonicalize_account_write(key, Some(&case["value"]), now) {
            Ok((key, value)) => same_json(
                &json!({ "key": key, "value": value }),
                &case["out"],
                &context,
            ),
            Err(error) => assert_eq!(
                Some(error.to_string().as_str()),
                case["error"].as_str(),
                "{context}"
            ),
        }
    }
}

/// The Rust state leaves out `externalConfig`, `devices` and `tombstones` when they are empty; the
/// app always writes them.
fn with_empty_groups(mut state: Value) -> Value {
    let fields = state.as_object_mut().expect("state");
    fields.entry("externalConfig").or_insert(Value::Null);
    fields.entry("devices").or_insert_with(|| json!({}));
    fields.entry("tombstones").or_insert_with(|| json!({}));
    state
}

#[test]
fn grouped_account_state_matches() {
    let cases = cases("groups");
    assert_eq!(cases.len(), 2);
    for case in &cases {
        let records = case["records"]
            .as_array()
            .expect("records")
            .iter()
            .map(|record| DecryptedRecord {
                key: record[0].as_str().expect("key").to_owned(),
                value: record[1]["value"].clone(),
                rev: record[1]["rev"].as_u64().expect("rev"),
                ts: record[1]["ts"].as_u64().expect("ts"),
                writer: record[1]["writer"].as_str().expect("writer").to_owned(),
            });
        let tombstones: Map<String, Value> = case["tombstones"]
            .as_array()
            .expect("tombstones")
            .iter()
            .map(|tomb| (tomb[0].as_str().expect("key").to_owned(), tomb[1].clone()))
            .collect();
        let state = serde_json::to_value(group_account_records(records, tombstones)).expect("json");
        // The fields of the state are compared by name: the Rust reply orders them its own way.
        assert_eq!(with_empty_groups(state), case["state"]);
    }
}

#[test]
fn account_merge_plans_match() {
    let cases = cases("plans");
    assert!(cases.len() >= 30, "expected 30+ plan cases");
    for case in &cases {
        let plan = account_merge_plan(&case["local"], &case["remote"]);
        same_json(&plan, &case["plan"], case["name"].as_str().expect("name"));
    }
}

#[test]
fn text_sorts_as_the_app_sorts_it() {
    let fixtures: Value = serde_json::from_str(FIXTURES).expect("fixtures");
    let text = |list: &Value| -> Vec<String> {
        serde_json::from_value(list.clone()).expect("a list of text")
    };
    let mut sorted = text(&fixtures["collation"]["unsorted"]);
    sorted.sort_by(|a, b| locale_compare(a, b));
    assert_eq!(sorted, text(&fixtures["collation"]["sorted"]));
}
