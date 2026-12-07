//! Replays `fixtures/similar-reference.json`: the app's similar-titles engine, run against a
//! scripted set of Cinemeta, Wikidata and TMDB answers. The Rust engine gets the same answers.
//! It must send the same requests and return the same pages.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use peartube_native::external::http_client::HttpJsonResponse;
use peartube_native::external::similar::{Gate, JsonFetch, SimilarEngine, SimilarQuery};
use serde_json::{Map, Value, json};

const LIMIT: Duration = Duration::from_secs(30);

type Requests = Arc<Mutex<Vec<Value>>>;

fn reference() -> Value {
    serde_json::from_str(include_str!("../fixtures/similar-reference.json"))
        .expect("the reference is JSON")
}

/// Answers every request from the reference and keeps a record of it. A URL that the app never
/// asked for is a failed request, and the request lists then differ.
fn scripted_fetch(responses: Arc<HashMap<String, Value>>, requests: Requests) -> JsonFetch {
    Arc::new(
        move |url: String, timeout_ms: u64, headers: Vec<(String, String)>| {
            let responses = Arc::clone(&responses);
            let requests = Arc::clone(&requests);
            async move {
                let headers: Map<String, Value> = headers
                    .into_iter()
                    .map(|(name, value)| (name, Value::String(value)))
                    .collect();
                requests.lock().expect("requests lock").push(
                    json!({ "url": url.as_str(), "timeoutMs": timeout_ms, "headers": headers }),
                );
                // One scheduler turn per answer, like the one event-loop turn of the reference:
                // the film series lookup runs beside the other requests.
                tokio::task::yield_now().await;
                let answer = responses.get(&url)?;
                let status = answer["status"]
                    .as_u64()
                    .and_then(|status| u16::try_from(status).ok())
                    .expect("a scripted status");
                Some(HttpJsonResponse {
                    status,
                    headers: Vec::new(),
                    url,
                    body: String::new(),
                    data: answer.get("data").filter(|data| !data.is_null()).cloned(),
                })
            }
            .boxed()
        },
    )
}

/// The engine's items carry the library marks of a catalog item. The app adds them in a later
/// step, outside the engine.
fn without_library_marks(mut page: Value) -> Value {
    for item in page["items"].as_array_mut().into_iter().flatten() {
        if let Some(item) = item.as_object_mut() {
            for key in ["inLibrary", "savedLocally", "libraryCopies"] {
                item.remove(key);
            }
        }
    }
    page
}

fn request_key(request: &Value) -> (String, u64) {
    (
        request["url"].as_str().unwrap_or_default().to_owned(),
        request["timeoutMs"].as_u64().unwrap_or_default(),
    )
}

#[tokio::test]
async fn engine_matches_the_app_on_scripted_answers() {
    let reference = reference();
    let responses: Arc<HashMap<String, Value>> = Arc::new(
        reference["responses"]
            .as_object()
            .expect("responses")
            .iter()
            .map(|(url, answer)| (url.clone(), answer.clone()))
            .collect(),
    );
    let cases = reference["cases"].as_array().expect("cases");
    assert!(cases.len() >= 7, "the reference lost cases");

    for case in cases {
        let name = case["name"].as_str().expect("case name");
        let requests = Requests::default();
        let gate: Gate = Arc::new(|| false);
        let engine = SimilarEngine::new(
            gate,
            scripted_fetch(Arc::clone(&responses), Arc::clone(&requests)),
        );
        let cinemeta_url = case["cinemetaUrl"].as_str().expect("cinemetaUrl");
        let tmdb_key = case["tmdbKey"].as_str().expect("tmdbKey");

        for call in case["calls"].as_array().expect("calls") {
            let id = call["id"].as_str().expect("id");
            let query = SimilarQuery::new(
                call["type"].as_str().expect("type"),
                call["skip"].as_f64().expect("skip"),
                call["limit"].as_f64().expect("limit"),
            );
            let got =
                tokio::time::timeout(LIMIT, engine.similar(id, query, cinemeta_url, tmdb_key))
                    .await
                    .unwrap_or_else(|_| panic!("{name}: {id:?} took too long"));
            match got {
                Ok(page) => {
                    let page = serde_json::to_value(&page).expect("the page is JSON");
                    assert_eq!(
                        without_library_marks(page),
                        call["out"],
                        "{name}: page of {id:?}"
                    );
                }
                Err(err) => assert_eq!(
                    json!({ "status": err.status, "message": err.message }),
                    call["error"],
                    "{name}: error of {id:?}"
                ),
            }
        }

        let mut sent = std::mem::take(&mut *requests.lock().expect("requests lock"));
        sent.sort_by_key(request_key);
        assert_eq!(Value::Array(sent), case["requests"], "{name}: requests");
    }
}

/// With clearnet metadata off the engine answers at once and sends nothing. The same holds when
/// the user turns it off while a list is built: the work is dropped and not cached.
#[tokio::test]
async fn engine_sends_nothing_when_clearnet_metadata_is_off() {
    let reference = reference();
    let responses: Arc<HashMap<String, Value>> = Arc::new(
        reference["responses"]
            .as_object()
            .expect("responses")
            .iter()
            .map(|(url, answer)| (url.clone(), answer.clone()))
            .collect(),
    );
    let p2p_only = json!({
        "items": [],
        "source": "p2p-only",
        "note": "Clearnet metadata disabled",
        "total": 0,
        "hasMore": false
    });
    let query = SimilarQuery::new("movie", 0.0, 24.0);

    let requests = Requests::default();
    let blocked: Gate = Arc::new(|| true);
    let engine = SimilarEngine::new(
        blocked,
        scripted_fetch(Arc::clone(&responses), Arc::clone(&requests)),
    );
    let page = tokio::time::timeout(
        LIMIT,
        engine.similar("tt1000001", query, "https://cinemeta.test", ""),
    )
    .await
    .expect("a blocked request answers at once")
    .expect("a blocked request is no error");
    assert_eq!(serde_json::to_value(&page).expect("page"), p2p_only);
    assert!(requests.lock().expect("requests lock").is_empty());

    // The gate closes after the first request went out.
    let requests = Requests::default();
    let seen = Arc::clone(&requests);
    let closing: Gate = Arc::new(move || !seen.lock().expect("requests lock").is_empty());
    let engine = SimilarEngine::new(
        closing,
        scripted_fetch(Arc::clone(&responses), Arc::clone(&requests)),
    );
    let page = tokio::time::timeout(
        LIMIT,
        engine.similar("tt1000001", query, "https://cinemeta.test", ""),
    )
    .await
    .expect("the request ends")
    .expect("a closed gate is no error");
    assert_eq!(serde_json::to_value(&page).expect("page"), p2p_only);
    let sent = requests.lock().expect("requests lock").len();
    assert!(
        sent <= 2,
        "only the requests that left before the gate closed: {sent}"
    );
}
