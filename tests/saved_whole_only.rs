//! A title counts as saved here only when this node holds the whole file (app `test/saved-whole-only.test.js`).
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions};
use peartube_native::node::core::{NodeSource, create_node};
use serde_json::json;

#[tokio::test]
async fn an_owned_copy_that_ends_before_the_file_does_is_not_saved_here()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let node = create_node(json!({
        "storage": dir.path(), "bootstrap": [], "worklet": true, "streamServer": false
    }))
    .await?;
    let meta: PutMeta =
        serde_json::from_value(json!({ "id": "imdb:tt0111161", "title": "Whole" }))?;
    let op = node
        .put(meta, NodeSource::bytes(vec![7; 256 * 1024]))
        .await?;
    let whole = serde_json::to_value(op)?;
    node.append(whole.clone()).await?;

    let mut cut = whole.clone();
    cut["id"] = json!("imdb:tt0068646");
    cut["title"] = json!("Cut short");
    cut["sha256"] = json!("a".repeat(64));
    let doubled = |value: &serde_json::Value| json!(value.as_u64().map(|n| n * 2));
    cut["size"] = doubled(&whole["size"]);
    for field in ["blockLength", "byteLength"] {
        cut["blob"][field] = doubled(&whole["blob"][field]);
    }
    node.append(cut).await?;

    let rows = node.search(None, SearchOptions::default()).await?;
    let row = |id: &str| rows.iter().find(|row| row.id == id).ok_or("row missing");
    let whole = row("imdb:tt0111161")?;
    assert!(whole.local, "control: the whole copy is saved");
    assert_eq!(whole.cached_bytes, whole.size);
    let cut = row("imdb:tt0068646")?;
    assert!(!cut.local, "the cut-short copy is listed as saved");
    assert!(
        cut.cached_bytes < cut.size,
        "{} of {} bytes",
        cut.cached_bytes,
        cut.size
    );
    node.close().await?;
    Ok(())
}
