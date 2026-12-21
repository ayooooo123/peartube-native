use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions};
use peartube_native::node::core::{NodeSource, create_node};
use serde_json::{Value, json};

fn blob() -> NodeSource {
    NodeSource::bytes(vec![7; 4096])
}

#[tokio::test]
async fn catalog_fixture_writer() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut options = json!({
        "storage": dir.path(), "fixture": true, "worklet": true, "streamServer": false
    });
    let Err(error) = create_node(options.clone()).await else {
        return Err("fixture opened without a test swarm".into());
    };
    assert_eq!(error.to_string(), "A fixture node needs a test swarm");

    options["bootstrap"] = json!([]);
    let node = create_node(options).await?;
    let meta =
        |id: &str| serde_json::from_value::<PutMeta>(json!({ "id": id, "title": "Pin Test Film" }));
    node.publish(meta("imdb:tt9300001")?, blob()).await?;
    let entries = node.public_entries().await;
    assert_eq!(entries[0].extra.get("synthetic"), Some(&Value::Bool(true)));
    let results = node.search(None, SearchOptions::default()).await?;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].id, "imdb:tt9300001");

    let refusal = "A fixture node publishes only synthetic media";
    let mut unmarked = meta("imdb:tt9300002")?;
    unmarked
        .extra
        .insert("synthetic".into(), Value::Bool(false));
    let error = node.publish(unmarked, blob()).await.unwrap_err();
    assert_eq!(error.to_string(), refusal);

    let mut op = node.put(meta("imdb:tt9300003")?, blob()).await?;
    assert_eq!(op.extra.remove("synthetic"), Some(Value::Bool(true)));
    let mut raw = serde_json::to_value(op)?;
    let error = node.append(raw.clone()).await.unwrap_err();
    assert_eq!(error.to_string(), refusal);
    raw["synthetic"] = Value::Bool(false);
    assert_eq!(node.append(raw).await.unwrap_err().to_string(), refusal);
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn normal_writer_validates_synthetic() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let node = create_node(json!({
        "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true
    }))
    .await?;
    let mut meta: PutMeta = serde_json::from_value(json!({
        "id": "imdb:tt9300004", "title": "Film", "synthetic": null
    }))?;
    let error = node.put(meta.clone(), blob()).await.unwrap_err();
    assert_eq!(error.to_string(), "synthetic must be true or false");
    meta.extra.remove("synthetic");
    let mut raw = serde_json::to_value(node.put(meta, blob()).await?)?;
    assert!(raw.get("synthetic").is_none());
    raw["synthetic"] = json!("true");
    let decoded = peartube_native::protocol::decode_op(raw.to_string()).ok_or("invalid op")?;
    assert_eq!(decoded["synthetic"], "true");
    let error = node.append(raw).await.unwrap_err();
    assert_eq!(error.to_string(), "synthetic must be true or false");
    node.close().await?;
    Ok(())
}
