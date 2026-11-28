use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use compact_encoding::Writer;
use peartube_native::meta_image::{ArtHeader, encode_thumbhash, sniff_art_header};
use peartube_native::meta_transcode::{
    ART_TIER_BACKDROP, ART_TIER_COVER, ART_TIER_POSTER, ArtTierSpec, art_tier_spec,
    transcode_art_and_thumbhash,
};
use peartube_native::meta_tsv::{
    ImdbTsvOptions, parse_imdb_basics_tsv, parse_imdb_ratings_tsv, stream_imdb_tsv_records,
};
use peartube_native::meta_wire::{
    ART_BLOB_BLOCK_SIZE, ART_MIME_JPEG, ART_MIME_PNG, ART_MIME_WEBP, ArtBlobPtr, MAX_ART_BYTES,
    META_SHARDS_PER_WRITER, META_WIRE_VERSION, MetaCard, MetaDetail, MetaIndexBucket, MetaList,
    MetaOp, MetaSearchSnapshot, MetaShardEntry, art_hash, art_hash_hex, canonical_meta_id,
    decode_art_ptr, decode_card, decode_detail, decode_index_bucket, decode_list, decode_meta_op,
    decode_search_snapshot, decode_shard_entry, encode_art_ptr, encode_card, encode_detail,
    encode_index_bucket, encode_list, encode_meta_op, encode_search_snapshot, encode_shard_entry,
    fold_prefix3, fold_text, meta_discovery_topic, meta_discovery_topic_hex, prefix_tokens,
    shard_index_for_hash_bytes, shard_index_for_hash_hex,
};
use serde_json::Value;
use tempfile::TempDir;
use tokio::time::timeout;

const TEST_TIMEOUT: Duration = Duration::from_secs(15);

fn load_vectors() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/meta-vectors.json");
    let raw = fs::read_to_string(&path).expect("fixtures/meta-vectors.json must exist");
    serde_json::from_str(&raw).expect("valid meta-vectors.json")
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[usize::from(b >> 4)] as char);
        out.push(HEX[usize::from(b & 0xf)] as char);
    }
    out
}

fn hex_decode(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "odd hex length");
    let mut out = Vec::with_capacity(s.len() / 2);
    for pair in s.as_bytes().chunks(2) {
        let hi = match pair[0] {
            b'0'..=b'9' => pair[0] - b'0',
            b'a'..=b'f' => pair[0] - b'a' + 10,
            b'A'..=b'F' => pair[0] - b'A' + 10,
            other => panic!("bad hex byte {other}"),
        };
        let lo = match pair[1] {
            b'0'..=b'9' => pair[1] - b'0',
            b'a'..=b'f' => pair[1] - b'a' + 10,
            b'A'..=b'F' => pair[1] - b'A' + 10,
            other => panic!("bad hex byte {other}"),
        };
        out.push((hi << 4) | lo);
    }
    out
}

fn enc_utf8(s: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(s);
    w.into_vec()
}

fn enc_buffer(b: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.buffer(b);
    w.into_vec()
}

fn concat(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for p in parts {
        out.extend_from_slice(p);
    }
    out
}

fn make_png(width: u32, height: u32, salt: u8) -> Vec<u8> {
    let mut buf = vec![0u8; 33];
    buf[0..8].copy_from_slice(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    buf[8..12].copy_from_slice(&13u32.to_be_bytes());
    buf[12..16].copy_from_slice(b"IHDR");
    buf[16..20].copy_from_slice(&width.to_be_bytes());
    buf[20..24].copy_from_slice(&height.to_be_bytes());
    buf[24] = 8;
    buf[25] = 2;
    buf[32] = salt;
    buf
}

fn make_webp_vp8x(width: u32, height: u32) -> Vec<u8> {
    let mut buf = vec![0u8; 32];
    buf[0..4].copy_from_slice(b"RIFF");
    buf[4..8].copy_from_slice(&24u32.to_le_bytes());
    buf[8..16].copy_from_slice(b"WEBPVP8X");
    buf[16..20].copy_from_slice(&10u32.to_le_bytes());
    let w1 = width - 1;
    let h1 = height - 1;
    buf[24] = (w1 & 0xff) as u8;
    buf[25] = ((w1 >> 8) & 0xff) as u8;
    buf[26] = ((w1 >> 16) & 0xff) as u8;
    buf[27] = (h1 & 0xff) as u8;
    buf[28] = ((h1 >> 8) & 0xff) as u8;
    buf[29] = ((h1 >> 16) & 0xff) as u8;
    buf
}

fn make_webp_vp8l(width: u32, height: u32) -> Vec<u8> {
    let mut buf = vec![0u8; 25];
    buf[0..4].copy_from_slice(b"RIFF");
    buf[4..8].copy_from_slice(&17u32.to_le_bytes());
    buf[8..16].copy_from_slice(b"WEBPVP8L");
    buf[16..20].copy_from_slice(&5u32.to_le_bytes());
    buf[20] = 0x2f;
    let bits = ((width - 1) & 0x3fff) | (((height - 1) & 0x3fff) << 14);
    buf[21..25].copy_from_slice(&bits.to_le_bytes());
    buf
}

fn make_webp_vp8(width: u16, height: u16) -> Vec<u8> {
    let mut buf = vec![0u8; 30];
    buf[0..4].copy_from_slice(b"RIFF");
    buf[4..8].copy_from_slice(&22u32.to_le_bytes());
    buf[8..16].copy_from_slice(b"WEBPVP8 ");
    buf[16..20].copy_from_slice(&10u32.to_le_bytes());
    buf[20] = 0x00; // keyframe bit = 0
    buf[23] = 0x9d;
    buf[24] = 0x01;
    buf[25] = 0x2a;
    buf[26..28].copy_from_slice(&(width & 0x3fff).to_le_bytes());
    buf[28..30].copy_from_slice(&(height & 0x3fff).to_le_bytes());
    buf
}

fn make_jpeg(marker: u8, width: u16, height: u16) -> Vec<u8> {
    let mut buf = vec![0xff, 0xd8]; // SOI
    // APP0 segment (length 6)
    buf.extend_from_slice(&[0xff, 0xe0, 0x00, 0x06, b'J', b'F', b'I', b'F']);
    // Standalone RST0 marker + padding 0xff
    buf.extend_from_slice(&[0xff, 0xff, 0xd0]);
    // SOF segment (length 11: 2 len + 1 prec + 2 h + 2 w + 4 dummy)
    buf.extend_from_slice(&[0xff, marker, 0x00, 0x0b, 0x08]);
    buf.extend_from_slice(&height.to_be_bytes());
    buf.extend_from_slice(&width.to_be_bytes());
    buf.extend_from_slice(&[0x01, 0x01, 0x11, 0x00]);
    buf.extend_from_slice(&[0xff, 0xd9]); // EOI
    buf
}

#[test]
fn golden_constants_and_helpers_match() {
    let vectors = load_vectors();
    assert_eq!(
        u64::from(META_WIRE_VERSION),
        vectors["version"].as_u64().unwrap()
    );
    assert_eq!(
        ART_BLOB_BLOCK_SIZE as u64,
        vectors["artBlobBlockSize"].as_u64().unwrap()
    );
    assert_eq!(
        META_SHARDS_PER_WRITER as u64,
        vectors["shardsPerWriter"].as_u64().unwrap()
    );

    for tc in vectors["helpers"]["canonicalMetaId"].as_array().unwrap() {
        let input = tc["input"].as_str().unwrap();
        let expected = tc["expected"].as_str().map(str::to_owned);
        assert_eq!(
            canonical_meta_id(input),
            expected,
            "canonical_meta_id({input:?})"
        );
    }

    for tc in vectors["helpers"]["foldPrefix3"].as_array().unwrap() {
        let input = tc["input"].as_str().unwrap();
        assert_eq!(fold_text(input), tc["folded"].as_str().unwrap());
        assert_eq!(fold_prefix3(input), tc["prefix3"].as_str().unwrap());
    }
    assert_eq!(
        prefix_tokens("The Matrix (1999)"),
        vec!["the", "mat", "199"]
    );

    for tc in vectors["helpers"]["metaDiscoveryTopic"].as_array().unwrap() {
        let key_hex = tc["keyHex"].as_str().unwrap();
        let topic_hex = tc["topicHex"].as_str().unwrap();
        let from_hex = meta_discovery_topic_hex(key_hex).expect("valid key hex");
        let key_bytes: [u8; 32] = hex_decode(key_hex).try_into().expect("32 bytes");
        let from_bytes = meta_discovery_topic(&key_bytes);
        assert_eq!(hex_encode(&from_hex), topic_hex);
        assert_eq!(hex_encode(&from_bytes), topic_hex);
    }
    assert!(meta_discovery_topic_hex(&format!("{}zz", "00".repeat(32))).is_err());

    for tc in vectors["helpers"]["artHash"].as_array().unwrap() {
        let input = hex_decode(tc["inputHex"].as_str().unwrap());
        let expected_hash = tc["hashHex"].as_str().unwrap();
        let expected_shard = tc["shardIdx"].as_u64().unwrap() as u8;
        let hash_hex = art_hash_hex(&input).expect("art hash hex");
        assert_eq!(hash_hex, expected_hash);
        assert_eq!(shard_index_for_hash_hex(&hash_hex).unwrap(), expected_shard);
        let hash_bytes: [u8; 32] = hex_decode(&hash_hex).try_into().expect("32 bytes");
        assert_eq!(shard_index_for_hash_bytes(&hash_bytes), expected_shard);
    }
    assert!(art_hash(&[]).is_err());
    assert!(art_hash(&vec![0u8; MAX_ART_BYTES + 1]).is_err());
}

#[test]
fn golden_record_vectors_round_trip_exact_hex() {
    let vectors = load_vectors();
    let records = &vectors["records"];

    // artPtr
    let vec = &records["artPtr"];
    let val: ArtBlobPtr = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_art_ptr(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_art_ptr(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // shardEntry
    let vec = &records["shardEntry"];
    let val: MetaShardEntry = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_shard_entry(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_shard_entry(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // searchSnapshot
    let vec = &records["searchSnapshot"];
    let val: MetaSearchSnapshot = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_search_snapshot(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_search_snapshot(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // cardMovie
    let vec = &records["cardMovie"];
    let val: MetaCard = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_card(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_card(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(decoded.thumb_hash.len(), 25);
    assert_eq!(
        hex_encode(&decoded.thumb_hash),
        vec["thumbHashHex"].as_str().unwrap()
    );
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // cardAlbum
    let vec = &records["cardAlbum"];
    let val: MetaCard = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_card(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_card(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert!(decoded.thumb_hash.is_empty());
    assert!(decoded.backdrop_hash.is_empty());
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // detail
    let vec = &records["detail"];
    let val: MetaDetail = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_detail(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_detail(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // list
    let vec = &records["list"];
    let val: MetaList = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_list(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_list(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);

    // indexBucket
    let vec = &records["indexBucket"];
    let val: MetaIndexBucket = serde_json::from_value(vec["value"].clone()).unwrap();
    let encoded = encode_index_bucket(&val).unwrap();
    assert_eq!(hex_encode(&encoded), vec["hex"].as_str().unwrap());
    let decoded = decode_index_bucket(&hex_decode(vec["hex"].as_str().unwrap())).unwrap();
    assert_eq!(decoded, val);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), vec["value"]);
}

#[test]
fn golden_all_9_meta_ops_round_trip_exact_hex() {
    let vectors = load_vectors();
    let ops = &vectors["ops"];
    let records = &vectors["records"];

    let expected_types = [
        "init",
        "grant",
        "revoke",
        "putShard",
        "putArt",
        "putCard",
        "putDetail",
        "setSnapshot",
        "remove",
    ];

    for name in expected_types {
        let vec = &ops[name];
        let op: MetaOp = serde_json::from_value(vec["op"].clone())
            .unwrap_or_else(|e| panic!("deserialize ops.{name}: {e}"));
        let encoded = encode_meta_op(&op).unwrap_or_else(|e| panic!("encode ops.{name}: {e}"));
        let expected_hex = vec["hex"].as_str().unwrap();
        assert_eq!(
            hex_encode(&encoded),
            expected_hex,
            "ops.{name} hex mismatch"
        );

        let decoded = decode_meta_op(&hex_decode(expected_hex))
            .unwrap_or_else(|| panic!("ops.{name} must decode"));
        assert_eq!(
            serde_json::to_value(&decoded).unwrap(),
            vec["op"],
            "ops.{name} json mismatch"
        );

        match &decoded {
            MetaOp::PutShard { raw, .. } => {
                assert_eq!(
                    hex_encode(raw),
                    records["shardEntry"]["hex"].as_str().unwrap()
                );
            }
            MetaOp::PutArt { raw, .. } => {
                assert_eq!(hex_encode(raw), records["artPtr"]["hex"].as_str().unwrap());
            }
            MetaOp::PutCard { raw, .. } => {
                assert_eq!(
                    hex_encode(raw),
                    records["cardMovie"]["hex"].as_str().unwrap()
                );
            }
            MetaOp::PutDetail { raw, .. } => {
                assert_eq!(hex_encode(raw), records["detail"]["hex"].as_str().unwrap());
            }
            MetaOp::SetSnapshot { raw, .. } => {
                assert_eq!(
                    hex_encode(raw),
                    records["searchSnapshot"]["hex"].as_str().unwrap()
                );
            }
            _ => {}
        }
    }
}

#[test]
fn record_codecs_reject_wrong_versions_truncation_trailing_and_invalid_enums() {
    let vectors = load_vectors();
    let records = &vectors["records"];

    type DecodeFn = fn(&[u8]) -> Result<(), String>;
    let checks: [(&str, DecodeFn, &str); 7] = [
        (
            "artPtr",
            |b| decode_art_ptr(b).map(|_| ()),
            records["artPtr"]["hex"].as_str().unwrap(),
        ),
        (
            "shardEntry",
            |b| decode_shard_entry(b).map(|_| ()),
            records["shardEntry"]["hex"].as_str().unwrap(),
        ),
        (
            "searchSnapshot",
            |b| decode_search_snapshot(b).map(|_| ()),
            records["searchSnapshot"]["hex"].as_str().unwrap(),
        ),
        (
            "cardMovie",
            |b| decode_card(b).map(|_| ()),
            records["cardMovie"]["hex"].as_str().unwrap(),
        ),
        (
            "detail",
            |b| decode_detail(b).map(|_| ()),
            records["detail"]["hex"].as_str().unwrap(),
        ),
        (
            "list",
            |b| decode_list(b).map(|_| ()),
            records["list"]["hex"].as_str().unwrap(),
        ),
        (
            "indexBucket",
            |b| decode_index_bucket(b).map(|_| ()),
            records["indexBucket"]["hex"].as_str().unwrap(),
        ),
    ];

    for (name, decode, hex) in checks {
        let valid = hex_decode(hex);
        for bad_ver in [0x00u8, 0x02, 0xff] {
            let mut mut_buf = valid.clone();
            mut_buf[0] = bad_ver;
            let err = decode(&mut_buf).expect_err(&format!("{name} version {bad_ver:#x}"));
            assert!(err.contains("version"), "{name}: {err}");
        }
        assert!(decode(&[]).unwrap_err().contains("Truncated"));
        assert!(decode(&[0x01]).unwrap_err().contains("Truncated"));
        assert!(decode(&valid[..valid.len() - 1]).is_err());
        assert!(decode(&valid[..(valid.len() / 2).max(2)]).is_err());
        let mut with_trailing = valid.clone();
        with_trailing.push(0x00);
        assert!(decode(&with_trailing).unwrap_err().contains("Trailing"));
    }

    // Invalid mime codes in ArtBlobPtr
    let art_buf = hex_decode(records["artPtr"]["hex"].as_str().unwrap());
    for bad_mime in [0u8, 4, 255] {
        let mut mut_buf = art_buf.clone();
        *mut_buf.last_mut().unwrap() = bad_mime;
        assert!(decode_art_ptr(&mut_buf).unwrap_err().contains("mime"));
    }

    // Invalid kind codes
    let list_buf = hex_decode(records["list"]["hex"].as_str().unwrap());
    let bucket_buf = hex_decode(records["indexBucket"]["hex"].as_str().unwrap());
    for bad_kind in [0u8, 5, 255] {
        let mut ml = list_buf.clone();
        ml[1] = bad_kind;
        assert!(decode_list(&ml).unwrap_err().contains("kind"));

        let mut mb = bucket_buf.clone();
        mb[1] = bad_kind;
        assert!(decode_index_bucket(&mb).unwrap_err().contains("kind"));
    }

    let card_bad_kind = concat(&[&[0x01], &enc_utf8("imdb:tt0133093"), &[0x09]]);
    assert!(decode_card(&card_bad_kind).unwrap_err().contains("kind"));
}

#[test]
fn record_codecs_reject_oversized_varints_non_canonical_ids_and_domain_bounds() {
    let vectors = load_vectors();
    let records = &vectors["records"];

    // Oversized genres count varint (65535 > 16)
    let huge_genres = concat(&[
        &[0x01],
        &enc_utf8("imdb:tt0133093"),
        &[0x01],
        &enc_utf8("The Matrix"),
        &enc_utf8(""),
        &[0xcf, 0x07],
        &[0x57, 0x00],
        &[0xfe, 0xff, 0xff, 0x00, 0x00],
    ]);
    assert!(
        decode_card(&huge_genres)
            .unwrap_err()
            .contains("exceeds limit 16")
    );

    // Oversized list ids count varint (65535 > 256)
    let huge_list = concat(&[
        &[0x01, 0x01],
        &enc_utf8("popular"),
        &enc_utf8("Popular"),
        &[0xfe, 0xff, 0xff, 0x00, 0x00],
    ]);
    assert!(
        decode_list(&huge_list)
            .unwrap_err()
            .contains("exceeds limit 256")
    );

    // Oversized indexBucket hits count varint (65535 > 64)
    let huge_bucket = concat(&[
        &[0x01, 0x01],
        &enc_utf8("mat"),
        &[0xfe, 0xff, 0xff, 0x00, 0x00],
    ]);
    assert!(
        decode_index_bucket(&huge_bucket)
            .unwrap_err()
            .contains("exceeds limit 64")
    );

    // Non-canonical wire IDs
    for bad_id in ["bad:id", "tt0133093", "IMDB:TT0133093"] {
        let raw_card = concat(&[&[0x01], &enc_utf8(bad_id), &[0x01]]);
        assert!(
            decode_card(&raw_card)
                .unwrap_err()
                .contains("Non-canonical")
        );

        let raw_detail = concat(&[&[0x01], &enc_utf8(bad_id)]);
        assert!(
            decode_detail(&raw_detail)
                .unwrap_err()
                .contains("Non-canonical")
        );

        let raw_list = concat(&[
            &[0x01, 0x01],
            &enc_utf8("popular"),
            &enc_utf8("Popular"),
            &[0x01],
            &enc_utf8(bad_id),
            &[0x00],
        ]);
        assert!(
            decode_list(&raw_list)
                .unwrap_err()
                .contains("Non-canonical")
        );
    }

    // Zero blockLength / byteLength
    let mut ptr: ArtBlobPtr = serde_json::from_value(records["artPtr"]["value"].clone()).unwrap();
    ptr.block_length = 0;
    assert!(encode_art_ptr(&ptr).unwrap_err().contains("non-zero"));
    ptr.block_length = 2;
    ptr.byte_length = 0;
    assert!(encode_art_ptr(&ptr).unwrap_err().contains("non-zero"));

    let zero_block_ptr = concat(&[
        &[0x01, 0x07, 0x00, 0x2a],
        &[0x00, 0x00, 0x00, 0x00],
        &[0x00, 0x04, 0x00, 0x00],
        &[0x00, 0x40, 0x01, 0x00],
        &[0x58, 0x02, 0x84, 0x03, 0x01],
    ]);
    assert!(
        decode_art_ptr(&zero_block_ptr)
            .unwrap_err()
            .contains("non-zero")
    );

    let zero_byte_ptr = concat(&[
        &[0x01, 0x07, 0x00, 0x2a],
        &[0x02, 0x00, 0x00, 0x00],
        &[0x00, 0x04, 0x00, 0x00],
        &[0x00, 0x00, 0x00, 0x00],
        &[0x58, 0x02, 0x84, 0x03, 0x01],
    ]);
    assert!(
        decode_art_ptr(&zero_byte_ptr)
            .unwrap_err()
            .contains("non-zero")
    );

    // shardIdx >= 8
    let mut shard: MetaShardEntry =
        serde_json::from_value(records["shardEntry"]["value"].clone()).unwrap();
    shard.shard_idx = 8;
    assert!(encode_shard_entry(&shard).unwrap_err().contains("shardIdx"));
    let shard_buf = hex_decode(records["shardEntry"]["hex"].as_str().unwrap());
    for bad_idx in [8u8, 9, 255] {
        let mut mut_buf = shard_buf.clone();
        mut_buf[1 + 2 + 32] = bad_idx;
        assert!(
            decode_shard_entry(&mut_buf)
                .unwrap_err()
                .contains("shardIdx")
        );
    }

    // thumbHash > 32 bytes
    let mut card: MetaCard = serde_json::from_value(records["cardMovie"]["value"].clone()).unwrap();
    card.thumb_hash = vec![1u8; 33];
    assert!(encode_card(&card).unwrap_err().contains("thumbHash"));

    let card_33_thumb = concat(&[
        &[0x01],
        &enc_utf8("imdb:tt0133093"),
        &[0x01],
        &enc_utf8("The Matrix"),
        &enc_utf8(""),
        &[0xcf, 0x07, 0x57, 0x00, 0x00, 0x88, 0x00],
        &[33],
        &[0xaa; 33],
        &[0x00, 0x00, 0x00],
    ]);
    assert!(
        decode_card(&card_33_thumb)
            .unwrap_err()
            .contains("thumbHash")
    );

    // Invalid optional hash flag (2)
    let bad_opt_flag = concat(&[
        &[0x01],
        &enc_utf8("imdb:tt0133093"),
        &[0x01],
        &enc_utf8("The Matrix"),
        &enc_utf8(""),
        &[0xcf, 0x07, 0x57, 0x00, 0x00, 0x88, 0x00, 0x00],
        &[0x02],
    ]);
    assert!(
        decode_card(&bad_opt_flag)
            .unwrap_err()
            .contains("optional hash flag")
    );
}

#[test]
fn decode_meta_op_returns_none_on_malformed_inputs() {
    let vectors = load_vectors();
    let ops = vectors["ops"].as_object().unwrap();

    assert_eq!(decode_meta_op(&[]), None);
    assert_eq!(decode_meta_op(&[0x01]), None);

    for (name, vec) in ops {
        let valid = hex_decode(vec["hex"].as_str().unwrap());
        for bad_ver in [0x00u8, 0x02, 0xff] {
            let mut mut_buf = valid.clone();
            mut_buf[0] = bad_ver;
            assert_eq!(
                decode_meta_op(&mut_buf),
                None,
                "{name} bad version {bad_ver:#x}"
            );
        }
        assert_eq!(decode_meta_op(&valid[..valid.len() - 1]), None, "{name} -1");
        assert_eq!(decode_meta_op(&valid[..2]), None, "{name} header only");
        let mut with_trailing = valid.clone();
        with_trailing.push(0x00);
        assert_eq!(decode_meta_op(&with_trailing), None, "{name} trailing");
    }

    for bad_op in [0x00u8, 0x0a, 0x7f, 0xff] {
        assert_eq!(decode_meta_op(&[0x01, bad_op, 0x00]), None);
    }

    let bad_role = concat(&[
        &[0x01, 0x02],
        &[0x11; 32],
        &enc_utf8("superadmin"),
        &enc_utf8("Bad"),
        &[0x00],
    ]);
    assert_eq!(decode_meta_op(&bad_role), None);

    assert_eq!(
        decode_meta_op(&concat(&[&[0x01, 0x09], &enc_utf8("")])),
        None
    );
    assert_eq!(
        decode_meta_op(&concat(&[&[0x01, 0x09], &enc_utf8(&"k".repeat(257))])),
        None
    );

    let bad_inner = concat(&[&[0x01, 0x06], &enc_buffer(&[0x99, 0x00, 0x00])]);
    assert_eq!(decode_meta_op(&bad_inner), None);
}

#[test]
fn sniff_art_header_and_thumbhash_work() {
    assert_eq!(
        sniff_art_header(&make_webp_vp8x(600, 900)),
        Some(ArtHeader {
            mime: "image/webp".to_owned(),
            mime_code: ART_MIME_WEBP,
            width: 600,
            height: 900,
        })
    );
    assert_eq!(
        sniff_art_header(&make_webp_vp8l(512, 256)),
        Some(ArtHeader {
            mime: "image/webp".to_owned(),
            mime_code: ART_MIME_WEBP,
            width: 512,
            height: 256,
        })
    );
    assert_eq!(
        sniff_art_header(&make_webp_vp8(320, 180)),
        Some(ArtHeader {
            mime: "image/webp".to_owned(),
            mime_code: ART_MIME_WEBP,
            width: 320,
            height: 180,
        })
    );
    assert_eq!(
        sniff_art_header(&make_png(600, 900, 3)),
        Some(ArtHeader {
            mime: "image/png".to_owned(),
            mime_code: ART_MIME_PNG,
            width: 600,
            height: 900,
        })
    );
    assert_eq!(
        sniff_art_header(&make_jpeg(0xc0, 1280, 720)),
        Some(ArtHeader {
            mime: "image/jpeg".to_owned(),
            mime_code: ART_MIME_JPEG,
            width: 1280,
            height: 720,
        })
    );
    assert_eq!(
        sniff_art_header(&make_jpeg(0xc2, 800, 600)),
        Some(ArtHeader {
            mime: "image/jpeg".to_owned(),
            mime_code: ART_MIME_JPEG,
            width: 800,
            height: 600,
        })
    );

    // Rejections
    assert_eq!(sniff_art_header(&[]), None);
    assert_eq!(sniff_art_header(b"<html>not an image</html>"), None);
    assert_eq!(sniff_art_header(&make_png(0, 100, 0)), None);
    assert_eq!(sniff_art_header(&make_png(100, 0, 0)), None);
    assert_eq!(sniff_art_header(&make_png(70_000, 100, 0)), None);
    let mut oversized = make_png(100, 100, 0);
    oversized.resize(MAX_ART_BYTES + 1, 0);
    assert_eq!(sniff_art_header(&oversized), None);

    // ThumbHash: opaque portrait, opaque landscape, alpha square
    let make_rgba = |w: usize, h: usize, alpha: u8| -> Vec<u8> {
        let mut out = vec![0u8; w * h * 4];
        for i in 0..(w * h) {
            out[i * 4] = ((i * 7) & 0xff) as u8;
            out[i * 4 + 1] = 110;
            out[i * 4 + 2] = 200;
            out[i * 4 + 3] = alpha;
        }
        out
    };

    let th_portrait = encode_thumbhash(21, 32, &make_rgba(21, 32, 255)).unwrap();
    assert!((5..=25).contains(&th_portrait.len()));
    assert_eq!(
        hex_encode(&th_portrait),
        "6415020500597625733a6a5445b344025a04a14510"
    );
    assert_eq!(
        th_portrait,
        encode_thumbhash(21, 32, &make_rgba(21, 32, 255)).unwrap()
    );

    let th_landscape = encode_thumbhash(32, 18, &make_rgba(32, 18, 255)).unwrap();
    assert!((5..=25).contains(&th_landscape.len()));
    assert_eq!(
        hex_encode(&th_landscape),
        "6415020482938777c66a77359bf6b0f5035b3f"
    );

    let th_alpha = encode_thumbhash(16, 16, &make_rgba(16, 16, 180)).unwrap();
    assert!((6..=25).contains(&th_alpha.len()));
    assert_ne!(th_alpha[2] & 0x80, 0, "hasAlpha bit must be set");
    assert_eq!(
        hex_encode(&th_alpha),
        "6425820d020b777882796707787780770778584f7a8784e857"
    );

    assert!(encode_thumbhash(0, 10, &[]).is_err());
    assert!(encode_thumbhash(101, 10, &vec![0u8; 101 * 10 * 4]).is_err());
    assert!(encode_thumbhash(4, 4, &[0u8; 10]).is_err());
}

#[tokio::test]
async fn transcode_art_fallback_and_stub_webp_thumbhash() {
    assert_eq!(
        ART_TIER_POSTER,
        ArtTierSpec {
            w: 300,
            h: 450,
            q: 80
        }
    );
    assert_eq!(
        ART_TIER_COVER,
        ArtTierSpec {
            w: 500,
            h: 500,
            q: 82
        }
    );
    assert_eq!(
        ART_TIER_BACKDROP,
        ArtTierSpec {
            w: 1280,
            h: 720,
            q: 78
        }
    );
    assert_eq!(art_tier_spec("cover"), ART_TIER_COVER);
    assert_eq!(art_tier_spec("backdrop"), ART_TIER_BACKDROP);
    assert_eq!(art_tier_spec("poster"), ART_TIER_POSTER);
    assert_eq!(art_tier_spec("unknown"), ART_TIER_POSTER);

    let err = timeout(
        TEST_TIMEOUT,
        transcode_art_and_thumbhash(b"<html>not an image</html>", "poster", None),
    )
    .await
    .expect("transcode invalid timed out")
    .expect_err("non-image must fail");
    assert!(err.contains("Invalid or oversized artwork"));

    let dir = TempDir::new().unwrap();
    let png = make_png(600, 900, 7);
    let missing_bin = dir.path().join("nonexistent-ffmpeg-binary");
    let missing_str = missing_bin.to_string_lossy().to_string();

    let fallback = timeout(
        TEST_TIMEOUT,
        transcode_art_and_thumbhash(&png, "poster", Some(&missing_str)),
    )
    .await
    .expect("transcode fallback timed out")
    .expect("fallback must succeed");
    assert!(!fallback.transcoded);
    assert_eq!(fallback.mime, "image/png");
    assert_eq!(fallback.width, 600);
    assert_eq!(fallback.height, 900);
    assert_eq!(fallback.bytes, png);
    assert!(fallback.thumb_hash.is_empty());

    // Executable shell stub producing a valid WebP VP8X and RGBA buffer.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let stub = dir.path().join("ffmpeg-stub.sh");
        let script = r#"#!/bin/sh
cat >/dev/null
fmt=""
vf=""
while [ $# -gt 0 ]; do
  case "$1" in
    -f) fmt="$2"; shift 2 ;;
    -vf) vf="$2"; shift 2 ;;
    *) shift ;;
  esac
done
if [ "$fmt" = "webp" ]; then
  python3 -c '
import re, struct, sys
m = re.search(r"scale=(\d+):(\d+)", sys.argv[1])
w = int(m.group(1)) if m else 300
h = int(m.group(2)) if m else 450
b = bytearray(32)
b[0:4] = b"RIFF"
b[4:8] = struct.pack("<I", 24)
b[8:16] = b"WEBPVP8X"
b[16:20] = struct.pack("<I", 10)
w1, h1 = w - 1, h - 1
b[24:27] = bytes([w1 & 255, (w1 >> 8) & 255, (w1 >> 16) & 255])
b[27:30] = bytes([h1 & 255, (h1 >> 8) & 255, (h1 >> 16) & 255])
sys.stdout.buffer.write(b)
' "$vf"
  exit 0
fi
if [ "$fmt" = "rawvideo" ]; then
  python3 -c '
import re, sys
m = re.search(r"scale=(\d+):(\d+)", sys.argv[1])
tw = int(m.group(1)) if m else 16
th = int(m.group(2)) if m else 16
out = bytearray(tw * th * 4)
for i in range(tw * th):
    out[i*4] = (i * 7) & 255
    out[i*4+1] = 110
    out[i*4+2] = 200
    out[i*4+3] = 255
sys.stdout.buffer.write(out)
' "$vf"
  exit 0
fi
exit 2
"#;
        fs::write(&stub, script).unwrap();
        let mut perms = fs::metadata(&stub).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&stub, perms).unwrap();
        let stub_str = stub.to_string_lossy().to_string();

        let transcoded = timeout(
            TEST_TIMEOUT,
            transcode_art_and_thumbhash(&png, "poster", Some(&stub_str)),
        )
        .await
        .expect("transcode stub timed out")
        .expect("stub transcode must succeed");
        assert!(transcoded.transcoded);
        assert_eq!(transcoded.mime, "image/webp");
        assert_eq!(transcoded.width, 300);
        assert_eq!(transcoded.height, 450);
        assert!(
            (5..=25).contains(&transcoded.thumb_hash.len()),
            "expected <=25-byte ThumbHash, got {}",
            transcoded.thumb_hash.len()
        );
    }
}

#[tokio::test]
async fn streaming_imdb_tsv_parses_filters_joins_and_encodes() {
    let dir = TempDir::new().unwrap();
    let ratings_path = dir.path().join("title.ratings.tsv");
    let basics_path = dir.path().join("title.basics.tsv");

    let ratings_rows = [
        "\u{feff}tconst\taverageRating\tnumVotes",
        "tt0133093\t8.7\t2050000",
        "tt0234215\t7.2\t620000",
        "tt0903747\t9.5\t2100000",
        "tt9990001\t8.9\t50000",
        "tt9990002\t9.1\t50000",
        "tt9990003\t6.5\t400",
    ]
    .join("\n")
        + "\n";

    let basics_rows = [
        "\u{feff}tconst\ttitleType\tprimaryTitle\toriginalTitle\tisAdult\tstartYear\tendYear\truntimeMinutes\tgenres",
        "tt0133093\tmovie\tThe Matrix\tThe Matrix\t0\t1999\t\\N\t136\tAction,Sci-Fi",
        "tt0234215\ttvMovie\tThe Matrix Reloaded\tThe Matrix Reloaded\t0\t2003\t\\N\t\\N\t\\N",
        "tt0903747\ttvSeries\tBreaking Bad\tBreaking Bad\t0\t2008\t2013\t49\tCrime,Drama",
        "tt9990001\tmovie\tAdult Title\tAdult Title\t1\t2020\t\\N\t90\tDrama",
        "tt9990002\ttvEpisode\tPilot Episode\tPilot Episode\t0\t2008\t\\N\t58\tCrime",
        "tt9990003\tmovie\tLow Vote Movie\tLow Vote Movie\t0\t2021\t\\N\t95\tDrama",
        "tt9990004\tshort\tA Short Film\tA Short Film\t0\t2022\t\\N\t12\tShort",
    ]
    .join("\n")
        + "\n";

    fs::write(&ratings_path, ratings_rows).unwrap();
    fs::write(&basics_path, basics_rows).unwrap();

    let ratings = timeout(TEST_TIMEOUT, parse_imdb_ratings_tsv(&ratings_path, 1000))
        .await
        .expect("ratings timed out")
        .expect("ratings parse");
    assert_eq!(ratings.len(), 5);
    assert!(!ratings.contains_key("tt9990003"));
    assert_eq!(ratings["tt0133093"].rating_x10, 87);

    let opts = ImdbTsvOptions {
        min_votes: 1000,
        limit: 100,
        updated_at: 1_735_689_600_000,
    };
    let (cards, skipped) = timeout(
        TEST_TIMEOUT,
        parse_imdb_basics_tsv(&basics_path, Some(&ratings), &opts),
    )
    .await
    .expect("basics timed out")
    .expect("basics parse");
    assert_eq!(cards.len(), 3);
    assert_eq!(skipped, 4);

    assert_eq!(cards[0].id, "imdb:tt0133093");
    assert_eq!(cards[0].kind, "movie");
    assert_eq!(cards[0].title, "The Matrix");
    assert_eq!(cards[0].subtitle, "Action · Sci-Fi");
    assert_eq!(cards[0].year, 1999);
    assert_eq!(cards[0].rating_x10, 87);
    assert_eq!(cards[0].runtime_min, 136);
    assert_eq!(cards[0].genres, vec!["Action", "Sci-Fi"]);

    assert_eq!(cards[1].id, "imdb:tt0234215");
    assert_eq!(cards[1].runtime_min, 0);
    assert!(cards[1].genres.is_empty());

    assert_eq!(cards[2].id, "imdb:tt0903747");
    assert_eq!(cards[2].kind, "series");
    assert_eq!(cards[2].rating_x10, 95);

    // Every emitted card must wire-encode and decode identically.
    for card in &cards {
        let enc = encode_card(card).expect("encode emitted card");
        let dec = decode_card(&enc).expect("decode emitted card");
        assert_eq!(&dec, card);
    }

    // Streaming callback with limit=2
    let limit_opts = ImdbTsvOptions {
        min_votes: 1000,
        limit: 2,
        updated_at: 1_735_689_600_000,
    };
    let mut streamed = Vec::new();
    let summary = timeout(
        TEST_TIMEOUT,
        stream_imdb_tsv_records(&basics_path, Some(&ratings_path), &limit_opts, |card| {
            streamed.push(card.id);
            async { Ok(()) }
        }),
    )
    .await
    .expect("stream timed out")
    .expect("stream records");
    assert_eq!(summary.imported, 2);
    assert_eq!(streamed, vec!["imdb:tt0133093", "imdb:tt0234215"]);
}
