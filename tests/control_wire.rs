use bytes::Bytes;
use compact_encoding::Codec;
use peartube_native::control_protocol::{CAST, GUARD, PAIR_CANDIDATE, SEARCH};
use peartube_native::pairing::{
    PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES, PAIR_CANDIDATE_MAX_ERROR_BYTES,
    PAIR_CANDIDATE_MAX_NAME_BYTES, cap_pair_candidate_reason, check_pair_candidate_offer_ack,
    check_pair_candidate_reveal_ack, pair_candidate_ciphertext_fits,
    pair_candidate_phone_name_fits,
};
use peartube_native::wire::peartube::*;
use serde_json::{Value, json};
use std::fmt::Debug;

fn row_bytes(row: &Value) -> Bytes {
    let hex = row["hex"].as_str().unwrap();
    Bytes::from(
        hex.as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>(),
    )
}

fn check<T: Codec + PartialEq + Debug>(row: &Value, name: &str, expected: &T) {
    assert_eq!(row["name"], name);
    let bytes = row_bytes(row);
    assert_eq!(
        &compact_encoding::decode::<T>(bytes.clone()).unwrap(),
        expected,
        "JS -> Rust: {name}"
    );
    assert_eq!(
        compact_encoding::encode(expected),
        bytes,
        "Rust -> JS: {name}"
    );
}

fn reference() -> Value {
    serde_json::from_str(include_str!("../fixtures/control-wire-reference.json")).unwrap()
}

/// A UTF-8 string of exactly `bytes` bytes, mostly two-byte characters, as the generator builds it.
fn name_of(bytes: usize) -> String {
    "n".repeat(bytes & 1) + &"é".repeat(bytes >> 1)
}

#[test]
fn app_wire_bytes_in_both_directions() {
    let fixture = reference();
    let mut rows = fixture["cases"].as_array().unwrap().iter();
    macro_rules! case {
        ($name:literal, $value:expr) => {
            check(rows.next().unwrap(), $name, &$value);
        };
    }
    let max = (1u64 << 53) - 1;
    let key = std::array::from_fn(|i| i as u8);
    let slot = std::array::from_fn(|i| i as u8);
    let signature = std::array::from_fn(|i| i as u8);
    let x = Bytes::from_static(b"x");
    let err = RemoteError {
        code: "HANDLER_ERROR".into(),
        message: "bad".into(),
    };
    let entry = CastEntry {
        key: "k".into(),
        id: "i".into(),
        title: "t".into(),
        size: max,
        sha256: "h".into(),
    };
    let track = CastTrack {
        stream: -1,
        kind: "audio".into(),
        codec: "a".into(),
        language: "".into(),
        title: "".into(),
    };
    let command = CastCommand {
        token: "".into(),
        action: "volume".into(),
        entry: None,
        magnet_url: "".into(),
        start_position_ms: 0,
        position_ms: 0,
        delta_ms: -1,
        stream: -1,
        volume: 0.5,
        muted: -1,
    };
    let idle = CastState {
        tracks: vec![],
        status: "idle".into(),
        mode: "".into(),
        entry: None,
        position_ms: 0,
        duration_ms: 0,
        playing: false,
        buffering: false,
        ended: false,
        p2p_peers: 0,
        cached_bytes: 0,
        seeding: false,
        volume: 1.,
        muted: false,
        audio: -2,
        subtitle: -2,
        error: "".into(),
        updated_at: 0,
        video_decoder: "".into(),
        dropped_frames: -1,
    };
    case!("remote-error", err);
    case!(
        "search-query",
        SearchQuery {
            q: "".into(),
            mid: "".into(),
            limit: max
        }
    );
    case!("search-hit", SearchHit { uri: "x".into() });
    case!("search-hits", SearchHits { hits: vec![] });
    case!(
        "search-hits",
        SearchHits {
            hits: vec![SearchHit { uri: "x".into() }]
        }
    );
    case!("cast-pair", CastPair { code: "c".into() });
    case!(
        "cast-paired",
        CastPaired {
            device_id: "d".into(),
            name: "n".into(),
            public_key: key,
            token: "".into()
        }
    );
    case!("cast-subscribe", CastSubscribe { token: "".into() });
    case!("cast-entry", entry);
    case!("cast-track", track);
    case!("cast-command", command);
    case!(
        "cast-command",
        CastCommand {
            entry: Some(entry.clone()),
            delta_ms: -(1 << 52),
            stream: (1 << 52) - 1,
            ..command
        }
    );
    case!("cast-state", idle);
    case!(
        "cast-state",
        CastState {
            tracks: vec![track],
            entry: Some(entry),
            playing: true,
            buffering: true,
            ended: true,
            muted: true,
            seeding: true,
            volume: 0.5,
            updated_at: max,
            ..idle
        }
    );
    let hello = GuardHello { role: "hop".into() };
    let ack = GuardAck { status: 1 };
    case!("guard-hello", hello);
    case!("guard-ack", ack);
    case!(
        "guard-register",
        GuardRegister {
            route_token: key,
            ttl_ms: max
        }
    );
    case!("guard-key", GuardKey { key: [0; 32] });
    case!(
        "guard-put-mutable",
        GuardPutMutable {
            public_key: key,
            seq: max,
            signature,
            value: x.clone()
        }
    );
    let record = GuardRecord {
        seq: max,
        signature,
        value: x.clone(),
    };
    case!("guard-record", record);
    case!("guard-get-result", GuardGetResult { record: None });
    case!(
        "guard-get-result",
        GuardGetResult {
            record: Some(record)
        }
    );
    case!(
        "guard-rv-register",
        GuardRvRegister {
            topic: key,
            slot_id: slot,
            ttl_ms: 0,
            sealed_card: x
        }
    );
    case!(
        "guard-rv-slot",
        GuardRvSlot {
            topic: key,
            slot_id: slot
        }
    );
    case!(
        "guard-cards",
        GuardCards {
            cards: vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")]
        }
    );
    case!(
        "guard-dial",
        GuardDial {
            guard_key: key,
            route_token: [0; 32],
            udx_id: max,
            bucket: "b".into()
        }
    );
    case!(
        "guard-open",
        GuardOpen {
            route_token: key,
            udx_id: 0
        }
    );
    case!(
        "guard-ready",
        GuardReady {
            status: 2,
            udx_id: 0
        }
    );
    let dead = GuardCircuitDead { udx_id: 42 };
    case!("guard-circuit-dead", dead);
    for (kind, op, id, value) in [
        (0, 0, 7, compact_encoding::encode(&hello)),
        (1, 0, 7, compact_encoding::encode(&ack)),
        (2, 0, 7, compact_encoding::encode(&err)),
        (3, 11, 0, compact_encoding::encode(&dead)),
    ] {
        case!(
            "frame",
            Frame {
                kind,
                op,
                id,
                value
            }
        );
    }
    pair_candidate_cases(&mut rows);
    assert!(rows.next().is_none());
    let protocols: Vec<_> = [SEARCH, CAST, GUARD, PAIR_CANDIDATE].iter().map(|p| {
        let ops: Vec<_> = p.ops.iter().map(|op| {
            let (mut row, shape) = if let Some(res) = op.response {
                (json!({"name":op.name,"kind":"request","request":op.value.name(),"response":res.name()}),res)
            } else { (json!({"name":op.name,"kind":"event","event":op.value.name()}),op.value) };
            if let Some(max) = shape.max_items() { row["maxItems"] = json!(max); row["flags"] = json!(shape.has_flags()); }
            row
        }).collect();
        json!({"protocol":p.name, "ops":ops})
    }).collect();
    assert_eq!(json!(protocols), fixture["protocols"]);
}

/// Every `peartube/pair-candidate/v1` message, the refusals (flags word 0) and each field at its cap
/// and one byte over, in the generator's order.
fn pair_candidate_cases<'a>(rows: &mut impl Iterator<Item = &'a Value>) {
    macro_rules! case {
        ($name:literal, $value:expr) => {
            check(rows.next().unwrap(), $name, &$value);
        };
    }
    let sid: [u8; 16] = std::array::from_fn(|i| i as u8);
    let key: [u8; 32] = std::array::from_fn(|i| i as u8);
    let offer = PairCandidateOffer {
        session_id: sid,
        owner_pub: key,
        nonce_o_commit: [0; 32],
        mac: key,
        phone_name: "Owner Phone".into(),
    };
    case!("pair-candidate-offer", offer.clone());
    for bytes in [128, 129] {
        let phone_name = name_of(bytes);
        case!(
            "pair-candidate-offer",
            PairCandidateOffer {
                phone_name,
                ..offer.clone()
            }
        );
    }
    let accepted = PairCandidateOfferAck {
        accepted: true,
        nonce_c: key,
        mac: [0; 32],
        device_name: "Living Room TV".into(),
        error: "".into(),
    };
    let refused = PairCandidateOfferAck {
        accepted: false,
        nonce_c: [0; 32],
        mac: [0; 32],
        device_name: "".into(),
        error: "offer_limit_exceeded".into(),
    };
    case!("pair-candidate-offer-ack", accepted.clone());
    case!("pair-candidate-offer-ack", refused.clone());
    for bytes in [128, 129] {
        let device_name = name_of(bytes);
        case!(
            "pair-candidate-offer-ack",
            PairCandidateOfferAck {
                device_name,
                ..accepted.clone()
            }
        );
    }
    for bytes in [256, 257] {
        let error = name_of(bytes);
        case!(
            "pair-candidate-offer-ack",
            PairCandidateOfferAck {
                error,
                ..refused.clone()
            }
        );
    }
    case!(
        "pair-candidate-reveal",
        PairCandidateReveal {
            session_id: sid,
            nonce_o: key
        }
    );
    for (ok, error) in [
        (true, String::new()),
        (false, "commit_mismatch".into()),
        (false, name_of(257)),
    ] {
        case!(
            "pair-candidate-reveal-ack",
            PairCandidateRevealAck { ok, error }
        );
    }
    for ciphertext in [
        Bytes::from_static(b"x"),
        Bytes::from(vec![0; 4096]),
        Bytes::from(vec![0; 4097]),
    ] {
        case!(
            "pair-candidate-deliver",
            PairCandidateDeliver {
                session_id: sid,
                nonce: std::array::from_fn(|i| i as u8),
                ciphertext
            }
        );
    }
    for (linked, reason, rolled_back) in [
        (true, String::new(), false),
        (false, "channel_mismatch".into(), true),
        (false, name_of(257), false),
    ] {
        case!(
            "pair-candidate-result",
            PairCandidateResult {
                linked,
                reason,
                rolled_back
            }
        );
    }
}

fn app_values<T: Codec>(fixture: &Value, name: &str) -> Vec<T> {
    fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["name"] == name)
        .map(|row| compact_encoding::decode::<T>(row_bytes(row)).unwrap())
        .collect()
}

// The pair-candidate field caps are handler checks, as in the app: from the app's own bytes, a
// value at its cap passes, one byte over is refused, and a long result reason is cut where the
// app's `capUtf8Bytes` cuts it, never refused.
#[test]
fn pair_candidate_caps_hold_on_app_bytes() {
    let fixture = reference();
    let caps = &fixture["pairCandidateCaps"];
    assert_eq!(caps["maxNameBytes"], PAIR_CANDIDATE_MAX_NAME_BYTES);
    assert_eq!(caps["maxErrorBytes"], PAIR_CANDIDATE_MAX_ERROR_BYTES);
    assert_eq!(
        caps["maxCiphertextBytes"],
        PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES
    );

    let offers: Vec<PairCandidateOffer> = app_values(&fixture, "pair-candidate-offer");
    let fits: Vec<_> = offers
        .iter()
        .map(|o| pair_candidate_phone_name_fits(&o.phone_name))
        .collect();
    assert_eq!(fits, [true, true, false]);

    let acks: Vec<PairCandidateOfferAck> = app_values(&fixture, "pair-candidate-offer-ack");
    let verdicts: Vec<_> = acks.iter().map(check_pair_candidate_offer_ack).collect();
    assert_eq!(
        verdicts,
        [
            Ok(()),
            Err("offer_limit_exceeded".to_owned()),
            Ok(()),
            Err("name_too_long".to_owned()),
            Err(name_of(256)),
            Err("error_too_long".to_owned()),
        ]
    );

    let reveal_acks: Vec<PairCandidateRevealAck> =
        app_values(&fixture, "pair-candidate-reveal-ack");
    let verdicts: Vec<_> = reveal_acks
        .iter()
        .map(check_pair_candidate_reveal_ack)
        .collect();
    assert_eq!(
        verdicts,
        [
            Ok(()),
            Err("commit_mismatch".to_owned()),
            Err("error_too_long".to_owned()),
        ]
    );

    let delivers: Vec<PairCandidateDeliver> = app_values(&fixture, "pair-candidate-deliver");
    let fits: Vec<_> = delivers
        .iter()
        .map(|d| pair_candidate_ciphertext_fits(&d.ciphertext))
        .collect();
    assert_eq!(fits, [true, true, false]);

    let results: Vec<PairCandidateResult> = app_values(&fixture, "pair-candidate-result");
    let reasons: Vec<_> = results
        .iter()
        .map(|r| cap_pair_candidate_reason(&r.reason))
        .collect();
    let capped = caps["cappedReason"].as_str().unwrap();
    assert_eq!(reasons, ["", "channel_mismatch", capped]);
    assert_eq!(capped.len(), 255, "the app cuts before a split character");
}

// A field appended in a later schema version reaches an older peer as trailing bytes: a value
// and a frame decode with one extra byte, to the same thing.
#[test]
fn trailing_bytes_after_a_value_or_a_frame_are_ignored() {
    use peartube_native::control_channel::decode_frame;
    use peartube_native::control_protocol::{Body, Struct};
    let open = GuardOpen {
        route_token: [9; 32],
        udx_id: 42,
    };
    let mut value = compact_encoding::encode(&open).to_vec();
    value.push(0x7f);
    assert_eq!(
        Struct::GuardOpen.decode(Bytes::from(value.clone())),
        Some(Body::GuardOpen(open))
    );
    let frame = Frame {
        kind: 0,
        op: 9,
        id: 3,
        value: Bytes::from(value),
    };
    let mut bytes = compact_encoding::encode(&frame).to_vec();
    bytes.push(0x7f);
    assert_eq!(decode_frame(Bytes::from(bytes)), Some(frame));
}
