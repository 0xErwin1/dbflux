use std::io::Cursor;

use super::*;
use crate::envelope::{DRIVER_RPC_V1_13, DRIVER_RPC_V1_14, ProtocolVersion};
use crate::framing::recv_msg;

fn response(version: ProtocolVersion, text_bytes: usize) -> DriverResponseEnvelope {
    DriverResponseEnvelope::ok(
        version,
        7,
        None,
        DriverResponseBody::KvStringResult {
            value: "x".repeat(text_bytes),
        },
    )
}

fn frames(bytes: Vec<u8>) -> Vec<DriverResponseEnvelope> {
    let end = bytes.len() as u64;
    let mut reader = Cursor::new(bytes);
    let mut frames = Vec::new();

    while reader.position() < end {
        frames.push(recv_msg(&mut reader).expect("every frame is readable"));
    }
    frames
}

fn sent(
    response: &DriverResponseEnvelope,
    max_response_bytes: usize,
) -> Vec<DriverResponseEnvelope> {
    let mut bytes = Vec::new();
    send_within(&mut bytes, response, max_response_bytes).expect("the response is sent");
    frames(bytes)
}

fn text_of(envelope: &DriverResponseEnvelope) -> &str {
    match &envelope.body {
        DriverResponseBody::KvStringResult { value } => value,
        other => panic!("expected the original body, got {other:?}"),
    }
}

#[test]
fn a_response_that_fits_one_frame_is_sent_as_it_is() {
    let frames = sent(&response(DRIVER_RPC_V1_14, 1024), MAX_RESPONSE_BYTES);

    assert_eq!(frames.len(), 1);
    assert_eq!(text_of(&frames[0]).len(), 1024);
}

#[test]
fn a_response_of_exactly_one_frame_is_not_fragmented() {
    let encoded = encode_msg(&response(DRIVER_RPC_V1_14, 10 * MIB)).expect("the response encodes");
    let largest = 16 * MIB - (encoded.len() - 10 * MIB);

    let frames = sent(&response(DRIVER_RPC_V1_13, largest), MAX_RESPONSE_BYTES);
    assert_eq!(frames.len(), 1);
    assert_eq!(text_of(&frames[0]).len(), largest);

    let frames = sent(&response(DRIVER_RPC_V1_14, largest + 1), MAX_RESPONSE_BYTES);
    assert_eq!(frames.len(), 3);
}

#[test]
fn a_larger_response_arrives_whole_in_fragments() {
    let original = response(DRIVER_RPC_V1_14, 20 * MIB);
    let frames = sent(&original, MAX_RESPONSE_BYTES);

    assert_eq!(
        frames.iter().map(|frame| frame.done).collect::<Vec<_>>(),
        [false, false, true]
    );

    let mut assembly = ResponseAssembly::default();
    let mut whole = None;
    for frame in frames {
        assert_eq!(frame.request_id, original.request_id);
        let DriverResponseBody::ResponseFragment { data } = frame.body else {
            panic!("expected a fragment");
        };
        whole = assembly.push(&data, frame.done).expect("fragments join");
    }

    let whole = whole.expect("the last fragment completes the response");
    assert_eq!(whole.request_id, original.request_id);
    assert!(whole.done);
    assert!(text_of(&whole) == text_of(&original));
}

#[test]
fn a_response_over_the_limit_becomes_an_error_for_the_same_request() {
    for (version, max_response_bytes, limit) in [
        (DRIVER_RPC_V1_13, MAX_RESPONSE_BYTES, "16 MiB"),
        (DRIVER_RPC_V1_14, 18 * MIB, "18 MiB"),
    ] {
        let frames = sent(&response(version, 20 * MIB), max_response_bytes);

        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].request_id, 7);
        assert!(frames[0].done);
        let DriverResponseBody::Error(error) = &frames[0].body else {
            panic!("expected an error, got {:?}", frames[0].body);
        };
        assert_eq!(error.code, DriverRpcErrorCode::Transport);
        assert!(error.message.contains(limit), "{}", error.message);
        assert!(error.message.starts_with("The request ran"));
    }
}

#[test]
fn fragments_past_the_limit_are_refused() {
    let mut assembly = ResponseAssembly::default();

    assert!(matches!(assembly.push_within(&[0; 6], false, 10), Ok(None)));
    assert!(assembly.push_within(&[0; 6], false, 10).is_err());
}
