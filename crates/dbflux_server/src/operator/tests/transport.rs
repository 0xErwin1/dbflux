//! Moved from the module's inline tests.

use std::io;

use dbflux_ipc::daemon_socket::OperatorResponse;
use tokio::io::{AsyncWriteExt, duplex};

use crate::operator::transport::*;

fn reader_with_cap(
    cap: usize,
) -> (
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
    FrameReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
) {
    let (client, daemon) = duplex(1024);
    let (client_read, client_write) = tokio::io::split(client);
    drop(client_read);
    let (daemon_read, _daemon_write) = tokio::io::split(daemon);
    (client_write, FrameReader::with_cap(daemon_read, cap))
}

#[tokio::test]
async fn a_frame_within_the_cap_is_returned_without_its_newline() {
    let (mut client, mut reader) = reader_with_cap(64);

    client
        .write_all(b"{\"id\":1}\n")
        .await
        .expect("write a frame");

    let frame = reader
        .read_frame()
        .await
        .expect("a frame within the cap reads")
        .expect("the stream is open");
    assert_eq!(frame.as_slice(), b"{\"id\":1}");
}

#[tokio::test]
async fn several_frames_in_one_read_are_split_correctly() {
    let (mut client, mut reader) = reader_with_cap(64);

    client
        .write_all(b"first\nsecond\n")
        .await
        .expect("write two frames in one go");

    let first = reader.read_frame().await.expect("read").expect("open");
    let second = reader.read_frame().await.expect("read").expect("open");
    assert_eq!(first.as_slice(), b"first");
    assert_eq!(second.as_slice(), b"second");
}

#[tokio::test]
async fn a_frame_past_the_cap_fails_the_read() {
    let (mut client, mut reader) = reader_with_cap(8);

    client
        .write_all(b"0123456789") // ten bytes, no newline, cap is eight
        .await
        .expect("write an oversized frame");

    let error = reader
        .read_frame()
        .await
        .expect_err("an oversized frame must fail the read");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains(FRAME_LIMIT_MESSAGE),
        "the refusal says what happened: {error}"
    );
}

#[tokio::test]
async fn a_complete_frame_past_the_cap_fails_the_read() {
    let (mut client, mut reader) = reader_with_cap(8);

    // The frame carries its newline, so the reader sees it whole; the cap
    // refuses it all the same instead of answering from its bytes.
    client
        .write_all(b"0123456789\n")
        .await
        .expect("write a complete oversized frame");

    let error = reader
        .read_frame()
        .await
        .expect_err("a complete oversized frame must fail the read");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains(FRAME_LIMIT_MESSAGE),
        "the refusal says what happened: {error}"
    );
}

#[tokio::test]
async fn many_small_frames_never_trip_the_cap() {
    let (mut client, mut reader) = reader_with_cap(8);

    // Far more bytes than the cap in total, but never more than one byte
    // per frame.
    let stream = "a\n".repeat(64);
    client
        .write_all(stream.as_bytes())
        .await
        .expect("write many frames");

    let mut seen = 0;
    while seen < 64 {
        let frame = reader
            .read_frame()
            .await
            .expect("many small frames keep reading")
            .expect("the stream is open");
        assert_eq!(frame.as_slice(), b"a");
        seen += 1;
    }
}

#[tokio::test]
async fn a_clean_close_with_no_partial_frame_is_none() {
    let (mut client, mut reader) = reader_with_cap(64);
    client.write_all(b"done\n").await.expect("write");
    drop(client);

    let frame = reader
        .read_frame()
        .await
        .expect("read the frame")
        .expect("open");
    assert_eq!(frame.as_slice(), b"done");
    let end = reader
        .read_frame()
        .await
        .expect("a clean close is not an error");
    assert!(end.is_none(), "no partial frame was left");
}

#[tokio::test]
async fn a_close_mid_frame_is_an_error() {
    let (mut client, mut reader) = reader_with_cap(64);
    client.write_all(b"half").await.expect("write half a frame");
    drop(client);

    let error = reader
        .read_frame()
        .await
        .expect_err("a half frame is not a frame");
    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
}

#[tokio::test]
async fn a_response_round_trips_through_the_writer() {
    let (client, daemon) = duplex(1024);
    let (mut daemon_read, _daemon_write) = tokio::io::split(daemon);
    let (client_read, mut client_write) = tokio::io::split(client);
    drop(client_read);

    let response = OperatorResponse::error(9, "read_only", "the profile is read-only");
    write_frame(&mut client_write, &response)
        .await
        .expect("write the response");

    let mut reader = FrameReader::new(&mut daemon_read);
    let frame = reader
        .read_frame()
        .await
        .expect("read it back")
        .expect("open");
    let parsed: OperatorResponse =
        serde_json::from_slice(frame.as_slice()).expect("parse the response");
    assert_eq!(parsed.id, 9);
}

#[test]
fn a_zeroizing_buffer_keeps_its_bytes_across_growth() {
    use std::io::Write as _;

    let mut buffer = ZeroizingBuffer::new();
    let first_capacity = buffer.bytes.capacity();

    // Enough bytes in small writes to force several growths.
    let payload: Vec<u8> = (0..100_000u32).map(|byte| (byte % 251) as u8).collect();
    for chunk in payload.chunks(97) {
        buffer.write_all(chunk).expect("a small write never fails");
    }
    buffer.push(b'\n');

    assert!(
        buffer.bytes.capacity() > first_capacity,
        "the writes grew the buffer"
    );
    let mut expected = payload.clone();
    expected.push(b'\n');
    assert_eq!(buffer.as_slice(), expected.as_slice());
}
