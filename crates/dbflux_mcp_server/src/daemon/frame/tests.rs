use super::{FRAME_LIMIT_MESSAGE, FrameLimit};
use std::io::ErrorKind;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A duplex pair with the reading half wrapped at `limit`.
fn limited_read(
    limit: usize,
) -> (
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
    FrameLimit<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
) {
    let (client, daemon) = tokio::io::duplex(1024);
    let (client_read, client_write) = tokio::io::split(client);
    drop(client_read);
    let (daemon_read, _daemon_write) = tokio::io::split(daemon);
    (client_write, FrameLimit::with_limit(daemon_read, limit))
}

#[tokio::test]
async fn a_frame_within_the_cap_passes_through_byte_for_byte() {
    // The frame is seventeen bytes before its newline, so it fits a cap of seventeen.
    let (mut client, mut limited) = limited_read(17);

    client
        .write_all(b"{\"jsonrpc\":\"2.0\"}\n")
        .await
        .expect("write a frame");

    let mut buffer = [0u8; 32];
    let read = limited
        .read(&mut buffer)
        .await
        .expect("a frame within the cap reads");
    assert_eq!(&buffer[..read], b"{\"jsonrpc\":\"2.0\"}\n");
}

#[tokio::test]
async fn a_frame_past_the_cap_fails_the_read() {
    let (mut client, mut limited) = limited_read(8);

    client
        .write_all(b"0123456789") // ten bytes, no newline, cap is eight
        .await
        .expect("write an oversized frame");

    let mut buffer = [0u8; 32];
    let error = limited
        .read(&mut buffer)
        .await
        .expect_err("an oversized frame must fail the read");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(
        error.to_string().contains(FRAME_LIMIT_MESSAGE),
        "the refusal says what happened: {error}"
    );
}

#[tokio::test]
async fn a_newline_resets_the_count_so_many_small_frames_pass() {
    let (mut client, mut limited) = limited_read(8);

    // Far more bytes than the cap in total, but never more than one byte per
    // frame: an ordinary long session, not an oversized frame.
    let stream = "a\n".repeat(64);
    client
        .write_all(stream.as_bytes())
        .await
        .expect("write many frames");

    let mut seen = Vec::new();
    let mut buffer = [0u8; 128];
    while seen.len() < stream.len() {
        let read = limited
            .read(&mut buffer)
            .await
            .expect("many small frames keep reading");
        assert!(read > 0, "the stream is still open");
        seen.extend_from_slice(&buffer[..read]);
    }
    assert_eq!(seen, stream.into_bytes());
}

/// A frame that ends inside the same read that carries it is still a frame past
/// the cap: the newline in the chunk must not hide the bytes before it.
#[tokio::test]
async fn an_over_cap_frame_that_ends_in_the_same_read_fails_the_read() {
    let (mut client, mut limited) = limited_read(8);

    client
        .write_all(b"0123456789\n") // ten bytes and the newline, in one write
        .await
        .expect("write one oversized, complete frame");

    let mut buffer = [0u8; 32];
    let error = limited
        .read(&mut buffer)
        .await
        .expect_err("a complete frame past the cap must fail the read");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[tokio::test]
async fn an_over_cap_frame_split_across_reads_and_ended_by_a_newline_fails() {
    let (mut client, mut limited) = limited_read(8);
    let mut buffer = [0u8; 32];

    client.write_all(b"01234").await.expect("first part");
    assert_eq!(limited.read(&mut buffer).await.expect("within the cap"), 5);
    client.write_all(b"56789\n").await.expect("second part");
    limited
        .read(&mut buffer)
        .await
        .expect_err("the newline ending the frame must not forgive the bytes before it");
}

#[tokio::test]
async fn a_frame_exactly_at_the_cap_passes() {
    let (mut client, mut limited) = limited_read(8);

    client.write_all(b"01234567\n").await.expect("write");

    let mut buffer = [0u8; 32];
    assert_eq!(limited.read(&mut buffer).await.expect("at the cap"), 9);
}
