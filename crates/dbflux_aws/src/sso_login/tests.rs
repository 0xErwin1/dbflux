use super::SsoLoginExit;
use super::daemon::{classify_errors, forward_urls};
use super::notify_abort_ready;

/// The most of one line of output that is kept.
const KEPT: usize = 8 * 1024;

fn endless_line(start: &str, end: &str) -> Vec<u8> {
    let mut output = start.as_bytes().to_vec();
    output.resize(output.len() + 4 * 1024 * 1024, b'a');
    output.extend_from_slice(end.as_bytes());
    output
}

#[tokio::test]
async fn a_stdout_line_without_end_is_cut_and_drained() {
    let mut output = endless_line("https://a.awsapps.com/", "");
    output.extend_from_slice(b"\nhttps://a.awsapps.com/next\n");
    let (urls_tx, mut urls) = tokio::sync::mpsc::channel(8);

    forward_urls(&output[..], urls_tx).await;

    let mut forwarded = Vec::new();
    while let Some(url) = urls.recv().await {
        assert!(url.len() <= KEPT, "{} bytes were kept", url.len());
        forwarded.push(url);
    }
    assert_eq!(forwarded, ["https://a.awsapps.com/next"]);
}

#[tokio::test]
async fn a_stderr_line_without_end_is_cut_and_drained() {
    let cut = endless_line("", "AccessDeniedException");
    assert_eq!(classify_errors(&cut[..]).await, None);

    let mut output = endless_line("", "");
    output.extend_from_slice(b"\nAccessDeniedException\n");
    assert_eq!(
        classify_errors(&output[..]).await,
        Some(SsoLoginExit::Denied)
    );
}

/// The abort sender is offered to its owner before the CLI is waited on;
/// an owner that declines aborts the login and gets a cancellation error.
#[test]
fn a_declined_abort_hand_over_aborts_the_login() {
    let (abort_tx, abort_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let mut offered = false;

    let accepted = notify_abort_ready(
        |_| {
            offered = true;
            true
        },
        &abort_tx,
    );
    assert!(accepted.is_ok());
    assert!(offered);
    assert!(
        abort_rx.try_recv().is_err(),
        "an accepted hand-over is left running"
    );

    let error = notify_abort_ready(|_| false, &abort_tx).expect_err("declined hand-over");
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert!(abort_rx.try_recv().is_ok(), "a declined hand-over aborts");
}
