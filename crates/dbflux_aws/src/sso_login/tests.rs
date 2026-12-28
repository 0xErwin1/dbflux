#[cfg(unix)]
use std::time::Duration;

use super::SsoLoginExit;
#[cfg(unix)]
use super::SsoLoginStep;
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

/// A wrapper with a child of its own that holds its output, supervised as the
/// CLI is. The wrapper exits when the returned input is closed, so its URL is
/// read before it can be gone.
#[cfg(unix)]
fn supervised_wrapper() -> (super::RunningSsoLogin, i32, tokio::process::ChildStdin) {
    use std::os::unix::process::CommandExt;

    let mut command = std::process::Command::new("sh");
    command
        .args([
            "-c",
            "sleep 30 & echo https://a.awsapps.com/$!; read -r line; exit 1",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .process_group(0);
    let mut child = tokio::process::Command::from(command)
        .spawn()
        .expect("spawn the wrapper");
    let group = i32::try_from(child.id().expect("a running child")).expect("a pid");
    let input = child.stdin.take().expect("stdin was piped");
    let running = super::RunningSsoLogin::supervise(child, "/nonexistent".into(), false)
        .expect("supervise the wrapper");
    (running, group, input)
}

/// Once a group is empty its number can be reused, so a second signal could
/// reach a stranger.
#[cfg(unix)]
#[tokio::test]
async fn a_login_signals_its_process_group_only_once() {
    use super::daemon::SIGNALLED;

    for way in ["wait and drop", "wait and stop", "stop", "drop"] {
        SIGNALLED.with_borrow_mut(Vec::clear);
        let (mut running, group, input) = supervised_wrapper();
        let step = tokio::time::timeout(Duration::from_secs(10), running.next_step())
            .await
            .expect("a first step");
        let SsoLoginStep::Url(url) = step else {
            panic!("the wrapper's child is printed first");
        };
        let child = url.rsplit('/').next().expect("the child's pid").to_string();
        let state = process_state(&child).expect("the child is running");
        assert!(!state.is_empty() && !state.starts_with('Z'), "{state}");
        let supervised = async {
            match way {
                "wait and drop" => {
                    drop(input);
                    running.wait().await;
                    drop(running);
                }
                "wait and stop" => {
                    drop(input);
                    running.wait().await;
                    running.stop().await;
                }
                "stop" => running.stop().await,
                _ => drop(running),
            }
        };
        tokio::time::timeout(Duration::from_secs(10), supervised)
            .await
            .expect("the login ends");

        assert_eq!(SIGNALLED.with_borrow(Vec::clone), [group], "{way}");
        assert_child_ends(&child);
    }
}

/// The state `ps` gives for `pid`; `None` when there is no such process.
#[cfg(unix)]
fn process_state(pid: &str) -> Option<String> {
    let output = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .expect("run ps");
    let state = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if output.status.success() {
        return Some(state);
    }
    assert!(
        output.status.code() == Some(1) && state.is_empty() && output.stderr.is_empty(),
        "ps failed for {pid}: {output:?}"
    );
    None
}

/// The wrapper's child is reaped by init, so this waits, bounded, for that.
#[cfg(unix)]
fn assert_child_ends(pid: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while process_state(pid).is_some_and(|state| !state.starts_with('Z')) {
        assert!(
            std::time::Instant::now() < deadline,
            "the wrapper's child {pid} survived"
        );
        std::thread::yield_now();
    }
}
