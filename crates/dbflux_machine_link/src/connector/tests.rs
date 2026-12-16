use super::*;

fn report(code: Option<i32>, stderr: &str) -> ExitReport {
    ExitReport {
        code,
        stderr: stderr.to_string(),
    }
}

#[test]
fn a_refused_host_key_is_a_pin_mismatch() {
    for stderr in [
        "Host key verification failed.\n",
        "@@@ WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED! @@@\nHost key verification failed.\n",
        "No ED25519 host key is known for vps.example.com and you have requested strict checking.\nHost key verification failed.\n",
    ] {
        assert_eq!(
            classify_exit(&report(Some(255), stderr)),
            Failure::Pin(PinProblem::HostKeyRejected),
            "{stderr}"
        );
    }
}

#[test]
fn a_server_without_an_ed25519_host_key_is_a_clear_stop_not_an_unreachable_retry() {
    let stderr = "Unable to negotiate with 192.0.2.10 port 22: no matching host key type found. Their offer: rsa-sha2-512,rsa-sha2-256\n";

    assert_eq!(
        classify_exit(&report(Some(255), stderr)),
        Failure::Pin(PinProblem::HostKeyTypeUnsupported)
    );
}

#[test]
fn every_other_ssh_failure_is_unreachable_with_its_reason() {
    let failure = classify_exit(&report(
        Some(255),
        "operator@vps.example.com: Permission denied (publickey).\n",
    ));

    assert_eq!(
        failure,
        Failure::Unreachable(UnreachableReason::Ssh {
            exit_code: Some(255),
            detail: "operator@vps.example.com: Permission denied (publickey).".to_string(),
        })
    );
}

#[test]
fn a_silent_exit_says_so_and_a_hostile_stderr_is_neutralised() {
    assert_eq!(
        classify_exit(&report(Some(1), "")),
        Failure::Unreachable(UnreachableReason::Ssh {
            exit_code: Some(1),
            detail: "no output".to_string(),
        })
    );

    let failure = classify_exit(&report(None, "\u{1b}]0;owned\u{7}\nconnection refused"));
    let Failure::Unreachable(UnreachableReason::Ssh { detail, .. }) = failure else {
        panic!("not a pin mismatch");
    };
    assert!(detail.chars().all(|c| c.is_ascii_graphic() || c == ' '));
    assert!(detail.contains("connection refused"));
}

#[test]
fn a_very_long_stderr_is_truncated() {
    let Failure::Unreachable(UnreachableReason::Ssh { detail, .. }) =
        classify_exit(&report(Some(255), &"x".repeat(10_000)))
    else {
        panic!("not a pin mismatch");
    };

    assert_eq!(detail.chars().count(), 200);
}
