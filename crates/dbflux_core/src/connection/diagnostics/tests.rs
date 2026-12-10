use std::time::Duration;

use super::*;

fn check(step: DiagnosticStep, outcome: CheckOutcome) -> CheckResult {
    CheckResult::new(step, outcome, CheckSummary::ConfigurationValid)
}

fn report(checks: Vec<CheckResult>) -> DiagnosticReport {
    DiagnosticReport {
        profile_name: "prod".to_string(),
        driver_name: "PostgreSQL".to_string(),
        checks,
        total_duration: Duration::from_millis(1500),
    }
}

#[test]
fn steps_have_run_order_numbers_and_groups() {
    let numbers: Vec<u8> = DiagnosticStep::ALL.iter().map(|s| s.number()).collect();
    assert_eq!(numbers, (1..=10).collect::<Vec<u8>>());

    for (index, step) in DiagnosticStep::ALL.iter().enumerate() {
        let expected = if index < 5 {
            DiagnosticGroup::ReachServer
        } else {
            DiagnosticGroup::UseDatabase
        };
        assert_eq!(step.group(), expected);
    }

    assert!(DiagnosticStep::ALL.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn verdict_rules() {
    let passed = report(vec![
        check(DiagnosticStep::Configuration, CheckOutcome::Passed),
        check(DiagnosticStep::Tls, CheckOutcome::NotSupported),
        check(DiagnosticStep::SafeQuery, CheckOutcome::Skipped),
    ]);
    assert_eq!(passed.verdict(), DiagnosticVerdict::Passed);
    assert_eq!(report(vec![]).verdict(), DiagnosticVerdict::Passed);

    for outcome in [CheckOutcome::Warning, CheckOutcome::Limited] {
        let degraded = report(vec![
            check(DiagnosticStep::Configuration, CheckOutcome::Passed),
            check(DiagnosticStep::BasicPermissions, outcome),
        ]);
        assert_eq!(degraded.verdict(), DiagnosticVerdict::Degraded);
    }

    let failed = report(vec![
        check(DiagnosticStep::BasicPermissions, CheckOutcome::Limited),
        check(DiagnosticStep::Dns, CheckOutcome::Failed),
    ]);
    assert_eq!(failed.verdict(), DiagnosticVerdict::Failed);
}

#[test]
fn failing_step_is_the_first_failed_check() {
    let report = report(vec![
        check(DiagnosticStep::Configuration, CheckOutcome::Passed),
        check(DiagnosticStep::Dns, CheckOutcome::Failed),
        check(DiagnosticStep::Tls, CheckOutcome::Failed),
    ]);
    assert_eq!(
        report.failing_step().map(|c| c.step),
        Some(DiagnosticStep::Dns)
    );

    assert!(
        super::DiagnosticReport {
            checks: vec![],
            ..report
        }
        .failing_step()
        .is_none()
    );
}

#[test]
fn counts_each_outcome() {
    let report = report(vec![
        check(DiagnosticStep::Configuration, CheckOutcome::Passed),
        check(DiagnosticStep::Dns, CheckOutcome::Passed),
        check(DiagnosticStep::Tls, CheckOutcome::Warning),
        check(DiagnosticStep::BasicPermissions, CheckOutcome::Limited),
        check(DiagnosticStep::Authentication, CheckOutcome::Failed),
        check(DiagnosticStep::MetadataAccess, CheckOutcome::NotSupported),
        check(DiagnosticStep::SafeQuery, CheckOutcome::Skipped),
    ]);
    assert_eq!(
        report.counts(),
        OutcomeCounts {
            passed: 2,
            warning: 1,
            limited: 1,
            failed: 1,
            not_supported: 1,
            skipped: 1,
        }
    );
}

#[test]
fn markdown_of_a_failing_report() {
    let report = report(vec![
        CheckResult::new(
            DiagnosticStep::Configuration,
            CheckOutcome::Passed,
            CheckSummary::ConfigurationValid,
        )
        .with_duration(Duration::from_millis(3)),
        CheckResult::new(
            DiagnosticStep::Authentication,
            CheckOutcome::Failed,
            CheckSummary::Error {
                message: "authentication failed".to_string(),
            },
        )
        .with_details(vec!["code 28P01".to_string()])
        .with_fix(SuggestedFix::CheckCredentials)
        .with_duration(Duration::from_millis(1200)),
        CheckResult::new(
            DiagnosticStep::SafeQuery,
            CheckOutcome::Skipped,
            CheckSummary::SkippedNeedsSignIn,
        ),
    ]);

    let expected = "\
# Connection diagnostics

- **Profile:** prod
- **Driver:** PostgreSQL
- **Verdict:** Failed
- **Checks:** 1 Passed, 0 Warning, 0 Limited, 1 Failed, 0 Not supported, 1 Skipped
- **Duration:** 1.5 s

| # | Step | Outcome | Summary | Duration |
|---|---|---|---|---|
| 1 | Configuration | Passed | Configuration is valid | 3 ms |
| 6 | Authentication | Failed | authentication failed | 1.2 s |
| 10 | Safe query | Skipped | Needs a successful sign-in | - |

### 6. Authentication — Failed

- code 28P01
- **Suggested fix:** Check the user name, the password and the auth profile.
";

    assert_eq!(report.to_markdown(&EnglishReportText), expected);
}

#[test]
fn markdown_redacts_secrets_everywhere() {
    let report = DiagnosticReport {
        profile_name: "db password=hunter2".to_string(),
        driver_name: "PostgreSQL".to_string(),
        checks: vec![
            CheckResult::new(
                DiagnosticStep::Authentication,
                CheckOutcome::Failed,
                CheckSummary::Error {
                    message: "cannot reach postgres://app:s3cr3t@db:5432/main".to_string(),
                },
            )
            .with_details(vec![
                "dsn postgres://app:s3cr3t@db:5432/main".to_string(),
                "options: Password=hunter2 host=db".to_string(),
                "TOKEN=abc123 and api_key='long secret'".to_string(),
            ]),
        ],
        total_duration: Duration::from_millis(5),
    };

    let markdown = report.to_markdown(&EnglishReportText);

    for (index, secret) in ["s3cr3t", "hunter2", "abc123", "long secret"]
        .iter()
        .enumerate()
    {
        assert!(
            !markdown.contains(secret),
            "test secret number {index} leaked"
        );
    }

    assert!(markdown.contains("postgres://app:[REDACTED]@db:5432/main"));
    assert!(markdown.contains("Password=[REDACTED] host=db"));
    assert!(markdown.contains("TOKEN=[REDACTED] and api_key=[REDACTED]"));
}

#[test]
fn redact_text_keeps_ordinary_text() {
    assert_eq!(redact_text("timeout=30 host=db"), "timeout=30 host=db");
    assert_eq!(redact_text("password="), "password=");
    assert_eq!(redact_text("no pairs here"), "no pairs here");
}

#[test]
fn signed_in_text_omits_the_fields_that_are_unknown() {
    let text = |user: Option<&str>, server_version: Option<&str>| {
        EnglishReportText.summary(&CheckSummary::Authenticated {
            user: user.map(str::to_string),
            server_version: server_version.map(str::to_string),
        })
    };

    assert_eq!(
        text(Some("app"), Some("16.2")),
        "Signed in as app on server 16.2"
    );
    assert_eq!(text(Some("app"), None), "Signed in as app");
    assert_eq!(text(None, Some("16.2")), "Signed in on server 16.2");
    assert_eq!(text(None, None), "Signed in");
}

#[test]
fn listed_objects_text_agrees_with_the_count() {
    let text = |count| EnglishReportText.summary(&CheckSummary::MetadataListed { count });

    assert_eq!(text(0), "Listed 0 objects");
    assert_eq!(text(1), "Listed 1 object");
    assert_eq!(text(12), "Listed 12 objects");
}

fn markdown_with_detail(detail: &str) -> String {
    let report = report(vec![
        check(DiagnosticStep::Authentication, CheckOutcome::Failed)
            .with_details(vec![detail.to_string()]),
    ]);

    report.to_markdown(&EnglishReportText)
}

#[test]
fn quoted_secret_does_not_end_at_an_escaped_quote() {
    assert_eq!(
        redact_text(r"password='a\'b' host=db"),
        "password=[REDACTED] host=db"
    );
    assert_eq!(
        redact_text(r#"password="a\"b" host=db"#),
        "password=[REDACTED] host=db"
    );
    assert_eq!(
        redact_text("password='a''b' host=db"),
        "password=[REDACTED] host=db"
    );

    let markdown = markdown_with_detail(r"password='a\'bsuffix' host=db");
    assert!(!markdown.contains("bsuffix"), "a test secret leaked");
}

#[test]
fn secret_with_spaces_around_the_separator_is_redacted() {
    assert_eq!(redact_text("password = hunter2"), "password = [REDACTED]");
    assert_eq!(redact_text("password= hunter2 x"), "password= [REDACTED] x");
    assert_eq!(redact_text("password =hunter2"), "password =[REDACTED]");
    assert_eq!(redact_text("api_key = 'a b' ok"), "api_key = [REDACTED] ok");

    let markdown = markdown_with_detail("password = hunter2");
    assert!(!markdown.contains("hunter2"), "a test secret leaked");
}

#[test]
fn secret_after_a_colon_is_redacted() {
    assert_eq!(redact_text("password: hunter2"), "password: [REDACTED]");
    assert_eq!(
        redact_text("token : abc123 host: db"),
        "token : [REDACTED] host: db"
    );

    let markdown = markdown_with_detail("login failed, password: hunter2");
    assert!(!markdown.contains("hunter2"), "a test secret leaked");
}

#[test]
fn assignments_nested_in_a_retained_quoted_value_are_redacted() {
    assert_eq!(
        redact_text("dsn='host=db password=demo' ok"),
        "dsn='host=db password=[REDACTED]' ok"
    );
    assert_eq!(
        redact_text(r#"options="user=a token: xyz""#),
        r#"options="user=a token: [REDACTED]""#
    );

    let markdown = markdown_with_detail("dsn='host=db password=demo'");
    assert!(!markdown.contains("demo"), "a test secret leaked");
}

#[test]
fn redact_text_keeps_text_that_only_resembles_a_secret() {
    for text in [
        "host=db port=5432",
        "passwordless login",
        "the password was rejected: try again",
        "host: db port: 5432",
        "dsn='host=db port=5432'",
    ] {
        assert_eq!(redact_text(text), text);
    }
}

fn cancelled(step: DiagnosticStep) -> CheckResult {
    CheckResult::new(step, CheckOutcome::Skipped, CheckSummary::SkippedCancelled)
}

#[test]
fn a_stopped_report_keeps_stopped_in_its_verdict_and_markdown() {
    let stopped = report(vec![
        check(DiagnosticStep::Configuration, CheckOutcome::Passed),
        cancelled(DiagnosticStep::Dns),
    ]);

    assert_eq!(stopped.verdict(), DiagnosticVerdict::Stopped);

    let markdown = stopped.to_markdown(&EnglishReportText);
    assert!(markdown.contains("- **Verdict:** Stopped\n"), "{markdown}");
    assert!(!markdown.contains("Verdict:** Passed"), "{markdown}");

    let stopped_with_warning = report(vec![
        check(DiagnosticStep::Configuration, CheckOutcome::Warning),
        cancelled(DiagnosticStep::Dns),
    ]);
    assert_eq!(stopped_with_warning.verdict(), DiagnosticVerdict::Stopped);
}

#[test]
fn a_failure_outranks_a_stop_in_the_verdict() {
    let failed_then_stopped = report(vec![
        check(DiagnosticStep::Dns, CheckOutcome::Failed),
        cancelled(DiagnosticStep::Tls),
    ]);

    assert_eq!(failed_then_stopped.verdict(), DiagnosticVerdict::Failed);
}

#[test]
fn skips_that_are_not_a_stop_keep_the_verdict() {
    let skipped = report(vec![
        check(DiagnosticStep::Configuration, CheckOutcome::Passed),
        CheckResult::new(
            DiagnosticStep::Tls,
            CheckOutcome::Skipped,
            CheckSummary::SkippedNeedsSignIn,
        ),
    ]);

    assert_eq!(skipped.verdict(), DiagnosticVerdict::Passed);
}

#[test]
fn authorization_headers_are_redacted() {
    assert_eq!(
        redact_text("Authorization: Bearer abc.def.ghi"),
        "Authorization: [REDACTED]"
    );
    assert_eq!(
        redact_text("authorization=Basic dXNlcjpwYXNz"),
        "authorization=[REDACTED]"
    );
    assert_eq!(
        redact_text("Proxy-Authorization: Basic dXNlcjpwYXNz"),
        "Proxy-Authorization: [REDACTED]"
    );
    assert_eq!(
        redact_text("sent\nAuthorization: Bearer abc123\nnext line"),
        "sent\nAuthorization: [REDACTED]\nnext line"
    );

    let markdown = markdown_with_detail("Proxy-Authorization: Basic dXNlcjpwYXNz");
    assert!(!markdown.contains("dXNlcjpwYXNz"), "a test secret leaked");
}

#[test]
fn bare_bearer_tokens_are_redacted() {
    assert_eq!(
        redact_text("rejected Bearer eyJhbGciOi.payload.sig by server"),
        "rejected Bearer [REDACTED] by server"
    );
    assert_eq!(redact_text("bearer abc123"), "bearer [REDACTED]");

    let markdown = markdown_with_detail("got Bearer tok-9f8e7d");
    assert!(!markdown.contains("9f8e7d"), "a test secret leaked");
}

#[test]
fn quoted_keys_are_recognized() {
    assert_eq!(
        redact_text(r#"{"authToken":"x1","host":"db"}"#),
        r#"{"authToken":[REDACTED],"host":"db"}"#
    );
    assert_eq!(
        redact_text(r#""password": "x""#),
        r#""password": [REDACTED]"#
    );
    assert_eq!(redact_text("'token'='x'"), "'token'=[REDACTED]");
    assert_eq!(
        redact_text(r#"{"Authorization": "Bearer abc"}"#),
        r#"{"Authorization": [REDACTED]}"#
    );

    let markdown = markdown_with_detail(r#"{"authToken":"sekret"}"#);
    assert!(!markdown.contains("sekret"), "a test secret leaked");
}

#[test]
fn an_ampersand_inside_a_value_stays_part_of_it() {
    assert_eq!(redact_text("password=alpha&omega"), "password=[REDACTED]");
    assert_eq!(
        redact_text("password=alpha&omega host=db"),
        "password=[REDACTED] host=db"
    );

    let markdown = markdown_with_detail("password=alpha&omega");
    assert!(!markdown.contains("omega"), "a test secret leaked");
}

#[test]
fn an_ampersand_before_a_new_pair_ends_the_value() {
    assert_eq!(
        redact_text("?user=app&password=hunter2&sslmode=require"),
        "?user=app&password=[REDACTED]&sslmode=require"
    );
    assert_eq!(
        redact_text("password=a;host=db"),
        "password=[REDACTED];host=db"
    );
}

#[test]
fn an_unquoted_value_still_ends_at_whitespace() {
    // Where an unquoted value ends cannot be known; documented limit.
    assert_eq!(
        redact_text("password=correct horse"),
        "password=[REDACTED] horse"
    );
}

#[test]
fn redact_text_keeps_authorization_and_bearer_prose() {
    for text in [
        "Authorization failed for user app",
        "authorization: failed for user app",
        "bearer of bad news",
        "Bearer authentication",
        "Basic: not a header",
    ] {
        assert_eq!(redact_text(text), text);
    }
}

#[test]
fn repeated_bearer_words_without_a_token_are_kept() {
    let text = "bearer".repeat(20_000);

    assert_eq!(redact_text(&text), text);
}

/// Pins the documented limits in docs/CONNECTION_DIAGNOSTICS.md.
#[test]
fn documented_redaction_limits_hold() {
    assert_eq!(
        redact_text(r#""password (primary)"=hunter2"#),
        r#""password (primary)"=hunter2"#
    );
    assert_eq!(
        redact_text("bearer abc123!secret"),
        "bearer [REDACTED]!secret"
    );
}
