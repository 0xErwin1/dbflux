// Explicit imports rather than a parent glob: combining `use super::*` with
// `#[gpui::test]` sends the gpui_macros expansion into unbounded recursion.
use std::time::Duration;

use dbflux_app::diagnostics::DiagnosticProgress;
use dbflux_components::accessibility::{accessibility_node, accessible_name};
use dbflux_core::{
    CheckOutcome, CheckResult, CheckSummary, DiagnosticReport, DiagnosticStep, DiagnosticVerdict,
    EnglishReportText, ReportLabel, ReportText, SuggestedFix,
};
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use gpui::{Entity, TestAppContext, VisualTestContext};

use super::super::keyboard_coverage_tests::open_manager;
use super::super::{ActiveTab, ConnectionManagerWindow, FormFocus};
use super::view::{row_duration, running_counts};
use super::{DiagnosticsPhase, TabBadge, UiReportText};

fn open_postgres_form(
    cx: &mut TestAppContext,
) -> (Entity<ConnectionManagerWindow>, &mut VisualTestContext) {
    let (manager, window) = open_manager(cx);
    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            manager.select_driver("postgres", window, cx)
        });
    });
    window.run_until_parked();

    (manager, window)
}

fn passed(step: DiagnosticStep) -> CheckResult {
    CheckResult::new(step, CheckOutcome::Passed, CheckSummary::ConfigurationValid)
        .with_duration(Duration::from_millis(4))
}

fn report(checks: Vec<CheckResult>) -> DiagnosticReport {
    DiagnosticReport {
        profile_name: "shop-prod".to_string(),
        driver_name: "PostgreSQL".to_string(),
        checks,
        total_duration: Duration::from_millis(1400),
    }
}

/// Five passed steps, a failed Authentication whose raw error carries a
/// password, and the four steps that could not run.
fn failed_report() -> DiagnosticReport {
    let mut checks: Vec<CheckResult> = DiagnosticStep::ALL[..5]
        .iter()
        .copied()
        .map(passed)
        .collect();
    checks.push(
        CheckResult::new(
            DiagnosticStep::Authentication,
            CheckOutcome::Failed,
            CheckSummary::Error {
                message: "password rejected".to_string(),
            },
        )
        .with_details(vec![
            "FATAL 28P01: could not sign in with password=hunter2 for app_readonly".to_string(),
        ])
        .with_fix(SuggestedFix::CheckCredentials),
    );
    checks.extend(DiagnosticStep::ALL[6..].iter().map(|step| {
        CheckResult::new(
            *step,
            CheckOutcome::Skipped,
            CheckSummary::SkippedNeedsSignIn,
        )
    }));

    report(checks)
}

/// Eight passed steps, one warning and one limited step.
fn degraded_report() -> DiagnosticReport {
    let mut checks: Vec<CheckResult> = DiagnosticStep::ALL[..7]
        .iter()
        .copied()
        .map(passed)
        .collect();
    checks.push(
        CheckResult::new(
            DiagnosticStep::BasicPermissions,
            CheckOutcome::Limited,
            CheckSummary::PrivilegesReadOnly { user: None },
        )
        .with_fix(SuggestedFix::RequestPrivileges),
    );
    checks.push(passed(DiagnosticStep::MetadataAccess));
    checks.push(
        CheckResult::new(
            DiagnosticStep::SafeQuery,
            CheckOutcome::Warning,
            CheckSummary::SlowResponse {
                latency: Duration::from_millis(412),
            },
        )
        .with_fix(SuggestedFix::RetryLater),
    );

    report(checks)
}

fn passed_report() -> DiagnosticReport {
    report(DiagnosticStep::ALL.iter().copied().map(passed).collect())
}

fn has_node(frame: &gpui::AccessibilityFrame, id: &str) -> bool {
    frame.nodes().any(|(_, node)| node.id() == id)
}

fn every_summary() -> Vec<CheckSummary> {
    let latency = Duration::from_millis(12);

    vec![
        CheckSummary::ConfigurationValid,
        CheckSummary::Error {
            message: "boom".to_string(),
        },
        CheckSummary::Resolved {
            addresses: vec!["10.0.0.1".to_string(), "10.0.0.2".to_string()],
        },
        CheckSummary::NoTunnelOrProxy,
        CheckSummary::TunnelAndProxyReady,
        CheckSummary::Reachable {
            address: "10.0.0.1:5432".to_string(),
            latency,
        },
        CheckSummary::TlsNegotiated {
            version: Some("TLSv1.3".to_string()),
            cipher: None,
        },
        CheckSummary::TlsNotUsed,
        CheckSummary::Authenticated {
            user: Some("app".to_string()),
            server_version: None,
        },
        CheckSummary::DatabaseSelected {
            database: "shop".to_string(),
        },
        CheckSummary::PrivilegesWritable { user: None },
        CheckSummary::PrivilegesReadOnly {
            user: Some("app".to_string()),
        },
        CheckSummary::PrivilegesUnknown,
        CheckSummary::MetadataListed { count: 42 },
        CheckSummary::QueryAnswered { latency },
        CheckSummary::SlowResponse { latency },
        CheckSummary::SkippedNeedsSignIn,
        CheckSummary::SkippedEarlierStepFailed,
        CheckSummary::SkippedCancelled,
        CheckSummary::NotSupportedByDriver,
        CheckSummary::NotApplicable,
    ]
}

const EVERY_OUTCOME: [CheckOutcome; 6] = [
    CheckOutcome::Passed,
    CheckOutcome::Warning,
    CheckOutcome::Limited,
    CheckOutcome::Failed,
    CheckOutcome::NotSupported,
    CheckOutcome::Skipped,
];

const EVERY_FIX: [SuggestedFix; 9] = [
    SuggestedFix::CheckConfiguration,
    SuggestedFix::CheckHostName,
    SuggestedFix::CheckNetworkPath,
    SuggestedFix::CheckTunnelAndProxy,
    SuggestedFix::CheckTlsSettings,
    SuggestedFix::CheckCredentials,
    SuggestedFix::CheckDatabaseName,
    SuggestedFix::RequestPrivileges,
    SuggestedFix::RetryLater,
];

const EVERY_LABEL: [ReportLabel; 11] = [
    ReportLabel::Title,
    ReportLabel::Profile,
    ReportLabel::Driver,
    ReportLabel::Verdict,
    ReportLabel::Counts,
    ReportLabel::TotalDuration,
    ReportLabel::Step,
    ReportLabel::Outcome,
    ReportLabel::Summary,
    ReportLabel::Duration,
    ReportLabel::SuggestedFix,
];

const EVERY_VERDICT: [DiagnosticVerdict; 3] = [
    DiagnosticVerdict::Passed,
    DiagnosticVerdict::Degraded,
    DiagnosticVerdict::Failed,
];

/// The catalog carries a translation for every step, outcome, verdict, label,
/// summary and fix, and the English catalog reads exactly like the core's
/// English fallback, so the Markdown of an English UI is unchanged.
#[test]
fn the_report_text_translates_every_step_outcome_summary_and_fix() {
    let ui = UiReportText;
    let english = EnglishReportText;
    let untranslated = |text: &str| text.is_empty() || text.starts_with("connection_diagnostics.");

    for step in DiagnosticStep::ALL {
        let name = ui.step_name(step);
        assert!(!untranslated(&name), "{step:?}: {name}");
        assert_eq!(name, english.step_name(step), "{step:?}");
    }

    for outcome in EVERY_OUTCOME {
        let label = ui.outcome_label(outcome);
        assert!(!untranslated(&label), "{outcome:?}: {label}");
        assert_eq!(label, english.outcome_label(outcome), "{outcome:?}");
    }

    for verdict in EVERY_VERDICT {
        let label = ui.verdict_label(verdict);
        assert!(!untranslated(&label), "{verdict:?}: {label}");
        assert_eq!(label, english.verdict_label(verdict), "{verdict:?}");
    }

    for label in EVERY_LABEL {
        let text = ui.label(label);
        assert!(!untranslated(&text), "{label:?}: {text}");
        assert_eq!(text, english.label(label), "{label:?}");
    }

    for summary in every_summary() {
        let text = ui.summary(&summary);
        assert!(!untranslated(&text), "{summary:?}: {text}");
        assert!(
            !text.contains("%{"),
            "{summary:?} left a placeholder: {text}"
        );
    }

    for fix in EVERY_FIX {
        let text = ui.suggested_fix(fix);
        assert!(!untranslated(&text), "{fix:?}: {text}");
        assert_eq!(text, english.suggested_fix(fix), "{fix:?}");
    }
}

/// Every other shipped language answers the same keys with its own text.
#[test]
fn the_other_locales_translate_the_diagnostics_catalog() {
    for key_probe in [
        ("connection_diagnostics.tab", "Diagnostics"),
        ("connection_diagnostics.action.diagnose", "Diagnose"),
        (
            "connection_diagnostics.step.authentication",
            "Authentication",
        ),
        (
            "connection_diagnostics.fix.retry_later",
            "Retry later or check the server load.",
        ),
    ] {
        let (key, english) = key_probe;
        assert_eq!(dbflux_i18n::t!(key, locale = "en"), english);

        for locale in ["es", "pt_BR", "ko", "zh_Hans"] {
            let translated = dbflux_i18n::t!(key, locale = locale);
            assert_ne!(translated, english, "{key} in {locale}");
            assert!(
                !translated.starts_with("connection_diagnostics."),
                "{key} in {locale}"
            );
        }
    }
}

#[gpui::test]
fn the_diagnostics_tab_opens_from_its_trigger_and_shows_the_idle_state(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);
    let capture = FrameCapture::observe(window);

    let frame = capture.frame(window);
    assert!(
        has_node(&frame, "tab-diagnostics"),
        "the fifth tab is drawn"
    );
    assert_eq!(
        accessible_name(&frame, "tab-diagnostics").as_deref(),
        Some("Diagnostics"),
        "no badge before a run"
    );
    assert!(!has_node(&frame, "diag-idle"));

    let trigger = window
        .debug_bounds("tab-diagnostics")
        .expect("the tab trigger is drawn");
    window.simulate_click(trigger.center(), gpui::Modifiers::default());
    window.run_until_parked();

    assert_eq!(
        window.update(|_, cx| manager.read(cx).active_tab),
        ActiveTab::Diagnostics
    );
    let frame = capture.frame(window);
    assert!(has_node(&frame, "diag-idle"), "the idle explanation shows");
    assert!(
        has_node(&frame, "conn-diagnose"),
        "Diagnose is in the footer"
    );
}

#[gpui::test]
fn diagnose_is_disabled_while_a_run_is_live(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);
    let capture = FrameCapture::observe(window);

    let idle = capture.frame(window);
    let idle_node = accessibility_node(&idle, "conn-diagnose").expect("Diagnose is drawn");
    assert!(!idle_node.is_disabled(), "Diagnose works when idle");

    let cancel = window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            let cancel = manager.diagnostics.show_running("shop-prod");
            manager.active_tab = ActiveTab::Diagnostics;
            cx.notify();
            cancel
        })
    });
    window.run_until_parked();

    let running = capture.frame(window);
    let running_node = accessibility_node(&running, "conn-diagnose").expect("Diagnose is drawn");
    assert!(
        running_node.is_disabled(),
        "Diagnose is disabled while running"
    );
    assert!(has_node(&running, "diag-stop"), "Stop replaces Run again");
    assert!(!has_node(&running, "diag-run-again"));

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| manager.start_diagnostics(window, cx))
    });
    assert!(
        !cancel.is_cancelled(),
        "a second run does not replace or cancel the live one"
    );
    assert!(window.update(|_, cx| manager.read(cx).diagnostics.is_running()));

    window.update(|_, cx| manager.update(cx, |manager, cx| manager.stop_diagnostics(cx)));
    assert!(cancel.is_cancelled(), "Stop cancels the run's token");
}

#[gpui::test]
fn the_tab_badge_follows_the_last_report(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);
    let capture = FrameCapture::observe(window);

    let badge_of = |window: &mut VisualTestContext, report: Option<DiagnosticReport>| {
        window.update(|_, cx| {
            manager.update(cx, |manager, cx| {
                match report {
                    Some(report) => manager.diagnostics.show_report(report, false),
                    None => manager.reset_diagnostics(),
                }
                cx.notify();
                manager.diagnostics.tab_badge()
            })
        })
    };

    assert_eq!(
        badge_of(window, Some(failed_report())),
        Some(TabBadge::Failed)
    );
    let name = accessible_name(&capture.frame(window), "tab-diagnostics").unwrap_or_default();
    assert!(
        name.contains("Failed"),
        "a failed report badges the tab: {name}"
    );

    assert_eq!(
        badge_of(window, Some(degraded_report())),
        Some(TabBadge::Attention(2)),
        "one warning plus one limited check"
    );
    let name = accessible_name(&capture.frame(window), "tab-diagnostics").unwrap_or_default();
    assert!(
        name.contains('2'),
        "a degraded report counts its findings: {name}"
    );

    assert_eq!(badge_of(window, Some(passed_report())), None);
    let name = accessible_name(&capture.frame(window), "tab-diagnostics").unwrap_or_default();
    assert_eq!(name, "Diagnostics", "a passed report adds no badge");

    assert_eq!(
        badge_of(window, None),
        None,
        "starting over clears the badge"
    );
}

#[gpui::test]
fn the_report_shows_its_summary_groups_rows_and_actions(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);
    let capture = FrameCapture::observe(window);

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.diagnostics.show_report(failed_report(), false);
            manager.active_tab = ActiveTab::Diagnostics;
            cx.notify();
        })
    });
    window.run_until_parked();

    let frame = capture.frame(window);
    for id in [
        "diag-summary",
        "diag-counts",
        "diag-copy-markdown",
        "diag-run-again",
        "diag-detail-6",
        "diag-go-to-auth",
        "diag-footnote",
    ] {
        assert!(
            has_node(&frame, id),
            "{id} is drawn for a failed Authentication"
        );
    }
    for number in 1..=10 {
        assert!(
            has_node(&frame, &format!("diag-row-{number}")),
            "row {number}"
        );
    }
    assert!(
        !has_node(&frame, "diag-detail-1"),
        "passed rows have no detail block"
    );

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.diagnostics.show_report(degraded_report(), false);
            cx.notify();
        })
    });
    window.run_until_parked();

    let frame = capture.frame(window);
    assert!(
        has_node(&frame, "diag-detail-8"),
        "a limited step explains itself"
    );
    assert!(
        has_node(&frame, "diag-detail-10"),
        "a warning explains itself"
    );
    assert!(
        !has_node(&frame, "diag-go-to-auth"),
        "only a failed sign-in links to the credentials"
    );
}

#[gpui::test]
fn copy_as_markdown_writes_the_redacted_report_to_the_clipboard(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.diagnostics.show_report(failed_report(), false);
            manager.copy_diagnostics_markdown(cx);
        })
    });

    let markdown = window
        .read_from_clipboard()
        .and_then(|item| item.text())
        .expect("the report reached the clipboard");

    assert!(markdown.contains("[REDACTED]"), "{markdown}");
    assert!(
        !markdown.contains("hunter2"),
        "the password leaked: {markdown}"
    );
    assert!(
        markdown.starts_with("# Connection diagnostics"),
        "{markdown}"
    );
    assert!(markdown.contains("shop-prod"), "{markdown}");
    assert!(
        markdown.contains("Check the user name, the password and the auth profile."),
        "the suggested fix is part of the report: {markdown}"
    );
}

#[gpui::test]
fn copy_as_markdown_does_nothing_without_a_report(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|_, cx| manager.update(cx, |manager, cx| manager.copy_diagnostics_markdown(cx)));

    assert!(window.read_from_clipboard().is_none());
}

#[gpui::test]
fn progress_events_update_the_rows_and_the_report_replaces_them(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.diagnostics.show_running("shop-prod");
            manager.apply_diagnostic_progress(
                DiagnosticProgress::StepFinished(passed(DiagnosticStep::Configuration)),
                cx,
            );
            manager.apply_diagnostic_progress(
                DiagnosticProgress::StepStarted(DiagnosticStep::Dns),
                cx,
            );

            let DiagnosticsPhase::Running(running) = &manager.diagnostics.phase else {
                panic!("the run is still live");
            };
            assert_eq!(running.finished.len(), 1);
            assert_eq!(running.current, Some(DiagnosticStep::Dns));
            assert_eq!(running.step_number(), 2);

            manager.finish_diagnostics(passed_report(), cx);
            assert!(!manager.diagnostics.is_running());
            assert_eq!(
                manager.diagnostics.report().map(DiagnosticReport::verdict),
                Some(DiagnosticVerdict::Passed)
            );
        })
    });
}

#[gpui::test]
fn the_footer_row_reaches_diagnose_from_test_connection(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            manager.form_focus = FormFocus::TestConnection;
            let handle = manager.focus_handle.clone();
            window.focus(&handle, cx);
        })
    });

    window.simulate_keystrokes("l");
    assert_eq!(
        window.update(|_, cx| manager.read(cx).form_focus),
        FormFocus::Diagnose,
        "Right from Test connection lands on Diagnose"
    );

    window.simulate_keystrokes("l");
    assert_eq!(
        window.update(|_, cx| manager.read(cx).form_focus),
        FormFocus::Save
    );

    window.simulate_keystrokes("h h");
    assert_eq!(
        window.update(|_, cx| manager.read(cx).form_focus),
        FormFocus::TestConnection
    );
}

#[gpui::test]
fn the_diagnostics_ring_reaches_every_button_of_the_report(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.diagnostics.show_report(failed_report(), false);
            manager.active_tab = ActiveTab::Diagnostics;
            cx.notify();
            assert_eq!(
                manager.diagnostics_stops(),
                vec![
                    FormFocus::Name,
                    FormFocus::DiagCopy,
                    FormFocus::DiagRunAgain,
                    FormFocus::DiagGoToAuth,
                    FormFocus::TestConnection,
                    FormFocus::Diagnose,
                    FormFocus::Save,
                ]
            );

            manager.diagnostics.show_report(passed_report(), false);
            assert!(
                !manager
                    .diagnostics_stops()
                    .contains(&FormFocus::DiagGoToAuth),
                "no credentials link without a failed sign-in"
            );

            manager.diagnostics.show_running("shop-prod");
            assert!(manager.diagnostics_stops().contains(&FormFocus::DiagStop));
            assert!(!manager.diagnostics_stops().contains(&FormFocus::DiagCopy));
        })
    });
}

#[gpui::test]
fn go_to_authentication_moves_to_the_credentials(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.diagnostics.show_report(failed_report(), false);
            manager.active_tab = ActiveTab::Diagnostics;
            manager.go_to_authentication(cx);
            assert_eq!(manager.active_tab, ActiveTab::Main);
            assert_eq!(manager.form_focus, FormFocus::User);
        })
    });
}

/// Diagnose validates and builds the profile like Test connection, switches to
/// the tab, runs on the background executor and ends with the report of the
/// first step that could not pass (nothing listens on port 1).
#[gpui::test]
fn diagnose_runs_against_the_form_and_shows_the_report(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            for (field, value) in [("host", "127.0.0.1"), ("port", "1")] {
                manager
                    .form
                    .driver_inputs
                    .get(field)
                    .expect("the Postgres form has the field")
                    .clone()
                    .update(cx, |input, cx| input.set_value(value, window, cx));
            }
            manager
                .form
                .input_name
                .update(cx, |input, cx| input.set_value("local", window, cx));
            manager.start_diagnostics(window, cx);

            assert_eq!(manager.active_tab, ActiveTab::Diagnostics);
            assert!(manager.diagnostics.is_running(), "the run starts at once");
        })
    });

    for _ in 0..200 {
        window.executor().advance_clock(Duration::from_millis(100));
        window.run_until_parked();

        if !window.update(|_, cx| manager.read(cx).diagnostics.is_running()) {
            break;
        }
    }

    let verdict = window.update(|_, cx| {
        manager
            .read(cx)
            .diagnostics
            .report()
            .map(DiagnosticReport::verdict)
    });
    assert_eq!(
        verdict,
        Some(DiagnosticVerdict::Failed),
        "the run ended with a report"
    );
}

#[test]
fn signed_in_and_listed_text_read_like_the_english_fallback_without_unknown() {
    let ui = UiReportText;
    let english = EnglishReportText;
    let authenticated =
        |user: Option<&str>, server_version: Option<&str>| CheckSummary::Authenticated {
            user: user.map(str::to_string),
            server_version: server_version.map(str::to_string),
        };

    for summary in [
        authenticated(Some("app"), Some("16.2")),
        authenticated(Some("app"), None),
        authenticated(None, Some("16.2")),
        authenticated(None, None),
        CheckSummary::MetadataListed { count: 0 },
        CheckSummary::MetadataListed { count: 1 },
        CheckSummary::MetadataListed { count: 7 },
    ] {
        let text = ui.summary(&summary);

        assert_eq!(text, english.summary(&summary), "{summary:?}");
        assert!(!text.contains("unknown"), "{summary:?}: {text}");
    }

    assert_eq!(ui.summary(&authenticated(None, None)), "Signed in");
    assert_eq!(
        ui.summary(&CheckSummary::MetadataListed { count: 1 }),
        "Listed 1 object"
    );
}

#[test]
fn the_other_locales_translate_the_signed_in_and_listed_variants() {
    for key in [
        "connection_diagnostics.summary.authenticated.both",
        "connection_diagnostics.summary.authenticated.user_only",
        "connection_diagnostics.summary.authenticated.version_only",
        "connection_diagnostics.summary.authenticated.neither",
        "connection_diagnostics.summary.metadata_listed.one",
        "connection_diagnostics.summary.metadata_listed.many",
    ] {
        for locale in ["en", "es", "pt_BR", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(
                !text.contains("connection_diagnostics."),
                "{key} in {locale}"
            );
        }
    }
}

#[test]
fn rows_that_did_not_run_show_no_duration() {
    let measured = Duration::from_millis(12);

    for outcome in [CheckOutcome::Skipped, CheckOutcome::NotSupported] {
        let result = CheckResult::new(
            DiagnosticStep::Tls,
            outcome,
            CheckSummary::NotSupportedByDriver,
        )
        .with_duration(measured);

        assert_eq!(row_duration(&result), "", "{outcome:?}");
    }

    let ran = CheckResult::new(
        DiagnosticStep::Tls,
        CheckOutcome::Passed,
        CheckSummary::ConfigurationValid,
    )
    .with_duration(measured);
    assert_eq!(row_duration(&ran), "12 ms");

    let unmeasured = CheckResult::new(
        DiagnosticStep::Tls,
        CheckOutcome::Passed,
        CheckSummary::ConfigurationValid,
    );
    assert_eq!(row_duration(&unmeasured), "");
}

#[test]
fn the_running_counts_show_passed_and_failures_but_not_skipped() {
    let skipped = CheckResult::new(
        DiagnosticStep::TunnelAndProxy,
        CheckOutcome::Skipped,
        CheckSummary::NoTunnelOrProxy,
    );
    let unsupported = CheckResult::new(
        DiagnosticStep::Tls,
        CheckOutcome::NotSupported,
        CheckSummary::NotSupportedByDriver,
    );
    let counts = running_counts(&[
        passed(DiagnosticStep::Configuration),
        skipped,
        unsupported,
        passed(DiagnosticStep::Dns),
    ]);

    assert_eq!(counts.passed, 2);
    assert_eq!(counts.skipped, 0);
    assert_eq!(counts.not_supported, 0);
}

#[gpui::test]
fn stop_leaves_the_running_phase_even_when_the_worker_never_returns(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);

    let cancel = window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            let cancel = manager.diagnostics.show_running("shop-prod");
            manager.apply_diagnostic_progress(
                DiagnosticProgress::StepFinished(passed(DiagnosticStep::Configuration)),
                cx,
            );
            manager.apply_diagnostic_progress(
                DiagnosticProgress::StepStarted(DiagnosticStep::Tls),
                cx,
            );
            cancel
        })
    });

    window.update(|_, cx| manager.update(cx, |manager, cx| manager.stop_diagnostics(cx)));

    assert!(cancel.is_cancelled());
    window.update(|_, cx| {
        let diagnostics = &manager.read(cx).diagnostics;
        assert!(
            !diagnostics.is_running(),
            "Stop does not wait for the worker"
        );

        let report = diagnostics.report().expect("the stopped report is shown");
        assert_eq!(report.checks.len(), DiagnosticStep::ALL.len());
        assert_eq!(report.checks[0].outcome, CheckOutcome::Passed);
        for check in &report.checks[1..] {
            assert_eq!(check.outcome, CheckOutcome::Skipped, "{:?}", check.step);
            assert_eq!(check.duration, None, "{:?}", check.step);
        }
        assert!(matches!(
            &diagnostics.phase,
            DiagnosticsPhase::Finished(finished) if finished.stopped
        ));
    });
}
