//! Tests of the crate root: the stdio server's log filter.

use dbflux_core::observability::tracing_bridge::{BridgeConfig, FmtWriter};

/// The filter the stdio server installs, through the same bridge
/// `run_mcp_server` initializes, must drop rmcp's own per-request frames —
/// they quote the full request and result payloads — while every other
/// diagnostic keeps its level: rmcp's warnings still land, `hyper` stays
/// quiet and the crate's own debug lines are kept.
///
/// The rmcp frames are emitted at the `rmcp::service` target's debug level, so
/// a plain `debug` filter passes them; only a directive for that target keeps
/// them out without silencing other diagnostics (and without the blanket
/// `rmcp=off` this branch reverted).
#[test]
fn the_stdio_filter_drops_rmcp_service_frames_and_keeps_other_diagnostics() {
    // The bridge honours `RUST_LOG` over its default, so its behaviour speaks
    // for the default only in a process without one; the suite runs that way.
    if std::env::var("RUST_LOG").is_ok() {
        assert!(crate::STDIO_LOG_FILTER.contains("rmcp::service=warn"));
        return;
    }

    let directory = tempfile::tempdir().expect("scratch directory");
    let log_path = directory.path().join("stdio.log");
    let handle = dbflux_core::observability::tracing_bridge::init_tracing(BridgeConfig {
        include_audit_layer: false,
        fmt_writer: FmtWriter::NonBlockingFile(log_path.clone()),
        env_filter_default: crate::STDIO_LOG_FILTER,
        ..BridgeConfig::default()
    })
    .expect("initialize the stdio server's tracing bridge");

    tracing::debug!(
        target: "rmcp::service",
        id = 1,
        "received request with the full payload"
    );
    tracing::debug!(
        target: "rmcp::transport::async_rw",
        "Failed to parse message: a frame with its payload"
    );
    tracing::warn!(target: "rmcp::transport::async_rw", "a genuine transport warning");
    tracing::debug!(target: "dbflux_mcp_server", "the crate's own diagnostics");
    tracing::warn!(target: "rmcp::service", "a genuine rmcp warning");
    tracing::debug!(target: "hyper", "a hyper debug line");

    handle
        .shutdown()
        .expect("the stdio server's tracing bridge shuts down");
    let written = std::fs::read_to_string(&log_path).expect("the log file is flushed");

    assert!(
        !written.contains("the full payload"),
        "rmcp's own request frames stay out of the log: {written}"
    );
    assert!(
        !written.contains("a frame with its payload"),
        "rmcp's unparsable frames stay out of the log: {written}"
    );
    assert!(
        written.contains("a genuine transport warning"),
        "transport warnings still reach the log: {written}"
    );
    assert!(
        written.contains("the crate's own diagnostics"),
        "other debug diagnostics keep their level: {written}"
    );
    assert!(
        written.contains("a genuine rmcp warning"),
        "rmcp warnings still reach the log: {written}"
    );
    assert!(
        !written.contains("a hyper debug line"),
        "hyper keeps its warn cap: {written}"
    );
    assert!(
        crate::STDIO_LOG_FILTER.contains("rmcp::service=warn"),
        "the stdio filter caps rmcp's own frames: {}",
        crate::STDIO_LOG_FILTER
    );
    assert!(
        !crate::STDIO_LOG_FILTER.contains("rmcp=off"),
        "the blanket rmcp=off directive stays reverted"
    );
}
