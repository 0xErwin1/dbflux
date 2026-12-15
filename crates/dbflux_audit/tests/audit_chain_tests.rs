//! The audit log is a hash chain: tampering with stored rows is detectable.

use std::sync::{Arc, Barrier};

use dbflux_audit::export::AuditExportFormat;
use dbflux_audit::query::AuditQueryFilter;
use dbflux_audit::{AuditService, ChainBreakKind, ChainHead, ChainVerifyError, temp_sqlite_path};
use dbflux_core::observability::actions::QUERY_EXECUTE;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_storage::test_support::{SqlValue, execute_batch_at, query_column_at};

fn query_event(timestamp_ms: i64, summary: &str) -> EventRecord {
    EventRecord::new(
        timestamp_ms,
        EventSeverity::Info,
        EventCategory::Query,
        EventOutcome::Success,
    )
    .with_typed_action(QUERY_EXECUTE)
    .with_summary(summary)
    .with_actor_id("alice")
    .with_connection_context("conn-1", "main", "sqlite")
    .with_duration_ms(10)
}

#[expect(
    clippy::expect_used,
    reason = "non-#[test] fixture helper: a service that cannot open must abort the test"
)]
fn service_with_rows(name: &str, rows: i64) -> (AuditService, std::path::PathBuf) {
    let path = temp_sqlite_path(name);
    let service = AuditService::new_sqlite(&path).expect("sqlite service should initialize");

    for index in 1..=rows {
        service
            .record(query_event(index * 1_000, &format!("event {index}")))
            .expect("record");
    }

    (service, path)
}

#[expect(
    clippy::panic,
    reason = "non-#[test] assertion helper: a chain that verifies when tampering was expected must fail the test"
)]
fn broken(
    result: Result<dbflux_audit::ChainVerification, ChainVerifyError>,
) -> (i64, ChainBreakKind) {
    match result {
        Err(ChainVerifyError::Broken(found)) => (found.seq, found.kind),
        other => panic!("expected a broken chain, got {other:?}"),
    }
}

#[test]
fn recorded_events_verify_and_tampering_is_reported() {
    let (service, path) = service_with_rows("chain-service-tamper.sqlite", 4);

    let verified = service
        .verify_chain(None)
        .expect("untouched chain verifies");
    assert_eq!((verified.first_seq, verified.last_seq), (Some(1), Some(4)));

    execute_batch_at(
        &path,
        "UPDATE aud_audit_events SET actor_id = 'mallory' WHERE chain_seq = 2",
    )
    .expect("tamper");

    assert_eq!(
        broken(service.verify_chain(None)),
        (2, ChainBreakKind::Edited)
    );
}

#[test]
fn deleted_and_inserted_rows_are_reported() {
    let (service, path) = service_with_rows("chain-service-delete.sqlite", 4);

    execute_batch_at(&path, "DELETE FROM aud_audit_events WHERE chain_seq = 3").expect("tamper");
    assert_eq!(
        broken(service.verify_chain(None)),
        (3, ChainBreakKind::Missing)
    );

    let (service, path) = service_with_rows("chain-service-insert.sqlite", 2);
    execute_batch_at(
        &path,
        "INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
         VALUES ('mallory', 'x', 'allow', 5)",
    )
    .expect("tamper");
    assert_eq!(
        broken(service.verify_chain(None)),
        (3, ChainBreakKind::Inserted)
    );
}

#[test]
fn the_exported_head_detects_a_truncated_tail() {
    let (service, path) = service_with_rows("chain-service-head.sqlite", 4);
    let head = service.chain_head().expect("head");
    assert_eq!(head.seq, 4);

    execute_batch_at(&path, "DELETE FROM aud_audit_events WHERE chain_seq = 4").expect("tamper");

    service
        .verify_chain(None)
        .expect("without a known head the shorter chain verifies");
    assert_eq!(
        broken(service.verify_chain(Some(&head))),
        (4, ChainBreakKind::Truncated)
    );
}

#[test]
fn purge_by_retention_keeps_the_chain_verifiable() {
    let (service, path) = service_with_rows("chain-service-purge.sqlite", 3);
    service
        .record(query_event(i64::MAX / 2, "recent"))
        .expect("record recent");

    let stats = service.purge_old_events(1, 2).expect("purge");
    assert_eq!(stats.deleted_count, 3);

    let verified = service.verify_chain(None).expect("verifies after purge");
    assert_eq!(verified.anchor.seq, 3);
    assert_eq!((verified.first_seq, verified.verified_rows), (Some(4), 3));

    let anchor_hash = query_column_at(
        &path,
        "SELECT anchor_hash FROM aud_audit_chain_anchor WHERE id = 1",
        &[],
    )
    .expect("anchor");
    assert_eq!(anchor_hash, [SqlValue::Text(verified.anchor.hash)]);

    service
        .record(query_event(i64::MAX / 2 + 1, "after purge"))
        .expect("record after purge");
    assert_eq!(
        service.verify_chain(None).expect("verifies").last_seq,
        Some(7)
    );
}

#[test]
fn extended_export_includes_the_chain_fields_oldest_first() {
    let (service, _path) = service_with_rows("chain-service-export.sqlite", 2);
    let head = service.chain_head().expect("head");

    let json = service
        .export_extended(&AuditQueryFilter::default(), AuditExportFormat::Json)
        .expect("json export");
    let exported: Vec<serde_json::Value> = serde_json::from_str(&json).expect("parse");
    assert_eq!(
        exported[0]["chain_seq"], 1,
        "the export keeps its oldest-first order"
    );
    let newest = &exported[1];
    assert_eq!(newest["chain_seq"], 2);
    assert_eq!(newest["row_hash"], head.hash.as_str());
    assert_eq!(exported[0]["row_hash"], newest["prev_hash"]);
    assert!(newest["summary"].is_string(), "event fields stay flat");
    assert!(
        newest.get("chain_metadata_malformed").is_none(),
        "an intact row carries no marker"
    );

    let csv = service
        .export_extended(&AuditQueryFilter::default(), AuditExportFormat::Csv)
        .expect("csv export");
    let mut lines = csv.lines();
    assert!(lines.next().is_some_and(|header| {
        header.ends_with(",chain_seq,prev_hash,row_hash,chain_metadata_malformed")
    }));
    lines.next().expect("the first row");
    let second_row = lines.next().expect("the second row");
    let previous = exported[0]["row_hash"].as_str().unwrap_or_default();
    assert!(second_row.ends_with(&format!(",2,\"{previous}\",\"{}\",false", head.hash)));
}

#[test]
fn queries_and_exports_survive_a_chain_hash_stored_as_a_blob() {
    let (service, path) = service_with_rows("chain-service-blob-hash.sqlite", 3);

    execute_batch_at(
        &path,
        "UPDATE aud_audit_events SET row_hash = x'00ff', prev_hash = x'01' WHERE chain_seq = 2",
    )
    .expect("tamper");

    let filter = AuditQueryFilter::default();
    assert_eq!(service.query(&filter).expect("plain query").len(), 3);
    assert_eq!(
        service
            .query_extended(&filter)
            .expect("extended query")
            .len(),
        3
    );

    let json = service
        .export_extended(&filter, AuditExportFormat::Json)
        .expect("the evidence export keeps every row");
    let exported: Vec<serde_json::Value> = serde_json::from_str(&json).expect("parse");
    assert_eq!(exported.len(), 3);
    assert_eq!(exported[1]["chain_seq"], 2);
    assert!(
        exported[1]["row_hash"].is_null(),
        "a blob is not shown as a digest"
    );
    assert_eq!(exported[1]["chain_metadata_malformed"], true);
    assert!(exported[0].get("chain_metadata_malformed").is_none());

    let csv = service
        .export_extended(&filter, AuditExportFormat::Csv)
        .expect("csv export");
    assert!(
        csv.lines()
            .nth(2)
            .is_some_and(|row| row.ends_with(",2,\"\",\"\",true"))
    );

    assert_eq!(
        broken(service.verify_chain(None)),
        (2, ChainBreakKind::Edited),
        "verification, not the read path, reports the damaged row"
    );
}

#[test]
fn concurrent_services_append_one_linear_chain() {
    const WRITERS: usize = 6;
    const PER_WRITER: i64 = 20;

    let (service, path) = service_with_rows("chain-service-concurrent.sqlite", 0);
    let barrier = Arc::new(Barrier::new(WRITERS));

    let handles: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let barrier = Arc::clone(&barrier);
            let path = path.clone();

            std::thread::spawn(move || {
                let own = AuditService::new_sqlite(&path).expect("own connection");
                barrier.wait();

                for index in 0..PER_WRITER {
                    own.record(query_event(
                        1_000,
                        &format!("writer {writer} event {index}"),
                    ))
                    .expect("record");
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("writer finished");
    }

    let total = WRITERS as i64 * PER_WRITER;
    let verified = service.verify_chain(None).expect("one linear chain");
    assert_eq!(verified.last_seq, Some(total));
    assert_eq!(verified.head, service.chain_head().expect("head"));
    assert_ne!(verified.head, ChainHead::genesis());
}

#[test]
fn recording_still_stores_a_fingerprint_instead_of_the_query() {
    let (service, _path) = service_with_rows("chain-service-redaction.sqlite", 0);

    service
        .record(query_event(1_000, "select").with_details_json(
            serde_json::json!({"query": "SELECT secret FROM vault"}).to_string(),
        ))
        .expect("record");

    let stored = service
        .query_extended(&AuditQueryFilter::default())
        .expect("query");
    let details = stored[0].details_json.clone().unwrap_or_default();
    assert!(!details.contains("SELECT secret"), "{details}");
    assert!(details.contains("FINGERPRINT"), "{details}");
    service.verify_chain(None).expect("verifies");
}

#[test]
fn purge_reports_the_expired_rows_it_held_back() {
    let (service, _path) = service_with_rows("chain-service-held-back.sqlite", 1);
    service
        .record(query_event(i64::MAX / 2, "future dated"))
        .expect("record");
    service
        .record(query_event(2_000, "old, but behind it"))
        .expect("record");

    let stats = service.purge_old_events(1, 100).expect("purge");

    assert_eq!(stats.deleted_count, 1);
    assert_eq!(
        stats.held_back,
        Some(1),
        "the old row behind the future-dated one"
    );
}

#[test]
fn the_anchor_event_actions_are_reserved_for_purge_and_clear() {
    let (service, _path) = service_with_rows("chain-service-reserved.sqlite", 2);

    for action in ["system_audit_purge", "system_audit_clear"] {
        let forged = EventRecord::new(
            1_000,
            EventSeverity::Info,
            EventCategory::System,
            EventOutcome::Success,
        )
        .with_action(action)
        .with_summary("forged anchor event")
        .with_details_json(r#"{"anchor_seq":1,"anchor_hash":"00","deleted":0}"#);

        let refused = service.record(forged).expect_err("the action is reserved");
        assert!(
            refused.to_string().contains("reserved"),
            "the error names the reason: {refused}"
        );
    }

    let verified = service
        .verify_chain(None)
        .expect("the chain still verifies");
    assert_eq!(verified.last_seq, Some(2), "nothing was appended");
}
