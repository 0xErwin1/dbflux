use super::*;

fn preferences(query: (bool, i64), snippet: (bool, i64)) -> Body {
    let kind = |(on, generation)| KindPreference { on, generation };
    Body::Preferences(Preferences {
        saved_sql_query: kind(query),
        snippet: kind(snippet),
    })
}

fn choice_record(version: u64, body: &Body) -> Record {
    record(PREFERENCES_ID, version, body)
}

fn both_with_items() -> Device {
    let device = Device::on();
    device.synced("x", 1, query_content("n", "a"));
    device.synced("s", 1, snippet_content("s", "p", "b"));
    device
}

#[test]
fn a_kind_turned_off_is_left_alone_in_the_same_read() {
    let mut device = both_with_items();
    let body = preferences((false, 1), (true, 0));

    let plan = device.pull(&[
        choice_record(2, &body),
        tombstone(QUERY, "x", 2),
        tombstone(SNIPPET, "s", 2),
    ]);

    let account = plan.account.expect("account");
    assert_eq!(account.steps, [(QUERY, KindStep::TurnOff)]);
    assert_eq!(account.record, saved_choice(2, &body));
    assert_eq!(device.queries().len(), 1);
    assert!(device.prefixes().is_empty());
}

#[test]
fn a_newer_counter_turns_the_kind_off_and_nothing_of_it_is_planned() {
    let mut device = both_with_items();

    let plan = device.pull(&[
        choice_record(2, &preferences((true, 2), (true, 0))),
        tombstone(QUERY, "x", 2),
        record("y", 1, &query_body("m", "b")),
    ]);

    let steps = plan.account.expect("account").steps;
    assert_eq!(steps, [(QUERY, KindStep::TurnOff)]);
    assert!(plan.batch.operations.is_empty());
    assert_eq!(device.queries().len(), 1);
}

#[test]
fn a_kind_that_waits_for_its_first_sync_is_planned() {
    let mut device = Device::first_sync();

    let plan = device.pull(&[
        choice_record(2, &preferences((true, 0), (true, 0))),
        record("y", 1, &query_body("m", "b")),
    ]);

    let first = KindStep::FirstSync { generation: 0 };
    let steps = plan.account.expect("account").steps;
    assert_eq!(steps, [(QUERY, first), (SNIPPET, first)]);
    assert_eq!(device.queries().len(), 1);
}

#[test]
fn a_rotation_of_the_preferences_asks_for_nothing() {
    let mut device = both_with_items();
    let body = preferences((false, 1), (true, 0));
    device
        .tracking
        .choose(SPACE, &[], Some(saved_choice(2, &body)))
        .expect("choose");

    let plan = device.pull(&[choice_record(3, &body), tombstone(QUERY, "x", 2)]);

    let account = plan.account.expect("account");
    assert!(account.steps.is_empty());
    assert_eq!(account.record.version, 3);
    assert!(device.queries().is_empty(), "the kind is still on here");

    let plan = device.pull(&[choice_record(2, &preferences((true, 9), (true, 9)))]);
    assert_eq!(plan.account, None, "not newer");
}

#[test]
fn while_the_choice_is_not_understood_a_deletion_waits() {
    let unreadable = [
        raw_record(PREFERENCES, PREFERENCES_ID, 2, 2, Some(b"{}")),
        raw_record(PREFERENCES, PREFERENCES_ID, FORMAT, 2, None),
    ];
    // Read with the piece, or before it as the caller says.
    for in_the_piece in [None, Some(0), Some(1)] {
        let mut device = both_with_items();
        device.synced("edited", 1, query_content("e", "a"));
        device.set_sql("edited", "b");
        device.synced("gone", 1, query_content("g", "a"));
        device.delete_query("gone");
        device.query("new", "w", "a");

        let ids = ["x", "edited", "gone", "new", "absent"];
        let mut records: Vec<Record> = ids.iter().map(|id| tombstone(QUERY, id, 2)).collect();
        records.push(record("s", 2, &snippet_body("s", "p", "new")));
        records.extend(in_the_piece.map(|at| {
            let unreadable = &unreadable[at];
            raw_record(
                PREFERENCES,
                PREFERENCES_ID,
                unreadable.header.format,
                2,
                unreadable.body.as_deref().map(Vec::as_slice),
            )
        }));
        let before = device.snapshot();
        let plan = device.plan_with(&records, &[], 3, in_the_piece.is_some());

        assert_eq!(plan.account, None);
        assert!(
            matches!(&plan.batch.operations[..], [RemoteOp::Put { id, .. }] if id == "s"),
            "{:?}",
            plan.batch.operations
        );
        for id in ids {
            let record_id = record_of(QUERY.name(), id);
            assert!(plan.batch.unread.contains(&record_id), "{id}");
            assert!(!plan.batch.settled.contains(&record_id), "{id}");
        }
        assert_eq!(plan.notices.len(), usize::from(in_the_piece.is_some()));
        device.apply(&plan.batch);
        assert_eq!(device.snapshot().pending, before.pending);
    }
}

#[test]
fn with_the_choice_understood_the_deletion_that_waited_applies() {
    let mut device = both_with_items();
    let records = [tombstone(QUERY, "x", 2)];
    let plan = device.plan_with(&records, &[], 3, false);
    device.apply(&plan.batch);

    device.pull(&records);

    assert!(device.queries().is_empty());
    assert!(device.tracking.unread(None, 10).expect("unread").is_empty());
}

#[test]
fn the_choice_saved_with_a_plan_is_read_back_after_a_restart() {
    let mut device = both_with_items();
    let body = preferences((false, 1), (true, 0));
    let account = device
        .pull(&[choice_record(2, &body)])
        .account
        .expect("account");
    device
        .tracking
        .choose(SPACE, &[], Some(account.record))
        .expect("choose");

    let tracking = device.runtime.change_tracking().expect("tracking");
    let state = tracking.preferences().expect("preferences").expect("saved");

    let saved = Preferences::from_saved(&state).expect("understood");
    assert_eq!(saved, account.preferences);
}

#[test]
fn a_choice_record_of_an_unknown_kind_is_left_unread_and_never_touched() {
    let mut device = both_with_items();
    let body = br#"{"on":true,"generation":2}"#;
    let record = raw_record(PREFERENCES, "sync:dream", FORMAT, 2, Some(body));
    let record_id = record_of(PREFERENCES, "sync:dream");
    let before = device.snapshot();

    let plan = device.plan_with(&[record], &[], 3, true);

    assert_eq!(
        Body::decode(PREFERENCES, FORMAT, body).err(),
        Some(NotUnderstood::Invalid)
    );
    assert!(plan.batch.unread.contains(&record_id));
    assert!(!plan.batch.settled.contains(&record_id));
    assert!(plan.batch.operations.is_empty());
    assert!(plan.notices.iter().any(|notice| matches!(
        notice,
        Notice::NotUnderstood { record_id: id, why: NotUnderstood::Invalid }
            if *id == record_id
    )));
    device.apply(&plan.batch);
    assert_eq!(device.snapshot().pending, before.pending);
    assert_eq!(
        device.tracking.unread(None, 10).expect("unread"),
        [record_id]
    );

    // Its deletion is not understood either, and nothing is deleted.
    let gone = raw_record(PREFERENCES, "sync:dream", FORMAT, 3, None);
    let plan = device.plan_with(&[gone], &[], 4, true);
    let gone_id = record_of(PREFERENCES, "sync:dream");
    assert!(plan.batch.unread.contains(&gone_id));
    assert!(plan.batch.operations.is_empty());
}

#[test]
fn a_choice_record_of_a_known_test_kind_is_read_on_its_own() {
    let mut device = both_with_items();
    let kinds = ["saved_sql_query", "snippet", "dream"];
    let choice = Body::KindChoice {
        kind: "dream".into(),
        choice: KindPreference {
            on: true,
            generation: 3,
        },
    };
    let bytes = choice.encode().expect("encode");
    let record = raw_record(PREFERENCES, "sync:dream", FORMAT, 2, Some(&bytes));
    let record_id = record_of(PREFERENCES, "sync:dream");

    let plan = device.plan_kinds(&[record], &[], 3, true, &kinds, &[]);

    assert_eq!(plan.own_accounts.len(), 1);
    let account = &plan.own_accounts[0];
    assert_eq!(account.record_id, "sync:dream");
    assert_eq!(account.kind, "dream");
    assert_eq!(account.record.version, 2);
    assert_eq!(
        account.preference,
        KindPreference {
            on: true,
            generation: 3
        }
    );
    assert_eq!(account.step, Some(KindStep::FirstSync { generation: 3 }));
    assert!(plan.batch.settled.contains(&record_id));
    assert!(!plan.batch.unread.contains(&record_id));
    assert!(plan.batch.operations.is_empty());

    // A newer version with the same content is only a rotation.
    let saved = PreferenceRecord {
        record_id: "sync:dream".into(),
        state: account.record.clone(),
    };
    let rotated = raw_record(PREFERENCES, "sync:dream", FORMAT, 3, Some(&bytes));
    let plan = device.plan_kinds(&[rotated], &[], 4, true, &kinds, &[saved]);
    let account = &plan.own_accounts[0];
    assert_eq!(account.step, None);
    assert_eq!(account.record.version, 3);

    // An older version changes nothing.
    let older = raw_record(PREFERENCES, "sync:dream", FORMAT, 1, Some(&bytes));
    let saved = PreferenceRecord {
        record_id: "sync:dream".into(),
        state: account.record.clone(),
    };
    let plan = device.plan_kinds(&[older], &[], 5, true, &kinds, &[saved]);
    assert!(plan.own_accounts.is_empty());
}
