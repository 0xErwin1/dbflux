use dbflux_storage::PreferencesState;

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
    assert_eq!(
        account.record,
        PreferencesState {
            version: 2,
            digest: body.digest().expect("digest"),
        }
    );
    assert_eq!(device.queries().len(), 1);
    assert!(device.prefixes().is_empty());
}

#[test]
fn tombstones_are_never_applied_behind_a_newer_counter() {
    let mut device = both_with_items();

    let plan = device.pull(&[
        choice_record(2, &preferences((true, 2), (true, 0))),
        tombstone(QUERY, "x", 2),
    ]);

    let steps = plan.account.expect("account").steps;
    assert_eq!(steps, [(QUERY, KindStep::Forget { generation: 2 })]);
    assert!(plan.batch.operations.is_empty());
    assert_eq!(device.queries().len(), 1);
}

#[test]
fn a_rotation_of_the_preferences_asks_for_nothing() {
    let mut device = both_with_items();
    let body = preferences((false, 1), (true, 0));
    let state = PreferencesState {
        version: 2,
        digest: body.digest().expect("digest"),
    };
    device
        .tracking
        .choose(SPACE, &[], Some(state))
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
fn while_the_choice_cannot_be_read_no_deletion_is_applied() {
    for unreadable in [
        raw_record(PREFERENCES, PREFERENCES_ID, 2, 2, Some(b"{}")),
        raw_record(PREFERENCES, PREFERENCES_ID, FORMAT, 2, None),
    ] {
        let mut device = both_with_items();

        let plan = device.pull(&[
            unreadable,
            tombstone(QUERY, "x", 2),
            record("s", 2, &snippet_body("s", "p", "new")),
        ]);

        assert_eq!(plan.account, None);
        assert_eq!(device.queries().len(), 1);
        assert!(!device.dirty(QUERY, "x"));
        assert!(plan.notices.contains(&Notice::KeptOverDeletion {
            collection: QUERY,
            id: "x".into(),
            name: "n".into(),
        }));
        assert!(
            plan.batch
                .operations
                .iter()
                .any(|operation| { matches!(operation, RemoteOp::Put { id, .. } if id == "s") })
        );
    }
}
