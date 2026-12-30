use dbflux_storage::PreferencesState;

use super::*;
use crate::body::NotUnderstood;

fn here(collection: SyncCollection, generation: i64, first_sync_done: bool) -> EnabledCollection {
    EnabledCollection {
        collection,
        generation,
        first_sync_done,
    }
}

fn account(on: bool, generation: i64) -> Preferences {
    Preferences {
        saved_sql_query: KindPreference { on, generation },
        snippet: KindPreference {
            on: false,
            generation: 0,
        },
    }
}

#[test]
fn without_a_record_both_kinds_are_on_at_counter_zero() {
    let first = KindStep::FirstSync { generation: 0 };

    assert_eq!(
        kind_steps(None, &[]),
        [
            (SyncCollection::SavedSqlQuery, first),
            (SyncCollection::Snippet, first),
        ]
    );
    let on = SyncCollection::ALL.map(|collection| here(collection, 0, true));
    assert!(kind_steps(None, &on).is_empty());
}

#[test]
fn each_state_of_a_kind_here_against_the_account() {
    let query = SyncCollection::SavedSqlQuery;
    let cases = [
        // here (counter, first sync done), account (on, counter), step
        (None, (false, 3), None),
        (None, (true, 3), Some(KindStep::FirstSync { generation: 3 })),
        (Some((1, true)), (false, 1), Some(KindStep::TurnOff)),
        (Some((1, false)), (false, 2), Some(KindStep::TurnOff)),
        (Some((1, true)), (true, 1), None),
        (
            Some((1, false)),
            (true, 1),
            Some(KindStep::FirstSync { generation: 1 }),
        ),
        // A newer counter: off first, and a first sync once it is off.
        (Some((1, true)), (true, 2), Some(KindStep::TurnOff)),
        (Some((1, false)), (true, 2), Some(KindStep::TurnOff)),
        // A counter this device is ahead of: its own change is not up yet.
        (Some((2, true)), (true, 1), None),
        (Some((2, false)), (true, 1), None),
        (Some((2, true)), (false, 1), None),
        (Some((2, false)), (false, 1), None),
    ];

    for (state, (on, generation), expected) in cases {
        let enabled: Vec<_> = state
            .map(|(counter, done)| here(query, counter, done))
            .into_iter()
            .collect();
        let step = kind_steps(Some(&account(on, generation)), &enabled)
            .into_iter()
            .find(|(collection, _)| *collection == query)
            .map(|(_, step)| step);

        assert_eq!(step, expected, "{state:?} against {on} {generation}");
    }
}

fn saved(body: &str) -> PreferencesState {
    PreferencesState {
        version: 1,
        digest: [0; 32],
        body: body.into(),
    }
}

#[test]
fn a_saved_record_gives_its_choice_and_never_the_default_instead() {
    let body =
        r#"{"saved_sql_query":{"on":false,"generation":3},"snippet":{"on":false,"generation":0}}"#;
    assert_eq!(Preferences::from_saved(&saved(body)), Ok(account(false, 3)));

    let negative = body.replace('3', "-1");
    let extra = body.replacen('{', r#"{"more":1,"#, 1);
    for text in ["", "{}", "null", negative.as_str(), extra.as_str()] {
        assert_eq!(
            Preferences::from_saved(&saved(text)),
            Err(NotUnderstood::Invalid),
            "{text}"
        );
    }
}

#[test]
fn a_record_of_its_own_is_asked_in_the_same_place_as_the_shared_one() {
    let mut choices = Choices::default();
    let on = KindPreference {
        on: true,
        generation: 0,
    };
    let off = KindPreference {
        on: false,
        generation: 0,
    };
    assert_eq!(choices.of(SyncCollection::SavedSqlQuery), on);
    assert_eq!(choices.of(SyncCollection::Snippet), on);
    assert_eq!(choices.of_kind("dream"), off, "a missing record means off");

    choices.set_own(
        "dream",
        KindPreference {
            on: true,
            generation: 2,
        },
    );
    assert_eq!(
        choices.of_kind("dream"),
        KindPreference {
            on: true,
            generation: 2
        }
    );
    choices.set_kind(
        SyncCollection::Snippet.name(),
        KindPreference {
            on: false,
            generation: 1,
        },
    );
    assert_eq!(
        choices.of_kind(SyncCollection::Snippet.name()),
        KindPreference {
            on: false,
            generation: 1
        }
    );
    assert_eq!(record_id_for_kind("dream"), "sync:dream");
    assert_eq!(kind_of_record_id("sync:dream"), Some("dream"));
    assert_eq!(kind_of_record_id(PREFERENCES_ID), None);
    assert_eq!(
        record_id_for_kind(SyncCollection::Snippet.name()),
        PREFERENCES_ID
    );
}

#[test]
fn a_kind_of_its_own_follows_the_same_counter_rule_and_deletes_like_the_rest() {
    let kinds = ["dream"];
    let here = |on, generation| {
        let mut choices = Choices::default();
        choices.set_own("dream", KindPreference { on, generation });
        choices
    };

    let steps = |choices: &Choices, state: Option<(i64, bool)>| {
        kind_steps_of(choices, &kinds, |_| state)
            .into_iter()
            .map(|(_, step)| step)
            .collect::<Vec<_>>()
    };

    assert_eq!(
        steps(&here(true, 2), None),
        [KindStep::FirstSync { generation: 2 }]
    );
    assert_eq!(steps(&here(false, 2), None), []);
    assert_eq!(steps(&here(false, 2), Some((2, true))), [KindStep::TurnOff]);
    assert_eq!(steps(&here(true, 2), Some((1, true))), [KindStep::TurnOff]);
    assert_eq!(steps(&here(true, 2), Some((3, true))), []);
    assert_eq!(
        steps(&here(true, 2), Some((2, false))),
        [KindStep::FirstSync { generation: 2 }]
    );

    let deleting = here(false, 2);
    assert!(deleting_kind(&deleting, "dream", 1));
    assert!(!deleting_kind(&deleting, "dream", 2));
    let on = here(true, 2);
    assert!(!deleting_kind(&on, "dream", 1));
}
