use super::{
    reading::{newest_records_key, without_wraps_of, write_before_the_envelopes},
    *,
};
use crate::{
    ApiError, FlowStore, Moved, Refusal, Saved, ServerFault,
    error::NetworkFault,
    flow::{
        rotate::{self, Scope},
        tests::{
            deciding_revocation,
            rotate::{Write, pushes, rotate, second_space},
        },
    },
    records::{Carried, Landed, Outgoing, Pending, Why},
    test_support::{Reply, Request},
};

#[test]
fn a_new_record_an_update_and_a_deletion_reach_the_other_device() {
    let (world, laptop, phone) = two();

    let new = pushed(
        &world,
        &laptop,
        vec![put("one", b"first", 0), put("two", b"second", 0)],
    );
    let changed = pushed(
        &world,
        &laptop,
        vec![put("one", b"again", 1), delete("two", 1)],
    );

    assert_eq!(new.sent, [(0, 1), (1, 1)].into());
    assert_eq!(changed.sent, [(0, 2), (1, 2)].into());
    let all = read(&world, &phone);
    assert_eq!(all.unread, Vec::new());
    assert_eq!(all.body("one"), Some(&b"again"[..]));
    assert_eq!(all.body("two"), None);
    assert_eq!(
        all.records["one"].written_by,
        laptop.member(&world).device_id
    );
}

#[test]
fn a_change_based_on_another_version_is_a_conflict_and_is_not_sent() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Body(b"theirs"))]);
    other(&world, &phone).write(&world, &[("one", Write::Body(b"theirs too"))]);

    let outcome = push(
        &world,
        &laptop,
        vec![
            put("one", b"new here", 0),
            put("fine", b"goes", 0),
            put("one", b"behind", 1),
            put("absent", b"ahead", 3),
        ],
    )
    .unwrap();

    let conflict = |current, local| NotSent::Conflict {
        current,
        record_id: id_of(&world, &laptop, local),
    };
    assert_eq!(outcome.sent, [(1, 1)].into());
    assert_eq!(
        outcome.refused,
        [
            (0, conflict(2, "one")),
            (2, conflict(2, "one")),
            (3, conflict(0, "absent"))
        ]
        .into()
    );
    let all = read(&world, &phone);
    assert_eq!(all.body("one"), Some(&b"theirs too"[..]));
    assert_eq!(all.records.len(), 2);
}

#[test]
fn a_second_change_of_one_record_waits_for_the_first_and_conflicts() {
    let (world, laptop, _) = two();

    let outcome = push(
        &world,
        &laptop,
        vec![put("one", b"a", 0), put("one", b"b", 0)],
    )
    .unwrap();

    assert_eq!(outcome.sent, [(0, 1)].into());
    assert_eq!(
        outcome.refused,
        [(
            1,
            NotSent::Conflict {
                current: 1,
                record_id: id_of(&world, &laptop, "one")
            }
        )]
        .into()
    );
}

#[test]
fn a_change_too_large_for_a_record_is_told_and_the_others_go() {
    let (world, laptop, phone) = two();
    let large = vec![7; 1024 * 1024];

    let outcome = push(
        &world,
        &laptop,
        vec![put("one", &large, 0), put("two", b"fits", 0)],
    )
    .unwrap();

    assert_eq!(outcome.refused, [(0, NotSent::TooLarge)].into());
    assert_eq!(outcome.sent, [(1, 1)].into());
    assert_eq!(read(&world, &phone).records.len(), 1);
}

#[test]
fn a_record_that_does_not_open_is_never_written_over() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Junk)]);

    let outcome = push(&world, &laptop, vec![delete("one", 1)]).unwrap();

    assert_eq!(
        outcome.refused,
        [(0, NotSent::Unreadable(Why::DoesNotOpen))].into()
    );
    assert_eq!(pushes(&world).len(), 0);
}

/// Also when the server gives the others: the call must still decide it.
#[test]
fn a_version_the_server_withholds_is_never_written_over() {
    let (world, laptop, _) = two();
    pushed(
        &world,
        &laptop,
        vec![put("one", b"1", 0), put("two", b"2", 0)],
    );
    let withheld = record_id_of(&world, world.space_of(), 0)[0];
    world.tamper(move |_, request: &Request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let records: Vec<_> = body["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|envelope| envelope["record_id"] != serde_json::json!(withheld))
            .collect();
        Reply::json(serde_json::json!({ "records": records }))
    });

    let outcome = push(
        &world,
        &laptop,
        vec![put("one", b"11", 1), put("two", b"22", 1)],
    )
    .unwrap();

    assert_eq!(
        outcome.refused,
        [(0, NotSent::Unreadable(Why::Withheld))].into()
    );
    assert_eq!(outcome.sent, [(1, 2)].into());
}

#[test]
fn a_record_written_while_it_is_pushed_is_told_to_be_pushed_again() {
    let (world, laptop, phone) = two();
    pushed(&world, &laptop, vec![put("one", b"1", 0)]);
    write_before_the_envelopes(&world, &phone);

    let meanwhile = push(&world, &laptop, vec![put("one", b"mine", 1)]).unwrap();
    let later = push(&world, &laptop, vec![put("one", b"mine", 1)]).unwrap();

    assert_eq!(
        meanwhile.refused,
        [(0, NotSent::Unreadable(Why::WrittenMeanwhile))].into()
    );
    assert_eq!(
        later.refused,
        [(
            0,
            NotSent::Conflict {
                current: 2,
                record_id: id_of(&world, &laptop, "one")
            }
        )]
        .into()
    );
}

/// The phone replaces the keys and gets no further than that: the records stay
/// under the old one, which the laptop then gets no wrap of.
#[test]
fn a_record_under_a_key_this_device_lacks_is_never_written_over() {
    let (world, laptop, phone) = two();
    pushed(&world, &laptop, vec![put("one", b"1", 0)]);
    let old = newest_records_key(&world);
    world.state().limits.daily_commits = Some(0);
    assert!(rotate(&world, &phone).is_err());
    world.state().limits.daily_commits = None;
    assert_ne!(newest_records_key(&world), old);
    without_wraps_of(&world, old);
    let before = pushes(&world).len();

    let outcome = push(&world, &laptop, vec![put("one", b"mine", 1)]).unwrap();

    assert_eq!(
        outcome.refused,
        [(0, NotSent::Unreadable(Why::KeyNotHeld))].into()
    );
    assert_eq!(pushes(&world).len(), before);
}

/// The documented way out of a full space, with what cannot go given first.
#[test]
fn after_a_full_space_the_deletions_are_prepared_alone() {
    let (world, laptop, _) = two();
    for number in 0..5 {
        pushed(&world, &laptop, vec![put(&format!("n{number}"), b"x", 0)]);
    }
    world.state().limits.space_commits = Some(5);
    let changes = || vec![put("new", b"n", 0), delete("n1", 1)];
    let mut records = records(&world, &laptop);
    let mut outcome = Outcome::default();
    let full = Err(FlowError::Api(ApiError::Refused(Refusal::SpaceFull)));

    let mixed = drive(&world, &laptop, &mut records, changes(), &mut outcome);
    assert_eq!((mixed, outcome.sent.len()), (full, 0));
    let deletions = changes()
        .into_iter()
        .filter(|change| change.body.is_none())
        .collect();
    drive(&world, &laptop, &mut records, deletions, &mut outcome).unwrap();

    assert_eq!(outcome.sent, [(0, 2)].into());
}

#[test]
fn a_commit_is_not_sent_for_a_member_that_is_not_the_saved_one() {
    let (world, laptop, _) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    let saved = laptop.flows.load().unwrap();
    laptop.flows.save(&saved, &Saved::default()).unwrap();

    let refused = built.send(commit);

    assert_eq!(refused, Err(FlowError::NotMember));
    assert_eq!(pushes(&world).len(), 0);
}

#[test]
fn a_record_of_a_newer_format_is_never_written_over() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Body(b"newer"))]);
    let mut older = put("one", b"older", 1);
    older.header.format = FORMAT - 1;
    let mut gone = delete("one", 1);
    gone.header.format = FORMAT - 1;

    let outcome = push(&world, &laptop, vec![older, gone]).unwrap();

    assert_eq!(
        outcome.refused,
        [(0, NotSent::NewerFormat), (1, NotSent::NewerFormat)].into()
    );
    assert_eq!(pushes(&world).len(), 0);
}

/// A deletion holds nothing that an older build could undo without knowing.
#[test]
fn a_deletion_of_a_newer_format_is_written_over() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Body(b"newer"))]);
    other(&world, &phone).write(&world, &[("one", Write::Delete)]);
    let mut again = put("one", b"again", 2);
    again.header.format = FORMAT - 1;

    let outcome = push(&world, &laptop, vec![again]).unwrap();

    assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
    assert_eq!(read(&world, &phone).body("one"), Some(&b"again"[..]));
}

#[test]
fn many_changes_go_in_commits_of_at_most_256() {
    let (world, laptop, phone) = two();
    let changes: Vec<Change> = (0..300).map(|at| put(&format!("n{at}"), b"x", 0)).collect();

    let outcome = pushed(&world, &laptop, changes);

    let sizes: Vec<_> = outcome.commits.iter().map(Vec::len).collect();
    assert_eq!(sizes, [256, 44]);
    assert_eq!(read(&world, &phone).records.len(), 300);
}

#[test]
fn large_changes_go_in_commits_the_server_takes() {
    let (world, laptop, phone) = two();
    let body = vec![7; 1_000_000];
    let changes: Vec<Change> = (0..14).map(|at| put(&format!("n{at}"), &body, 0)).collect();

    let outcome = pushed(&world, &laptop, changes);

    let sizes: Vec<_> = outcome.commits.iter().map(Vec::len).collect();
    assert!(sizes.len() == 2 && sizes[0] >= 10, "{sizes:?}");
    // And their current versions are opened again in as many answers.
    let updates: Vec<Change> = (0..14).map(|at| put(&format!("n{at}"), &body, 1)).collect();
    pushed(&world, &laptop, updates);
    assert_eq!(read(&world, &phone).records.len(), 14);
}

#[test]
fn deletions_go_in_commits_of_their_own_in_the_order_given() {
    let (world, laptop, _) = two();
    pushed(
        &world,
        &laptop,
        vec![put("one", b"1", 0), put("two", b"2", 0)],
    );

    let outcome = pushed(
        &world,
        &laptop,
        vec![
            put("new", b"n", 0),
            delete("one", 1),
            delete("two", 1),
            put("last", b"l", 0),
        ],
    );

    assert_eq!(outcome.commits, [vec![0], vec![1, 2], vec![3]]);
}

#[test]
fn changes_are_sealed_under_the_newest_records_key() {
    let (world, laptop, phone) = two();
    pushed(&world, &laptop, vec![put("one", b"1", 0)]);
    assert_eq!(rotate(&world, &phone).map(|_| ()), Ok(()));

    pushed(&world, &laptop, vec![put("two", b"2", 0)]);

    let space = world.space_of();
    let state = world.state();
    let chain = &state.spaces[&space].chain;
    let newest = chain.newest_records_key(chain.head().seq).unwrap();
    let last = state.spaces[&space].log.last().unwrap();
    assert_eq!(last.records[0].key_id, newest);
}

/// A commit of one change, prepared by the laptop and not sent.
struct Built {
    records: Records,
    replica: crate::Replica<crate::test_support::MemoryStore>,
    session: crate::Session,
}

impl Built {
    fn of(world: &World, machine: &Machine) -> Self {
        Self {
            records: records(world, machine),
            replica: machine.replica(world),
            session: machine.session(world),
        }
    }

    fn prepare(&mut self, change: Change) -> Outgoing {
        let prepared = self
            .records
            .prepare(&mut self.replica, &mut self.session, &[change])
            .unwrap();
        assert_eq!(prepared.refused, Vec::new());
        prepared.commit.unwrap()
    }

    fn send(&mut self, commit: Outgoing) -> Result<Vec<(usize, u64)>, FlowError> {
        self.records
            .send(commit, &mut self.replica, &mut self.session)
    }
}

/// What a restart has: the saved text of a pending commit, and the copy.
fn landed_after_a_restart(world: &World, machine: &Machine, saved: &str) -> Landed {
    let pending: Pending = serde_json::from_str(saved).unwrap();

    pending.landed(&machine.pulled(world))
}

#[test]
fn a_feed_that_moved_is_told_and_nothing_is_stored() {
    let (world, laptop, phone) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    let saved = serde_json::to_string(commit.pending()).unwrap();
    other(&world, &phone).write(&world, &[("two", Write::Body(b"2"))]);

    let refused = built.send(commit);

    assert!(matches!(
        refused,
        Err(FlowError::Api(ApiError::PullFirst {
            moved: Moved::Appended,
            ..
        }))
    ));
    assert_eq!(
        landed_after_a_restart(&world, &laptop, &saved),
        Landed::Never
    );
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    assert_eq!(built.send(commit), Ok(vec![(0, 1)]));
}

/// A commit that `send` must not upload.
fn refused_without_a_push(world: &World, built: &mut Built, commit: Outgoing) -> FlowError {
    let refused = built.send(commit).unwrap_err();

    assert_eq!(pushes(world).len(), 0);
    refused
}

impl Built {
    fn pulls(&mut self) {
        self.replica.pull(&mut self.session).unwrap();
    }
}

#[test]
fn a_revocation_pulled_before_the_send_keeps_the_commit_here() {
    let (world, laptop, phone) = two();
    let tablet = join(&world, &laptop);
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    deciding_revocation(&world, &phone, &tablet);
    built.pulls();

    let refused = refused_without_a_push(&world, &mut built, commit);

    assert_eq!(refused, FlowError::RotationDue(world.space_of()));
}

#[test]
fn a_revocation_of_this_device_pulled_before_the_send_keeps_the_commit_here() {
    let (world, laptop, phone) = two();
    let mut built = Built::of(&world, &phone);
    let commit = built.prepare(put("one", b"1", 0));
    deciding_revocation(&world, &laptop, &phone);
    built.pulls();

    let refused = refused_without_a_push(&world, &mut built, commit);

    assert_eq!(refused, FlowError::Revoked);
}

#[test]
fn a_rotation_saved_before_the_send_keeps_the_commit_here() {
    let (world, laptop, _) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    rotate::start(
        laptop.host(&world),
        Scope::Account,
        &mut built.replica,
        &mut built.session,
    )
    .unwrap();

    let refused = refused_without_a_push(&world, &mut built, commit);

    assert_eq!(refused, FlowError::RotationPending);
}

fn moved_to(refused: FlowError) -> Moved {
    let FlowError::Api(ApiError::PullFirst { moved, .. }) = refused else {
        panic!("{refused:?}");
    };

    moved
}

#[test]
fn a_new_records_key_pulled_before_the_send_keeps_the_commit_here() {
    let (world, laptop, phone) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    assert_eq!(rotate(&world, &phone).map(|_| ()), Ok(()));
    built.pulls();

    let refused = refused_without_a_push(&world, &mut built, commit);

    assert_eq!(moved_to(refused), Moved::SpaceChain);
    let commit = built.prepare(put("one", b"1", 0));
    assert_eq!(built.send(commit), Ok(vec![(0, 1)]));
}

#[test]
fn a_feed_the_copy_has_passed_keeps_the_commit_here() {
    let (world, laptop, phone) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    other(&world, &phone).write(&world, &[("two", Write::Body(b"2"))]);
    built.pulls();

    let refused = refused_without_a_push(&world, &mut built, commit);

    assert_eq!(moved_to(refused), Moved::Appended);
}

#[test]
fn a_commit_of_another_space_is_not_sent() {
    let (world, laptop, words) = account();
    let space = world.space_of();
    let second = second_space(&world, &laptop, &words);
    let mut built = Built {
        records: Records::of(laptop.host(&world), space).unwrap(),
        replica: laptop.replica(&world),
        session: laptop.session(&world),
    };
    let commit = built.prepare(put("one", b"1", 0));
    built.records = Records::of(laptop.host(&world), second).unwrap();

    let refused = refused_without_a_push(&world, &mut built, commit);

    let other_space = dbflux_sync_verify::Error::OtherSpace {
        expected: second,
        found: space,
    };
    assert_eq!(refused, FlowError::Verify(other_space));
}

#[test]
fn an_answer_that_was_lost_is_found_in_the_feed_after_a_restart() {
    let (world, laptop, phone) = two();
    pushed(&world, &laptop, vec![put("one", b"1", 0)]);
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"2", 1));
    let saved = serde_json::to_string(commit.pending()).unwrap();
    assert_eq!(commit.pending().records().len(), 1);
    assert!(!saved.contains("\"body\""));
    world.cut_after(0, true);

    let lost = built.send(commit);

    assert!(matches!(lost, Err(FlowError::Api(ApiError::Network(_)))));
    // What another device wrote since, on top of it, changes nothing.
    other(&world, &phone).write(&world, &[("one", Write::Body(b"3"))]);
    assert_eq!(
        landed_after_a_restart(&world, &laptop, &saved),
        Landed::Stored
    );
    let pending: Pending = serde_json::from_str(&saved).unwrap();
    let [
        Carried {
            header: carried,
            version,
        },
    ] = pending.records()
    else {
        panic!("one record");
    };
    assert_eq!((carried, *version), (&header("one"), 2));
}

#[test]
fn a_commit_that_did_not_arrive_may_be_sent_again_and_only_one_is_stored() {
    let (world, laptop, _) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    let saved = serde_json::to_string(commit.pending()).unwrap();
    world.cut_after(0, false);
    assert!(built.send(commit).is_err());
    assert_eq!(
        landed_after_a_restart(&world, &laptop, &saved),
        Landed::NotYet
    );

    pushed(&world, &laptop, vec![put("one", b"1", 0)]);

    assert_eq!(
        landed_after_a_restart(&world, &laptop, &saved),
        Landed::Never
    );
}

#[test]
fn a_server_that_takes_a_commit_and_does_not_show_it_is_at_fault() {
    let (world, laptop, _) = two();
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("one", b"1", 0));
    let before = world.state().clone();
    world.tamper(move |state, request: &Request, reply| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            let after = std::mem::replace(state, before.clone());
            state.keep_sessions_of(after);
        }
        reply
    });

    let refused = built.send(commit);

    assert_eq!(
        refused,
        Err(FlowError::Api(ApiError::Server(ServerFault::Unexpected)))
    );
}

#[test]
fn a_spent_quota_and_a_held_device_are_told_to_wait() {
    let (world, laptop, _) = two();
    world.state().limits.daily_commits = Some(0);
    let spent = push(&world, &laptop, vec![put("one", b"1", 0)]).map(|_| ());
    world.state().limits.daily_commits = None;
    let device = laptop.member(&world).device_id;
    world.state().held.insert(device);
    let held = push(&world, &laptop, vec![put("one", b"1", 0)]).map(|_| ());

    for refused in [spent, held] {
        let error = refused.unwrap_err();
        assert!(
            matches!(error.remedy(), crate::Remedy::TryAfter(_)),
            "{error:?}"
        );
    }
}

#[test]
fn a_full_space_still_takes_the_deletions() {
    let (world, laptop, _) = two();
    // Five commits, so that the reserve of a full space has one more.
    pushed(&world, &laptop, vec![put("one", b"1", 0)]);
    for number in 1..5 {
        pushed(&world, &laptop, vec![put(&format!("n{number}"), b"x", 0)]);
    }
    world.state().limits.space_commits = Some(5);
    let mut outcome = Outcome::default();

    let refused = drive(
        &world,
        &laptop,
        &mut records(&world, &laptop),
        vec![delete("one", 1), put("two", b"2", 0)],
        &mut outcome,
    );

    assert_eq!(outcome.sent, [(0, 2)].into());
    assert_eq!(
        refused,
        Err(FlowError::Api(ApiError::Refused(Refusal::SpaceFull)))
    );
}

#[test]
fn a_push_that_does_not_arrive_is_followed_by_a_smaller_one() {
    let (world, laptop, phone) = two();
    world.state().limits.slow_above = Some(300_000);
    let body = vec![7; 100_000];
    let changes = || {
        (0..4)
            .map(|at| put(&format!("n{at}"), &body, 0))
            .collect::<Vec<_>>()
    };
    let mut records = records(&world, &laptop);
    let mut outcome = Outcome::default();

    let slow = drive(&world, &laptop, &mut records, changes(), &mut outcome);

    assert_eq!(
        slow,
        Err(FlowError::Api(ApiError::Network(NetworkFault::Timeout)))
    );
    drive(&world, &laptop, &mut records, changes(), &mut outcome).unwrap();
    let sizes: Vec<_> = outcome.commits.iter().map(Vec::len).collect();
    assert_eq!(sizes, [2, 2]);
    assert_eq!(read(&world, &phone).records.len(), 4);
}

#[test]
fn a_rotation_between_the_commit_and_its_push_is_told_and_the_next_one_goes() {
    let (world, laptop, phone) = two();
    pushed(&world, &laptop, vec![put("one", b"1", 0)]);
    let mut built = Built::of(&world, &laptop);
    let commit = built.prepare(put("two", b"2", 0));
    assert_eq!(rotate(&world, &phone).map(|_| ()), Ok(()));

    let refused = built.send(commit);

    assert!(matches!(
        refused,
        Err(FlowError::Api(ApiError::PullFirst { .. }))
    ));
    let commit = built.prepare(put("two", b"2", 0));
    assert_eq!(built.send(commit), Ok(vec![(0, 1)]));
    // The rotation sealed the first one again: the same content, one up.
    let outcome = push(&world, &laptop, vec![put("one", b"changed", 1)]).unwrap();
    assert_eq!(
        outcome.refused,
        [(
            0,
            NotSent::Conflict {
                current: 2,
                record_id: id_of(&world, &laptop, "one")
            }
        )]
        .into()
    );
    let all = read(&world, &laptop);
    assert_eq!(all.body("one"), Some(&b"1"[..]));
    assert_eq!(
        all.records["one"].written_by,
        phone.member(&world).device_id
    );
}

/// The id the laptop writes the record of `local` under.
fn id_of(world: &World, machine: &Machine, local: &str) -> RecordId {
    records(world, machine)
        .record_id(
            &mut machine.replica(world),
            &mut machine.session(world),
            &header(local),
        )
        .unwrap()
}
