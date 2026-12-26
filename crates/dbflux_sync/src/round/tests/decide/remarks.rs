//! Ending a deletion, what a preview sets apart, what is left of a deletion,
//! and how a choice that cannot be used is told.

use dbflux_storage::bootstrap::StorageRuntime;

use super::*;

const SNIPPETS: [&str; 2] = ["s1", "s2"];

fn is_envelope_read(request: &Request) -> bool {
    request.path.ends_with("/envelopes/read")
}

/// `set_kind` with the round it gives.
fn set_told(
    world: &World,
    peer: &mut Peer,
    kind: SyncCollection,
    choice: Choice,
) -> Result<Round, ChoiceError> {
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    peer.engine
        .set_kind(
            &mut replica,
            &mut session,
            &peer.device.tracking,
            kind,
            choice,
        )
        .map_err(|not_set| not_set.error)
}

/// A laptop that was told to delete the snippets and has not yet.
fn deleting() -> (World, Peer, Peer) {
    let (world, mut laptop, phone) = synced();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    (world, laptop, phone)
}

/// The kind is off here and stays so, and nothing of it was deleted.
fn assert_ended(world: &World, laptop: &mut Peer, phone: &Peer, context: &str) {
    assert_eq!(laptop.enabled(), [(QUERY, true)], "{context}");
    laptop.restart(world);
    laptop.sync(world);
    assert_eq!(laptop.kinds()[1], (SNIPPET, KindState::Off), "{context}");
    assert_eq!(laptop.texts(), EVERY_TEXT, "{context}");
    assert_eq!(
        live(world, phone, SNIPPET, &SNIPPETS),
        SNIPPETS,
        "{context}"
    );
}

#[test]
fn off_ends_a_deletion_here_without_a_commit_also_in_a_full_space() {
    let (world, mut laptop, mut phone) = deleting();
    world.limit_commits(Some(0));
    let commits = world.commit_bodies().len();
    let requests = world.requests();

    let round = set_told(&world, &mut laptop, SNIPPET, Choice::Off).expect("off");

    assert_eq!(round.left_on_server, 2);
    assert_eq!(
        (world.requests(), world.commit_bodies().len()),
        (requests, commits)
    );
    assert_ended(&world, &mut laptop, &phone, "full space");
    assert_eq!(
        account_choice(&world, &phone),
        Some(((true, 0), (false, 1)))
    );
    phone.sync(&world);
    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert_eq!(phone.texts(), EVERY_TEXT);

    // Turned on later, it asks for a first sync like any other.
    world.limit_commits(None);
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    assert_eq!(account_choice(&world, &phone), Some(((true, 0), (true, 2))));
    assert_eq!(laptop.sync(&world).waiting, [SNIPPET]);
}

#[test]
fn off_ends_a_deletion_with_a_choice_of_a_newer_format() {
    let (world, mut laptop, phone) = deleting();
    write(
        &world,
        &phone,
        &[(
            PREFERENCES,
            PREFERENCES_ID,
            FORMAT + 1,
            Some(b"{}".to_vec()),
        )],
    );
    laptop.sync(&world);

    let round = set_told(&world, &mut laptop, SNIPPET, Choice::Off).expect("off");

    assert_eq!(round.left_on_server, 2);
    assert_ended(&world, &mut laptop, &phone, "newer choice");
}

#[test]
fn off_does_not_write_over_a_kind_turned_on_elsewhere_meanwhile() {
    let (world, mut laptop, mut phone) = deleting();
    phone.sync(&world);
    phone.set(&world, SNIPPET, Choice::On).expect("on");
    let commits = world.commit_bodies().len();

    laptop.set(&world, SNIPPET, Choice::Off).expect("off");

    assert_eq!(world.commit_bodies().len(), commits);
    assert_eq!(account_choice(&world, &phone), Some(((true, 0), (true, 2))));
    assert_eq!(laptop.sync(&world).waiting, [SNIPPET]);
    assert_eq!(laptop.texts(), EVERY_TEXT);
}

#[test]
fn off_ends_a_deletion_of_both_kinds() {
    let (world, mut laptop, phone) = deleting();
    laptop
        .set(&world, QUERY, Choice::OffAndDelete)
        .expect("off");

    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    laptop.set(&world, QUERY, Choice::Off).expect("off");
    laptop.sync(&world);

    assert_eq!(laptop.enabled(), []);
    assert_eq!(live(&world, &phone, SNIPPET, &SNIPPETS), SNIPPETS);
    assert_eq!(live(&world, &phone, QUERY, &["q1", "q2"]), ["q1", "q2"]);
}

/// The choice of the deletion may be stored with its answer lost.
#[test]
fn off_after_a_lost_answer_ends_the_deletion_too() {
    let mut left = 0;
    loop {
        let (world, mut laptop, phone) = synced();
        world.cut_after(left, true);
        let asked = laptop.set(&world, SNIPPET, Choice::OffAndDelete);
        let unreached = world.cut_pending();

        if asked.is_err() {
            laptop.restart(&world);
            laptop.set(&world, SNIPPET, Choice::Off).expect("off");
            assert_ended(&world, &mut laptop, &phone, &format!("cut {left}"));
        }
        if unreached {
            break;
        }
        left += 1;
    }
    assert!(left > 3, "only {left} requests");
}

/// A preview sets apart what a round would hold.
#[test]
fn the_preview_sets_apart_a_copy_that_could_not_be_sent() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.snippet("s1", "theirs", "a", "their body");
    laptop.sync(&world);
    phone.device.snippet("s1", "mine", "\u{1}p", "my body");

    let preview = phone.preview(&world).expect("preview");

    let told: Vec<_> = preview
        .stays_here
        .iter()
        .map(|held| (held.id.as_str(), held.name.as_deref(), held.why))
        .collect();
    assert_eq!(told, [("s1", Some("mine (phone)"), HeldWhy::NotUnderstood)]);
}

#[test]
fn the_preview_sets_apart_an_item_whose_record_in_the_account_cannot_be_used() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let laptop = peers.pop().expect("laptop");
    phone.device.query("q1", "newer there", "one");
    phone.device.query("q2", "broken there", "two");
    phone.device.query("q3", "goes", "three");
    write(
        &world,
        &laptop,
        &[
            ("saved_sql_query", "q1", FORMAT + 1, Some(b"{}".to_vec())),
            ("saved_sql_query", "q2", FORMAT, Some(b"{}".to_vec())),
        ],
    );

    let preview = phone.preview(&world).expect("preview");

    assert_eq!(preview.kinds[0].counts.added_to_account, 1);
    let mut told: Vec<_> = preview
        .stays_here
        .iter()
        .map(|held| (held.id.clone(), held.why))
        .collect();
    told.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        told,
        [
            ("q1".to_string(), HeldWhy::NewerFormat),
            ("q2".to_string(), HeldWhy::Unread),
        ]
    );

    // And that is what the rounds then do.
    phone
        .accept(&world, &preview, &phone.backup("b.db"))
        .expect("accept");
    let round = phone.sync(&world);
    let mut held: Vec<_> = round
        .held
        .iter()
        .map(|held| (held.id.clone(), held.why))
        .collect();
    held.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(held, told);
}

fn record_id_of(world: &World, peer: &Peer, id: &str) -> String {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    records
        .record_id(
            &mut peer.machine.replica(world),
            &mut peer.machine.session(world),
            &header("snippet", id, FORMAT),
        )
        .expect("record id")
        .to_string()
}

/// The server does not give the envelope of this record.
fn withhold(world: &World, id: String) {
    world.tamper_replies(move |request, reply| {
        if !is_envelope_read(request) {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        if let Some(records) = body["records"].as_array_mut() {
            records.retain(|record| record["record_id"] != id.as_str());
        }
        Reply::json(body)
    });
}

#[test]
fn a_deletion_counts_no_record_twice_and_a_later_one_starts_clean() {
    let (world, mut laptop, mut phone) = synced();
    phone.device.sql(
        "UPDATE snp_snippets SET body = 'edited there' WHERE id = 's1'",
        &[],
    );
    phone.sync(&world);
    withhold(&world, record_id_of(&world, &laptop, "s1"));
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");

    laptop.sync(&world);

    let one = (SNIPPET, KindState::Deleting { left: 1 });
    assert_eq!(laptop.kinds()[1], one);
    laptop.restart(&world);
    assert_eq!(laptop.kinds()[1], one);
    laptop.sync(&world);
    assert_eq!(laptop.kinds()[1], one);

    // On again: the same record is unread and not known.
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    laptop.sync(&world);
    let preview = laptop.preview(&world).expect("preview");
    laptop
        .accept(&world, &preview, &laptop.backup("on.db"))
        .expect("accept");
    laptop.sync(&world);
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");

    // The one that went up again and the one that was not read.
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 2 })
    );
}

/// An item of the account in a newer format is told beside the choice, which
/// cannot be read and is not of a newer format.
#[test]
fn a_choice_is_called_newer_only_for_its_own_format() {
    for number in 1..=9 {
        let (world, mut laptop, phone) = synced();
        write_choice(&world, &phone, choice((true, 0), (true, 0)));
        laptop.sync(&world);
        write(
            &world,
            &phone,
            &[("snippet", "s4", FORMAT + 1, Some(b"{}".to_vec()))],
        );
        let Peer {
            engine,
            device,
            machine,
            ..
        } = &mut laptop;
        let tracking = &mut device.tracking;
        let there = &world;

        let ran = paused_while(
            &world,
            nth(number, is_envelope_read),
            || write_choice(&world, &phone, b"{}".to_vec()),
            move |_| {
                engine
                    .set_kind(
                        &mut machine.replica(there),
                        &mut machine.session(there),
                        tracking,
                        SNIPPET,
                        Choice::OffAndDelete,
                    )
                    .map(drop)
                    .map_err(|not_set| not_set.error)
            },
        );
        world.honest_again();

        assert!(
            !matches!(ran, Err(ChoiceError::Newer)),
            "read {number}: {ran:?}"
        );
    }
}

/// The phone writes the choice anew each time an envelope is read.
struct Rewrites<'a> {
    world: &'a World,
    phone: Peer,
    on: bool,
}

impl Rewrites<'_> {
    fn write(&mut self) {
        self.on = !self.on;
        let choice = if self.on { Choice::On } else { Choice::Off };
        self.phone
            .set(self.world, QUERY, choice)
            .expect("the phone");
    }
}

/// A laptop that has followed queries going off, and a phone that keeps
/// changing that.
fn rewritten(world: &World, mut laptop: Peer, mut phone: Peer) -> (Peer, Rewrites<'_>) {
    phone.set(world, QUERY, Choice::Off).expect("off");
    laptop.sync(world);
    let rewrites = Rewrites {
        world,
        phone,
        on: false,
    };
    (laptop, rewrites)
}

#[test]
fn a_round_that_never_sees_the_choice_stand_still_is_left_and_not_unreadable() {
    let (world, laptop, phone) = synced();
    let (mut laptop, mut rewrites) = rewritten(&world, laptop, phone);

    let round =
        run_meanwhile(&world, &mut laptop, is_envelope_read, || rewrites.write()).expect("round");
    world.honest_again();

    assert!(round.left && !round.choice_unreadable, "{round:?}");
    assert!(round.notices.is_empty(), "{round:?}");
}

#[test]
fn a_decision_that_never_sees_the_choice_stand_still_is_changed_elsewhere() {
    let (world, laptop, phone) = synced();
    let (mut laptop, mut rewrites) = rewritten(&world, laptop, phone);
    // Turned on again, so that there is something to accept.
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    let preview = laptop.preview(&world).expect("preview");
    assert!(!preview.kinds.is_empty());
    let backup = laptop.backup("before.db");

    for call in ["set", "preview", "accept"] {
        let Peer {
            engine,
            device,
            machine,
            ..
        } = &mut laptop;
        // A runtime cannot cross threads, so the call opens its own.
        let database = device.runtime.dbflux_db_path().to_path_buf();
        let (there, preview, backup) = (&world, &preview, &backup);

        let ran = paused_while(
            &world,
            is_envelope_read,
            || rewrites.write(),
            move |_| {
                let runtime = StorageRuntime::for_path(database).expect("runtime");
                let tracking = runtime.change_tracking().expect("tracking");
                let mut replica = machine.replica(there);
                let mut session = machine.session(there);
                match call {
                    "set" => engine
                        .set_kind(&mut replica, &mut session, &tracking, SNIPPET, Choice::On)
                        .map(drop)
                        .map_err(|not_set| not_set.error),
                    "preview" => engine
                        .preview(&mut replica, &mut session, &tracking)
                        .map(drop),
                    _ => engine
                        .accept(
                            &mut replica,
                            &mut session,
                            &tracking,
                            &runtime,
                            preview,
                            backup,
                        )
                        .map(drop),
                }
            },
        );
        world.honest_again();

        assert!(
            matches!(ran, Err(ChoiceError::ChangedElsewhere)),
            "{call}: {ran:?}"
        );
    }
}

#[test]
fn asking_to_delete_again_while_it_deletes_sends_nothing() {
    let (world, mut laptop, phone) = deleting();
    let commits = world.commit_bodies().len();

    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("again");

    assert_eq!(world.commit_bodies().len(), commits);
    assert_eq!(
        account_choice(&world, &phone),
        Some(((true, 0), (false, 1)))
    );
}

/// The choice takes its place only after everything this device has read.
#[test]
fn a_record_pushed_just_before_the_choice_of_a_deletion_is_deleted_too() {
    for number in 1..=14 {
        let (world, mut laptop, mut phone) = synced();
        let Peer {
            engine,
            device,
            machine,
            ..
        } = &mut laptop;
        let tracking = &mut device.tracking;
        let there = &world;

        let ran = paused_while(
            &world,
            nth(number, |_| true),
            || {
                phone.device.snippet("s9", "n", "z", "late");
                phone.sync(&world);
            },
            move |_| {
                engine
                    .set_kind(
                        &mut machine.replica(there),
                        &mut machine.session(there),
                        tracking,
                        SNIPPET,
                        Choice::OffAndDelete,
                    )
                    .map(drop)
                    .map_err(|not_set| not_set.error)
            },
        );
        world.honest_again();
        ran.unwrap_or_else(|error| panic!("request {number}: {error:?}"));
        laptop.sync(&world);

        assert_eq!(laptop.kinds()[1], (SNIPPET, KindState::Off), "{number}");
        assert_eq!(
            every_live(&world, &phone, SNIPPET),
            Vec::<String>::new(),
            "request {number}"
        );
    }
}

#[test]
fn a_full_space_that_refuses_the_tombstones_is_told() {
    let (world, mut laptop, _phone) = deleting();
    world.limit_commits(Some(0));

    let round = laptop.sync(&world);

    assert!(round.space_full && round.left, "{round:?}");
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 2 })
    );
}
