//! SSH tunnels through real rounds. The application does not offer them yet,
//! so the tests turn the kind on by name.

use dbflux_storage::{GateState, SshTunnelContent};

use super::cuts::{fail_writes_after, heal};
use super::decide::every_live;
use super::*;

const TUNNEL: SyncCollection = SyncCollection::SshTunnel;
const RECORD: &str = "sync:ssh_tunnel_profile";

impl Peer {
    fn follows_tunnels(&mut self, world: &World) {
        self.engine = Engine::of(self.machine.host(world), world.space_of(), self.device.name)
            .expect("engine")
            .with_choice_kind(TUNNEL.name());
    }

    fn hosts(&self) -> Vec<(String, String, String)> {
        self.items()
            .into_iter()
            .filter_map(|((_, id), content)| match content {
                RecordContent::SshTunnel(SshTunnelContent { name, host, .. }) => {
                    Some((id, name, host))
                }
                _ => None,
            })
            .collect()
    }
}

/// The account has tunnels on.
fn tunnels_on(world: &World, peer: &Peer) {
    write_choice(world, peer, choice((true, 0), (true, 0)));
    let on = bytes(&Body::KindChoice(KindPreference {
        on: true,
        generation: 0,
    }));
    write(world, peer, &[(PREFERENCES, RECORD, FORMAT, Some(on))]);
}

#[test]
fn a_tunnel_goes_to_the_other_desktop_and_its_changes_come_back() {
    let (world, mut laptop, mut phone) = two();
    tunnels_on(&world, &laptop);
    for peer in [&mut laptop, &mut phone] {
        peer.follows_tunnels(&world);
        peer.enable_kind(&world, TUNNEL, 0);
    }
    laptop.device.tunnel("t", "work", "bastion");
    laptop.device.sql(
        "UPDATE cfg_ssh_tunnel_profiles SET ssh_config_host = 'alias' WHERE id = 't'",
        &[],
    );

    settle(&world, &mut [&mut laptop, &mut phone]);
    let expected = |host: &str| vec![("t".to_string(), "work".to_string(), host.to_string())];
    assert_eq!(phone.hosts(), expected("bastion"));

    phone.device.sql(
        "UPDATE cfg_ssh_tunnel_profiles SET host = 'moved' WHERE id = 't'",
        &[],
    );
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.hosts(), expected("moved"));

    // The alias is of the laptop: it stays there and is nowhere else.
    let alias = |peer: &Peer| {
        dbflux_storage::test_support::query_i64(
            &peer.device.runtime,
            "SELECT COUNT(*) FROM cfg_ssh_tunnel_profiles WHERE ssh_config_host = 'alias'",
            &[],
        )
        .expect("count")
    };
    assert_eq!((alias(&laptop), alias(&phone)), (1, 0));
}

#[test]
fn an_alias_picked_on_one_desktop_leaves_the_target_of_the_other() {
    let (world, mut laptop, mut phone) = two();
    tunnels_on(&world, &laptop);
    for peer in [&mut laptop, &mut phone] {
        peer.follows_tunnels(&world);
        peer.enable_kind(&world, TUNNEL, 0);
    }
    laptop.device.tunnel("t", "work", "bastion");
    settle(&world, &mut [&mut laptop, &mut phone]);
    // As while sync runs: the repository asks the gate.
    phone.device.runtime.sync_gate().set(GateState::Open);
    let tunnels = phone.device.runtime.ssh_tunnels();
    let mut aliased = tunnels.get("t").expect("read").expect("there");
    aliased.host.clear();
    aliased.user.clear();
    aliased.port = 22;
    aliased.ssh_config_host = Some("mine".into());
    tunnels.upsert(&aliased, None).expect("save");

    settle(&world, &mut [&mut laptop, &mut phone]);

    let shared = [("t".to_string(), "work".to_string(), "bastion".to_string())];
    assert_eq!(laptop.hosts(), shared);
    assert_eq!(phone.hosts(), shared);
}

/// Two desktops that wrote the same tunnel before they shared an account end
/// with one, and two that changed the same one keep both.
#[test]
fn equal_tunnels_become_one_and_a_conflict_keeps_both() {
    let (world, mut laptop, mut phone) = two();
    tunnels_on(&world, &laptop);
    for (peer, id) in [(&mut laptop, "l"), (&mut phone, "p")] {
        peer.follows_tunnels(&world);
        peer.device.tunnel(id, "work", "bastion");
        peer.enable_kind(&world, TUNNEL, 0);
    }

    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.hosts().len(), 1);
    assert_eq!(laptop.hosts(), phone.hosts());
    // The desktop that gave up its id has a secret to move to the other one.
    let kept = laptop.hosts()[0].0.clone();
    let waiting: Vec<(String, String)> = [&laptop, &phone]
        .into_iter()
        .flat_map(|peer| peer.device.tracking.secret_moves().expect("moves"))
        .map(|waiting| (waiting.from, waiting.to))
        .collect();
    let given_up = if kept == "l" { "p" } else { "l" };
    assert_eq!(waiting, [(given_up.to_string(), kept)]);

    for (peer, host) in [(&mut laptop, "one"), (&mut phone, "two")] {
        peer.device
            .sql("UPDATE cfg_ssh_tunnel_profiles SET host = ?1", &[host]);
    }
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert_eq!(laptop.hosts(), phone.hosts());
    let mut kept: Vec<(String, String)> = laptop
        .hosts()
        .into_iter()
        .map(|(_, name, host)| (name, host))
        .collect();
    kept.sort();
    assert_eq!(
        kept,
        [
            ("work".to_string(), "one".to_string()),
            ("work (phone)".to_string(), "two".to_string())
        ]
    );
}

/// An engine as the application makes it, in an account that another desktop
/// turned tunnels on for: nothing of them is offered, sent or taken, and the
/// other kinds go on.
#[test]
fn tunnels_are_left_alone_while_the_application_does_not_offer_them() {
    let (world, mut laptop, mut phone) = two();
    tunnels_on(&world, &laptop);
    phone.follows_tunnels(&world);
    phone.enable_kind(&world, TUNNEL, 0);
    phone.device.tunnel("p", "theirs", "bastion");
    laptop.device.tunnel("l", "mine", "bastion");
    laptop.device.query("q", "a query", "SELECT 1");

    settle(&world, &mut [&mut laptop, &mut phone]);
    let round = laptop.sync(&world);

    assert_eq!(round.waiting, []);
    assert!(!round.left, "{round:?}");
    assert_eq!(
        laptop.hosts(),
        [("l".into(), "mine".into(), "bastion".into())]
    );
    assert_eq!(
        phone.hosts(),
        [("p".into(), "theirs".into(), "bastion".into())]
    );
    assert!(phone.texts().contains(&"SELECT 1".to_string()));
    let shown: Vec<SyncCollection> = laptop
        .engine
        .kinds(&laptop.device.tracking)
        .expect("kinds")
        .into_iter()
        .map(|(kind, _)| kind)
        .collect();
    assert_eq!(shown, [QUERY, SNIPPET]);
}

/// Two desktops with the same two tunnels and the same query.
fn synced_tunnels() -> (World, Peer, Peer) {
    let (world, mut laptop, mut phone) = two();
    tunnels_on(&world, &laptop);
    for peer in [&mut laptop, &mut phone] {
        peer.follows_tunnels(&world);
        peer.enable_kind(&world, TUNNEL, 0);
    }
    laptop.device.tunnel("t1", "work", "one");
    laptop.device.tunnel("t2", "home", "two");
    laptop.device.query("q", "a query", "SELECT 1");
    settle(&world, &mut [&mut laptop, &mut phone]);

    (world, laptop, phone)
}

fn write_tunnel_choice(world: &World, peer: &Peer, on: bool, generation: i64) {
    let body = bytes(&Body::KindChoice(KindPreference { on, generation }));
    write(world, peer, &[(PREFERENCES, RECORD, FORMAT, Some(body))]);
}

fn names(peer: &Peer) -> Vec<String> {
    let mut names: Vec<String> = peer.hosts().into_iter().map(|(_, name, _)| name).collect();
    names.sort();
    names
}

const BOTH: [&str; 2] = ["home", "work"];

#[test]
fn turning_tunnels_off_stops_them_everywhere_and_keeps_every_copy() {
    let (world, mut laptop, mut phone) = synced_tunnels();

    laptop.set(&world, TUNNEL, Choice::Off).expect("off");
    phone.sync(&world);

    for peer in [&laptop, &phone] {
        assert_eq!(peer.enabled(), [(QUERY, true), (SNIPPET, true)]);
        assert_eq!(names(peer), BOTH);
    }
    assert_eq!(every_live(&world, &phone, TUNNEL), ["t1", "t2"]);
}

#[test]
fn a_newer_counter_turns_tunnels_off_here_and_waits_for_a_first_sync() {
    let (world, mut laptop, phone) = synced_tunnels();
    write_tunnel_choice(&world, &phone, true, 1);
    write(&world, &phone, &[(TUNNEL.name(), "t1", FORMAT, None)]);

    let round = laptop.sync(&world);

    assert_eq!(round.waiting, [TUNNEL]);
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
    assert_eq!(names(&laptop), BOTH, "its deletion is not taken");
}

#[test]
fn deleting_tunnels_empties_the_account_of_them_and_keeps_every_copy() {
    let (world, mut laptop, mut phone) = synced_tunnels();

    laptop
        .set(&world, TUNNEL, Choice::OffAndDelete)
        .expect("off");
    // Another choice of the account does not end the deletion.
    write_choice(&world, &phone, choice((true, 0), (false, 0)));
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert_eq!(every_live(&world, &phone, TUNNEL), Vec::<String>::new());
    for peer in [&laptop, &phone] {
        assert_eq!(peer.enabled(), [(QUERY, true)]);
        assert_eq!(names(peer), BOTH);
    }
}

/// The choice is saved in the write that turns the kind on, so a deletion made
/// next goes on over it.
#[test]
fn accepting_tunnels_saves_their_choice() {
    let (world, mut laptop, mut phone) = two();
    tunnels_on(&world, &laptop);
    phone.follows_tunnels(&world);
    laptop.follows_tunnels(&world);
    laptop.enable_kind(&world, TUNNEL, 0);
    laptop.device.tunnel("t1", "work", "one");
    settle(&world, &mut [&mut laptop]);
    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("before-tunnels.db");

    let on = phone.accept(&world, &preview, &backup).expect("accept");

    assert!(on.contains(&TUNNEL), "{on:?}");
    let saved = phone
        .device
        .tracking
        .preference(RECORD)
        .expect("read")
        .expect("saved");
    assert_eq!(saved.version, 1);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(names(&phone), ["work"]);
}

/// The choice of tunnels is of a newer DBFlux, or damaged: nothing of them
/// goes up, no deletion is taken, no choice is said to be made, and the other
/// kinds go on. Once a damaged one is written again, everything that waited goes
/// on.
#[test]
fn while_the_choice_of_tunnels_cannot_be_read_only_they_wait() {
    for (format, text, newer) in [
        (FORMAT + 1, r#"{"on":true,"generation":0}"#, true),
        (FORMAT, "{}", false),
    ] {
        let (world, mut laptop, phone) = synced_tunnels();
        write(
            &world,
            &phone,
            &[(PREFERENCES, RECORD, format, Some(text.into()))],
        );
        write(&world, &phone, &[(TUNNEL.name(), "t1", FORMAT, None)]);
        laptop.device.tunnel("t3", "new", "three");
        laptop.device.query("q2", "another", "SELECT 2");

        let round = laptop.sync(&world);

        assert!(!round.choice_unreadable && !round.left, "{round:?}");
        let held: Vec<(&str, HeldWhy)> = round
            .held
            .iter()
            .map(|held| (held.id.as_str(), held.why))
            .collect();
        assert_eq!(held, [("t3", HeldWhy::Unread)]);
        assert_eq!(names(&laptop), ["home", "new", "work"]);
        assert_eq!(every_live(&world, &phone, TUNNEL), ["t2"]);
        assert_eq!(every_live(&world, &phone, QUERY), ["q", "q2"]);
        let before = head(&world, &laptop);
        for choice in [Choice::Off, Choice::OffAndDelete, Choice::On] {
            let error = laptop.set(&world, TUNNEL, choice).expect_err("unreadable");
            let told = if newer {
                matches!(error, ChoiceError::Newer)
            } else {
                matches!(error, ChoiceError::Unreadable)
            };
            assert!(told, "{choice:?}: {error:?}");
            assert_eq!(head(&world, &laptop), before, "{choice:?}");
        }

        // No device of this format writes over a newer one.
        if newer {
            continue;
        }
        write_tunnel_choice(&world, &phone, true, 0);
        laptop.sync(&world);

        assert_eq!(names(&laptop), ["home", "new"]);
        assert_eq!(every_live(&world, &phone, TUNNEL), ["t2", "t3"]);
    }
}

#[test]
fn a_deletion_of_tunnels_waits_while_their_choice_cannot_be_read() {
    let (world, mut laptop, phone) = synced_tunnels();
    laptop
        .set(&world, TUNNEL, Choice::OffAndDelete)
        .expect("off");
    write(
        &world,
        &phone,
        &[(PREFERENCES, RECORD, FORMAT, Some("{}".into()))],
    );

    laptop.sync(&world);

    assert_eq!(every_live(&world, &phone, TUNNEL), ["t1", "t2"]);

    write_tunnel_choice(&world, &phone, true, 2);
    let round = laptop.sync(&world);

    assert_eq!(every_live(&world, &phone, TUNNEL), ["t1", "t2"]);
    assert_eq!(round.waiting, [TUNNEL], "another desktop turned them on");
}

#[test]
fn tunnels_go_off_and_are_deleted_after_an_error_at_any_write() {
    for choice in [Choice::Off, Choice::OffAndDelete] {
        let mut left = 0;
        loop {
            let (world, mut laptop, mut phone) = synced_tunnels();
            let context = format!("{choice:?}, write {left}");
            fail_writes_after(&laptop, left);

            let ran = laptop.set(&world, TUNNEL, choice);

            heal(&laptop);
            if ran.is_err() {
                laptop.follows_tunnels(&world);
                laptop.set(&world, TUNNEL, choice).expect("again");
            }
            laptop.sync(&world);
            phone.sync(&world);
            let account: &[&str] = match choice {
                Choice::Off => &["t1", "t2"],
                _ => &[],
            };
            assert_eq!(every_live(&world, &phone, TUNNEL), account, "{context}");
            for peer in [&laptop, &phone] {
                assert_eq!(
                    peer.enabled(),
                    [(QUERY, true), (SNIPPET, true)],
                    "{context}"
                );
                assert_eq!(names(peer), BOTH, "{context}");
            }
            assert_eq!(laptop.open_commits(), 0, "{context}");
            if ran.is_ok() {
                break;
            }
            left += 1;
        }
        assert!(left > 3, "{choice:?}: only {left} writes");
    }
}

/// The server gives the choice of tunnels at a version its feed does not show,
/// each time it is asked.
#[test]
fn a_tunnel_choice_that_is_always_being_written_holds_back_only_tunnels() {
    let (world, mut laptop, phone) = synced_tunnels();
    let records = Records::of(laptop.machine.host(&world), world.space_of()).expect("records");
    let id = records
        .record_id(
            &mut laptop.machine.replica(&world),
            &mut laptop.machine.session(&world),
            &header(PREFERENCES, RECORD, FORMAT),
        )
        .expect("id")
        .to_string();
    laptop.device.query("q2", "another", "SELECT 2");
    laptop.device.tunnel("t3", "new", "three");
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        for record in body["records"].as_array_mut().expect("records") {
            if !record.to_string().contains(&id) {
                continue;
            }
            let key = if record.get("record_version").is_some() {
                "record_version"
            } else {
                "version"
            };
            let version = record[key].as_u64().expect("version");
            record[key] = (version + 1).into();
        }
        Reply::json(body)
    });

    let round = laptop.sync(&world);

    assert!(round.left, "the choice is asked again: {round:?}");
    assert_eq!(laptop.pending(), 1, "only the tunnel waits");
    let error = laptop.set(&world, TUNNEL, Choice::Off).expect_err("held");
    assert!(matches!(error, ChoiceError::ChangedElsewhere), "{error:?}");
    laptop
        .set(&world, SNIPPET, Choice::Off)
        .expect("snippets can be turned off");

    world.honest_again();
    assert_eq!(every_live(&world, &phone, QUERY), ["q", "q2"]);
    laptop.sync(&world);
    assert_eq!(every_live(&world, &phone, TUNNEL), ["t1", "t2", "t3"]);
}
