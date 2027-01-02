//! SSH tunnels through real rounds. The application does not offer them yet,
//! so the tests turn the kind on by name.

use dbflux_storage::SshTunnelContent;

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
