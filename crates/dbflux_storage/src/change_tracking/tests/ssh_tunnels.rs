//! SSH tunnels: what of one is synced, and what stays on this desktop.

use super::apply::{put, rename};
use super::*;
use crate::repositories::ssh_tunnel_auth::SshTunnelAuthDto;
use crate::repositories::ssh_tunnel_profiles::SshTunnelProfileDto;

const TUNNEL: SyncCollection = SyncCollection::SshTunnel;
const PROFILE: &str = "0196a000-0000-7000-8000-0000000000aa";

fn content(name: &str, auth: SshTunnelAuth) -> RecordContent {
    RecordContent::SshTunnel(SshTunnelContent {
        name: name.into(),
        host: "bastion.example".into(),
        port: 2222,
        user: "me".into(),
        auth,
        save_secret: false,
    })
}

/// What a desktop keeps of a tunnel and never sends.
#[derive(Debug, PartialEq, Eq)]
struct Local {
    key_path: Option<String>,
    alias: Option<String>,
    password: Option<String>,
}

impl Fixture {
    fn with_tunnels() -> Self {
        let fixture = Self::new();
        fixture
            .tracking
            .enable("space-a", TUNNEL, 0)
            .expect("enable");
        fixture
    }

    /// A tunnel with a key, an alias and a secret of this desktop, used by a
    /// connection.
    fn tunnel(&self, id: &str) -> SshTunnelProfileDto {
        let mut tunnel = SshTunnelProfileDto::new(
            uuid::Uuid::nil(),
            "tunnel".into(),
            "host".into(),
            22,
            "user".into(),
        );
        tunnel.id = id.into();
        tunnel.auth_method = "key".into();
        tunnel.ssh_config_host = Some("alias".into());
        self.save(&tunnel, "/home/me/.ssh/id");
        tunnel
    }

    fn save(&self, tunnel: &SshTunnelProfileDto, key_path: &str) {
        let auth = SshTunnelAuthDto {
            ssh_tunnel_profile_id: tunnel.id.clone(),
            key_path: Some(key_path.into()),
            password_secret_ref: Some("a secret of this desktop".into()),
            passphrase_secret_ref: None,
        };
        self.runtime
            .ssh_tunnels()
            .upsert(tunnel, Some(&auth))
            .expect("save the tunnel");
    }

    fn local_of(&self, id: &str) -> Local {
        let tunnels = self.runtime.ssh_tunnels();
        let row = tunnels.get(id).expect("read").expect("the tunnel");
        let auth = tunnels.get_auth(id).expect("read");

        Local {
            key_path: auth.as_ref().and_then(|auth| auth.key_path.clone()),
            alias: row.ssh_config_host,
            password: auth.and_then(|auth| auth.password_secret_ref),
        }
    }

    fn connection_through(&self, tunnel: &str) {
        test_support::insert_connection_profile(&self.runtime, PROFILE, "p").expect("profile");
        self.sql(&format!(
            "UPDATE cfg_connection_profiles SET ssh_tunnel_profile_id = '{tunnel}'"
        ));
    }

    fn assert_connection_uses(&self, tunnel: &str) {
        let connection = self
            .runtime
            .connection_profiles()
            .get(PROFILE)
            .expect("read")
            .expect("the connection");

        assert_eq!(connection.ssh_tunnel_profile_id.as_deref(), Some(tunnel));
    }

    fn content_of(&self, id: &str) -> RecordContent {
        self.tracking
            .rows(TUNNEL)
            .expect("rows")
            .into_iter()
            .find(|record| record.id == id)
            .expect("the tunnel")
            .content
    }
}

#[test]
fn only_what_every_desktop_shares_is_a_change() {
    let fixture = Fixture::with_tunnels();
    let mut tunnel = fixture.tunnel("t");
    assert_eq!(fixture.marked(), [change(TUNNEL, "t", false)]);
    fixture.settle();

    // The key, the alias and the secrets are of this desktop.
    tunnel.ssh_config_host = Some("another alias".into());
    tunnel.password_secret_ref = Some("another secret".into());
    fixture.save(&tunnel, "/another/key");
    assert_eq!(fixture.marked(), []);

    let edits: [fn(&mut SshTunnelProfileDto); 6] = [
        |tunnel| tunnel.name = "renamed".into(),
        |tunnel| tunnel.host = "other".into(),
        |tunnel| tunnel.port = 2022,
        |tunnel| tunnel.user = "other".into(),
        |tunnel| tunnel.auth_method = "password".into(),
        |tunnel| tunnel.save_secret = !tunnel.save_secret,
    ];
    for (at, edit) in edits.into_iter().enumerate() {
        edit(&mut tunnel);
        fixture.save(&tunnel, "/another/key");
        assert_eq!(fixture.marked(), [change(TUNNEL, "t", false)], "edit {at}");
        fixture.settle();
    }

    fixture.runtime.ssh_tunnels().delete("t").expect("delete");
    assert_eq!(fixture.marked(), [change(TUNNEL, "t", true)]);
}

#[test]
fn what_arrives_does_not_write_over_what_is_of_this_desktop() {
    let fixture = Fixture::with_tunnels();
    fixture.tunnel("here");
    fixture.settle();
    let before = fixture.local_of("here");
    let theirs = content("theirs", SshTunnelAuth::Password);

    fixture
        .apply(
            5,
            vec![
                put("here", 2, theirs.clone()),
                put("new", 3, theirs.clone()),
            ],
        )
        .expect("apply");

    assert_eq!(fixture.content_of("here"), theirs);
    assert_eq!(fixture.local_of("here"), before);
    assert_eq!(fixture.content_of("new"), theirs);
    assert_eq!(
        fixture.local_of("new"),
        Local {
            key_path: None,
            alias: None,
            password: None
        }
    );
    assert_eq!(fixture.marked(), []);
}

/// An equal tunnel of the account gives its id to the one that is here.
#[test]
fn a_tunnel_that_takes_another_id_keeps_its_key_and_its_connections() {
    let fixture = Fixture::with_tunnels();
    fixture.tunnel("here");
    fixture.connection_through("here");
    let before = fixture.local_of("here");

    fixture
        .resolve(
            1,
            vec![rename(TUNNEL, "here", "account")],
            fixture.pending(),
        )
        .expect("rename");

    assert_eq!(fixture.local_of("account"), before);
    fixture.assert_connection_uses("account");
    assert!(
        fixture
            .runtime
            .ssh_tunnels()
            .get("here")
            .expect("read")
            .is_none()
    );
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM pragma_foreign_key_check"),
        0
    );
}

/// The copy a conflict makes dials the same way. Its secret is in the keyring
/// under the id of the original, so the copy names none.
#[test]
fn a_copy_takes_the_key_and_the_alias_and_no_secret() {
    let fixture = Fixture::with_tunnels();
    fixture.tunnel("here");
    fixture.settle();

    fixture
        .apply(
            1,
            vec![RemoteOp::Add {
                id: "copy".into(),
                content: content("tunnel (laptop)", SshTunnelAuth::Key),
                local_values_of: Some("here".into()),
            }],
        )
        .expect("add");

    assert_eq!(
        fixture.local_of("copy"),
        Local {
            password: None,
            ..fixture.local_of("here")
        }
    );
    assert_eq!(fixture.marked(), [change(TUNNEL, "copy", false)]);
}

#[test]
fn a_deletion_that_arrives_keeps_the_connection_and_the_id_it_names() {
    let fixture = Fixture::with_tunnels();
    fixture.tunnel("here");
    fixture.connection_through("here");
    fixture.settle();

    fixture
        .apply(
            2,
            vec![RemoteOp::Delete {
                collection: TUNNEL,
                id: "here".into(),
                version: 2,
            }],
        )
        .expect("delete");

    assert!(!fixture.tracking.has(TUNNEL, "here").expect("has"));
    fixture.assert_connection_uses("here");
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_ssh_tunnel_auth"), 0);
}

/// The application takes a method it does not know for a password.
#[test]
fn a_row_is_read_as_the_application_reads_it() {
    let fixture = Fixture::new();
    fixture.sql(
        "INSERT INTO cfg_ssh_tunnel_profiles
             (id, name, host, port, user, auth_method, save_secret)
         VALUES ('t', 'n', 'bastion.example', 2222, 'me', 'agent', NULL)",
    );

    assert_eq!(
        fixture.content_of("t"),
        content("n", SshTunnelAuth::Password)
    );
}

/// The builds of format 3 do not know tunnels, so turning them on raises the
/// format, from 2 and from 3, and nothing that was kept is lost.
#[test]
fn turning_tunnels_on_raises_the_format_and_keeps_every_choice() {
    for from in [2, 3] {
        let fixture = Fixture::enabled();
        let query = fixture.query();
        fixture.tunnel("t");
        let choice = |record_id: &str| PreferenceRecord {
            record_id: record_id.into(),
            state: PreferencesState {
                version: 4,
                digest: [1; 32],
                body: record_id.into(),
            },
        };
        let mut saved = vec![choice("sync")];
        if from == 3 {
            saved.push(choice("sync:dream"));
        }
        fixture
            .tracking
            .choose_records("space-a", &[], &saved, &[])
            .expect("save");
        assert_eq!(fixture.count("SELECT format FROM syn_meta"), from);

        fixture
            .tracking
            .enable("space-a", TUNNEL, 0)
            .expect("enable");

        assert_eq!(fixture.count("SELECT format FROM syn_meta"), 4);
        for record in &saved {
            assert_eq!(
                fixture
                    .tracking
                    .preference(&record.record_id)
                    .expect("read"),
                Some(record.state.clone())
            );
        }
        assert_eq!(
            fixture.marked(),
            [change(QUERY, &query.id, false), change(TUNNEL, "t", false)]
        );

        // Opened again it is still this build's, and still tracked.
        let reopened = fixture.reopen();
        reopened.ssh_tunnels().delete("t").expect("delete");
        assert!(fixture.marked().contains(&change(TUNNEL, "t", true)));
    }
}

/// An alias stands for the target on this desktop only: the others keep theirs,
/// and what they change arrives behind it.
#[test]
fn an_alias_chosen_here_changes_no_target_of_the_others() {
    let fixture = Fixture::with_tunnels();
    let repository = fixture.runtime.ssh_tunnels();
    let id = uuid::Uuid::from_u128(7);
    let target = |host: &str| SshTunnelProfileDto {
        save_secret: false,
        ..SshTunnelProfileDto::new(id, "work".into(), host.into(), 2222, "me".into())
    };
    repository
        .upsert(&target("bastion.example"), None)
        .expect("save");
    fixture.settle();
    let mut aliased = SshTunnelProfileDto::new(id, "work".into(), String::new(), 22, String::new());
    aliased.save_secret = false;
    aliased.ssh_config_host = Some("mine".into());

    repository.upsert(&aliased, None).expect("save the alias");

    assert_eq!(fixture.marked(), []);
    let shared = content("work", SshTunnelAuth::Password);
    assert_eq!(fixture.content_of(&id.to_string()), shared);
    let saved = repository
        .get(&id.to_string())
        .expect("read")
        .expect("there");
    assert_eq!(saved.ssh_config_host.as_deref(), Some("mine"));

    // `update` writes the same way, and typing a target again is a change.
    repository.update(&aliased, None).expect("update");
    assert_eq!(fixture.marked(), []);
    repository.upsert(&target("moved"), None).expect("save");
    assert_eq!(fixture.marked(), [change(TUNNEL, &id.to_string(), false)]);
}
