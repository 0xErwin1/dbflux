//! The worker moves the secret of a tunnel that took another id.

use dbflux_core::ssh_tunnel_secret_ref;
use dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileDto;
use dbflux_storage::{RemoteBatch, RemoteOp};
use uuid::Uuid;

use super::*;

const SECRET: &str = "correct-horse-battery";

fn entry(id: u128) -> (String, String) {
    let secret_ref = ssh_tunnel_secret_ref(&Uuid::from_u128(id));

    (secret_ref, SECRET.to_owned())
}

impl Rig {
    /// A tunnel that took the id `2`, with its secret still under `1`. Its
    /// kind is turned off again, which keeps what waits.
    fn rename_a_tunnel(&self) {
        let (from, to) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let kind = SyncCollection::SshTunnel;
        self.ui.sync_gate().set(GateState::Open);
        let tracking = self.ui.change_tracking().expect("tracking");
        let space = tracking.space_id().expect("space");
        let space = space.unwrap_or_else(|| "space-a".to_owned());
        tracking.enable(&space, kind, 0).expect("enable");
        let tunnel = SshTunnelProfileDto::new(from, "work".into(), "b".into(), 22, "me".into());
        self.ui.ssh_tunnels().upsert(&tunnel, None).expect("save");
        self.secrets.put(from, SECRET);

        let resolved = tracking.snapshot(&[]).expect("snapshot").pending;
        tracking
            .apply(&RemoteBatch {
                space_id: space,
                operations: vec![RemoteOp::Rename {
                    collection: kind,
                    from: from.to_string(),
                    to: to.to_string(),
                }],
                resolved,
                ..RemoteBatch::default()
            })
            .expect("rename");
        tracking.disable(kind).expect("disable");
    }

    fn waiting(&self) -> usize {
        let tracking = self.ui.change_tracking().expect("tracking");
        tracking.secret_moves().expect("moves").len()
    }
}

#[test]
fn a_secret_that_waits_is_moved_at_the_next_start() {
    let (world, _laptop, _words) = account();
    let mut rig = Rig::new(world);
    rig.rename_a_tunnel();
    rig.secrets.missing(true);

    rig.start();
    assert_eq!((rig.waiting(), rig.secrets.held()), (1, vec![entry(1)]));

    rig.secrets.missing(false);
    rig.restart();
    assert_eq!((rig.waiting(), rig.secrets.held()), (0, vec![entry(2)]));
    rig.stop();
}

#[test]
fn a_secret_that_waits_is_moved_by_a_later_round() {
    let (mut rig, _laptop, _) = up_to_date();
    rig.rename_a_tunnel();
    rig.secrets.missing(true);
    rig.sync_now();
    assert_eq!((rig.waiting(), rig.secrets.held()), (1, vec![entry(1)]));

    rig.secrets.missing(false);
    rig.sync_now();

    assert_eq!((rig.waiting(), rig.secrets.held()), (0, vec![entry(2)]));
    rig.stop();
}
