//! The records are read and written only through the member's own copy and
//! session.

use dbflux_sync_protocol::RecordId;
use uuid::Uuid;

use super::*;
use crate::flow::tests::account;

#[test]
fn records_are_read_and_prepared_only_with_the_members_own() {
    let (world, laptop, phone) = two();
    let (elsewhere, other, _) = account();
    let mut records = records(&world, &laptop);
    let pairs = [
        (other.replica(&elsewhere), other.session(&elsewhere)),
        (laptop.replica(&world), other.session(&elsewhere)),
        (other.replica(&elsewhere), laptop.session(&world)),
        (laptop.replica(&world), phone.session(&world)),
        (phone.replica(&world), laptop.session(&world)),
    ];

    for (at, (mut replica, mut session)) in pairs.into_iter().enumerate() {
        let asked = (world.server.seen().len(), elsewhere.server.seen().len());
        let ids = [RecordId::new(Uuid::from_u128(1))];

        let read = records.read(&mut replica, &mut session, 0).map(drop);
        let again = records.again(&mut replica, &mut session, &ids).map(drop);
        let prepared = records
            .prepare(&mut replica, &mut session, &[put("one", b"1", 0)])
            .map(drop);

        let id = records
            .record_id(&mut replica, &mut session, &header("one"))
            .map(drop);

        for done in [read, again, prepared, id] {
            assert_eq!(done, Err(FlowError::NotMember), "pair {at}");
        }
        assert_eq!(
            (world.server.seen().len(), elsewhere.server.seen().len()),
            asked,
            "pair {at}"
        );
    }
}

#[test]
fn a_commit_is_sent_only_with_the_members_own() {
    let (world, laptop, phone) = two();
    let (elsewhere, other, _) = account();
    let pairs = [
        (other.replica(&elsewhere), other.session(&elsewhere)),
        (laptop.replica(&world), other.session(&elsewhere)),
        (other.replica(&elsewhere), laptop.session(&world)),
        (laptop.replica(&world), phone.session(&world)),
        (phone.replica(&world), laptop.session(&world)),
    ];

    for (at, (mut replica, mut session)) in pairs.into_iter().enumerate() {
        let mut records = records(&world, &laptop);
        let commit = records
            .prepare(
                &mut laptop.replica(&world),
                &mut laptop.session(&world),
                &[put("one", b"1", 0)],
            )
            .unwrap()
            .commit
            .unwrap();
        let asked = (world.server.seen().len(), elsewhere.server.seen().len());

        let sent = records.send(commit, &mut replica, &mut session);

        assert_eq!(sent, Err(FlowError::NotMember), "pair {at}");
        assert_eq!(
            (world.server.seen().len(), elsewhere.server.seen().len()),
            asked,
            "pair {at}"
        );
    }
}
