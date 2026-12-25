//! What one pull may cost (F2).

use std::time::Duration;

use super::*;

/// Heads that claim `seq` for one chain of the one space, or for the identity.
fn claim(field: &'static str, seq: u64) -> impl Fn(&mut Value) + Send {
    let head = json!({"seq": seq, "hash": dbflux_sync_protocol::Hash::new([9; 32])});
    move |body| match field {
        "identity_head" => body[field] = head.clone(),
        _ => body["spaces"][0][field] = head.clone(),
    }
}

/// A server that claims a long chain and answers every page of it with a full
/// page of junk that only has the right seq numbers. From `honest_below` on.
fn junk(world: &World, field: &'static str, seq: u64, name: &'static str, honest_below: u64) {
    let claim = claim(field, seq);
    let path = match field {
        "identity_head" => "/v1/identity".to_owned(),
        "space_head" => format!("/v1/spaces/{}/entries", world.space),
        _ => commits_path(world),
    };
    let template = {
        let state = world.state();
        let space = &state.spaces[&world.space];
        match field {
            "identity_head" => serde_json::to_value(&state.entries[1]),
            "space_head" => serde_json::to_value(&space.entries[1]),
            _ => serde_json::to_value(&space.log[0].commit),
        }
        .unwrap()
    };
    world.tamper(move |_, request, reply| {
        let mut body: Value = serde_json::from_slice(&reply.body).unwrap();
        if request.path == "/v1/heads" {
            claim(&mut body);
        } else if request.path == path && request.after() >= honest_below {
            let page: Vec<_> = (1..=100)
                .map(|offset| {
                    let mut message = template.clone();
                    message["seq"] = json!(request.after() + offset);
                    message
                })
                .collect();
            body[name] = json!(page);
        } else {
            return reply;
        }
        Reply::json(body)
    });
}

#[test]
fn junk_costs_one_page_and_not_the_chain_it_claims() {
    for (field, seq, name) in [
        ("identity_head", 2_000, "entries"),
        ("space_head", 1_000, "entries"),
        ("feed_head", 50_000, "commits"),
    ] {
        let (world, mut device) = pulled(1);
        junk(&world, field, seq, name, 0);
        let asked = world.server.seen().len();

        let error = device.0.pull(&mut device.1).unwrap_err();

        assert!(
            matches!(error, PullError::Refused(_) | PullError::Contradiction(_)),
            "{field}: {error:?}"
        );
        assert_eq!(world.server.seen().len() - asked, 2, "{field}");
        assert_eq!(world.store.appends(), 1);
    }
}

#[test]
fn junk_after_honest_pages_costs_one_page_more() {
    let (world, mut device) = pulled(1);
    for record in 1..150 {
        world.commit(2, record);
    }
    junk(&world, "feed_head", 50_000, "commits", 101);
    let asked = world.server.count("GET", &commits_path(&world));

    let error = device.0.pull(&mut device.1).unwrap_err();

    assert!(matches!(error, PullError::Refused(_)), "{error:?}");
    assert_eq!(world.server.count("GET", &commits_path(&world)) - asked, 2);
}

#[test]
fn a_pull_past_a_bound_says_which_and_stores_nothing() {
    let (world, mut device) = pulled(1);
    for record in 1..151 {
        world.commit(2, record);
    }
    let cases = [
        (
            Budget {
                requests: 1,
                ..Budget::default()
            },
            Bound::Requests,
            1,
        ),
        (
            Budget {
                bytes: 40_000,
                ..Budget::default()
            },
            Bound::Bytes,
            2,
        ),
        (
            Budget {
                time: Duration::ZERO,
                ..Budget::default()
            },
            Bound::Time,
            0,
        ),
    ];

    for (budget, bound, pages) in cases {
        device.0.budget = budget;
        let asked = world.server.count("GET", &commits_path(&world));

        let error = device.0.pull(&mut device.1).unwrap_err();

        assert_eq!(error, PullError::OverBudget(bound));
        assert_eq!(
            world.server.count("GET", &commits_path(&world)) - asked,
            pages,
            "{bound:?}"
        );
        assert_eq!(world.store.appends(), 1);
        assert_eq!(feed_seq(&device.0, world.space), 1);
    }

    device.0.budget = Budget::default();
    assert_eq!(device.0.pull(&mut device.1), Ok(Pulled::Synced));
}

#[test]
fn the_revoked_device_check_has_the_same_bounds() {
    let world = World::new();
    let (mut replica, mut session) = world.laptop();
    replica.pull(&mut session).unwrap();
    world.state().add_device(3);
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        _ => reply,
    });
    replica.budget = Budget {
        requests: 1,
        ..Budget::default()
    };

    assert_eq!(
        replica.pull(&mut session),
        Err(PullError::OverBudget(Bound::Requests))
    );
}

/// One space at every limit of a server, each commit with 256 records, fits.
#[test]
fn the_default_bounds_hold_a_space_at_the_server_limits() {
    let budget = Budget::default();
    // The commits of a space and the reserve of its rewrites and deletions.
    let commits = 60_000 * (256 + 64 * 256);
    let identity = 2_000 * 256 + 1_000 * 256 * 128 / 100;
    let pages = 600 + 10 + 20;

    assert!(commits + identity + 1_000 * 256 < budget.bytes);
    assert!(pages < budget.requests);
}
