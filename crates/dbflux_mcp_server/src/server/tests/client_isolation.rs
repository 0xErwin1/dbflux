//! What one client of the daemon owns, and what it shares (C2', C3).
//!
//! Daemon mode serves several agents from one process, so the boundary between
//! "the daemon's" and "this agent's" decides whether one agent can reach another's
//! session. These are the regression probes for that boundary: the governance
//! stack is shared on purpose, and everything keyed by session is per client.

use super::*;

use crate::connection_cache::ConnectionCache;

/// A state with one profile and one driver, as the daemon opens it, and the id of
/// that profile.
fn shared_state() -> (ServerState, String) {
    let driver = FakeDriver::new(DbKind::Postgres);
    let profile = ConnectionProfile::new("isolation", DbConfig::default_postgres());
    let connection_id = profile.id.to_string();
    let state = test_state_with_driver("postgres", Arc::new(driver) as Arc<dyn DbDriver>, profile);
    (state, connection_id)
}

#[test]
fn for_client_shares_the_governance_stack_and_separates_every_session() {
    let (shared, _connection_id) = shared_state();
    let agent_a = shared.for_client("agent-a");
    let agent_b = shared.for_client("agent-b");

    // Shared on purpose (C3): one governance stack, one profile set, one secret
    // manager for the whole daemon, whatever client is talking.
    assert!(
        Arc::ptr_eq(&agent_a.runtime, &shared.runtime),
        "the approvals queue and the audit trail are the daemon's own"
    );
    assert!(Arc::ptr_eq(
        &agent_a.profile_manager,
        &shared.profile_manager
    ));
    assert!(Arc::ptr_eq(&agent_a.secret_manager, &shared.secret_manager));
    assert!(Arc::ptr_eq(&agent_b.runtime, &shared.runtime));

    // Per client (C2'): the sessions, the processes they own and the lock that
    // serializes opening them.
    assert!(!Arc::ptr_eq(
        &agent_a.connection_cache,
        &agent_b.connection_cache
    ));
    assert!(!Arc::ptr_eq(
        &agent_a.connection_setup_lock,
        &agent_b.connection_setup_lock
    ));
    assert!(!Arc::ptr_eq(
        &agent_a.detached_processes,
        &agent_b.detached_processes
    ));

    // …and neither client may share one with the daemon's own state, which serves
    // nobody.
    assert!(!Arc::ptr_eq(
        &agent_a.connection_cache,
        &shared.connection_cache
    ));
    assert!(!Arc::ptr_eq(
        &agent_a.connection_setup_lock,
        &shared.connection_setup_lock
    ));
    assert!(!Arc::ptr_eq(
        &agent_a.detached_processes,
        &shared.detached_processes
    ));

    assert_eq!(agent_a.client_id, "agent-a");
    assert_eq!(agent_b.client_id, "agent-b");
}

#[test]
fn cancelling_one_clients_hooks_leaves_another_clients_hooks_running() {
    let (shared, _connection_id) = shared_state();
    let agent_a = shared.for_client("agent-a");
    let agent_b = shared.for_client("agent-b");
    let hooks_of_a = agent_a.detached_processes.shutdown_cancel_token();
    let hooks_of_b = agent_b.detached_processes.shutdown_cancel_token();

    agent_a.detached_processes.cancel_running_hooks();

    assert!(
        hooks_of_a.is_cancelled(),
        "a client's own shutdown cancels its running hooks"
    );
    assert!(
        !hooks_of_b.is_cancelled(),
        "another client's hooks are not its to cancel"
    );
    assert!(
        !shared
            .detached_processes
            .shutdown_cancel_token()
            .is_cancelled(),
        "and the daemon's own registry is untouched"
    );
}

#[tokio::test]
async fn disconnecting_one_client_leaves_another_clients_session_open() {
    let (shared, connection_id) = shared_state();
    let agent_a = shared.for_client("agent-a");
    let agent_b = shared.for_client("agent-b");

    // Both agents opened the same profile, which in a shared session would be one
    // session: `SET ROLE`, an open transaction and temporary tables live there.
    for agent in [&agent_a, &agent_b] {
        let connection = McpConnectionFactory::new(agent.clone())
            .connect(&connection_id, None)
            .await
            .expect("the profile connects");
        agent
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);
    }

    DbFluxServer::disconnect_all(agent_a.clone())
        .await
        .expect("A disconnects its own session");

    assert!(
        agent_a
            .connection_cache
            .read()
            .await
            .get(&connection_id)
            .is_none(),
        "A's disconnect retires A's session"
    );
    assert!(
        agent_b
            .connection_cache
            .read()
            .await
            .get(&connection_id)
            .is_some(),
        "B keeps the session it opened, for the same profile"
    );
}

#[tokio::test]
async fn the_stdio_state_keeps_plain_unnamespaced_cache_keys() {
    // The stdio server has one client and one process, so `ServerState::open`
    // installs an un-namespaced cache: its keys are the profile and database names
    // every other part of the server uses.
    let (state, connection_id) = shared_state();
    let key = format!("{connection_id}:app");

    {
        let cache = state.connection_cache.read().await;
        assert_eq!(
            cache.storage_key_for(&key),
            key,
            "a stdio state's cache stores the key it was given, with no client prefix"
        );
        assert!(cache.connection_ids().is_empty());
    }

    let connection = McpConnectionFactory::new(state.clone())
        .connect(&connection_id, None)
        .await
        .expect("the profile connects");
    state
        .connection_cache
        .write()
        .await
        .insert(key.clone(), connection);

    let cache = state.connection_cache.read().await;
    assert!(
        cache.get(&key).is_some(),
        "the session is found under the key the server keyed it by"
    );
    assert_eq!(cache.connection_ids(), vec![connection_id.clone()]);
}

/// A daemon cache namespaces its storage keys, which is what keeps two agents'
/// sessions apart; the stdio one above must not.
#[test]
fn a_per_client_cache_namespaces_its_storage_keys() {
    let agent = ConnectionCache::for_client("agent-a");
    assert_ne!(
        agent.storage_key_for("profile:database"),
        "profile:database",
        "a per-client cache prefixes the client id it belongs to"
    );

    let plain = ConnectionCache::new();
    assert_eq!(
        plain.storage_key_for("profile:database"),
        "profile:database"
    );
}

#[tokio::test]
async fn stopping_the_daemon_ends_a_clients_session_and_cancels_its_hooks() {
    let (shared, connection_id) = shared_state();
    let agent = shared.for_client("agent-a");
    let hooks = agent.detached_processes.shutdown_cancel_token();

    let connection = McpConnectionFactory::new(agent.clone())
        .connect(&connection_id, None)
        .await
        .expect("the profile connects");
    agent
        .connection_cache
        .write()
        .await
        .insert(connection_id.clone(), connection);

    DbFluxServer::shutdown_client(agent.clone())
        .await
        .expect("the daemon stops one client once, cleanly");

    assert!(
        agent
            .connection_cache
            .read()
            .await
            .connection_ids()
            .is_empty(),
        "the session the daemon was holding for this client is closed"
    );
    assert!(
        hooks.is_cancelled(),
        "a hook still running would otherwise outlive the daemon that owns it"
    );
}

/// rmcp runs every request in its own task and never keeps the handle, so aborting
/// a connection task does not stop a `connect` that is already inside a driver.
/// The session it opens must not outlive the teardown it raced with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_opened_while_the_client_closes_is_refused_and_closed() {
    let fake = FakeDriver::new(DbKind::Postgres);
    // The connect is held inside the driver until the test releases it, so the
    // shutdown provably overlaps the in-flight connect instead of racing a
    // fixed delay the scheduler may or may not honor.
    let (gate, mut connect_entered) = ConnectGate::new();
    let driver = RecordingDriver::new(fake.clone()).with_connect_gate(gate.clone());
    let profile = ConnectionProfile::new("closing-race", DbConfig::default_postgres());
    let connection_id = profile.id.to_string();
    let shared = test_state_with_driver("postgres", Arc::new(driver) as Arc<dyn DbDriver>, profile);
    let agent = shared.for_client("agent-a");

    // The connect is inside the driver when the daemon starts closing.
    let opening = tokio::spawn({
        let agent = agent.clone();
        let connection_id = connection_id.clone();
        async move { DbFluxServer::connect_cached(agent, &connection_id).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), connect_entered.changed())
        .await
        .expect("the entry signal survives until the test observes it")
        .expect("the connect enters the driver");

    let teardown = tokio::spawn(DbFluxServer::shutdown_client(agent.clone()));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while !agent.is_closing() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        agent.is_closing(),
        "the teardown marks the client as closing before it lists sessions"
    );
    // The connect is provably still inside the driver here; release it so the
    // teardown and the raced session can both finish.
    gate.release();
    teardown
        .await
        .expect("the teardown task")
        .expect("the teardown of an idle client succeeds");

    let error = match opening.await.expect("the in-flight connect task") {
        Err(error) => error,
        Ok(_) => panic!("a client that is closing refuses the session it raced with"),
    };
    assert!(
        error.contains("closing"),
        "the refusal says why the session was not kept: {error}"
    );

    assert!(
        agent
            .connection_cache
            .read()
            .await
            .connection_ids()
            .is_empty(),
        "the session the connect opened did not survive the teardown"
    );
    assert_eq!(
        fake.stats().close_calls,
        1,
        "the connection the refused session opened is closed, not leaked"
    );
}
