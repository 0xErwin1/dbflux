use super::{MachineApproval, MachineApprovals};

fn approval(machine: &str, pending_id: &str, created_at: i64) -> MachineApproval {
    MachineApproval {
        machine_id: machine.to_string(),
        machine_name: String::new(),
        pending_id: pending_id.to_string(),
        tool_id: "update_records".to_string(),
        actor_id: "claude".to_string(),
        connection: "shop-eu".to_string(),
        classification: "Write".to_string(),
        created_at_epoch_ms: created_at,
        stale: false,
    }
}

fn ids(approvals: &MachineApprovals) -> Vec<String> {
    approvals
        .approvals()
        .into_iter()
        .map(|entry| format!("{}/{}", entry.machine_id, entry.pending_id))
        .collect()
}

#[test]
fn nothing_is_counted_before_a_machine_publishes() {
    let approvals = MachineApprovals::new();

    assert_eq!(approvals.count(), 0);
    assert!(approvals.approvals().is_empty());
}

#[test]
fn the_machines_are_counted_together_oldest_first() {
    let mut approvals = MachineApprovals::new();
    approvals.publish(
        "m1",
        "vps-agents",
        false,
        vec![approval("m1", "b", 200), approval("m1", "a", 100)],
    );
    approvals.publish("m2", "staging", false, vec![approval("m2", "c", 150)]);

    assert_eq!(approvals.count(), 3);
    assert_eq!(ids(&approvals), ["m1/a", "m2/c", "m1/b"]);
}

#[test]
fn a_publish_names_the_machine_on_each_entry() {
    let mut approvals = MachineApprovals::new();
    approvals.publish("m1", "vps-agents", false, vec![approval("m1", "a", 1)]);

    let entry = approvals.find("m1", "a").expect("the entry is listed");
    assert_eq!(entry.machine_name, "vps-agents");
    assert!(approvals.find("m1", "missing").is_none());
    assert!(approvals.find("m9", "a").is_none());
}

#[test]
fn a_publish_replaces_what_the_machine_had() {
    let mut approvals = MachineApprovals::new();
    approvals.publish(
        "m1",
        "vps-agents",
        false,
        vec![approval("m1", "a", 1), approval("m1", "b", 2)],
    );
    approvals.publish("m1", "vps-agents", false, vec![approval("m1", "b", 2)]);

    assert_eq!(ids(&approvals), ["m1/b"]);
    assert_eq!(approvals.count(), 1);
}

#[test]
fn a_stale_machine_keeps_counting_what_it_last_reported() {
    let mut approvals = MachineApprovals::new();
    approvals.publish("m1", "vps-agents", false, vec![approval("m1", "a", 1)]);
    approvals.publish("m1", "vps-agents", true, vec![approval("m1", "a", 1)]);

    assert_eq!(approvals.count(), 1);
    assert!(approvals.find("m1", "a").expect("kept").stale);

    approvals.publish("m1", "vps-agents", false, vec![approval("m1", "a", 1)]);
    assert!(!approvals.find("m1", "a").expect("kept").stale);
}

#[test]
fn publish_says_whether_anything_changed() {
    let mut approvals = MachineApprovals::new();
    let entries = || vec![approval("m1", "a", 1)];

    assert!(approvals.publish("m1", "vps-agents", false, entries()));
    assert!(!approvals.publish("m1", "vps-agents", false, entries()));
    assert!(approvals.publish("m1", "vps-agents", true, entries()));
    assert!(approvals.publish("m1", "vps-agents", true, Vec::new()));
}

#[test]
fn forgetting_a_machine_drops_its_approvals() {
    let mut approvals = MachineApprovals::new();
    approvals.publish("m1", "vps-agents", false, vec![approval("m1", "a", 1)]);
    approvals.publish("m2", "staging", false, vec![approval("m2", "b", 2)]);

    assert!(approvals.forget("m1"));
    assert!(!approvals.forget("m1"));
    assert_eq!(ids(&approvals), ["m2/b"]);
}
