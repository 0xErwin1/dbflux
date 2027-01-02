use uuid::Uuid;

use super::*;
use crate::bootstrap::StorageRuntime;
use crate::repositories::viz_saved_chart_binding_y::BindingYDto;

struct Fixture {
    repository: SavedChartsRepository,
    profile_id: Uuid,
    storage: StorageRuntime,
}

fn fixture() -> Fixture {
    let storage = StorageRuntime::in_memory().expect("storage");
    let repository = storage.saved_charts().expect("repository");
    let profile_id = Uuid::new_v4();

    repository
        .conn
        .lock()
        .expect("lock")
        .execute(
            "INSERT INTO cfg_connection_profiles (id, name) VALUES (?1, 'versioned')",
            [profile_id.to_string()],
        )
        .expect("insert profile");

    Fixture {
        repository,
        profile_id,
        storage,
    }
}

impl Fixture {
    fn chart(&self) -> SavedChartDto {
        let id = Uuid::new_v4();
        let mut chart = super::super::make_chart(id, self.profile_id, "query");
        chart.binding_y = vec![BindingYDto {
            chart_id: id.to_string(),
            slot_index: 0,
            column_index: 1,
        }];
        chart
    }

    fn stored(&self, id: &str) -> Option<SavedChartDto> {
        self.repository
            .get_full_chart(id.parse().expect("uuid"))
            .expect("read the chart")
    }

    fn set_version(&self, id: &str, version: i64) {
        self.repository
            .conn
            .lock()
            .expect("lock")
            .execute(
                "UPDATE viz_saved_charts SET updated_at = ?2 WHERE id = ?1",
                rusqlite::params![id, version],
            )
            .expect("set the version");
    }
}

fn written(outcome: VersionedWrite) -> i64 {
    match outcome {
        VersionedWrite::Written { updated_at } => updated_at,
        other => panic!("expected a write, got {other:?}"),
    }
}

#[test]
fn insert_new_stores_the_chart_and_returns_its_version() {
    let fixture = fixture();
    let chart = fixture.chart();

    let version = fixture.repository.insert_new(&chart).expect("insert");

    let stored = fixture.stored(&chart.id).expect("stored");
    assert_eq!(stored.updated_at, version);
    assert_eq!(stored.created_at, version);
    assert_eq!(stored.binding_y, chart.binding_y);
}

#[test]
fn insert_new_never_replaces_a_chart() {
    let fixture = fixture();
    let mut chart = fixture.chart();
    fixture.repository.insert_new(&chart).expect("insert");

    chart.name = "Other".to_string();

    assert!(fixture.repository.insert_new(&chart).is_err());
    assert_eq!(
        fixture.stored(&chart.id).expect("stored").name,
        "Test Chart"
    );
}

#[test]
fn update_replaces_the_definition_and_keeps_the_creation_time() {
    let fixture = fixture();
    let mut chart = fixture.chart();
    let first = fixture.repository.insert_new(&chart).expect("insert");

    chart.name = "Renamed".to_string();
    chart.created_at = 0;
    chart.binding_y.clear();
    let second = written(
        fixture
            .repository
            .update_if_version(&chart, first)
            .expect("update"),
    );

    let stored = fixture.stored(&chart.id).expect("stored");
    assert!(second > first);
    assert_eq!(stored.updated_at, second);
    assert_eq!(stored.created_at, first);
    assert_eq!(stored.name, "Renamed");
    assert!(stored.binding_y.is_empty());
}

#[test]
fn a_write_stores_a_greater_version_even_when_the_clock_did_not_move_past_it() {
    let fixture = fixture();
    let chart = fixture.chart();
    fixture.repository.insert_new(&chart).expect("insert");
    let ahead = i64::MAX / 2;
    fixture.set_version(&chart.id, ahead);

    let next = written(
        fixture
            .repository
            .update_if_version(&chart, ahead)
            .expect("update"),
    );

    assert_eq!(next, ahead + 1);
}

#[test]
fn an_upsert_invalidates_a_version_read_before_it() {
    let fixture = fixture();
    let mut chart = fixture.chart();
    fixture.repository.insert_new(&chart).expect("insert");
    let ahead = i64::MAX / 2;
    fixture.set_version(&chart.id, ahead);

    chart.name = "Saved by the app".to_string();
    fixture.repository.upsert(&chart).expect("upsert");

    assert_eq!(
        fixture
            .repository
            .update_if_version(&chart, ahead)
            .expect("update"),
        VersionedWrite::Stale { current: ahead + 1 }
    );
    assert_eq!(
        fixture.stored(&chart.id).expect("stored").name,
        "Saved by the app"
    );
}

#[test]
fn a_stale_version_changes_nothing() {
    let fixture = fixture();
    let mut chart = fixture.chart();
    let version = fixture.repository.insert_new(&chart).expect("insert");
    let before = fixture.stored(&chart.id);
    chart.name = "Renamed".to_string();

    let update = fixture
        .repository
        .update_if_version(&chart, version - 1)
        .expect("update");
    let delete = fixture
        .repository
        .delete_if_version(&chart.id, &chart.profile_id, version - 1)
        .expect("delete");

    assert_eq!(update, VersionedWrite::Stale { current: version });
    assert_eq!(delete, VersionedWrite::Stale { current: version });
    assert_eq!(fixture.stored(&chart.id), before);
}

#[test]
fn a_chart_of_another_profile_is_missing() {
    let fixture = fixture();
    let mut chart = fixture.chart();
    let version = fixture.repository.insert_new(&chart).expect("insert");
    let other = Uuid::new_v4().to_string();

    let delete = fixture
        .repository
        .delete_if_version(&chart.id, &other, version)
        .expect("delete");
    chart.profile_id = other;
    let update = fixture
        .repository
        .update_if_version(&chart, version)
        .expect("update");

    assert_eq!(delete, VersionedWrite::Missing);
    assert_eq!(update, VersionedWrite::Missing);
    assert!(fixture.stored(&chart.id).is_some());
}

#[test]
fn delete_removes_the_chart_and_its_rows() {
    let fixture = fixture();
    let chart = fixture.chart();
    let version = fixture.repository.insert_new(&chart).expect("insert");

    let delete = fixture
        .repository
        .delete_if_version(&chart.id, &chart.profile_id, version)
        .expect("delete");

    assert_eq!(
        delete,
        VersionedWrite::Written {
            updated_at: version
        }
    );
    assert_eq!(fixture.stored(&chart.id), None);
}

/// Another connection keeps switching the chart between one and two plotted
/// columns, naming it after the count, so a read that mixed two versions would
/// show a name that does not match its rows.
#[test]
fn a_read_never_mixes_two_versions_of_a_chart() {
    let fixture = fixture();
    let mut chart = fixture.chart();
    let shaped = |chart: &mut SavedChartDto, columns: i64| {
        chart.name = columns.to_string();
        chart.binding_y = (0..columns)
            .map(|slot| BindingYDto {
                chart_id: chart.id.clone(),
                slot_index: slot,
                column_index: slot + 1,
            })
            .collect();
    };
    shaped(&mut chart, 1);
    fixture.repository.upsert(&chart).expect("stored");

    let id = Uuid::parse_str(&chart.id).expect("chart id");
    let profile_id = Uuid::parse_str(&chart.profile_id).expect("profile id");
    let writer = StorageRuntime::for_path(fixture.storage.dbflux_db_path().to_path_buf())
        .expect("second runtime")
        .saved_charts()
        .expect("second repository");
    let (written, first_write) = std::sync::mpsc::channel();
    let reads_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = reads_done.clone();
    let writing = std::thread::spawn(move || {
        let mut columns = 1;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            columns = 3 - columns;
            shaped(&mut chart, columns);
            writer.upsert(&chart).expect("written elsewhere");
            written.send(()).ok();
        }
    });
    first_write.recv().expect("the writer started");

    let mut mixed = None;
    for _ in 0..300 {
        let mut read = fixture.repository.list().expect("list");
        read.extend(
            fixture
                .repository
                .list_by_profile(profile_id)
                .expect("list of the profile"),
        );
        read.extend(fixture.repository.get_full_chart(id).expect("one chart"));

        assert_eq!(read.len(), 3);
        mixed = mixed.or_else(|| {
            read.into_iter()
                .find(|chart| chart.name != chart.binding_y.len().to_string())
        });
    }
    reads_done.store(true, std::sync::atomic::Ordering::Relaxed);
    writing.join().expect("the writer finished");
    assert_eq!(mixed, None);
}
