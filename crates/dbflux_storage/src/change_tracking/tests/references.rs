//! The question a reference that may be missing asks: whether the record it
//! names is stored here, tracked or not (S4).

use super::*;

#[test]
fn a_reference_resolves_when_the_record_is_here_and_not_before() {
    // While tracking is off, as a reference of an item that sync has not
    // brought yet asks from outside a round.
    let fixture = Fixture::new();
    let (snippet, _) = fixture.snippet();
    let query = fixture.query();

    assert!(
        fixture.tracking.has(SNIPPET, &snippet).expect("stored"),
        "a stored record is here, tracked or not"
    );
    assert!(fixture.tracking.has(QUERY, &query.id).expect("stored"));
    assert!(
        !fixture
            .tracking
            .has(SNIPPET, "not-here")
            .expect("nothing answers false"),
        "an id that names nothing is not here"
    );

    // The same question once tracking is on, and for a record a round has
    // stored rather than a local write: nothing of it changes.
    let fixture = Fixture::enabled();
    let (snippet, _) = fixture.snippet();
    assert!(fixture.tracking.has(SNIPPET, &snippet).expect("stored"));
    assert!(!fixture.tracking.has(SNIPPET, "not-here").expect("nothing"));

    // A deleted record is no longer here: the item that names it lacks it
    // again, and it was not deleted by a cascade of the reference.
    fixture
        .snippets
        .delete(&snippet)
        .expect("delete the snippet");
    assert!(!fixture.tracking.has(SNIPPET, &snippet).expect("deleted"));
}

#[test]
fn a_row_that_stops_belonging_to_a_collection_is_not_here() {
    let fixture = Fixture::enabled();
    let (snippet, _) = fixture.snippet();

    // A built-in snippet does not belong to the synced collection.
    fixture.snippet_becomes_built_in(&snippet);

    assert!(!fixture.tracking.has(SNIPPET, &snippet).expect("built-in"));
}

/// Makes the snippet a built-in one, which the synced collection does not
/// hold.
impl Fixture {
    fn snippet_becomes_built_in(&self, id: &str) {
        self.sql(&format!(
            "UPDATE snp_snippets SET builtin_key = '{id}' WHERE id = '{id}'"
        ));
    }
}
