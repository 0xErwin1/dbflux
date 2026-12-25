//! Governance ratings of MongoDB requests, with the driver's language service
//! and with the core fallback used by callers that have no connection.

use dbflux_core::{
    ExecutionClassification, LanguageService, QueryLanguage, classify_query_for_governance,
};
use dbflux_driver_mongodb::MongoLanguageService;

fn assert_rated(queries: &[&str], expected: ExecutionClassification) {
    let services: [Option<&dyn LanguageService>; 2] = [Some(&MongoLanguageService), None];

    for query in queries {
        for service in services {
            assert_eq!(
                classify_query_for_governance(&QueryLanguage::MongoQuery, query, service),
                expected,
                "{query:?} (with service: {})",
                service.is_some()
            );
        }
    }
}

#[test]
fn run_command_and_admin_command_are_rated_as_the_driver_rates_them() {
    assert_rated(
        &[
            "db.runCommand({dropDatabase: 1})",
            "db.runCommand({updateUser: \"a\", roles: [\"root\"]})",
            "db.adminCommand({shutdown: 1})",
            "db.runCommand({find: \"users\", comment: \".find(\"})",
        ],
        ExecutionClassification::AdminDestructive,
    );
}

#[test]
fn ordinary_ratings_are_unchanged() {
    assert_rated(
        &[
            "db.users.insertOne({\"a\": 1})",
            "db.users.updateOne({\"a\": 1}, {\"$set\": {\"a\": 2}})",
        ],
        ExecutionClassification::Write,
    );
    assert_rated(
        &["db.users.find({})", "db.users.aggregate([])"],
        ExecutionClassification::Read,
    );
    assert_rated(
        &[
            "db.dropDatabase()",
            "db.users.drop()",
            "db.users.deleteOne({\"a\": 1})",
            "db.users.deleteMany({})",
        ],
        ExecutionClassification::Destructive,
    );
}
