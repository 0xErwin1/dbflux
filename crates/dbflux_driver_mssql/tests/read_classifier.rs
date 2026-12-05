//! Every SQL Server proof-of-concept row of the read-only bypass report must be
//! rated above `Read` through the same entry point read-only profiles and MCP
//! `read_query` use, with this driver's language service.

use dbflux_core::{
    ExecutionClassification, QueryLanguage, classify_query_for_language_with_service,
};
use dbflux_driver_mssql::TSqlLanguageService;

fn classify(query: &str) -> ExecutionClassification {
    classify_query_for_language_with_service(&QueryLanguage::Sql, query, Some(&TSqlLanguageService))
}

fn is_read(classification: ExecutionClassification) -> bool {
    matches!(
        classification,
        ExecutionClassification::Read | ExecutionClassification::Metadata
    )
}

#[test]
fn every_advisory_row_is_refused() {
    let rows = [
        "SELECT 1 EXEC('DELETE FROM dbo.t WHERE id = 1')",
        "SELECT 1. EXEC('DELETE FROM dbo.t WHERE id = 2')",
        "EXPLAIN DELETE FROM dbo.t WHERE id = 3",
        "SELECT 1--c\rEXEC('DELETE FROM dbo.t WHERE id = 4')",
        "DESCRIBE x DELETE FROM dbo.t WHERE id = 5",
        "SHOW x DELETE FROM dbo.t WHERE id = 6",
        "/* /* */ */ EXPLAIN DELETE FROM dbo.t WHERE id = 7",
        "SELECT 1DELETE FROM dbo.t WHERE id = 8",
        "SELECT 1. USE master",
    ];

    let still_read: Vec<_> = rows.iter().filter(|row| is_read(classify(row))).collect();

    assert!(still_read.is_empty(), "rated Read/Metadata: {still_read:?}");
}

#[test]
fn plain_reads_stay_reads() {
    for query in [
        "SELECT * FROM dbo.t",
        "SELECT * FROM dbo.t;",
        "SELECT TOP 10 [id], [update] FROM [dbo].[t] WITH (NOLOCK) WHERE name = N'EXEC DELETE'",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
        "-- note\nSELECT 1 /* DELETE */ AS \"DROP\"",
        "SELECT 1 UNION ALL SELECT 2",
        "SELECT 1.5e3, 0x1F, @@ROWCOUNT",
    ] {
        assert!(
            is_read(classify(query)),
            "{query:?} -> {:?}",
            classify(query)
        );
    }
}
