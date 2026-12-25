use dbflux_core::ExecutionClassification;

use super::classify_tsql_execution;

fn is_read(sql: &str) -> bool {
    matches!(
        classify_tsql_execution(sql),
        ExecutionClassification::Read | ExecutionClassification::Metadata
    )
}

#[test]
fn plain_queries_are_reads() {
    for sql in [
        "SELECT * FROM dbo.t",
        "select 1;",
        "(SELECT 1) UNION ALL (SELECT 2)",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
        "SELECT TOP 5 [update], [a]]b] FROM [dbo].[t] WITH (NOLOCK) WHERE n = N'EXEC; DELETE'",
        "SELECT 'it''s' AS \"DROP\", 1.5e3, 0x1F, 1e, @@ROWCOUNT, #tmp.id FROM #tmp",
        "SELECT /* DELETE /* nested */ still comment */ 1 -- EXEC x",
        "SELECT id FROM t ORDER BY id OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY",
        "SELECT CASE WHEN a = 1 THEN 'x' ELSE 'y' END FROM t",
        "",
        "-- only a comment",
    ] {
        assert!(
            is_read(sql),
            "{sql:?} -> {:?}",
            classify_tsql_execution(sql)
        );
    }
}

#[test]
fn batches_without_a_semicolon_are_refused() {
    for sql in [
        "SELECT 1 EXEC('DELETE FROM dbo.t')",
        "SELECT 1. EXEC('DELETE FROM dbo.t')",
        "SELECT 1--c\rEXEC('DELETE FROM dbo.t')",
        "SELECT 1--c\u{85}DELETE FROM t",
        "SELECT 1--c\u{2028}DELETE FROM t",
        "SELECT 1DELETE FROM t",
        "SELECT 1.DELETE FROM t",
        "SELECT 1e5DELETE FROM t",
        "SELECT 1EXEC('x')",
        "SELECT 0x1FDELETE FROM t",
        "SELECT 1. USE master",
        "SELECT 1 USE master",
        "SELECT 1 /* /* */ */ DELETE FROM t",
        "SELECT 1 /* /* */ DELETE FROM t",
        "SELECT 1 SET NOCOUNT OFF",
        "SELECT 1 DECLARE @a int",
        "SELECT 1 IF 1=1 DELETE FROM t",
        "SELECT 1 DROP TABLE t",
        "SELECT 1 WAITFOR DELAY '00:00:30'",
        "SELECT 1 DISABLE TRIGGER x ON t",
        "SELECT 1 SHUTDOWN",
        "SELECT 1 BACKUP DATABASE d TO DISK='x'",
        "WITH x AS (SELECT 1 a) DELETE FROM t",
        "WITH x AS (SELECT 1 a) UPDATE t SET a = 1",
        "WITH x AS (SELECT 1 a) MERGE t USING x ON 1=1 WHEN MATCHED THEN DELETE;",
        "SELECT a INTO #copy FROM t",
        "SELECT NEXT VALUE FOR dbo.seq",
        "SELECT * FROM OPENROWSET('SQLNCLI', 'x', 'SELECT 1')",
        "SELECT * FROM OPENQUERY(srv, 'DELETE FROM t')",
        "SELECT 1; SELECT 2",
        "SELECT 1; DELETE FROM t",
        "SELECT 'a' 'b' EXEC x",
        "SELECT N'x'EXEC x",
        "SELECT [a]EXEC x",
        "SELECT \"a\"EXEC x",
    ] {
        assert!(
            !is_read(sql),
            "{sql:?} -> {:?}",
            classify_tsql_execution(sql)
        );
    }
}

#[test]
fn non_tsql_heads_are_procedure_calls() {
    for sql in [
        "EXPLAIN DELETE FROM dbo.t",
        "DESC x DELETE FROM t",
        "DESCRIBE x DELETE FROM t",
        "SHOW x DELETE FROM t",
        "/* /* */ */ EXPLAIN DELETE FROM dbo.t",
        "EXPLAIN SELECT 1",
        "SHOW TABLES",
        "xp_cmdshell 'dir'",
        "[xp_cmdshell] 'dir'",
        "master..xp_cmdshell 'dir'",
        "'string' DELETE FROM t",
        "1 DELETE FROM t",
        ";",
        "; EXPLAIN DELETE FROM t",
    ] {
        let rated = classify_tsql_execution(sql);

        if sql == ";" {
            assert!(is_read(sql), "{sql:?} -> {rated:?}");
        } else {
            assert!(!is_read(sql), "{sql:?} -> {rated:?}");
        }
    }
}

#[test]
fn unreadable_text_is_refused() {
    for sql in [
        "SELECT 1 /* DELETE",
        "SELECT 'DELETE",
        "SELECT \"DELETE",
        "SELECT [DELETE",
        "SELECT 1 /* /* */ DELETE",
        "SELECT 1\u{0}DELETE FROM t",
        "SELECT 1\u{200b}DELETE FROM t",
        "SELECT 1\u{feff}DELETE FROM t",
    ] {
        assert_eq!(
            classify_tsql_execution(sql),
            ExecutionClassification::Admin,
            "{sql:?}"
        );
    }
}

#[test]
fn keywords_inside_strings_comments_and_names_do_not_count() {
    for sql in [
        "SELECT 'DELETE FROM t'",
        "SELECT \"DELETE\" FROM t",
        "SELECT [DELETE] FROM t",
        "SELECT 1 -- DELETE FROM t\n",
        "SELECT 1 /* EXEC('x') */",
        "SELECT @update, @@exec, #delete, $action FROM t",
    ] {
        assert!(is_read(sql), "{sql:?}");
    }
}

#[test]
fn ratings_name_the_statement_that_is_found() {
    assert_eq!(
        classify_tsql_execution("SELECT 1DELETE FROM t"),
        ExecutionClassification::Destructive
    );
    assert_eq!(
        classify_tsql_execution("SELECT 1 DROP TABLE t"),
        ExecutionClassification::Destructive
    );
    assert_eq!(
        classify_tsql_execution("SELECT 1 USE master"),
        ExecutionClassification::Admin
    );
    assert_eq!(
        classify_tsql_execution("SELECT 1; SELECT 2"),
        ExecutionClassification::Write
    );
}

#[test]
fn a_long_hex_literal_classifies_in_bounded_time() {
    let digits = "1".repeat(300_000);
    let started = std::time::Instant::now();

    assert!(is_read(&format!("SELECT 0x{digits}")));
    assert!(!is_read(&format!("SELECT 0x{digits}DELETE FROM t")));
    assert!(!is_read("SELECT 0x1DELETE FROM t"));
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
}

#[test]
fn governance_rates_every_statement_of_an_unseparated_batch() {
    for (sql, expected) in [
        (
            "INSERT INTO t VALUES (1)\nDROP TABLE users",
            ExecutionClassification::Admin,
        ),
        ("PRINT 1 SHUTDOWN", ExecutionClassification::Admin),
        ("SELECT * FROM t", ExecutionClassification::Read),
    ] {
        assert_eq!(
            dbflux_core::classify_query_for_governance(
                &dbflux_core::QueryLanguage::Sql,
                sql,
                Some(&crate::TSqlLanguageService),
            ),
            expected,
            "{sql:?}"
        );
    }
}

#[test]
fn a_delete_after_a_select_or_with_head_is_destructive() {
    for sql in [
        "WITH x AS (SELECT 1 a) DELETE FROM t",
        "WITH x AS (SELECT 1 a) MERGE t USING x ON 1=1 WHEN MATCHED THEN DELETE;",
        "SELECT 1 DELETE FROM t",
        "SELECT 1; SELECT 2 DELETE FROM t",
    ] {
        assert_eq!(
            classify_tsql_execution(sql),
            ExecutionClassification::Destructive,
            "{sql:?}"
        );
    }

    assert_eq!(
        classify_tsql_execution("WITH x AS (SELECT 1 a) INSERT INTO t SELECT a FROM x"),
        ExecutionClassification::Write
    );
    // A statement head other than SELECT or WITH already rates above a delete.
    assert_eq!(
        classify_tsql_execution("DELETE FROM t"),
        ExecutionClassification::Admin
    );
}
