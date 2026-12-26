use dbflux_policy::ExecutionClassification;

use crate::QueryLanguage;

use super::{
    classify_query_for_governance, classify_sql_execution, contains_compound_block,
    is_safe_read_query,
};

#[test]
fn allows_basic_read_queries() {
    assert!(is_safe_read_query("SELECT * FROM users"));
    assert!(is_safe_read_query(
        "with cte as (select 1) select * from cte"
    ));
    assert!(is_safe_read_query("SHOW TABLES"));
    assert!(is_safe_read_query("DESC users"));
}

#[test]
fn rejects_write_queries() {
    assert!(!is_safe_read_query("INSERT INTO users VALUES (1)"));
    assert!(!is_safe_read_query("UPDATE users SET name = 'a'"));
    assert!(!is_safe_read_query("DELETE FROM users"));
    assert!(!is_safe_read_query("DROP TABLE users"));
}

#[test]
fn rejects_multiple_statements() {
    assert!(!is_safe_read_query("SELECT 1; DROP TABLE users"));
    assert!(!is_safe_read_query("SELECT 1; SELECT 2"));
}

#[test]
fn allows_single_statement_with_trailing_semicolon() {
    assert!(is_safe_read_query("SELECT 1;"));
    assert!(is_safe_read_query("-- comment\nSELECT 1;"));
}

#[test]
fn strips_comments_before_keyword_detection() {
    assert!(is_safe_read_query("-- hello\nSELECT * FROM users"));
    assert!(is_safe_read_query("/* hello */ SELECT * FROM users"));
    assert!(!is_safe_read_query("/* hello */ DELETE FROM users"));
}

#[test]
fn sql_classification_maps_read_write_and_destructive_classes() {
    assert_eq!(
        classify_sql_execution("SELECT * FROM users"),
        ExecutionClassification::Read
    );
    assert_eq!(
        classify_sql_execution("EXPLAIN SELECT * FROM users"),
        ExecutionClassification::Metadata
    );
    assert_eq!(
        classify_sql_execution("UPDATE users SET active = true"),
        ExecutionClassification::Write
    );
    assert_eq!(
        classify_sql_execution("DROP TABLE users"),
        ExecutionClassification::Destructive
    );
}

#[test]
fn ambiguous_query_escalates_conservatively() {
    assert_eq!(
        classify_query_for_governance(&QueryLanguage::Sql, "VACUUM users", None),
        ExecutionClassification::Write
    );
}

#[test]
fn language_service_delegation_overrides_the_conservative_default() {
    use super::super::language_service::{DangerousQueryKind, LanguageService, ValidationResult};

    struct FakeService;

    impl LanguageService for FakeService {
        fn validate(&self, _query: &str) -> ValidationResult {
            ValidationResult::Valid
        }

        fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
            None
        }

        fn classify_execution(&self, _query: &str) -> Option<ExecutionClassification> {
            Some(ExecutionClassification::Destructive)
        }
    }

    let service = FakeService;

    assert_eq!(
        classify_query_for_governance(
            &QueryLanguage::InfluxQuery,
            "DROP DATABASE x",
            Some(&service)
        ),
        ExecutionClassification::Destructive
    );

    assert_eq!(
        classify_query_for_governance(&QueryLanguage::InfluxQuery, "DROP DATABASE x", None),
        ExecutionClassification::Write
    );
}

fn assert_classified(queries: &[&str], expected: ExecutionClassification) {
    for query in queries {
        assert_eq!(
            classify_sql_execution(query),
            expected,
            "unexpected classification for: {query}"
        );
        assert!(
            !is_safe_read_query(query),
            "must not be a safe read: {query}"
        );
    }
}

fn assert_safe_reads(queries: &[&str]) {
    for query in queries {
        assert_eq!(
            classify_sql_execution(query),
            ExecutionClassification::Read,
            "unexpected classification for: {query}"
        );
        assert!(is_safe_read_query(query), "must be a safe read: {query}");
    }
}

#[test]
fn data_modifying_statements_inside_a_cte_are_writes() {
    assert_classified(
        &[
            "with i as (insert into t (id) values (1) returning id) select id from i",
            "WITH u AS (UPDATE t SET a = 1 RETURNING *) SELECT * FROM u",
            "WITH m AS (MERGE INTO t USING s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET a = 1 RETURNING *) SELECT * FROM m",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn statements_that_delete_rows_are_destructive() {
    assert_classified(
        &[
            "DELETE FROM t",
            "delete from t where id = 1",
            "/* note */ DELETE FROM t WHERE id = 1 RETURNING *",
            "(DELETE FROM t)",
            "DELETE t1 FROM t1 JOIN t2 ON t1.id = t2.id",
            "DELETE TOP (1) FROM dbo.t",
            "DELETE FROM t; INSERT INTO t VALUES (1)",
            "WITH d AS (DELETE FROM t WHERE id = 1 RETURNING *) SELECT * FROM d",
            "WITH x AS (SELECT 1) , d AS (DELETE FROM t RETURNING 1) SELECT * FROM x",
            "WITH x AS (SELECT 1) DELETE FROM t WHERE id IN (SELECT * FROM x)",
            "WITH d AS (DELETE FROM t RETURNING *) INSERT INTO archive SELECT * FROM d",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1 \
             WHEN NOT MATCHED BY SOURCE THEN DELETE",
            "WITH m AS (MERGE INTO t USING s ON t.id = s.id \
             WHEN MATCHED THEN DELETE RETURNING *) SELECT * FROM m",
            "INSERT INTO t VALUES (1)\nDELETE FROM t",
            "UPDATE t SET a = 1 DELETE FROM t",
            "IF 1 = 1 DELETE FROM t",
            "EXPLAIN ANALYZE DELETE FROM t WHERE id = 1",
            "EXPLAIN (ANALYZE true, BUFFERS) DELETE FROM t",
            "EXPLAIN (FORMAT JSON, ANALYZE) DELETE FROM t",
            "EXPLAIN ANALYZE VERBOSE WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
            "EXPLAIN (\"analyze\") DELETE FROM t",
            "EXPLAIN (FORMAT JSON, \"analyze\" true) DELETE FROM t",
        ],
        ExecutionClassification::Destructive,
    );
}

#[test]
fn statements_that_delete_no_row_keep_their_rating() {
    assert_classified(
        &[
            "INSERT INTO t (a) VALUES ('delete')",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 2",
            "REPLACE INTO t (a) VALUES (1)",
            "UPDATE t SET deleted_at = now() WHERE id = 1",
            "UPDATE t SET [delete] = 1",
            "UPDATE t SET t.delete = 1",
            "UPDATE \"delete\" SET a = 1 -- DELETE FROM t",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn a_delete_that_cannot_start_a_deletion_is_not_destructive() {
    assert_classified(
        &[
            "--DELETE FROM t\nINSERT INTO t VALUES (1)",
            "INSERT INTO t VALUES (1) --delete later",
            "# delete old rows\nINSERT INTO t VALUES (1)",
            "INSERT INTO t VALUES (1);\n# delete old rows\nINSERT INTO t VALUES (2)",
            "INSERT INTO t (delete) VALUES (1)",
            "INSERT INTO t (delete, a) VALUES (1, 2)",
            "INSERT INTO t (a, delete) VALUES (1, 2)",
            "UPDATE t SET delete = 1",
            "UPDATE t SET a = 1, delete = 2",
            "SELECT delete, a FROM t",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn a_deletion_next_to_comment_marks_and_punctuation_stays_destructive() {
    assert_classified(
        &[
            "--\nDELETE FROM t",
            "SELECT 1\n# note\nDELETE FROM t",
            "SELECT 1 AS # DELETE FROM t",
            "WITH m AS (MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE) SELECT 1",
            "SELECT * DELETE FROM t",
            "SELECT 1 DELETE FROM t",
        ],
        ExecutionClassification::Destructive,
    );

    // Some dialect reads each of these comments as code with a head that already rates higher.
    assert_classified(
        &["--1 ) DELETE FROM t", "# note\nDELETE FROM t"],
        ExecutionClassification::Admin,
    );
}

#[test]
fn explain_analyze_is_classified_by_the_explained_statement() {
    assert_classified(
        &[
            "explain analyse update t set a = 1",
            "EXPLAIN (ANALYZE) INSERT INTO t VALUES (1)",
            "EXPLAIN ANALYZE FORMAT=TREE UPDATE t SET a = 1",
            "DESCRIBE ANALYZE UPDATE t SET a = 1",
            "EXPLAIN ANALYZE EXPLAIN ANALYZE SELECT 1",
            // PostgreSQL accepts a quoted identifier as an option name.
            "EXPLAIN ANALYZE (EXPLAIN ANALYZE (SELECT 1))",
            "EXPLAIN (ANALYZE) (EXPLAIN (ANALYZE) SELECT 1)",
        ],
        ExecutionClassification::Write,
    );

    assert_eq!(
        classify_sql_execution("EXPLAIN ANALYZE SELECT * FROM t"),
        ExecutionClassification::Read
    );
    assert!(is_safe_read_query("EXPLAIN ANALYZE SELECT * FROM t"));
}

#[test]
fn deeply_nested_explain_analyze_is_refused_without_deep_recursion() {
    let query = "EXPLAIN ANALYZE (".repeat(50_000);

    assert_eq!(
        classify_sql_execution(&query),
        ExecutionClassification::Write
    );
}

#[test]
fn explain_without_analyze_stays_metadata() {
    for query in [
        "EXPLAIN DELETE FROM t WHERE id = 1",
        "EXPLAIN (FORMAT JSON) SELECT * FROM t",
        "EXPLAIN SELECT analyze FROM t",
        "EXPLAIN QUERY PLAN SELECT * FROM t",
        "DESC users",
    ] {
        assert_eq!(
            classify_sql_execution(query),
            ExecutionClassification::Metadata,
            "unexpected classification for: {query}"
        );
        assert!(is_safe_read_query(query), "must be a safe read: {query}");
    }
}

#[test]
fn select_into_is_a_write() {
    assert_classified(
        &[
            "SELECT * INTO new_table FROM t",
            "SELECT * INTO #tmp FROM t",
            // `1.` is a numeric literal, not a qualifier.
            "SELECT 1. INTO t2",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn locking_reads_are_writes() {
    assert_classified(
        &[
            "SELECT * FROM t WHERE id = 1 FOR UPDATE",
            "SELECT * FROM t FOR UPDATE SKIP LOCKED",
            "SELECT * FROM t FOR SHARE",
            "SELECT * FROM t FOR NO KEY UPDATE",
            "SELECT * FROM t FOR KEY SHARE NOWAIT",
            "SELECT * FROM t LOCK IN SHARE MODE",
            "SELECT * FROM t WHERE id = 1. FOR SHARE",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn every_statement_of_a_batch_is_classified() {
    assert_eq!(
        classify_sql_execution("SELECT 1; DROP TABLE users"),
        ExecutionClassification::Destructive
    );
    assert_eq!(
        classify_sql_execution("SHOW TABLES; DELETE FROM users"),
        ExecutionClassification::Destructive
    );
    assert_eq!(
        classify_sql_execution("EXPLAIN SELECT 1; DELETE FROM users"),
        ExecutionClassification::Destructive
    );
    assert_eq!(
        classify_sql_execution("SELECT 1; SELECT 2"),
        ExecutionClassification::Write
    );
}

#[test]
fn writes_hidden_by_dialect_specific_lexing_are_detected() {
    assert_classified(
        &[
            // PostgreSQL block comments nest.
            "SELECT 1 /* /* */ ' */ , 2 INTO t2 FROM t -- '",
        ],
        ExecutionClassification::Write,
    );

    assert_classified(
        &[
            // MySQL executes the body of a `/*! ... */` comment.
            "SELECT a FROM t /*!50000 INTO OUTFILE '/tmp/x' */",
            // MariaDB also executes the body of `/*M! ... */`.
            "SELECT a FROM t /*M!100000 INTO OUTFILE '/tmp/x' */",
            "SELECT a FROM t /*M! INTO OUTFILE '/tmp/x' */",
            // MySQL reads `\'` as an escaped quote, so the string closes early.
            r"SELECT 'a\'' , b INTO OUTFILE '/tmp/x' FROM t",
            // MySQL needs whitespace after `--` to start a comment.
            "SELECT 1--1 INTO OUTFILE '/tmp/x'",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn compound_blocks_are_told_apart_from_transactions() {
    let procedure = "CREATE PROCEDURE purge_logs()\nBEGIN\n  DELETE FROM logs WHERE id < 10;\n  INSERT INTO audit (action) VALUES ('purge');\nEND;";
    assert!(contains_compound_block(procedure));
    assert!(contains_compound_block(
        "BEGIN TRY\n  SELECT 1;\nEND TRY\nBEGIN CATCH\n  SELECT 2;\nEND CATCH;"
    ));
    assert!(contains_compound_block("BEGIN NOT ATOMIC SELECT 1; END;"));

    for transaction in [
        "BEGIN; SELECT 1; COMMIT;",
        "BEGIN",
        "BEGIN TRANSACTION; SELECT 1; COMMIT;",
        "BEGIN TRAN; SELECT 1; COMMIT TRAN;",
        "BEGIN WORK; SELECT 1; COMMIT;",
        "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT 1; COMMIT;",
        "BEGIN IMMEDIATE; SELECT 1; COMMIT;",
    ] {
        assert!(!contains_compound_block(transaction), "{transaction}");
    }

    assert!(!contains_compound_block(
        "DO $$ BEGIN PERFORM 1; END $$; SELECT 1;"
    ));
    assert!(!contains_compound_block("SELECT 'BEGIN x'; SELECT 1;"));
    assert!(contains_compound_block(
        "CREATE PROCEDURE p AS BEGIN SELECT 1; SELECT 2; END;"
    ));
    assert!(contains_compound_block(
        "IF @x = 1 BEGIN SELECT 1; SELECT 2; END"
    ));

    for identifier in [
        "SELECT begin FROM t; SELECT 2;",
        "SELECT t.begin, x FROM t; SELECT 2;",
        "UPDATE t SET begin = 1 WHERE begin > 0; SELECT 2;",
        "SELECT * FROM t ORDER BY begin DESC; SELECT 2;",
        "SELECT begin AS started FROM t; SELECT 2;",
    ] {
        assert!(!contains_compound_block(identifier), "{identifier}");
    }
    assert!(!contains_compound_block("-- BEGIN x\nSELECT 1; SELECT 2;"));
}

#[test]
fn keywords_in_names_literals_and_comments_do_not_reclassify_reads() {
    assert_safe_reads(&[
        "SELECT updated_at, deleted, insert_count, created_by FROM t",
        "SELECT * FROM t WHERE status = 'DELETE'",
        "SELECT * FROM t WHERE note = 'drop it; insert into x'",
        "SELECT \"update\", \"delete\" FROM \"insert\"",
        "SELECT `update`, `into` FROM `delete`",
        "SELECT [update] FROM [dbo].[delete]",
        "SELECT t.update, t.into FROM t",
        "SELECT 1 -- DELETE FROM t",
        "SELECT /* DROP TABLE t */ 1",
        "SELECT $$DELETE FROM t$$ AS body",
        "SELECT $body$DELETE$body$ AS a, $$DROP$$ AS b",
        "SELECT REPLACE(name, 'a', 'b'), TRUNCATE(price, 2) FROM t",
        "SELECT * FROM t FOR SYSTEM_TIME AS OF '2020-01-01'",
        "SELECT * FROM t FOR JSON PATH",
        r"SELECT 'it''s' AS a, E'don\'t' AS b FROM t",
        "WITH recent AS (SELECT * FROM t WHERE updated_at > now()) SELECT * FROM recent",
        "(SELECT 1) UNION (SELECT 2)",
    ]);
}

#[test]
fn database_administration_queries_require_admin_governance() {
    for query in [
        "SYSTEM SHUTDOWN",
        "KILL QUERY WHERE query_id = 'abc'",
        "OPTIMIZE TABLE events FINAL",
        "ATTACH TABLE events",
        "UNDROP TABLE events",
        "MOVE USER alice TO another_access_storage",
        "BACKUP DATABASE analytics TO Disk('backups', 'analytics.zip')",
        "RESTORE DATABASE analytics FROM Disk('backups', 'analytics.zip')",
    ] {
        assert_eq!(
            classify_sql_execution(query),
            ExecutionClassification::Admin,
            "query must require admin governance: {query}"
        );
    }
}

#[test]
fn disruptive_administration_queries_require_destructive_governance() {
    for query in [
        "DETACH TABLE events",
        "RENAME TABLE old TO new",
        "EXCHANGE TABLES old AND new",
    ] {
        assert_eq!(
            classify_sql_execution(query),
            ExecutionClassification::Destructive,
            "query must require destructive governance: {query}"
        );
    }
}

#[test]
fn dynamic_sql_requires_admin_governance() {
    assert_classified(
        &[
            "DO $$ BEGIN EXECUTE 'DROP TABLE t'; END $$",
            "EXEC('DROP TABLE t')",
            "EXEC xp_cmdshell 'whoami'",
            "EXECUTE sp_executesql N'DROP TABLE t'",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn tsql_batches_without_semicolons_rate_as_their_most_dangerous_statement() {
    assert_classified(
        &[
            "SELECT 1 EXEC xp_cmdshell 'x'",
            "SELECT 1\nEXEC xp_cmdshell 'x'",
            "INSERT INTO t VALUES (1) EXEC xp_cmdshell 'x'",
        ],
        ExecutionClassification::Admin,
    );
    assert_classified(
        &["SELECT 1\nGO\nDROP TABLE t"],
        ExecutionClassification::Destructive,
    );
}

#[test]
fn file_writing_statements_require_admin_governance() {
    assert_classified(
        &[
            "COPY t TO '/tmp/out.csv'",
            "COPY (SELECT * FROM t) TO '/tmp/out.csv' (FORMAT CSV)",
            "EXPORT DATABASE '/tmp/dump'",
            "VACUUM INTO '/tmp/copy.db'",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn copy_from_and_plain_vacuum_keep_their_class() {
    assert_classified(
        &["COPY t FROM '/tmp/in.csv'", "VACUUM"],
        ExecutionClassification::Write,
    );
}

#[test]
fn side_effect_functions_escalate_to_admin() {
    assert_classified(
        &[
            "SELECT dblink_exec('host=x', 'DROP TABLE t')",
            "SELECT * FROM dblink('host=x', 'SELECT 1') AS r(a int)",
            "SELECT dblink_connect('host=x')",
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity",
            "SELECT pg_cancel_backend(1)",
            "SELECT pg_reload_conf()",
            "SELECT pg_read_file('/etc/passwd')",
            "SELECT pg_read_binary_file('/etc/passwd')",
            "SELECT pg_ls_dir('/')",
            "SELECT lo_import('/etc/passwd')",
            "SELECT lo_export(1, '/tmp/x')",
            "SELECT lo_unlink(1)",
            "SELECT pg_file_write('/tmp/x', 'y', false)",
            "SELECT pg_catalog.pg_terminate_backend (1)",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn sequence_functions_escalate_to_write() {
    assert_classified(
        &[
            "SELECT setval('s', 1)",
            "SELECT nextval('s')",
            "SELECT pg_catalog.nextval('s')",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn dynamic_sql_and_function_words_in_ordinary_reads_do_not_reclassify() {
    assert_safe_reads(&[
        "SELECT * FROM t",
        "SELECT 'EXEC' AS x",
        "SELECT do_flag, exec_count FROM t",
        "SELECT 1 -- EXEC xp_cmdshell 'x'",
        "SELECT /* DO $$ x $$ */ 1",
        "SELECT 'pg_terminate_backend(1)' AS f, 'COPY t TO x' AS g",
        "SELECT pg_terminate_backend FROM t",
        "SELECT t.exec FROM t",
        "SELECT \"nextval\" FROM t",
        "SELECT \"pg_terminate_backend\" FROM t",
        "SELECT load_file, openrowset FROM t",
        "SELECT * FROM t WHERE note = 'OPENROWSET(x) load_extension(y) INTO OUTFILE'",
    ]);
}

#[test]
fn bare_tsql_procedure_calls_require_admin_governance() {
    assert_classified(
        &[
            "xp_cmdshell 'whoami'",
            "sp_executesql N'DROP TABLE t'",
            "master..xp_cmdshell 'whoami'",
            "[xp_cmdshell] 'whoami'",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn quoted_side_effect_function_names_still_escalate() {
    assert_classified(
        &[
            "SELECT \"pg_terminate_backend\"(1)",
            "SELECT pg_catalog.\"pg_read_file\"('/etc/passwd')",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn cte_upserts_keep_write_class() {
    assert_classified(
        &[
            "WITH s AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM s ON CONFLICT (id) DO NOTHING",
            "WITH s AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM s ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn side_effect_functions_escalate_in_every_statement_kind() {
    assert_classified(
        &[
            "VALUES (pg_terminate_backend(1))",
            "INSERT INTO t SELECT pg_read_file('/etc/passwd')",
            "UPDATE t SET x = pg_reload_conf()",
        ],
        ExecutionClassification::Admin,
    );
    assert_classified(
        &["INSERT INTO t VALUES (nextval('s'))"],
        ExecutionClassification::Write,
    );
}

#[test]
fn explain_without_analyze_does_not_escalate_for_function_calls() {
    assert_eq!(
        classify_sql_execution("EXPLAIN SELECT pg_terminate_backend(1)"),
        ExecutionClassification::Metadata
    );
}

#[test]
fn program_file_and_remote_access_requires_admin_governance() {
    assert_classified(
        &[
            "COPY t FROM PROGRAM 'cmd'",
            "SELECT * FROM t INTO OUTFILE '/tmp/x'",
            "SELECT 1 INTO DUMPFILE '/tmp/x'",
            "SELECT load_file('/etc/passwd')",
            "SELECT load_extension('x')",
            "SELECT * FROM OPENROWSET('SQLNCLI', 'srv', 'SELECT 1')",
            "SELECT * FROM OPENQUERY(srv, 'SELECT 1')",
            "SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=x').db.dbo.t",
            "INSTALL httpfs",
            "LOAD httpfs",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn known_statement_keywords_keep_their_write_class() {
    assert_classified(
        &[
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "VALUES (1)",
            "PRAGMA table_info(t)",
            "CALL p()",
            "LOCK TABLE t",
            "ANALYZE t",
            "REINDEX TABLE t",
            "COMMENT ON TABLE t IS 'x'",
        ],
        ExecutionClassification::Write,
    );
}

#[test]
fn cte_named_like_a_side_effect_function_stays_a_read() {
    assert_safe_reads(&[
        "WITH pg_read_file(value) AS (SELECT 1) SELECT value FROM pg_read_file",
        "WITH dblink(a, b) AS (SELECT 1, 2), openquery(c) AS (SELECT 3) SELECT * FROM dblink, openquery",
        "WITH RECURSIVE pg_read_file(n) AS (SELECT 1) SELECT n FROM pg_read_file",
    ]);
}

#[test]
fn side_effect_calls_next_to_a_cte_declaration_still_escalate() {
    assert_classified(
        &[
            "WITH pg_read_file(value) AS (SELECT 1) SELECT pg_read_file('/etc/passwd')",
            "WITH s AS (SELECT 1) SELECT 1, pg_read_file(x) AS f FROM s",
            "WITH s AS (SELECT pg_read_file('/etc/passwd')) SELECT * FROM s",
            "SELECT 1, dblink(a, b) AS r",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn bracketed_exec_names_are_not_dynamic_execution() {
    assert_safe_reads(&[
        "SELECT [exec] FROM t",
        "SELECT [execute] FROM t",
        "SELECT [exec], [execute] FROM t",
    ]);

    assert_classified(
        &["SELECT 1 EXEC procedure_name"],
        ExecutionClassification::Admin,
    );
}

#[test]
fn calls_through_unicode_escaped_identifiers_are_admin() {
    assert_classified(
        &[
            r#"SELECT U&"pg\005Fread_file"('/etc/passwd')"#,
            r#"SELECT u&"pg\005Fread_file" ('/etc/passwd')"#,
            r#"SELECT U&"pg!005Fread_file" UESCAPE '!' ('/etc/passwd')"#,
            r#"SELECT pg_catalog.U&"pg\005Fread_file"('/etc/passwd')"#,
            r#"SELECT U&"pg\005Fread_file" /* c */ ('/etc/passwd')"#,
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn a_unicode_escaped_name_with_uescape_is_admin_in_any_spelling() {
    assert_classified(
        &[
            r#"SELECT U&"pg!005Fread_file" UESCAPE E'!' ('/etc/passwd')"#,
            "SELECT U&\"pg!005Fread_file\" UESCAPE '!'\n'' ('/etc/passwd')",
            r#"SELECT U&"d!0061ta" UESCAPE '!' FROM t"#,
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn extension_and_table_functions_that_run_sql_text_are_admin() {
    assert_classified(
        &[
            "SELECT * FROM ts_stat('SELECT v FROM t')",
            "SELECT ts_rewrite('a'::tsquery, 'SELECT t, s FROM aliases')",
            "SELECT * FROM crosstab('SELECT 1') AS c(a int)",
            "SELECT * FROM crosstab2('SELECT 1')",
            "SELECT * FROM crosstab3('SELECT 1')",
            "SELECT * FROM crosstab4('SELECT 1')",
            "SELECT * FROM crosstabn('SELECT 1')",
            "SELECT * FROM connectby('t', 'id', 'parent', '1', 0) AS c(a int)",
            "SELECT * FROM xpath_table('id', 'xml', 't', '/a', 'true') AS x(id int)",
            "SELECT table_to_xml('t', true, false, '')",
            "SELECT table_to_xmlschema('t', true, false, '')",
            "SELECT table_to_xml_and_xmlschema('t', true, false, '')",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn functions_that_run_sql_held_in_a_string_are_admin() {
    assert_classified(
        &[
            "SELECT query_to_xml('DELETE FROM t', true, false, '')",
            "SELECT pg_catalog.query_to_xmlschema('SELECT 1', true, false, '')",
            "SELECT \"query_to_xml_and_xmlschema\"('SELECT 1', true, false, '')",
            "SELECT cursor_to_xml('c', 10, true, false, '')",
            "SELECT cursor_to_xmlschema('c', true, false, '')",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn ordinary_statements_keep_their_rating_next_to_escaped_names() {
    assert_safe_reads(&[
        r#"SELECT U&"d\0061ta" FROM t"#,
        r#"SELECT count(*) FROM U&"d\0061ta""#,
        r#"SELECT U&'d\0061ta', lower(name) FROM t"#,
        "SELECT u & 1, u & (flags) FROM t",
        "SELECT query_to_xml, 'query_to_xml(' FROM t",
        "SELECT \"lower\"(name) FROM t",
    ]);
    assert_eq!(
        classify_sql_execution("INSERT INTO t (a) VALUES (1)"),
        ExecutionClassification::Write
    );
    assert_eq!(
        classify_sql_execution("UPDATE t SET a = 1 WHERE b = 2"),
        ExecutionClassification::Write
    );
}

/// PostgreSQL, DuckDB, Trino and Presto end a line comment at a carriage return
/// too; MySQL, SQLite and ClickHouse only at a line feed. Neither reading may
/// hide a statement that the other one runs.
#[test]
fn a_carriage_return_in_a_line_comment_hides_nothing() {
    for (sql, visible) in [
        ("-- c\rDELETE FROM t", "DELETE FROM t"),
        ("SELECT 1 -- c\r; DELETE FROM t", "SELECT 1; DELETE FROM t"),
        ("SELECT 1 -- c\r; DROP TABLE t", "SELECT 1; DROP TABLE t"),
        ("# c\rDROP TABLE t", "DROP TABLE t"),
        (
            "SELECT 1 -- c\r/*\n; DROP TABLE t -- */",
            "SELECT 1; DROP TABLE t",
        ),
    ] {
        let rated = classify_sql_execution(sql);
        assert_eq!(rated.max(classify_sql_execution(visible)), rated, "{sql:?}");
        assert!(!is_safe_read_query(sql), "{sql:?}");
    }

    for sql in [
        "SELECT 1 -- note\r\nFROM t",
        "SELECT 1\rFROM t",
        "SELECT 'a\rDELETE FROM t'",
    ] {
        assert_eq!(
            classify_sql_execution(sql),
            ExecutionClassification::Read,
            "{sql:?}"
        );
        assert!(is_safe_read_query(sql), "{sql:?}");
    }
}

#[test]
fn continued_escape_strings_keep_their_backslash_escapes() {
    for (sql, expected) in [
        (
            "SELECT 1 AS \"\\\", E'a'\n'\\' ', dblink_exec('x','y') --'",
            ExecutionClassification::Admin,
        ),
        (
            "SELECT 1 AS \"\\\", E'a' -- c\r\n'\\' '; DROP TABLE t; --'",
            ExecutionClassification::Destructive,
        ),
    ] {
        assert_eq!(classify_sql_execution(sql), expected, "{sql:?}");
    }
}

#[test]
fn dollar_quote_tags_may_hold_non_ascii_characters() {
    for sql in [
        "SELECT $\u{a0}$ ' $\u{a0}$; DROP TABLE t; --'",
        "SELECT $a\u{3000}$ ' $a\u{3000}$; DROP TABLE t; --'",
        "SELECT 1 AS a\u{a0}$$, $$ ' $$; DROP TABLE t; --'",
    ] {
        assert_eq!(
            classify_sql_execution(sql),
            ExecutionClassification::Destructive,
            "{sql:?}"
        );
    }
}

#[test]
fn a_dash_pair_before_a_non_ascii_space_is_code_inside_a_statement() {
    assert_eq!(
        classify_sql_execution("SELECT 2 --\u{3000}a INTO OUTFILE '/tmp/x' FROM t"),
        ExecutionClassification::Admin
    );

    // MySQL rejects such a line where a statement starts, so it stays a comment there.
    for sql in ["--\u{3000}note\nSELECT 1", "SELECT 1; --\u{3000}note"] {
        assert_eq!(
            classify_sql_execution(sql),
            ExecutionClassification::Read,
            "{sql:?}"
        );
    }
}
