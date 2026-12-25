use dbflux_core::{
    DangerousQueryKind, DiagnosticSeverity, EditorDiagnostic, ExecutionClassification,
    LanguageService, QueryLanguage, TextPosition, TextPositionRange, ValidationResult,
};
use dbflux_js::StaticScanOutcome;

use crate::driver::MongoOperation;

/// MongoDB language service with lightweight syntax/language checks.
pub struct MongoLanguageService;

impl LanguageService for MongoLanguageService {
    fn validate(&self, query: &str) -> ValidationResult {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return ValidationResult::Valid;
        }

        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("select ")
            || lower.starts_with("insert into")
            || lower.starts_with("update ")
            || lower.starts_with("delete from")
        {
            return ValidationResult::WrongLanguage {
                expected: QueryLanguage::MongoQuery,
                message: "SQL syntax not supported for MongoDB. Use db.collection.method() or db.method() syntax."
                    .to_string(),
            };
        }

        match crate::query_parser::validate_query(query) {
            Ok(_) => ValidationResult::Valid,
            Err(error) if error.to_string() == crate::query_parser::SCRIPT_UNSUPPORTED_MESSAGE => {
                ValidationResult::Valid
            }
            Err(error) => ValidationResult::SyntaxError(
                dbflux_core::Diagnostic::error(format!("Invalid MongoDB query: {}", error))
                    .with_hint("Use db.collection.method() or db.method() syntax"),
            ),
        }
    }

    fn detect_dangerous(&self, query: &str) -> Option<DangerousQueryKind> {
        if crate::query_parser::is_script_input(query) {
            return match dbflux_js::static_scan(query) {
                // The scan proves the script cannot reach anything worse
                // than a read: no up-front confirmation needed.
                StaticScanOutcome::Read => None,
                StaticScanOutcome::RequiresConfirmation
                    if dbflux_js::contains_run_command(query) =>
                {
                    Some(DangerousQueryKind::AdminScript)
                }
                // Either the scan cannot prove safety, or the script uses a
                // construct the engine rejects outright — both cases get one
                // up-front confirmation. A rejected construct still aborts
                // at the interpreter with a clear error either way; treating
                // it as dangerous here is the conservative choice, not a
                // correctness requirement.
                StaticScanOutcome::RequiresConfirmation | StaticScanOutcome::Rejected { .. } => {
                    Some(DangerousQueryKind::Script)
                }
            };
        }

        detect_dangerous_mongo(query)
    }

    /// Classifies execution impact for dispatch-boundary governance
    /// (`classify_query_for_language_with_service`).
    ///
    /// A parsed single operation classifies as the higher of the core text
    /// heuristic and the driver's own rating, except that `deleteOne` and
    /// `deleteMany` count as writes. Text that does not parse returns `None`,
    /// leaving it to the core heuristic. A
    /// JS-looking script's ceiling comes from the same conservative static
    /// scan `detect_dangerous` uses: proven read-only classifies as `Read`,
    /// unproven scripts containing `runCommand` classify as `AdminDestructive`,
    /// ones that call `createCollection` as [`create_collection_rating`] says,
    /// and everything else classifies as `Destructive`.
    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        if !crate::query_parser::is_script_input(query) {
            let operation = crate::query_parser::parse_query(query).ok()?.operation;
            let rated = match operation {
                // Deletes rate like SQL DELETE, not like the driver's ceiling.
                MongoOperation::DeleteOne { .. } | MongoOperation::DeleteMany { .. } => {
                    ExecutionClassification::Write
                }
                operation => crate::driver::mongo_operation_classification(&operation),
            };

            return Some(rated.max(dbflux_core::classify_query_for_language(
                &QueryLanguage::MongoQuery,
                query,
            )));
        }

        Some(match dbflux_js::static_scan(query) {
            StaticScanOutcome::Read => ExecutionClassification::Read,
            StaticScanOutcome::RequiresConfirmation if dbflux_js::contains_run_command(query) => {
                ExecutionClassification::AdminDestructive
            }
            StaticScanOutcome::RequiresConfirmation => {
                create_collection_rating(query).unwrap_or(ExecutionClassification::Destructive)
            }
            StaticScanOutcome::Rejected { .. } => ExecutionClassification::Destructive,
        })
    }

    fn editor_diagnostics(&self, query: &str) -> Vec<EditorDiagnostic> {
        let trimmed = query.trim();

        if trimmed.is_empty() {
            return vec![];
        }

        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("select ")
            || lower.starts_with("insert into")
            || lower.starts_with("update ")
            || lower.starts_with("delete from")
        {
            return vec![EditorDiagnostic {
                severity: DiagnosticSeverity::Error,
                message: "SQL syntax not supported for MongoDB. Use db.collection.method() or db.method() syntax."
                    .to_string(),
                range: full_first_line_range(query),
            }];
        }

        crate::query_parser::validate_query_positional(query)
            .into_iter()
            .map(|error| EditorDiagnostic {
                severity: DiagnosticSeverity::Error,
                message: error.message,
                range: byte_offset_to_range(query, error.offset, error.len),
            })
            .collect()
    }
}

/// The class of a script that calls `createCollection`, which a `Destructive`
/// ceiling does not permit; `None` for any other script.
///
/// An `AdminSafe` ceiling also permits destructive calls, so a script that
/// names one, or reaches a member through `[...]`, is rated `Admin`.
fn create_collection_rating(query: &str) -> Option<ExecutionClassification> {
    let is_identifier = |c: char| c.is_alphanumeric() || matches!(c, '_' | '$');

    let calls_create_collection = query
        .match_indices("createCollection")
        .any(|(index, name)| {
            query[..index].trim_end().ends_with('.')
                && !query[index + name.len()..].starts_with(is_identifier)
        });
    if !calls_create_collection {
        return None;
    }

    let names_destructive = query
        .split(|c| !is_identifier(c))
        .any(|word| matches!(word, "drop" | "dropDatabase" | "deleteOne" | "deleteMany"));
    let computed_access = query.match_indices('[').any(|(index, _)| {
        query[..index]
            .trim_end()
            .ends_with(|c| is_identifier(c) || matches!(c, ')' | ']' | '.'))
    });

    Some(if names_destructive || computed_access {
        ExecutionClassification::Admin
    } else {
        ExecutionClassification::AdminSafe
    })
}

/// Detect dangerous MongoDB shell commands using heuristic pattern matching.
pub(crate) fn detect_dangerous_mongo(query: &str) -> Option<DangerousQueryKind> {
    let normalized = query.trim().to_lowercase();

    if normalized.contains(".dropdatabase(") {
        return Some(DangerousQueryKind::MongoDropDatabase);
    }

    if normalized.contains(".drop(") && !normalized.contains(".dropdatabase(") {
        return Some(DangerousQueryKind::MongoDropCollection);
    }

    if dbflux_core::aggregate_writes_output(&normalized) {
        return Some(DangerousQueryKind::MongoAggregateWrite);
    }

    if let Some(pos) = normalized.find(".deletemany(") {
        let after_paren = &normalized[pos + 12..];
        if is_empty_filter(after_paren) {
            return Some(DangerousQueryKind::MongoDeleteMany);
        }
    }

    if let Some(pos) = normalized.find(".updatemany(") {
        let after_paren = &normalized[pos + 12..];
        if is_empty_filter(after_paren) {
            return Some(DangerousQueryKind::MongoUpdateMany);
        }
    }

    None
}

fn is_empty_filter(args_start: &str) -> bool {
    let trimmed = args_start.trim();

    if trimmed.starts_with(')') {
        return true;
    }

    if trimmed.starts_with("{}") {
        return true;
    }

    if let Some(brace_end) = trimmed.find('}') {
        let inside = &trimmed[1..brace_end];
        if inside.trim().is_empty() {
            return true;
        }
    }

    false
}

fn byte_offset_to_range(source: &str, offset: usize, len: usize) -> TextPositionRange {
    let clamped_offset = offset.min(source.len());
    let clamped_end = (offset + len.max(1))
        .min(source.len())
        .max(clamped_offset + 1);

    let start = byte_offset_to_position(source, clamped_offset);
    let end = byte_offset_to_position(source, clamped_end);

    if start == end {
        return TextPositionRange::new(start, TextPosition::new(start.line, start.column + 1));
    }

    TextPositionRange::new(start, end)
}

fn byte_offset_to_position(source: &str, offset: usize) -> TextPosition {
    let before = &source[..offset.min(source.len())];
    let line = before.matches('\n').count() as u32;
    let last_newline = before.rfind('\n').map(|index| index + 1).unwrap_or(0);
    let column = before[last_newline..].chars().count() as u32;
    TextPosition::new(line, column)
}

fn full_first_line_range(query: &str) -> TextPositionRange {
    let first_line_len = query
        .lines()
        .next()
        .map(|line| line.chars().count())
        .unwrap_or(1) as u32;

    TextPositionRange::new(
        TextPosition::new(0, 0),
        TextPosition::new(0, first_line_len.max(1)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mongo_delete_many_empty_filter_is_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.users.deleteMany({})"),
            Some(DangerousQueryKind::MongoDeleteMany)
        );
    }

    #[test]
    fn mongo_delete_many_no_args_is_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.users.deleteMany()"),
            Some(DangerousQueryKind::MongoDeleteMany)
        );
    }

    #[test]
    fn mongo_delete_many_with_filter_is_safe() {
        assert_eq!(
            MongoLanguageService.detect_dangerous(r#"db.users.deleteMany({"archived": true})"#),
            None
        );
    }

    #[test]
    fn mongo_update_many_empty_filter_is_dangerous() {
        assert_eq!(
            MongoLanguageService
                .detect_dangerous(r#"db.users.updateMany({}, {"$set": {"active": false}})"#),
            Some(DangerousQueryKind::MongoUpdateMany)
        );
    }

    #[test]
    fn mongo_update_many_pipeline_with_empty_filter_is_dangerous() {
        assert_eq!(
            MongoLanguageService
                .detect_dangerous(r#"db.users.updateMany({}, [{"$set": {"active": false}}])"#,),
            Some(DangerousQueryKind::MongoUpdateMany)
        );
    }

    #[test]
    fn mongo_update_many_with_filter_is_safe() {
        assert_eq!(
            MongoLanguageService.detect_dangerous(
                r#"db.users.updateMany({"active": true}, {"$set": {"active": false}})"#,
            ),
            None
        );
    }

    #[test]
    fn mongo_aggregate_with_out_is_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous(
                r#"db.orders.aggregate([{ "$match": {} }, { "$out": "archive" }])"#
            ),
            Some(DangerousQueryKind::MongoAggregateWrite)
        );
    }

    #[test]
    fn mongo_aggregate_with_merge_is_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous(
                "db.orders.aggregate([{ $group: { _id: '$region' } }, { $merge: { into: 'totals' } }])"
            ),
            Some(DangerousQueryKind::MongoAggregateWrite)
        );
    }

    #[test]
    fn mongo_read_only_aggregate_is_not_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous(
                r#"db.orders.aggregate([{ "$match": { "status": "paid" } }, { "$project": { "o": "$outcome" } }])"#
            ),
            None
        );
    }

    #[test]
    fn mongo_drop_collection_is_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.temp_collection.drop()"),
            Some(DangerousQueryKind::MongoDropCollection)
        );
    }

    #[test]
    fn mongo_drop_database_is_dangerous() {
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.dropDatabase()"),
            Some(DangerousQueryKind::MongoDropDatabase)
        );
    }

    #[test]
    fn mongo_safe_queries_are_safe() {
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.users.find()"),
            None
        );
        assert_eq!(
            MongoLanguageService.detect_dangerous(r#"db.users.find({"name": "John"})"#),
            None
        );
        assert_eq!(
            MongoLanguageService.detect_dangerous(r#"db.users.deleteOne({"_id": "123"})"#),
            None
        );
        assert_eq!(
            MongoLanguageService.detect_dangerous(r#"db.users.insertOne({"name": "Alice"})"#),
            None
        );
        assert_eq!(
            MongoLanguageService
                .detect_dangerous(r#"db.orders.aggregate([{"$match": {"status": "active"}}])"#),
            None
        );
    }

    #[test]
    fn mongo_detection_is_case_insensitive() {
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.users.DELETEMANY({})"),
            Some(DangerousQueryKind::MongoDeleteMany)
        );
        assert_eq!(
            MongoLanguageService.detect_dangerous("db.users.DeleteMany({})"),
            Some(DangerousQueryKind::MongoDeleteMany)
        );
    }

    #[test]
    fn mongo_editor_diagnostics_flag_wrong_language() {
        let diagnostics = MongoLanguageService.editor_diagnostics("SELECT * FROM users");
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].severity, DiagnosticSeverity::Error);
    }

    // ==================== T10: classify_execution / JS-aware detect_dangerous ====================

    #[test]
    fn classify_execution_rates_a_single_operation_at_least_as_the_driver_does() {
        let classify = |query: &str| MongoLanguageService.classify_execution(query);

        for (query, expected) in [
            ("db.users.find({})", ExecutionClassification::Read),
            (
                "db.createCollection('audit')",
                ExecutionClassification::AdminSafe,
            ),
            (
                r#"{"collection": "users", "filter": {}}"#,
                ExecutionClassification::Write,
            ),
            ("db.users.drop()", ExecutionClassification::Destructive),
            ("db.dropDatabase()", ExecutionClassification::Destructive),
            ("db.users.deleteOne({a: 1})", ExecutionClassification::Write),
            ("db.users.deleteMany({})", ExecutionClassification::Write),
        ] {
            assert_eq!(classify(query), Some(expected), "{query}");
        }

        assert_eq!(classify("db.users.unknownOp()"), None);
    }

    #[test]
    fn classify_execution_on_read_only_script_returns_read() {
        let script = "db.users.find({}); db.orders.aggregate([]);";
        assert_eq!(
            MongoLanguageService.classify_execution(script),
            Some(ExecutionClassification::Read)
        );
    }

    #[test]
    fn classify_execution_on_unproven_script_returns_destructive() {
        let script = "const m = 'deleteMany'; db.users[m]({});";
        assert_eq!(
            MongoLanguageService.classify_execution(script),
            Some(ExecutionClassification::Destructive)
        );
    }

    #[test]
    fn run_command_script_classifies_as_admin_destructive() {
        let admin_script = "const c = 'users'; db.runCommand({ ping: 1 });";
        assert!(matches!(
            MongoLanguageService.validate(admin_script),
            ValidationResult::Valid
        ));
        assert_eq!(
            MongoLanguageService.classify_execution(admin_script),
            Some(ExecutionClassification::AdminDestructive)
        );
        assert_eq!(
            MongoLanguageService.detect_dangerous(admin_script),
            Some(DangerousQueryKind::AdminScript)
        );

        for destructive_script in [
            "const c = 'users'; db.users.insertOne({a: 1}); db.users.deleteMany({});",
            "const docs = db.users.find({}); print(docs[0]);",
            "const m = 'run' + 'Command'; db[m]({ ping: 1 });",
            "const m = 'runCommand'; db[m]({ ping: 1 });",
            "const res = await db.runCommand({ ping: 1 });",
        ] {
            assert_eq!(
                MongoLanguageService.classify_execution(destructive_script),
                Some(ExecutionClassification::Destructive),
                "{destructive_script}"
            );
            assert_eq!(
                MongoLanguageService.detect_dangerous(destructive_script),
                Some(DangerousQueryKind::Script),
                "{destructive_script}"
            );
        }
    }

    #[test]
    fn detect_dangerous_on_proven_read_only_script_requires_no_confirmation() {
        let script = "db.users.find({}); db.orders.aggregate([]);";
        assert_eq!(MongoLanguageService.detect_dangerous(script), None);
    }

    #[test]
    fn detect_dangerous_on_unproven_script_requires_confirmation() {
        let script = "db.users.insertOne({name: 'a'}); db.users.find({});";
        assert_eq!(
            MongoLanguageService.detect_dangerous(script),
            Some(DangerousQueryKind::Script)
        );
    }

    #[test]
    fn a_method_name_in_a_string_of_one_operation_does_not_raise_a_read() {
        for name in [".runCommand(", ".adminCommand(", ".createCollection("] {
            let query = format!("db.logs.find({{\"message\": \"{name}\"}})");

            assert_eq!(
                dbflux_core::classify_query_for_language_with_service(
                    &QueryLanguage::MongoQuery,
                    &query,
                    Some(&MongoLanguageService),
                ),
                ExecutionClassification::Read,
                "{query}"
            );
        }
    }

    #[test]
    fn a_script_with_create_collection_permits_what_it_runs() {
        let rate = |script: &str| MongoLanguageService.classify_execution(script);

        for script in [
            "const n = 'audit'; db.createCollection(n);",
            "const n = 'audit'; db . createCollection(n); db.audit.insertOne({a: [1]});",
        ] {
            assert_eq!(
                rate(script),
                Some(ExecutionClassification::AdminSafe),
                "{script}"
            );
            assert!(dbflux_core::ceiling_permits(
                ExecutionClassification::AdminSafe,
                dbflux_core::ScriptMethod::CreateContainer.classification(),
            ));
        }

        // An `AdminSafe` ceiling also lets destructive calls through, so a
        // script that can reach one needs more than `AdminSafe`.
        for script in [
            "const n = 'a'; db.createCollection(n); db.old.drop();",
            "const n = 'a'; db.createCollection(n); db.old.deleteMany({});",
            "const m = 'dr' + 'op'; db.createCollection('a'); db.old[m]();",
        ] {
            assert_eq!(
                rate(script),
                Some(ExecutionClassification::Admin),
                "{script}"
            );
        }
    }
}
