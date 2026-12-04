//! MongoDB shell syntax parser.
//!
//! Parses `db.collection.method(...)` and `db.method(...)` style queries into
//! `MongoQuery`. Falls back to JSON format for backward compatibility.

use bson::Document;
use dbflux_core::DbError;

use crate::driver::{
    MongoOperation, MongoQuery, json_array_to_bson_docs, json_to_bson_doc,
    json_to_update_modifications,
};

/// Parse error with byte-offset position (`offset` + `len` in bytes).
#[derive(Debug, Clone)]
pub struct MongoParseError {
    pub message: String,
    pub offset: usize,
    pub len: usize,
}

impl MongoParseError {
    fn new(message: impl Into<String>, offset: usize, len: usize) -> Self {
        Self {
            message: message.into(),
            offset,
            len,
        }
    }

    fn from_db_error(err: DbError, offset: usize) -> Self {
        Self {
            message: err.to_string(),
            offset,
            len: 0,
        }
    }
}

impl From<MongoParseError> for DbError {
    fn from(e: MongoParseError) -> Self {
        DbError::query_failed(e.message)
    }
}

/// Validate MongoDB query syntax without executing.
pub fn validate_query(input: &str) -> Result<String, DbError> {
    let query = parse_query(input)?;
    Ok(query.collection.unwrap_or_default())
}

/// Like `validate_query`, but returns positional `MongoParseError`s.
pub fn validate_query_positional(input: &str) -> Vec<MongoParseError> {
    match parse_query_positional(input) {
        Ok(_) => vec![],
        Err(e) => vec![e],
    }
}

fn parse_query_positional(input: &str) -> Result<MongoQuery, MongoParseError> {
    let trimmed = input.trim();
    let trim_offset = input.len() - input.trim_start().len();

    if trimmed.starts_with("db.") {
        return parse_shell_syntax_positional(trimmed, trim_offset);
    }

    if looks_like_javascript(trimmed) {
        let first_line_len = trimmed.lines().next().unwrap_or(trimmed).len();
        return Err(MongoParseError::new(
            SCRIPT_UNSUPPORTED_MESSAGE,
            trim_offset,
            first_line_len,
        ));
    }

    parse_json_format(trimmed).map_err(|e| MongoParseError::from_db_error(e, trim_offset))
}

/// Message the stage-1 parser returns for input it cannot express as one
/// query: a genuine JS construct (`looks_like_javascript`), or a `db.`-shell
/// call with unparsed trailing content (a second statement). Both shapes are
/// exactly what the multi-statement script engine (`dbflux_js`) exists to
/// run, so `driver.rs`'s routing compares a `parse_query` error against this
/// constant to decide whether to retry through the engine instead of
/// surfacing the error.
pub(crate) const SCRIPT_UNSUPPORTED_MESSAGE: &str = "JavaScript scripts are not supported yet. Run a single db.collection.method(...) call, \
     a db.method(...) call, or a JSON query.";

/// Statement forms that open a script rather than a single query.
///
/// Each keyword carries its delimiter so a longer identifier that merely
/// starts with the same letters — `constant`, `iffy`, `forEach` — is not
/// mistaken for the keyword.
const JAVASCRIPT_STATEMENT_STARTERS: &[&str] = &[
    "const ",
    "let ",
    "var ",
    "function ",
    "for ",
    "for(",
    "while ",
    "while(",
    "if ",
    "if(",
    "class ",
    "async ",
    "return ",
    "//",
    "/*",
];

/// True when the input opens with a JavaScript statement rather than a query.
///
/// Only used once shell syntax has been ruled out, to choose between a
/// "scripts are unsupported" error and the JSON fallback. A JSON query needs
/// no guard here: every starter above begins with a letter or a slash, so an
/// object or an array can never match one.
pub(crate) fn looks_like_javascript(input: &str) -> bool {
    let trimmed = input.trim_start();

    JAVASCRIPT_STATEMENT_STARTERS
        .iter()
        .any(|starter| trimmed.starts_with(starter))
}

/// True when `query` belongs to the multi-statement script engine rather
/// than the single-statement shell/JSON parser.
///
/// This is the union of the two shapes stage 1's parser already refuses with
/// `SCRIPT_UNSUPPORTED_MESSAGE`: a genuine JS construct (`looks_like_javascript`)
/// and a `db.`-shell buffer with unparsed trailing content after the first
/// statement (a second `db.` call). Driver routing (`driver.rs::execute`)
/// and dispatch-boundary classification (`MongoLanguageService`) both need
/// the SAME signal — testing `looks_like_javascript` alone would silently
/// leave a plain `db.a.find({}); db.b.deleteMany({});` sequence classified
/// by the old single-statement text heuristic instead of the JS-aware
/// static scan, which is exactly the gap this change closes.
pub(crate) fn is_script_input(query: &str) -> bool {
    matches!(
        parse_query(query),
        Err(e) if e.to_string() == SCRIPT_UNSUPPORTED_MESSAGE
    )
}

/// Parse a query string into a MongoQuery.
///
/// Supports three forms:
/// 1. Shell collection syntax: `db.collection.method({...})`
/// 2. Shell database syntax: `db.method({...})`
/// 3. JSON format: `{"collection": "...", "filter": {...}}`
pub fn parse_query(input: &str) -> Result<MongoQuery, DbError> {
    let trimmed = input.trim();

    // Try shell syntax first
    if trimmed.starts_with("db.") {
        return parse_shell_syntax(trimmed);
    }

    if looks_like_javascript(trimmed) {
        return Err(DbError::query_failed(
            SCRIPT_UNSUPPORTED_MESSAGE.to_string(),
        ));
    }

    // Fall back to JSON format
    parse_json_format(trimmed)
}

/// Parse mongo shell syntax: `db.collection.method(...)` or `db.method(...)`
fn parse_shell_syntax(input: &str) -> Result<MongoQuery, DbError> {
    let rest = input
        .strip_prefix("db.")
        .ok_or_else(|| DbError::query_failed("Expected 'db.' prefix".to_string()))?;

    if is_db_level_call(rest) {
        let (method_name, args_str) = parse_method_call(rest)?;
        let operation = parse_db_operation(method_name, args_str)?;
        return Ok(MongoQuery {
            database: None,
            collection: None,
            operation,
        });
    }

    let (collection, method_call) = split_collection_and_method(rest)?;
    let (method_name, args_str) = parse_method_call(method_call)?;
    let operation = parse_operation(method_name, args_str)?;

    Ok(MongoQuery {
        database: None,
        collection: Some(collection.to_string()),
        operation,
    })
}

fn parse_shell_syntax_positional(
    input: &str,
    base_offset: usize,
) -> Result<MongoQuery, MongoParseError> {
    let rest = input.strip_prefix("db.").ok_or_else(|| {
        MongoParseError::new("Expected 'db.' prefix", base_offset, input.len().min(3))
    })?;
    let rest_offset = base_offset + 3;

    if is_db_level_call(rest) {
        let method_offset = rest_offset;
        let (method_name, args_str) = parse_method_call(rest)
            .map_err(|e| MongoParseError::from_db_error(e, method_offset))?;

        let method_name_len = method_name.len();
        let args_offset = method_offset + method_name_len + 1;

        let operation = parse_db_operation(method_name, args_str).map_err(|e| {
            let msg = e.to_string();
            if msg.contains("Unsupported database method") {
                MongoParseError::new(msg, method_offset, method_name_len)
            } else {
                MongoParseError::new(msg, args_offset, args_str.len())
            }
        })?;

        return Ok(MongoQuery {
            database: None,
            collection: None,
            operation,
        });
    }

    let (collection, method_call) = split_collection_and_method(rest)
        .map_err(|e| MongoParseError::from_db_error(e, rest_offset))?;

    if collection.is_empty() {
        return Err(MongoParseError::new(
            "Collection name cannot be empty",
            rest_offset,
            1,
        ));
    }

    let method_offset = rest_offset + collection.len() + 1;
    let (method_name, args_str) = parse_method_call(method_call)
        .map_err(|e| MongoParseError::from_db_error(e, method_offset))?;

    let method_name_len = method_name.len();
    let args_offset = method_offset + method_name_len + 1;

    let operation = parse_operation(method_name, args_str).map_err(|e| {
        let msg = e.to_string();
        if msg.contains("Unsupported method") {
            MongoParseError::new(msg, method_offset, method_name_len)
        } else {
            MongoParseError::new(msg, args_offset, args_str.len())
        }
    })?;

    Ok(MongoQuery {
        database: None,
        collection: Some(collection.to_string()),
        operation,
    })
}

const DB_LEVEL_METHODS: &[&str] = &[
    "getName",
    "getCollectionNames",
    "getCollectionInfos",
    "stats",
    "serverStatus",
    "createCollection",
    "dropDatabase",
    "runCommand",
    "adminCommand",
    "version",
    "hostInfo",
    "currentOp",
];

/// True when `rest` (after `db.`) is `method(...)` rather than `collection.method(...)`.
///
/// Paren before any dot means there's no collection segment. We also require
/// the identifier to be in `DB_LEVEL_METHODS` so that `db.myCollection(` isn't
/// misread as a db method.
fn is_db_level_call(rest: &str) -> bool {
    let paren_pos = match rest.find('(') {
        Some(p) => p,
        None => return false,
    };

    let dot_pos = rest.find('.');
    let paren_before_dot = match dot_pos {
        Some(d) => paren_pos < d,
        None => true,
    };

    if !paren_before_dot {
        return false;
    }

    let method_name = &rest[..paren_pos];
    DB_LEVEL_METHODS.contains(&method_name)
}

fn parse_db_operation(method_name: &str, args_str: &str) -> Result<MongoOperation, DbError> {
    match method_name {
        "getName" => {
            expect_no_args("getName", args_str)?;
            Ok(MongoOperation::GetName)
        }
        "getCollectionNames" => {
            expect_no_args("getCollectionNames", args_str)?;
            Ok(MongoOperation::GetCollectionNames)
        }
        "getCollectionInfos" => {
            expect_no_args("getCollectionInfos", args_str)?;
            Ok(MongoOperation::GetCollectionInfos)
        }
        "stats" => {
            expect_no_args("stats", args_str)?;
            Ok(MongoOperation::DbStats)
        }
        "serverStatus" => {
            expect_no_args("serverStatus", args_str)?;
            Ok(MongoOperation::ServerStatus)
        }
        "createCollection" => {
            let args = parse_arguments(args_str)?;
            let name = args.first().ok_or_else(|| {
                DbError::query_failed("createCollection requires a collection name".to_string())
            })?;

            let name = name.trim().trim_matches('"').trim_matches('\'').to_string();
            if name.is_empty() {
                return Err(DbError::query_failed(
                    "createCollection requires a non-empty name".to_string(),
                ));
            }

            Ok(MongoOperation::CreateCollection { name })
        }
        "dropDatabase" => {
            expect_no_args("dropDatabase", args_str)?;
            Ok(MongoOperation::DropDatabase)
        }
        "runCommand" => {
            let args = parse_arguments(args_str)?;
            let doc_str = args.first().ok_or_else(|| {
                DbError::query_failed("runCommand requires a command document".to_string())
            })?;
            let command = parse_relaxed_json(doc_str)?;
            Ok(MongoOperation::RunCommand { command })
        }
        "adminCommand" => {
            let args = parse_arguments(args_str)?;
            let doc_str = args.first().ok_or_else(|| {
                DbError::query_failed("adminCommand requires a command document".to_string())
            })?;
            let command = parse_relaxed_json(doc_str)?;
            Ok(MongoOperation::AdminCommand { command })
        }
        "version" => {
            expect_no_args("version", args_str)?;
            Ok(MongoOperation::Version)
        }
        "hostInfo" => {
            expect_no_args("hostInfo", args_str)?;
            Ok(MongoOperation::HostInfo)
        }
        "currentOp" => {
            expect_no_args("currentOp", args_str)?;
            Ok(MongoOperation::CurrentOp)
        }
        _ => Err(DbError::query_failed(format!(
            "Unsupported database method: {}. Supported: {}",
            method_name,
            DB_LEVEL_METHODS.join(", ")
        ))),
    }
}

fn expect_no_args(method: &str, args_str: &str) -> Result<(), DbError> {
    if !args_str.trim().is_empty() {
        return Err(DbError::query_failed(format!(
            "{} does not take arguments",
            method
        )));
    }
    Ok(())
}

/// Split "collection.method(...)" into collection name and "method(...)"
fn split_collection_and_method(input: &str) -> Result<(&str, &str), DbError> {
    // Collection names can contain dots in MongoDB, but methods always end with ()
    // We need to find the method by looking for the pattern .methodName(

    // Find the opening parenthesis
    let paren_pos = input
        .find('(')
        .ok_or_else(|| DbError::query_failed("Expected method call with ()".to_string()))?;

    // Find the last '.' before the parenthesis
    let method_dot = input[..paren_pos]
        .rfind('.')
        .ok_or_else(|| DbError::query_failed("Expected collection.method format".to_string()))?;

    let collection = &input[..method_dot];
    let method_call = &input[method_dot + 1..];

    if collection.is_empty() {
        return Err(DbError::query_failed(
            "Collection name cannot be empty".to_string(),
        ));
    }

    Ok((collection, method_call))
}

/// Parse "methodName(...)" into method name and arguments string
fn parse_method_call(input: &str) -> Result<(&str, &str), DbError> {
    let paren_pos = input
        .find('(')
        .ok_or_else(|| DbError::query_failed("Expected '(' in method call".to_string()))?;

    let method_name = &input[..paren_pos];

    // Find matching closing parenthesis
    let args_start = paren_pos + 1;
    let args_end = find_matching_paren(input, paren_pos)?;
    let args_str = &input[args_start..args_end];

    // Anything beyond the matched `)` was previously parsed and then dropped,
    // so a chained call ran without its modifier and a second statement never
    // ran at all — both silently. Refuse instead, and name which one it is.
    let trailing = input[args_end + 1..].trim().trim_start_matches(';').trim();
    if let Some(chained) = trailing.strip_prefix('.') {
        let chained_name: String = chained
            .chars()
            .take_while(|character| character.is_alphanumeric() || *character == '_')
            .collect();

        return Err(DbError::query_failed(format!(
            "Chained method '.{chained_name}()' is not supported. Express it in the \
             method's own arguments, or use db.collection.aggregate([...])."
        )));
    }
    if !trailing.is_empty() {
        return Err(DbError::query_failed(
            SCRIPT_UNSUPPORTED_MESSAGE.to_string(),
        ));
    }

    Ok((method_name, args_str))
}

/// Find the matching closing parenthesis, accounting for nested parens/braces/brackets
fn find_matching_paren(input: &str, open_pos: usize) -> Result<usize, DbError> {
    let bytes = input.as_bytes();
    let mut depth = 0;
    let mut in_string = false;
    let mut escape_next = false;
    let mut string_char = b'"';

    for (i, &byte) in bytes.iter().enumerate().skip(open_pos) {
        if escape_next {
            escape_next = false;
            continue;
        }

        if byte == b'\\' && in_string {
            escape_next = true;
            continue;
        }

        if (byte == b'"' || byte == b'\'') && !in_string {
            in_string = true;
            string_char = byte;
            continue;
        }

        if byte == string_char && in_string {
            in_string = false;
            continue;
        }

        if in_string {
            continue;
        }

        match byte {
            b'(' | b'{' | b'[' => depth += 1,
            b')' | b'}' | b']' => {
                depth -= 1;
                if depth == 0 && byte == b')' {
                    return Ok(i);
                }
            }
            _ => {}
        }
    }

    Err(DbError::query_failed("Unmatched parenthesis".to_string()))
}

/// Parse operation from method name and arguments
fn parse_operation(method_name: &str, args_str: &str) -> Result<MongoOperation, DbError> {
    match method_name {
        "find" => parse_find_operation(args_str),
        "findOne" => parse_find_one_operation(args_str),
        "aggregate" => parse_aggregate_operation(args_str),
        "count" | "countDocuments" => parse_count_operation(args_str),
        "insertOne" => parse_insert_one_operation(args_str),
        "insertMany" => parse_insert_many_operation(args_str),
        "updateOne" => parse_update_one_operation(args_str),
        "updateMany" => parse_update_many_operation(args_str),
        "replaceOne" => parse_replace_one_operation(args_str),
        "deleteOne" => parse_delete_one_operation(args_str),
        "deleteMany" => parse_delete_many_operation(args_str),
        "drop" => Ok(MongoOperation::Drop),
        _ => Err(DbError::query_failed(format!(
            "Unsupported method: {}. Supported: find, findOne, aggregate, count, countDocuments, \
             insertOne, insertMany, updateOne, updateMany, replaceOne, deleteOne, deleteMany, drop",
            method_name
        ))),
    }
}

/// Parse find operation arguments
fn parse_find_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let filter = args
        .first()
        .map(|s| parse_relaxed_json(s))
        .transpose()?
        .unwrap_or_default();

    let projection = args.get(1).map(|s| parse_relaxed_json(s)).transpose()?;

    Ok(MongoOperation::Find {
        filter,
        projection,
        sort: None,
        limit: None,
        skip: None,
    })
}

/// Parse findOne operation (find with limit 1)
fn parse_find_one_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let filter = args
        .first()
        .map(|s| parse_relaxed_json(s))
        .transpose()?
        .unwrap_or_default();

    let projection = args.get(1).map(|s| parse_relaxed_json(s)).transpose()?;

    Ok(MongoOperation::Find {
        filter,
        projection,
        sort: None,
        limit: Some(1),
        skip: None,
    })
}

/// Parse aggregate operation arguments
fn parse_aggregate_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let pipeline_str = args
        .first()
        .ok_or_else(|| DbError::query_failed("aggregate requires a pipeline array".to_string()))?;

    let pipeline_json: serde_json::Value =
        serde_json::from_str(&expand_object_id_calls(pipeline_str))
            .map_err(|e| DbError::query_failed(format!("Invalid pipeline JSON: {}", e)))?;

    let pipeline = json_array_to_bson_docs(&pipeline_json)?;

    Ok(MongoOperation::Aggregate { pipeline })
}

/// Parse count/countDocuments operation arguments
fn parse_count_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let filter = args
        .first()
        .filter(|s| !s.is_empty())
        .map(|s| parse_relaxed_json(s))
        .transpose()?
        .unwrap_or_default();

    Ok(MongoOperation::Count { filter })
}

/// Parse insertOne operation arguments
fn parse_insert_one_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let document_str = args
        .first()
        .ok_or_else(|| DbError::query_failed("insertOne requires a document".to_string()))?;

    let document = parse_relaxed_json(document_str)?;

    Ok(MongoOperation::InsertOne { document })
}

/// Parse insertMany operation arguments
fn parse_insert_many_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let array_str = args.first().ok_or_else(|| {
        DbError::query_failed("insertMany requires an array of documents".to_string())
    })?;

    let array_json: serde_json::Value = serde_json::from_str(&expand_object_id_calls(array_str))
        .map_err(|e| DbError::query_failed(format!("Invalid documents array: {}", e)))?;

    let documents = json_array_to_bson_docs(&array_json)?;

    Ok(MongoOperation::InsertMany { documents })
}

/// Parse updateOne operation arguments
fn parse_update_one_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    parse_update_operation(args_str, false)
}

/// Parse updateMany operation arguments
fn parse_update_many_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    parse_update_operation(args_str, true)
}

/// Parse update operation (shared by updateOne/updateMany)
// The `args.len() < 2` early-return guard ensures `[0]` and `[1]` are always in bounds.
#[allow(clippy::indexing_slicing)]
fn parse_update_operation(args_str: &str, many: bool) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    if args.len() < 2 {
        return Err(DbError::query_failed(
            "update requires filter and update documents".to_string(),
        ));
    }

    let method = if many { "updateMany" } else { "updateOne" };
    let filter = parse_relaxed_json(&args[0])?;
    let update = json_to_update_modifications(&parse_relaxed_json_value(&args[1])?, method)?;

    // Parse options (third argument)
    let upsert = args
        .get(2)
        .and_then(|s| parse_relaxed_json(s).ok())
        .and_then(|doc| doc.get_bool("upsert").ok())
        .unwrap_or(false);

    if many {
        Ok(MongoOperation::UpdateMany {
            filter,
            update,
            upsert,
        })
    } else {
        Ok(MongoOperation::UpdateOne {
            filter,
            update,
            upsert,
        })
    }
}

/// Parse deleteOne operation arguments
fn parse_delete_one_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    parse_delete_operation(args_str, false)
}

/// Parse deleteMany operation arguments
fn parse_delete_many_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    parse_delete_operation(args_str, true)
}

/// Parse delete operation (shared by deleteOne/deleteMany)
fn parse_delete_operation(args_str: &str, many: bool) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    let filter = args
        .first()
        .map(|s| parse_relaxed_json(s))
        .transpose()?
        .unwrap_or_default();

    if many {
        Ok(MongoOperation::DeleteMany { filter })
    } else {
        Ok(MongoOperation::DeleteOne { filter })
    }
}

/// Parse replaceOne operation arguments
// The `args.len() < 2` early-return guard ensures `[0]` and `[1]` are always in bounds.
#[allow(clippy::indexing_slicing)]
fn parse_replace_one_operation(args_str: &str) -> Result<MongoOperation, DbError> {
    let args = parse_arguments(args_str)?;

    if args.len() < 2 {
        return Err(DbError::query_failed(
            "replaceOne requires filter and replacement documents".to_string(),
        ));
    }

    let filter = parse_relaxed_json(&args[0])?;
    let replacement = parse_relaxed_json(&args[1])?;

    // Parse options (third argument)
    let upsert = args
        .get(2)
        .and_then(|s| parse_relaxed_json(s).ok())
        .and_then(|doc| doc.get_bool("upsert").ok())
        .unwrap_or(false);

    Ok(MongoOperation::ReplaceOne {
        filter,
        replacement,
        upsert,
    })
}

/// Parse comma-separated arguments, handling nested braces/brackets/strings
fn parse_arguments(args_str: &str) -> Result<Vec<String>, DbError> {
    let trimmed = args_str.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut args = Vec::new();
    let mut current = String::new();
    let mut depth = 0;
    let mut in_string = false;
    let mut escape_next = false;
    let mut string_char = '"';

    for ch in trimmed.chars() {
        if escape_next {
            current.push(ch);
            escape_next = false;
            continue;
        }

        if ch == '\\' && in_string {
            current.push(ch);
            escape_next = true;
            continue;
        }

        if (ch == '"' || ch == '\'') && !in_string {
            in_string = true;
            string_char = ch;
            current.push(ch);
            continue;
        }

        if ch == string_char && in_string {
            in_string = false;
            current.push(ch);
            continue;
        }

        if in_string {
            current.push(ch);
            continue;
        }

        match ch {
            '{' | '[' | '(' => {
                depth += 1;
                current.push(ch);
            }
            '}' | ']' | ')' => {
                depth -= 1;
                current.push(ch);
            }
            ',' if depth == 0 => {
                let arg = current.trim().to_string();
                if !arg.is_empty() {
                    args.push(arg);
                }
                current.clear();
            }
            _ => {
                current.push(ch);
            }
        }
    }

    let final_arg = current.trim().to_string();
    if !final_arg.is_empty() {
        args.push(final_arg);
    }

    Ok(args)
}

/// Parse relaxed JSON (MongoDB extended JSON / shell syntax)
fn parse_relaxed_json(input: &str) -> Result<Document, DbError> {
    json_to_bson_doc(&parse_relaxed_json_value(input)?)
}

/// Parse a relaxed JSON argument without requiring it to be a document, so
/// callers can accept either a document or an array.
fn parse_relaxed_json_value(input: &str) -> Result<serde_json::Value, DbError> {
    let trimmed = input.trim();

    // Try standard JSON first
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(trimmed) {
        return Ok(json);
    }

    // Try to fix common relaxed JSON patterns:
    // - Shell ObjectIds: ObjectId("...") -> {"$oid": "..."}
    // - Unquoted keys: {name: "value"} -> {"name": "value"}
    // - Single quotes: {'name': 'value'} -> {"name": "value"}
    let expanded = expand_object_id_calls(trimmed);
    let normalized = dbflux_core::normalize_relaxed_json(&expanded);

    serde_json::from_str(&normalized)
        .map_err(|e| DbError::query_failed(format!("Invalid JSON: {}", e)))
}

/// Rewrites shell `ObjectId("<hex>")` calls, outside string literals, as
/// extended JSON `{"$oid": "<hex>"}`. A call whose argument is not a single
/// quoted string is left as written, so it fails as invalid JSON.
fn expand_object_id_calls(input: &str) -> String {
    const CALL: &str = "ObjectId";

    let mut output = String::with_capacity(input.len());
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut index = 0;

    while let Some(character) = input[index..].chars().next() {
        if let Some(open) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == open {
                quote = None;
            }
        } else if character == '"' || character == '\'' {
            quote = Some(character);
        } else if input[index..].starts_with(CALL)
            && !output
                .chars()
                .next_back()
                .is_some_and(|previous| previous.is_alphanumeric() || previous == '_')
            && let Some((hex, consumed)) = object_id_call_argument(&input[index + CALL.len()..])
        {
            output.push_str(&format!("{{\"$oid\": \"{hex}\"}}"));
            index += CALL.len() + consumed;
            continue;
        }

        output.push(character);
        index += character.len_utf8();
    }

    output
}

/// Parses `("<hex>")` or `('<hex>')`, with optional spaces, at the start of
/// `rest`. Returns the hex digits and the bytes consumed.
fn object_id_call_argument(rest: &str) -> Option<(&str, usize)> {
    let after_paren = rest.trim_start().strip_prefix('(')?;
    let argument = after_paren.trim_start();
    let quote = argument
        .chars()
        .next()
        .filter(|c| *c == '"' || *c == '\'')?;
    let body = &argument[1..];
    let end = body.find(quote)?;
    let hex = &body[..end];
    // Anything but a well-formed ObjectId is left as written, so it fails as
    // invalid JSON instead of reaching a conversion error a caller may drop.
    if hex.len() != 24 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let after_quote = body[end + 1..].trim_start();
    let after_call = after_quote.strip_prefix(')')?;
    Some((hex, rest.len() - after_call.len()))
}

/// Parse JSON format (backward compatibility)
fn parse_json_format(input: &str) -> Result<MongoQuery, DbError> {
    let json: serde_json::Value = serde_json::from_str(&expand_object_id_calls(input))
        .map_err(|e| DbError::query_failed(format!("Invalid JSON: {}", e)))?;

    let obj = json
        .as_object()
        .ok_or_else(|| DbError::query_failed("Query must be a JSON object".to_string()))?;

    let database = obj
        .get("database")
        .and_then(|v| v.as_str())
        .map(String::from);

    let collection = obj
        .get("collection")
        .and_then(|v| v.as_str())
        .ok_or_else(|| DbError::query_failed("Missing 'collection' field".to_string()))?
        .to_string();

    // Determine operation type
    let operation = if obj.contains_key("aggregate") || obj.contains_key("pipeline") {
        let pipeline_val = obj
            .get("aggregate")
            .or_else(|| obj.get("pipeline"))
            .ok_or_else(|| DbError::query_failed("Missing pipeline for aggregate".to_string()))?;

        let pipeline = json_array_to_bson_docs(pipeline_val)?;
        MongoOperation::Aggregate { pipeline }
    } else if obj.contains_key("count") {
        let filter = obj
            .get("count")
            .and_then(|v| json_to_bson_doc(v).ok())
            .unwrap_or_default();
        MongoOperation::Count { filter }
    } else if obj.contains_key("replace") {
        let replace_obj = obj
            .get("replace")
            .and_then(|v| v.as_object())
            .ok_or_else(|| DbError::query_failed("replace must be an object".to_string()))?;

        let filter = replace_obj
            .get("filter")
            .ok_or_else(|| DbError::query_failed("replace.filter is required".to_string()))
            .and_then(json_to_bson_doc)?;

        let replacement = replace_obj
            .get("replacement")
            .ok_or_else(|| DbError::query_failed("replace.replacement is required".to_string()))
            .and_then(json_to_bson_doc)?;

        let upsert = replace_obj
            .get("upsert")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        MongoOperation::ReplaceOne {
            filter,
            replacement,
            upsert,
        }
    } else {
        // Default to find operation
        let filter = obj
            .get("filter")
            .and_then(|v| json_to_bson_doc(v).ok())
            .unwrap_or_default();

        let projection = obj.get("projection").and_then(|v| json_to_bson_doc(v).ok());

        let sort = obj.get("sort").and_then(|v| json_to_bson_doc(v).ok());
        let limit = obj.get("limit").and_then(|v| v.as_i64());
        let skip = obj.get("skip").and_then(|v| v.as_u64());

        MongoOperation::Find {
            filter,
            projection,
            sort,
            limit,
            skip,
        }
    };

    Ok(MongoQuery {
        database,
        collection: Some(collection),
        operation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::Bson;
    use mongodb::options::UpdateModifications;

    #[test]
    fn test_parse_find() {
        let query = parse_query(r#"db.users.find({"name": "John"})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::Find { .. }));
    }

    #[test]
    fn test_parse_find_empty() {
        let query = parse_query("db.users.find()").unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::Find { .. }));
    }

    #[test]
    fn test_parse_find_with_projection() {
        let query = parse_query(r#"db.users.find({"active": true}, {"name": 1})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(
            matches!(
                query.operation,
                MongoOperation::Find {
                    projection: Some(_),
                    ..
                }
            ),
            "Expected Find operation with projection, got: {:?}",
            query.operation
        );
    }

    #[test]
    fn test_parse_find_one() {
        let query = parse_query(r#"db.users.findOne({"_id": "123"})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(
            matches!(query.operation, MongoOperation::Find { limit: Some(1), .. }),
            "Expected Find operation with limit=1, got: {:?}",
            query.operation
        );
    }

    #[test]
    fn test_parse_aggregate() {
        let query =
            parse_query(r#"db.orders.aggregate([{"$match": {"status": "active"}}])"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("orders"));
        assert!(matches!(query.operation, MongoOperation::Aggregate { .. }));
    }

    #[test]
    fn test_parse_count() {
        let query = parse_query(r#"db.products.count({"active": true})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("products"));
        assert!(matches!(query.operation, MongoOperation::Count { .. }));
    }

    #[test]
    fn test_parse_count_documents() {
        let query = parse_query("db.products.countDocuments()").unwrap();
        assert_eq!(query.collection.as_deref(), Some("products"));
        assert!(matches!(query.operation, MongoOperation::Count { .. }));
    }

    #[test]
    fn test_parse_insert_one() {
        let query = parse_query(r#"db.users.insertOne({"name": "Alice", "age": 30})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::InsertOne { .. }));
    }

    #[test]
    fn test_parse_insert_many() {
        let query = parse_query(r#"db.users.insertMany([{"name": "A"}, {"name": "B"}])"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        if let MongoOperation::InsertMany { documents } = &query.operation {
            assert_eq!(documents.len(), 2);
        } else {
            panic!("Expected InsertMany operation, got: {:?}", query.operation);
        }
    }

    #[test]
    fn test_parse_update_one() {
        let query = parse_query(r#"db.users.updateOne({"_id": "123"}, {"$set": {"name": "Bob"}})"#)
            .unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::UpdateOne { .. }));
    }

    #[test]
    fn test_parse_update_many() {
        let query =
            parse_query(r#"db.users.updateMany({"active": false}, {"$set": {"archived": true}})"#)
                .unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::UpdateMany { .. }));
    }

    #[test]
    fn test_parse_update_one_keeps_document_form() {
        let query = parse_query(r#"db.users.updateOne({"_id": "123"}, {"$set": {"name": "Bob"}})"#)
            .unwrap();

        match query.operation {
            MongoOperation::UpdateOne {
                update: UpdateModifications::Document(update),
                ..
            } => assert_eq!(update, bson::doc! { "$set": { "name": "Bob" } }),
            other => panic!("expected UpdateOne with a document, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_update_many_accepts_pipeline() {
        let query = parse_query(
            r#"db.coll.updateMany(
                { url: { $regex: "^https://old\\.example\\.com/" } },
                [
                    { $set: { url: { $replaceAll: { input: "$url", find: "https://old.example.com/", replacement: "https://new.example.com/" } } } }
                ]
            )"#,
        )
        .unwrap();

        assert_eq!(query.collection.as_deref(), Some("coll"));
        match query.operation {
            MongoOperation::UpdateMany {
                filter,
                update: UpdateModifications::Pipeline(stages),
                upsert,
            } => {
                assert_eq!(
                    filter,
                    bson::doc! { "url": { "$regex": "^https://old\\.example\\.com/" } }
                );
                assert_eq!(
                    stages,
                    vec![bson::doc! { "$set": { "url": { "$replaceAll": {
                        "input": "$url",
                        "find": "https://old.example.com/",
                        "replacement": "https://new.example.com/",
                    } } } }]
                );
                assert!(!upsert);
            }
            other => panic!("expected UpdateMany with a pipeline, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_update_one_accepts_pipeline_with_upsert() {
        let query = parse_query(
            r#"db.users.updateOne({"_id": 1}, [{"$set": {"visits": {"$add": ["$visits", 1]}}}], {"upsert": true})"#,
        )
        .unwrap();

        match query.operation {
            MongoOperation::UpdateOne {
                update: UpdateModifications::Pipeline(stages),
                upsert,
                ..
            } => {
                assert_eq!(stages.len(), 1);
                assert!(upsert);
            }
            other => panic!("expected UpdateOne with a pipeline, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_update_many_rejects_empty_pipeline() {
        let Err(error) = parse_query(r#"db.users.updateMany({}, [])"#) else {
            panic!("an empty update pipeline must be rejected");
        };

        assert!(
            error
                .to_string()
                .contains("updateMany requires at least one stage in the update pipeline"),
            "unexpected error: {error}"
        );
    }

    const HEX_ID: &str = "0123456789abcdef01234567";

    fn hex_object_id() -> Bson {
        Bson::ObjectId(bson::oid::ObjectId::parse_str(HEX_ID).unwrap())
    }

    fn find_filter(query: &str) -> Document {
        match parse_query(query).unwrap().operation {
            MongoOperation::Find { filter, .. } => filter,
            other => panic!("expected Find, got {other:?}"),
        }
    }

    #[test]
    fn test_hex_string_under_id_is_an_object_id() {
        let filter = find_filter(&format!(r#"db.users.find({{"_id": "{HEX_ID}"}})"#));

        assert_eq!(filter.get("_id"), Some(&hex_object_id()));
    }

    #[test]
    fn test_hex_strings_in_id_operators_are_object_ids() {
        let filter = find_filter(&format!(
            r#"db.users.find({{"$or": [{{"_id": {{"$in": ["{HEX_ID}"]}}}}, {{"author._id": "{HEX_ID}"}}]}})"#
        ));

        let branches = filter.get_array("$or").unwrap();
        let first = branches[0].as_document().unwrap();
        assert_eq!(
            first.get_document("_id").unwrap().get_array("$in").unwrap(),
            &vec![hex_object_id()]
        );
        let second = branches[1].as_document().unwrap();
        assert_eq!(second.get("author._id"), Some(&hex_object_id()));
    }

    #[test]
    fn test_hex_string_outside_id_stays_a_string() {
        let filter = find_filter(&format!(r#"db.users.find({{"ref": "{HEX_ID}"}})"#));

        assert_eq!(filter.get("ref"), Some(&Bson::String(HEX_ID.to_string())));
    }

    #[test]
    fn test_inserted_hex_string_stays_a_string_except_id() {
        let query = parse_query(&format!(
            r#"db.users.insertOne({{"_id": "{HEX_ID}", "ref": "{HEX_ID}"}})"#
        ))
        .unwrap();

        match query.operation {
            MongoOperation::InsertOne { document } => {
                assert_eq!(document.get("_id"), Some(&hex_object_id()));
                assert_eq!(document.get("ref"), Some(&Bson::String(HEX_ID.to_string())));
            }
            other => panic!("expected InsertOne, got {other:?}"),
        }
    }

    #[test]
    fn test_unset_stage_keeps_a_hex_field_name() {
        let query = parse_query(&format!(
            r#"db.users.updateOne({{}}, [{{"$unset": "{HEX_ID}"}}])"#
        ))
        .unwrap();

        match query.operation {
            MongoOperation::UpdateOne {
                update: UpdateModifications::Pipeline(stages),
                ..
            } => assert_eq!(stages, vec![bson::doc! { "$unset": HEX_ID }]),
            other => panic!("expected UpdateOne with a pipeline, got {other:?}"),
        }
    }

    #[test]
    fn test_explicit_object_id_outside_id_is_an_object_id() {
        let extended = find_filter(&format!(
            r#"db.users.find({{"ref": {{"$oid": "{HEX_ID}"}}}})"#
        ));
        let shell = find_filter(&format!(r#"db.users.find({{ref: ObjectId("{HEX_ID}")}})"#));

        assert_eq!(extended.get("ref"), Some(&hex_object_id()));
        assert_eq!(shell.get("ref"), Some(&hex_object_id()));
    }

    #[test]
    fn test_hex_under_negated_id_operator_and_elem_match_is_object_id() {
        let filter = find_filter(&format!(
            r#"db.c.find({{_id: {{$not: {{$in: ["{HEX_ID}"]}}}}, items: {{$elemMatch: {{_id: "{HEX_ID}"}}}}}})"#
        ));

        let negated = filter
            .get_document("_id")
            .unwrap()
            .get_document("$not")
            .unwrap();
        assert_eq!(negated.get_array("$in").unwrap(), &vec![hex_object_id()]);
        let element = filter
            .get_document("items")
            .unwrap()
            .get_document("$elemMatch")
            .unwrap();
        assert_eq!(element.get("_id"), Some(&hex_object_id()));
    }

    #[test]
    fn test_object_id_call_in_aggregate_insert_many_and_json_format() {
        match parse_query(&format!(
            r#"db.c.aggregate([{{"$match": {{"owner": ObjectId("{HEX_ID}")}}}}])"#
        ))
        .unwrap()
        .operation
        {
            MongoOperation::Aggregate { pipeline } => assert_eq!(
                pipeline,
                vec![bson::doc! { "$match": { "owner": hex_object_id() } }]
            ),
            other => panic!("expected Aggregate, got {other:?}"),
        }

        match parse_query(&format!(
            r#"db.c.insertMany([{{"owner": ObjectId("{HEX_ID}")}}])"#
        ))
        .unwrap()
        .operation
        {
            MongoOperation::InsertMany { documents } => {
                assert_eq!(documents, vec![bson::doc! { "owner": hex_object_id() }])
            }
            other => panic!("expected InsertMany, got {other:?}"),
        }

        let filter = find_filter(&format!(
            r#"{{"collection": "c", "filter": {{"owner": ObjectId("{HEX_ID}")}}}}"#
        ));
        assert_eq!(filter.get("owner"), Some(&hex_object_id()));
    }

    /// The JSON-format fallback drops a filter it cannot convert, so a
    /// malformed ObjectId must fail as invalid JSON, never as an empty filter.
    #[test]
    fn test_object_id_call_with_a_wrong_length_fails_in_json_format() {
        let Err(error) = parse_query(r#"{"collection": "c", "filter": {"owner": ObjectId("aa")}}"#)
        else {
            panic!("a malformed ObjectId must not run as an empty filter");
        };

        assert!(
            error.to_string().contains("Invalid JSON"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_object_id_call_needs_a_word_boundary_and_hex() {
        assert!(parse_query(&format!(r#"db.c.find({{r: myObjectId("{HEX_ID}")}})"#)).is_err());
        assert!(parse_query(r#"db.c.find({r: ObjectId("zz")})"#).is_err());

        let mixed = format!(r#"{{ñ: 'é', r: ObjectId("{HEX_ID}"), z: "日"}}"#);
        for end in (0..=mixed.len()).filter(|end| mixed.is_char_boundary(*end)) {
            let _expanded = expand_object_id_calls(&mixed[..end]);
        }
    }

    #[test]
    fn test_object_id_call_inside_a_string_is_left_alone() {
        let filter = find_filter(&format!(
            r#"db.notes.find({{"text": "call ObjectId(\"{HEX_ID}\") here"}})"#
        ));

        assert_eq!(
            filter.get("text"),
            Some(&Bson::String(format!("call ObjectId(\"{HEX_ID}\") here")))
        );
    }

    #[test]
    fn test_parse_update_rejects_scalar_update() {
        let Err(error) = parse_query(r#"db.users.updateOne({}, 5)"#) else {
            panic!("a scalar update argument must be rejected");
        };

        assert!(
            error
                .to_string()
                .contains("updateOne requires an update document or pipeline"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_parse_replace_one() {
        let query = parse_query(
            r#"db.users.replaceOne({"_id": "123"}, {"_id": "123", "name": "New Name"})"#,
        )
        .unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::ReplaceOne { .. }));
    }

    #[test]
    fn test_parse_json_format_replace() {
        let query = parse_query(
            r#"{"collection": "users", "replace": {"filter": {"_id": "123"}, "replacement": {"name": "New"}}}"#,
        )
        .unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::ReplaceOne { .. }));
    }

    #[test]
    fn test_parse_delete_one() {
        let query = parse_query(r#"db.users.deleteOne({"_id": "123"})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::DeleteOne { .. }));
    }

    #[test]
    fn test_parse_delete_many() {
        let query = parse_query(r#"db.users.deleteMany({"archived": true})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::DeleteMany { .. }));
    }

    #[test]
    fn test_parse_drop() {
        let query = parse_query("db.temp_collection.drop()").unwrap();
        assert_eq!(query.collection.as_deref(), Some("temp_collection"));
        assert!(matches!(query.operation, MongoOperation::Drop));
    }

    #[test]
    fn test_parse_collection_with_dots() {
        let query = parse_query("db.system.users.find()").unwrap();
        assert_eq!(query.collection.as_deref(), Some("system.users"));
    }

    #[test]
    fn test_parse_relaxed_json_unquoted_keys() {
        let query = parse_query(r#"db.users.find({name: "John", active: true})"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
    }

    #[test]
    fn test_parse_json_format_backward_compat() {
        let query = parse_query(r#"{"collection": "users", "filter": {"name": "John"}}"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::Find { .. }));
    }

    #[test]
    fn test_parse_json_format_aggregate() {
        let query =
            parse_query(r#"{"collection": "orders", "aggregate": [{"$match": {}}]}"#).unwrap();
        assert_eq!(query.collection.as_deref(), Some("orders"));
        assert!(matches!(query.operation, MongoOperation::Aggregate { .. }));
    }

    #[test]
    fn test_unsupported_method() {
        let result = parse_query("db.users.unknownMethod()");
        assert!(result.is_err());
    }

    #[test]
    fn test_collection_method_without_collection() {
        let result = parse_query("db.find()");
        assert!(result.is_err());
    }

    // -- Database-level commands --

    #[test]
    fn test_parse_get_name() {
        let query = parse_query("db.getName()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::GetName));
    }

    #[test]
    fn test_parse_get_collection_names() {
        let query = parse_query("db.getCollectionNames()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(
            query.operation,
            MongoOperation::GetCollectionNames
        ));
    }

    #[test]
    fn test_parse_get_collection_infos() {
        let query = parse_query("db.getCollectionInfos()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(
            query.operation,
            MongoOperation::GetCollectionInfos
        ));
    }

    #[test]
    fn test_parse_db_stats() {
        let query = parse_query("db.stats()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::DbStats));
    }

    #[test]
    fn test_parse_server_status() {
        let query = parse_query("db.serverStatus()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::ServerStatus));
    }

    #[test]
    fn test_parse_create_collection() {
        let query = parse_query(r#"db.createCollection("newCol")"#).unwrap();
        assert!(query.collection.is_none());
        if let MongoOperation::CreateCollection { name } = &query.operation {
            assert_eq!(name, "newCol");
        } else {
            panic!("Expected CreateCollection, got: {:?}", query.operation);
        }
    }

    #[test]
    fn test_parse_drop_database() {
        let query = parse_query("db.dropDatabase()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::DropDatabase));
    }

    #[test]
    fn test_parse_run_command() {
        let query = parse_query(r#"db.runCommand({"ping": 1})"#).unwrap();
        assert!(query.collection.is_none());
        if let MongoOperation::RunCommand { command } = &query.operation {
            assert!(command.contains_key("ping"));
        } else {
            panic!("Expected RunCommand, got: {:?}", query.operation);
        }
    }

    #[test]
    fn test_parse_admin_command() {
        let query = parse_query(r#"db.adminCommand({"listDatabases": 1})"#).unwrap();
        assert!(query.collection.is_none());
        if let MongoOperation::AdminCommand { command } = &query.operation {
            assert!(command.contains_key("listDatabases"));
        } else {
            panic!("Expected AdminCommand, got: {:?}", query.operation);
        }
    }

    #[test]
    fn test_parse_version() {
        let query = parse_query("db.version()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::Version));
    }

    #[test]
    fn test_parse_host_info() {
        let query = parse_query("db.hostInfo()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::HostInfo));
    }

    #[test]
    fn test_parse_current_op() {
        let query = parse_query("db.currentOp()").unwrap();
        assert!(query.collection.is_none());
        assert!(matches!(query.operation, MongoOperation::CurrentOp));
    }

    #[test]
    fn test_parse_get_name_with_args_fails() {
        let result = parse_query(r#"db.getName("arg")"#);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_unsupported_db_method() {
        let result = parse_query("db.unknownDbMethod()");
        assert!(result.is_err());
    }

    #[test]
    fn test_db_level_validation_no_errors() {
        let errors = validate_query_positional("db.getName()");
        assert!(errors.is_empty());
    }

    #[test]
    fn test_db_level_validation_run_command() {
        let errors = validate_query_positional(r#"db.runCommand({"ping": 1})"#);
        assert!(errors.is_empty());
    }

    #[test]
    fn test_javascript_script_reports_unsupported_not_invalid_json() {
        let script = concat!(
            "const OLD_ID = \"abc\";\n",
            "for (const name of db.getCollectionNames()) {\n",
            "  print(name);\n",
            "}\n"
        );

        let message = match parse_query(script) {
            Ok(_) => panic!("a JS script must not parse as a single query"),
            Err(error) => error.to_string(),
        };

        assert_eq!(message, SCRIPT_UNSUPPORTED_MESSAGE);
    }

    #[test]
    fn test_javascript_script_diagnostic_points_at_first_statement() {
        let script = "let total = 0;\ndb.users.countDocuments({});\n";

        let errors = validate_query_positional(script);

        assert_eq!(errors.len(), 1, "expected exactly one diagnostic");
        assert_eq!(
            errors[0].offset, 0,
            "diagnostic should anchor at the script start"
        );
        assert_eq!(
            errors[0].len,
            "let total = 0;".len(),
            "diagnostic should underline the first statement only"
        );
        assert_eq!(errors[0].message, SCRIPT_UNSUPPORTED_MESSAGE);
    }

    #[test]
    fn test_malformed_json_still_reports_invalid_json() {
        let message = match parse_query(r#"{"collection": "users",}"#) {
            Ok(_) => panic!("a trailing comma is not valid JSON"),
            Err(error) => error.to_string(),
        };

        assert!(
            message.contains("Invalid JSON"),
            "genuine JSON breakage must keep its JSON message, got: {message}"
        );
    }

    #[test]
    fn test_identifiers_prefixed_with_a_keyword_are_not_scripts() {
        // The starter list carries its delimiters precisely so these do not
        // match; without that, each would be misreported as a script.
        for input in ["constant", "iffy", "forEach()", "classic", "variable"] {
            assert!(
                !looks_like_javascript(input),
                "{input} is not a script and must not be detected as one"
            );
        }

        // ...while the keywords themselves still are.
        for input in ["const x = 1;", "if (a) {}", "for (const a of b) {}"] {
            assert!(looks_like_javascript(input), "{input} is a script");
        }
    }

    #[test]
    fn test_script_starting_with_a_db_call_is_rejected_not_silently_truncated() {
        // Regression: the shell parser used to stop at the first matched `)`
        // and discard the rest, so this ran ONLY the users query, silently.
        let script = "db.users.find({});\ndb.orders.find({});\n";

        let message = match parse_query(script) {
            Ok(_) => panic!("two statements must not parse as one query"),
            Err(error) => error.to_string(),
        };

        assert_eq!(message, SCRIPT_UNSUPPORTED_MESSAGE);
    }

    #[test]
    fn test_trailing_semicolon_is_accepted() {
        // mongosh users paste trailing semicolons; rejecting trailing content
        // must not reject these.
        let query = parse_query("db.users.find({});").unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));

        let db_level = parse_query("db.getName();").unwrap();
        assert!(db_level.collection.is_none());

        let spaced = parse_query("db.users.find({}) ;  ").unwrap();
        assert_eq!(spaced.collection.as_deref(), Some("users"));
    }

    #[test]
    fn test_chained_method_is_named_not_reported_as_a_script() {
        // Before the trailing check this ran find({}) and dropped `.limit(5)`,
        // returning unlimited rows with no warning.
        let message = match parse_query("db.users.find({}).limit(5)") {
            Ok(_) => panic!("a chained call must not parse"),
            Err(error) => error.to_string(),
        };

        assert!(
            message.contains("'.limit()'"),
            "the message must name the chained method, got: {message}"
        );
        assert_ne!(message, SCRIPT_UNSUPPORTED_MESSAGE);
    }

    #[test]
    fn test_trailing_statement_diagnostic_is_positional() {
        let errors = validate_query_positional("db.users.find({});\ndb.orders.find({});");

        assert_eq!(errors.len(), 1, "expected exactly one diagnostic");
        assert_eq!(errors[0].message, SCRIPT_UNSUPPORTED_MESSAGE);
    }
}
