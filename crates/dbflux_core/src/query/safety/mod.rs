use dbflux_policy::ExecutionClassification;

use crate::QueryLanguage;

use super::language_service::{LanguageService, classify_query_for_language_with_service};

pub(super) mod dangerous;
mod influx;
mod log_pipeline;

pub use influx::{
    FLUX_MODE, INFLUXQL_MODE, classify_influx_query, classify_influx_query_in_mode, is_flux_query,
    may_be_influxql,
};
pub use log_pipeline::classify_log_pipeline;

/// Lexical rules of one SQL dialect. Classification lexes the query once per
/// dialect and keeps the most restrictive result, so a keyword counts as code
/// when any supported dialect would read it as code. This closes gaps where
/// one dialect sees a string or comment that another dialect executes.
#[derive(Clone, Copy, Debug)]
struct LexRules {
    nested_block_comments: bool,
    dash_comment_requires_space: bool,
    hash_line_comments: bool,
    executable_comments: bool,
    backslash_escapes: bool,
    escape_string_prefix: bool,
    dollar_quotes: bool,
    bracket_identifiers: bool,
    /// Follow the server where other engines that share the dialect differ:
    /// PostgreSQL reads any non-ASCII character as part of a name or dollar
    /// tag and continues `E'...'` strings across lines; MySQL only starts a
    /// `--` comment before an ASCII space or control character.
    server_lexing: bool,
}

const POSTGRES_RULES: LexRules = LexRules {
    nested_block_comments: true,
    dash_comment_requires_space: false,
    hash_line_comments: false,
    executable_comments: false,
    backslash_escapes: false,
    escape_string_prefix: true,
    dollar_quotes: true,
    bracket_identifiers: false,
    server_lexing: false,
};

const MYSQL_RULES: LexRules = LexRules {
    nested_block_comments: false,
    dash_comment_requires_space: true,
    hash_line_comments: true,
    executable_comments: true,
    backslash_escapes: true,
    escape_string_prefix: false,
    dollar_quotes: false,
    bracket_identifiers: false,
    server_lexing: false,
};

const SQLITE_RULES: LexRules = LexRules {
    nested_block_comments: false,
    dash_comment_requires_space: false,
    hash_line_comments: false,
    executable_comments: false,
    backslash_escapes: false,
    escape_string_prefix: false,
    dollar_quotes: false,
    bracket_identifiers: true,
    server_lexing: false,
};

const TSQL_RULES: LexRules = LexRules {
    nested_block_comments: true,
    dash_comment_requires_space: false,
    hash_line_comments: false,
    executable_comments: false,
    backslash_escapes: false,
    escape_string_prefix: false,
    dollar_quotes: false,
    bracket_identifiers: true,
    server_lexing: false,
};

const POSTGRES_SERVER_RULES: LexRules = LexRules {
    server_lexing: true,
    ..POSTGRES_RULES
};

const MYSQL_SERVER_RULES: LexRules = LexRules {
    server_lexing: true,
    ..MYSQL_RULES
};

const DIALECT_RULES: [LexRules; 4] = [POSTGRES_RULES, MYSQL_RULES, SQLITE_RULES, TSQL_RULES];

/// Extra readings of the rating, which can only raise it.
const SERVER_RULES: [LexRules; 2] = [POSTGRES_SERVER_RULES, MYSQL_SERVER_RULES];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanState {
    Normal,
    LineComment,
    BlockComment {
        depth: usize,
    },
    Quoted {
        close: char,
        backslash_escapes: bool,
    },
    DollarQuoted {
        tag_start: usize,
        tag_len: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TokenKind {
    /// An unquoted word, uppercased.
    Word(String),
    /// A string literal or quoted identifier; its content is never code.
    Quoted,
    Symbol(char),
}

#[derive(Clone, Debug)]
struct Token {
    kind: TokenKind,
    /// The uppercased content of a quoted identifier (`"x"`, `` `x` ``, `[x]`).
    /// String literals and dollar-quoted bodies keep `None`.
    identifier_text: Option<String>,
}

impl Token {
    fn new(kind: TokenKind) -> Self {
        Self {
            kind,
            identifier_text: None,
        }
    }

    fn word(&self) -> Option<&str> {
        match &self.kind {
            TokenKind::Word(word) => Some(word),
            _ => None,
        }
    }

    /// The name this token spells: an unquoted word or a quoted identifier.
    fn name(&self) -> Option<&str> {
        match &self.kind {
            TokenKind::Word(word) => Some(word),
            TokenKind::Quoted => self.identifier_text.as_deref(),
            TokenKind::Symbol(_) => None,
        }
    }

    fn is_symbol(&self, symbol: char) -> bool {
        self.kind == TokenKind::Symbol(symbol)
    }
}

/// Classify a SQL query's execution impact for MCP/policy governance and for
/// editor auto-refresh.
///
/// This is a lexical heuristic, not a security boundary on its own. It finds
/// writes hidden in data-modifying CTEs, `EXPLAIN ANALYZE`, `INTO` clauses,
/// locking reads and multi-statement batches. Dynamic SQL (`DO`, `EXEC`,
/// `EXECUTE`, also when hidden in a T-SQL batch without `;`), a bare T-SQL
/// procedure call (a statement that starts with a name instead of a statement
/// keyword, such as `xp_cmdshell 'x'` or `master..xp_cmdshell 'x'`), `INSTALL`
/// / `LOAD`, and statements that write local files or run programs
/// (`COPY ... TO`, `COPY ... FROM PROGRAM`, `SELECT ... INTO OUTFILE|DUMPFILE`,
/// `EXPORT DATABASE`, `VACUUM INTO`) are `Admin`. A call to a known
/// side-effect function escalates any statement kind (`VALUES`,
/// `INSERT ... SELECT`, `UPDATE ... SET`, ...), also when the function name is
/// quoted: `SIDE_EFFECT_ADMIN_FUNCTIONS` (`dblink_exec`,
/// `pg_terminate_backend`, `lo_export`, `load_file`, `load_extension`,
/// `OPENROWSET`, `OPENQUERY`, `OPENDATASOURCE`, `query_to_xml`, ...), any
/// call through a PostgreSQL `U&"..."` name and any such name followed by
/// `UESCAPE` to `Admin`, and the
/// sequence functions `setval` / `nextval` to `Write`. It still cannot see side
/// effects of functions that are not on those lists, such as user-defined
/// functions or a function reached through a view. Enforcing read-only
/// execution at the database is tracked separately.
pub fn classify_sql_execution(sql: &str) -> ExecutionClassification {
    let rate = |sql: &str| {
        DIALECT_RULES
            .iter()
            .chain(&SERVER_RULES)
            .map(|rules| classify_with_rules(sql, rules))
            .fold(
                ExecutionClassification::Metadata,
                ExecutionClassification::max,
            )
    };

    // PostgreSQL and others end a line comment at a carriage return, MySQL and
    // others do not, so a statement counts when either reading shows it.
    match carriage_returns_as_newlines(sql) {
        Some(reading) => rate(sql).max(rate(&reading)),
        None => rate(sql),
    }
}

/// `sql` with its carriage returns read as line feeds, or `None` when that
/// changes nothing: a comment before `\r\n` ends at the line feed anyway.
pub(in crate::query) fn carriage_returns_as_newlines(sql: &str) -> Option<String> {
    let has_lone_return = sql
        .split('\r')
        .skip(1)
        .any(|after| !after.starts_with('\n'));

    has_lone_return.then(|| sql.replace('\r', "\n"))
}

/// Classify a query's execution impact for MCP/policy governance.
///
/// Pass the live connection's `Connection::language_service()` as `service`
/// whenever one is available, so driver-owned dialects (`InfluxQuery`, `Flux`,
/// `Custom(_)`, `MongoQuery`, and the CloudWatch/OpenSearch trio) are
/// classified by the driver instead of a conservative default. `None`
/// preserves the language-keyed fallback classification for those dialects —
/// for `MongoQuery` that fallback is the pre-existing core text heuristic
/// (`classify_mongo_query`). `Sql` and `RedisCommands` always apply the shared
/// core heuristic, which a `service` can only raise.
pub fn classify_query_for_governance(
    query_language: &QueryLanguage,
    query: &str,
    service: Option<&dyn LanguageService>,
) -> ExecutionClassification {
    classify_query_for_language_with_service(query_language, query, service)
}

pub fn is_safe_read_query(sql: &str) -> bool {
    let has_statement_in_every_dialect = DIALECT_RULES
        .iter()
        .all(|rules| !tokenize(sql, rules).is_empty());

    has_statement_in_every_dialect
        && matches!(
            classify_sql_execution(sql),
            ExecutionClassification::Read | ExecutionClassification::Metadata
        )
}

/// Whether `sql` holds a compound block: the `BEGIN ... END` body of a
/// procedure, function or trigger, an anonymous block, `BEGIN TRY` or
/// `BEGIN ATOMIC`. The statement splitter cuts such a block at its inner `;`,
/// so its pieces are not standalone statements.
///
/// A `BEGIN` that opens a transaction is not a block, nor one used as a
/// column name (MySQL allows `begin` unquoted). A block counts only when every
/// dialect sees it outside comments, strings and quoted bodies, so a
/// PostgreSQL `DO $$ BEGIN ... END $$` body is not one.
pub fn contains_compound_block(sql: &str) -> bool {
    DIALECT_RULES.iter().all(|rules| {
        let tokens = tokenize(sql, rules);
        tokens.iter().enumerate().any(|(index, token)| {
            let previous = index.checked_sub(1).and_then(|index| tokens.get(index));
            let next = tokens.get(index + 1);

            token.word() == Some("BEGIN")
                && !begin_opens_transaction(next)
                && !begin_is_identifier(previous, next)
        })
    })
}

/// Whether a `BEGIN` between `previous` and `next` is a column or table name:
/// qualified (`t.begin`), followed by a symbol (`begin,`, `begin = 1`), or
/// followed by a word that continues an expression or clause. Anything else
/// is taken as a block, which only makes the editor run the whole buffer.
fn begin_is_identifier(previous: Option<&Token>, next: Option<&Token>) -> bool {
    if previous.is_some_and(|token| token.is_symbol('.')) {
        return true;
    }

    match next {
        Some(Token {
            kind: TokenKind::Symbol(symbol),
            ..
        }) => *symbol != ';',
        Some(token) => matches!(
            token.word(),
            Some(
                "FROM"
                    | "AS"
                    | "WHERE"
                    | "AND"
                    | "OR"
                    | "IS"
                    | "IN"
                    | "LIKE"
                    | "BETWEEN"
                    | "ORDER"
                    | "GROUP"
                    | "HAVING"
                    | "LIMIT"
                    | "ON"
                    | "JOIN"
                    | "INTO"
                    | "UNION"
                    | "ASC"
                    | "DESC"
                    | "THEN"
                    | "ELSE"
                    | "END"
            )
        ),
        None => false,
    }
}

/// Whether a `BEGIN` followed by `next` opens a transaction (`BEGIN;`,
/// `BEGIN TRANSACTION`, `BEGIN ISOLATION LEVEL ...`, SQLite's
/// `BEGIN IMMEDIATE`) rather than a compound block.
fn begin_opens_transaction(next: Option<&Token>) -> bool {
    match next {
        None => true,
        Some(token) if token.is_symbol(';') => true,
        Some(token) => matches!(
            token.word(),
            Some(
                "TRANSACTION"
                    | "TRAN"
                    | "WORK"
                    | "ISOLATION"
                    | "READ"
                    | "DEFERRED"
                    | "IMMEDIATE"
                    | "EXCLUSIVE"
                    | "DISTRIBUTED"
            )
        ),
    }
}

fn classify_with_rules(sql: &str, rules: &LexRules) -> ExecutionClassification {
    let tokens = tokenize(sql, rules);

    let statements: Vec<&[Token]> = tokens
        .split(|token| token.is_symbol(';'))
        .filter(|statement| !statement.is_empty())
        .collect();

    let classification = statements
        .iter()
        .map(|statement| classify_statement(statement))
        .fold(
            ExecutionClassification::Metadata,
            ExecutionClassification::max,
        );

    if statements.len() > 1 {
        classification.max(ExecutionClassification::Write)
    } else {
        classification
    }
}

/// Functions whose call has an effect outside the result set: they reach other
/// servers, signal backends, change server configuration or touch server-side
/// files and large objects.
const SIDE_EFFECT_ADMIN_FUNCTIONS: &[&str] = &[
    "DBLINK_EXEC",
    "DBLINK",
    "DBLINK_CONNECT",
    "DBLINK_CONNECT_U",
    "DBLINK_SEND_QUERY",
    "PG_TERMINATE_BACKEND",
    "PG_CANCEL_BACKEND",
    "PG_RELOAD_CONF",
    "PG_READ_FILE",
    "PG_READ_BINARY_FILE",
    "PG_LS_DIR",
    "LO_IMPORT",
    "LO_EXPORT",
    "LO_UNLINK",
    "PG_FILE_WRITE",
    "LOAD_FILE",
    "LOAD_EXTENSION",
    "OPENROWSET",
    "OPENQUERY",
    "OPENDATASOURCE",
    // PostgreSQL XML mapping functions that run or expose SQL held in a string.
    "QUERY_TO_XML",
    "QUERY_TO_XMLSCHEMA",
    "QUERY_TO_XML_AND_XMLSCHEMA",
    "CURSOR_TO_XML",
    "CURSOR_TO_XMLSCHEMA",
    "TABLE_TO_XML",
    "TABLE_TO_XMLSCHEMA",
    "TABLE_TO_XML_AND_XMLSCHEMA",
    // Core and extension functions (tablefunc, xml2) that run SQL text.
    "TS_STAT",
    "TS_REWRITE",
    "CROSSTAB",
    "CROSSTAB2",
    "CROSSTAB3",
    "CROSSTAB4",
    "CROSSTABN",
    "CONNECTBY",
    "XPATH_TABLE",
];

/// Sequence functions that advance or reset server state.
const SIDE_EFFECT_WRITE_FUNCTIONS: &[&str] = &["SETVAL", "NEXTVAL"];

fn classify_statement(tokens: &[Token]) -> ExecutionClassification {
    let classification = classify_statement_head(tokens);

    if contains_dynamic_exec(tokens) {
        classification.max(ExecutionClassification::Admin)
    } else {
        classification
    }
}

/// `EXEC` / `EXECUTE` run dynamic SQL or a stored procedure, and T-SQL lets
/// them follow another statement without a `;`.
fn contains_dynamic_exec(tokens: &[Token]) -> bool {
    tokens.iter().enumerate().any(|(index, token)| {
        let previous = index
            .checked_sub(1)
            .and_then(|previous| tokens.get(previous));
        let is_lone_bracketed_name = previous.is_some_and(|previous| previous.is_symbol('['))
            && tokens
                .get(index + 1)
                .is_some_and(|next| next.is_symbol(']'));

        matches!(token.word(), Some("EXEC" | "EXECUTE"))
            && !previous.is_some_and(|previous| previous.is_symbol('.'))
            && !is_lone_bracketed_name
    })
}

fn classify_statement_head(tokens: &[Token]) -> ExecutionClassification {
    let Some((first, rest)) = skip_leading_symbols(tokens).split_first() else {
        return ExecutionClassification::Write;
    };

    // A head that is not an unquoted word is a quoted name (`[xp_cmdshell] 'x'`)
    // or a string: T-SQL runs a procedure by its bare name.
    let Some(keyword) = first.word() else {
        return ExecutionClassification::Admin.max(function_call_class(tokens));
    };

    let classification = match keyword {
        "EXPLAIN" | "DESC" | "DESCRIBE" => return classify_explain(rest),
        "SHOW" => return ExecutionClassification::Metadata,
        "SELECT" | "WITH" => classify_read_body(rest),
        "COPY" if copies_to_or_from_program(rest) || contains_word(rest, "TO") => {
            ExecutionClassification::Admin
        }
        "VACUUM" if contains_word(rest, "INTO") => ExecutionClassification::Admin,
        _ => classify_leading_keyword(keyword),
    };

    let classification = if deletes_rows(tokens) {
        classification.max(ExecutionClassification::Destructive)
    } else {
        classification
    };

    classification.max(function_call_class(tokens))
}

/// Whether `DELETE` appears as code anywhere in the statement, so a `MERGE`
/// action, or a T-SQL statement that follows another without `;`, counts too.
fn deletes_rows(tokens: &[Token]) -> bool {
    tokens.iter().enumerate().any(|(index, token)| {
        token.word() == Some("DELETE")
            && !is_used_as_name(tokens, index)
            && can_start_a_deletion(tokens, index)
    })
}

/// Whether the tokens around the `DELETE` at `index` leave room for a deletion.
/// No dialect runs one after `-`, `,` or `=`, or before `,`, `=` or a `)` that
/// does not close a `MERGE` action: there it is a column name, or a word of a
/// comment that this dialect reads as code.
fn can_start_a_deletion(tokens: &[Token], index: usize) -> bool {
    let previous = index
        .checked_sub(1)
        .and_then(|previous| tokens.get(previous));
    let next = tokens.get(index + 1);
    let is_any = |token: Option<&Token>, symbols: &[char]| {
        token.is_some_and(|token| symbols.iter().any(|symbol| token.is_symbol(*symbol)))
    };

    // T-SQL may accept `#` as a name, so only a `#` that opens the statement
    // is known to be a comment mark.
    let follows_opening_hash = index == 1 && is_any(previous, &['#']);
    let closes_without_merge =
        is_any(next, &[')']) && previous.and_then(Token::word) != Some("THEN");

    !(follows_opening_hash
        || closes_without_merge
        || is_any(previous, &['-', ',', '='])
        || is_any(next, &[',', '=']))
}

/// Whether the word at `index` is a name, not a keyword: qualified
/// (`t.delete`) or alone in brackets (`[delete]`).
fn is_used_as_name(tokens: &[Token], index: usize) -> bool {
    let previous = index
        .checked_sub(1)
        .and_then(|previous| tokens.get(previous));
    let qualifier = index
        .checked_sub(2)
        .and_then(|qualifier| tokens.get(qualifier));

    // `1.` is a numeric literal, so a word after it is not a qualified name.
    let is_qualified_name = previous.is_some_and(|previous| previous.is_symbol('.'))
        && qualifier.is_some_and(|qualifier| match &qualifier.kind {
            TokenKind::Word(word) => {
                !word.starts_with(|character: char| character.is_ascii_digit())
            }
            TokenKind::Quoted => true,
            TokenKind::Symbol(_) => false,
        });
    let is_lone_bracketed_name = previous.is_some_and(|previous| previous.is_symbol('['))
        && tokens
            .get(index + 1)
            .is_some_and(|next| next.is_symbol(']'));

    is_qualified_name || is_lone_bracketed_name
}

/// Whether `COPY` reads from or writes to a shell command (`FROM PROGRAM`).
fn copies_to_or_from_program(tokens: &[Token]) -> bool {
    tokens
        .windows(2)
        .any(|pair| matches!(pair, [from, program] if from.word() == Some("FROM") && program.word() == Some("PROGRAM")))
}

/// Whether the quoted name at `index` is a PostgreSQL `U&"..."` identifier that
/// opens a call or is followed by `UESCAPE`. The escape string has too many
/// spellings (`E'!'`, `'!'` continued on the next line) to find where it ends,
/// so any `UESCAPE` counts.
fn calls_unicode_escaped_name(tokens: &[Token], index: usize) -> bool {
    let is_quoted_name = tokens
        .get(index)
        .is_some_and(|token| token.identifier_text.is_some());
    let has_prefix = index >= 2
        && tokens.get(index - 2).and_then(Token::word) == Some("U")
        && tokens
            .get(index - 1)
            .is_some_and(|token| token.is_symbol('&'));
    let is_escaped_or_called = tokens
        .get(index + 1)
        .is_some_and(|token| token.word() == Some("UESCAPE") || token.is_symbol('('));

    is_quoted_name && has_prefix && is_escaped_or_called
}

/// The most restrictive class among the side-effect functions called anywhere
/// in a statement, quoted names included, or `Metadata` when it calls none.
/// A call through a `U&"..."` name, or any `U&"..."` name with `UESCAPE`, is
/// `Admin`: the escapes are not decoded, so the called function is unknown.
fn function_call_class(tokens: &[Token]) -> ExecutionClassification {
    let mut classification = ExecutionClassification::Metadata;
    let declared_names = cte_declaration_names(tokens);

    for (index, pair) in tokens.windows(2).enumerate() {
        if calls_unicode_escaped_name(tokens, index) {
            classification = classification.max(ExecutionClassification::Admin);
        }

        let [name, open] = pair else {
            continue;
        };

        if declared_names.contains(&index) {
            continue;
        }

        let Some(name) = name.name().filter(|_| open.is_symbol('(')) else {
            continue;
        };

        if SIDE_EFFECT_ADMIN_FUNCTIONS.contains(&name) {
            classification = classification.max(ExecutionClassification::Admin);
        } else if SIDE_EFFECT_WRITE_FUNCTIONS.contains(&name) {
            classification = classification.max(ExecutionClassification::Write);
        }
    }

    classification
}

/// Token indexes of the names a leading `WITH` clause declares, such as
/// `pg_read_file` in `WITH pg_read_file(value) AS (SELECT 1) ...`. A declared
/// name followed by a column list is a definition, not a function call. Stops
/// at the first declaration it cannot read, so an odd shape stays classified
/// as a call.
fn cte_declaration_names(tokens: &[Token]) -> Vec<usize> {
    let mut names = Vec::new();
    let mut index = tokens
        .iter()
        .position(|token| !matches!(token.kind, TokenKind::Symbol(_)))
        .unwrap_or(tokens.len());

    if tokens.get(index).and_then(Token::word) != Some("WITH") {
        return names;
    }

    index += 1;

    if tokens.get(index).and_then(Token::word) == Some("RECURSIVE") {
        index += 1;
    }

    loop {
        if tokens.get(index).and_then(Token::name).is_none() {
            return names;
        }

        let name_index = index;
        index += 1;

        if tokens.get(index).is_some_and(|token| token.is_symbol('(')) {
            let Some(close) = column_list_end(tokens, index) else {
                return names;
            };

            index = close + 1;
        }

        if tokens.get(index).and_then(Token::word) != Some("AS") {
            return names;
        }

        names.push(name_index);
        index += 1;

        if tokens.get(index).and_then(Token::word) == Some("NOT") {
            index += 1;
        }

        if tokens.get(index).and_then(Token::word) == Some("MATERIALIZED") {
            index += 1;
        }

        let Some(close) = matching_paren(tokens, index) else {
            return names;
        };

        index = close + 1;

        if tokens.get(index).is_some_and(|token| token.is_symbol(',')) {
            index += 1;
        } else {
            return names;
        }
    }
}

/// Index of the `)` closing a CTE column list that opens at `open`, when the
/// list holds only names and commas.
fn column_list_end(tokens: &[Token], open: usize) -> Option<usize> {
    let mut index = open + 1;

    loop {
        let token = tokens.get(index)?;

        if token.is_symbol(')') {
            return Some(index);
        }

        if !token.is_symbol(',') && token.name().is_none() {
            return None;
        }

        index += 1;
    }
}

/// Index of the `)` matching the `(` at `open`, or `None` when `open` is not
/// an opening parenthesis or it is never closed.
fn matching_paren(tokens: &[Token], open: usize) -> Option<usize> {
    if !tokens.get(open)?.is_symbol('(') {
        return None;
    }

    let mut depth = 0_usize;

    for (index, token) in tokens.iter().enumerate().skip(open) {
        if token.is_symbol('(') {
            depth += 1;
        } else if token.is_symbol(')') {
            depth -= 1;

            if depth == 0 {
                return Some(index);
            }
        }
    }

    None
}

/// Drops the symbols, such as opening parentheses, that precede a statement's
/// first word or quoted token.
fn skip_leading_symbols(tokens: &[Token]) -> &[Token] {
    let first_index = tokens
        .iter()
        .position(|token| !matches!(token.kind, TokenKind::Symbol(_)))
        .unwrap_or(tokens.len());

    tokens.get(first_index..).unwrap_or_default()
}

fn contains_word(tokens: &[Token], expected: &str) -> bool {
    tokens.iter().any(|token| token.word() == Some(expected))
}

fn classify_leading_keyword(keyword: &str) -> ExecutionClassification {
    match keyword {
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "REPLACE" => ExecutionClassification::Write,
        "TRUNCATE" | "DROP" | "ALTER" => ExecutionClassification::Destructive,
        "GRANT" | "REVOKE" | "CREATE" | "SET" | "SYSTEM" | "KILL" | "ATTACH" | "OPTIMIZE"
        | "BACKUP" | "RESTORE" | "UNDROP" | "MOVE" | "DO" | "EXEC" | "EXECUTE" | "EXPORT" => {
            ExecutionClassification::Admin
        }
        "DETACH" | "RENAME" | "EXCHANGE" => ExecutionClassification::Destructive,
        "INSTALL" | "LOAD" => ExecutionClassification::Admin,
        keyword if WRITE_STATEMENT_KEYWORDS.contains(&keyword) => ExecutionClassification::Write,
        // Not a statement keyword: a T-SQL bare procedure name such as
        // `xp_cmdshell 'x'` or `master..xp_cmdshell 'x'`.
        _ => ExecutionClassification::Admin,
    }
}

/// Statement keywords that are not rated above `Write`: transaction control,
/// session and maintenance statements, and procedural flow. A statement that
/// starts with any other word is read as a call to a bare procedure name.
const WRITE_STATEMENT_KEYWORDS: &[&str] = &[
    "ABORT",
    "ANALYSE",
    "ANALYZE",
    "BEGIN",
    "CALL",
    "CHECKPOINT",
    "CLOSE",
    "CLUSTER",
    "COMMENT",
    "COMMIT",
    "COPY",
    "DEALLOCATE",
    "DECLARE",
    "DELIMITER",
    "DISCARD",
    "END",
    "FETCH",
    "GO",
    "IF",
    "IMPORT",
    "LISTEN",
    "LOCK",
    "NOTIFY",
    "PRAGMA",
    "PREPARE",
    "PRINT",
    "RAISERROR",
    "REFRESH",
    "REINDEX",
    "RELEASE",
    "RESET",
    "RETURN",
    "ROLLBACK",
    "SAVEPOINT",
    "START",
    "TABLE",
    "UNLISTEN",
    "UPSERT",
    "USE",
    "VACUUM",
    "VALUES",
    "WAITFOR",
    "WHILE",
];

/// `EXPLAIN` only plans a statement, unless `ANALYZE` makes it execute the
/// statement, in which case the explained statement decides the class.
///
/// A quoted name in the parenthesized option list counts as `ANALYZE`, because
/// PostgreSQL accepts `EXPLAIN ("analyze") ...`.
fn classify_explain(tokens: &[Token]) -> ExecutionClassification {
    let (analyze, target) = explained_statement(tokens);

    if !analyze || target.is_empty() {
        return ExecutionClassification::Metadata;
    }

    // No dialect explains an EXPLAIN; refusing it also bounds the recursion to
    // one level, even when the nested EXPLAIN sits inside parentheses.
    let explains_an_explain = skip_leading_symbols(target)
        .first()
        .and_then(Token::word)
        .is_some_and(|word| matches!(word, "EXPLAIN" | "DESC" | "DESCRIBE"));

    if explains_an_explain {
        return ExecutionClassification::Write;
    }

    classify_statement(target)
}

/// Reads the options that follow `EXPLAIN`: whether they make it execute the
/// statement, and the statement itself.
fn explained_statement(tokens: &[Token]) -> (bool, &[Token]) {
    let mut analyze = false;
    let mut index = 0;

    if tokens.first().is_some_and(|token| token.is_symbol('(')) {
        let mut depth = 0usize;

        while let Some(token) = tokens.get(index) {
            index += 1;

            if token.is_symbol('(') {
                depth += 1;
            } else if token.is_symbol(')') {
                depth -= 1;

                if depth == 0 {
                    break;
                }
            } else if matches!(token.word(), Some("ANALYZE" | "ANALYSE"))
                || token.kind == TokenKind::Quoted
            {
                analyze = true;
            }
        }
    }

    while let Some(token) = tokens.get(index) {
        let is_option = match &token.kind {
            TokenKind::Word(word) => matches!(
                word.as_str(),
                "ANALYZE"
                    | "ANALYSE"
                    | "VERBOSE"
                    | "QUERY"
                    | "PLAN"
                    | "EXTENDED"
                    | "PARTITIONS"
                    | "FORMAT"
                    | "TREE"
                    | "JSON"
                    | "TRADITIONAL"
            ),
            TokenKind::Symbol('=') => true,
            _ => false,
        };

        if !is_option {
            break;
        }

        if matches!(token.word(), Some("ANALYZE" | "ANALYSE")) {
            analyze = true;
        }

        index += 1;
    }

    (analyze, tokens.get(index..).unwrap_or_default())
}

/// Classifies the body of a `SELECT` or `WITH` statement: a write keyword
/// anywhere (for example a data-modifying CTE), an `INTO` clause or a locking
/// clause makes it a write. An unquoted identifier spelled like a write
/// keyword is over-classified on purpose.
fn classify_read_body(tokens: &[Token]) -> ExecutionClassification {
    let mut classification = ExecutionClassification::Read;

    for (index, token) in tokens.iter().enumerate() {
        let Some(word) = token.word() else {
            continue;
        };

        let previous = index
            .checked_sub(1)
            .and_then(|previous| tokens.get(previous));
        let next = tokens.get(index + 1);

        if word == "OUTFILE" || word == "DUMPFILE" {
            let follows_into = previous.is_some_and(|previous| previous.word() == Some("INTO"));

            if follows_into {
                classification = classification.max(ExecutionClassification::Admin);
            }
        }

        if is_used_as_name(tokens, index) {
            continue;
        }

        let is_function_call = next.is_some_and(|next| next.is_symbol('('));

        let found = match word {
            "REPLACE" | "INSERT" | "TRUNCATE" if is_function_call => None,
            "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "REPLACE" | "UPSERT" | "COPY" | "CALL"
            | "LOCK" | "INTO" => Some(ExecutionClassification::Write),
            "DO" if next
                .and_then(Token::word)
                .is_some_and(|next| matches!(next, "NOTHING" | "UPDATE")) =>
            {
                None
            }
            "DO" | "EXEC" | "EXECUTE" | "EXPORT" => Some(ExecutionClassification::Admin),
            "TRUNCATE" | "DROP" | "ALTER" => Some(ExecutionClassification::Destructive),
            "CREATE" | "GRANT" | "REVOKE" => Some(ExecutionClassification::Admin),
            "FOR"
                if next
                    .and_then(Token::word)
                    .is_some_and(|next| matches!(next, "UPDATE" | "SHARE" | "NO" | "KEY")) =>
            {
                Some(ExecutionClassification::Write)
            }
            _ => None,
        };

        if let Some(found) = found {
            classification = classification.max(found);
        }
    }

    classification
}

fn is_identifier_char(character: char) -> bool {
    character.is_alphanumeric() || character == '_' || character == '$'
}

/// Length in chars of a dollar-quote tag (`$$` or `$tag$`) starting at `start`.
fn dollar_tag_len(chars: &[(usize, char)], start: usize, high_bytes: bool) -> Option<usize> {
    let is_high_byte = |character: char| high_bytes && !character.is_ascii();
    let mut index = start + 1;

    match chars.get(index).map(|&(_, character)| character) {
        Some('$') => return Some(2),
        Some(character)
            if character.is_alphabetic() || character == '_' || is_high_byte(character) => {}
        _ => return None,
    }

    while let Some(&(_, character)) = chars.get(index) {
        if character == '$' {
            return Some(index - start + 1);
        }

        if !(character.is_alphanumeric() || character == '_' || is_high_byte(character)) {
            return None;
        }

        index += 1;
    }

    None
}

fn push_identifier_char(tokens: &mut [Token], character: char) {
    if let Some(text) = tokens
        .last_mut()
        .and_then(|token| token.identifier_text.as_mut())
    {
        text.push(character.to_ascii_uppercase());
    }
}

/// Splits `sql` into words and symbols outside comments, string literals and
/// quoted identifiers, following one dialect's lexical rules.
fn tokenize(sql: &str, rules: &LexRules) -> Vec<Token> {
    scan(sql, rules).0
}

/// [`tokenize`], with the state the scan ended in.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn scan(sql: &str, rules: &LexRules) -> (Vec<Token>, ScanState) {
    let chars: Vec<(usize, char)> = sql.char_indices().collect();
    let char_at = |index: usize| chars.get(index).map(|&(_, character)| character);

    let mut tokens = Vec::new();
    let mut state = ScanState::Normal;
    let mut index = 0;
    // Set while only whitespace and `--` comments follow an `E'...'` literal;
    // true once a newline is among them, so a quote there continues it.
    let mut escape_string_gap: Option<bool> = None;

    while let Some(&(_, current)) = chars.get(index) {
        let next = char_at(index + 1);

        match state {
            ScanState::Normal => {
                let previous_is_identifier = index
                    .checked_sub(1)
                    .and_then(char_at)
                    .is_some_and(is_identifier_char);

                if current.is_whitespace() {
                    if current == '\n' {
                        escape_string_gap = escape_string_gap.map(|_| true);
                    }

                    index += 1;
                    continue;
                }

                if current == '-' && next == Some('-') {
                    let after = char_at(index + 2);
                    // Where a statement starts MySQL rejects anything else after
                    // `--`, so such a line stays a comment there.
                    let starts_statement = tokens
                        .last()
                        .is_none_or(|token: &Token| token.is_symbol(';'));
                    let starts_comment = !rules.dash_comment_requires_space
                        || after.is_none_or(|after| {
                            let ascii_only = rules.server_lexing && !starts_statement;

                            (after.is_whitespace() || after.is_control())
                                && (!ascii_only || after.is_ascii())
                        });

                    if starts_comment {
                        state = ScanState::LineComment;
                        index += 2;
                        continue;
                    }
                }

                if current == '#' && rules.hash_line_comments {
                    state = ScanState::LineComment;
                    index += 1;
                    continue;
                }

                let continues_escape_string = escape_string_gap.take() == Some(true);

                if current == '/' && next == Some('*') {
                    // MySQL executes the body of `/*! ... */` and MariaDB also that of
                    // `/*M! ... */`, so it is scanned as code.
                    let executable_prefix_len = match (char_at(index + 2), char_at(index + 3)) {
                        (Some('!'), _) => Some(3),
                        (Some('M' | 'm'), Some('!')) => Some(4),
                        _ => None,
                    };

                    if rules.executable_comments
                        && let Some(prefix_len) = executable_prefix_len
                    {
                        index += prefix_len;

                        while char_at(index).is_some_and(|character| character.is_ascii_digit()) {
                            index += 1;
                        }

                        continue;
                    }

                    state = ScanState::BlockComment { depth: 1 };
                    index += 2;
                    continue;
                }

                let close = match current {
                    '\'' | '"' | '`' => Some(current),
                    '[' if rules.bracket_identifiers => Some(']'),
                    _ => None,
                };

                if let Some(close) = close {
                    let prefixed_by_e = index
                        .checked_sub(1)
                        .and_then(char_at)
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(&'e'))
                        && !index
                            .checked_sub(2)
                            .and_then(char_at)
                            .is_some_and(is_identifier_char);

                    let escape_prefixed = current == '\''
                        && rules.escape_string_prefix
                        && (prefixed_by_e || (rules.server_lexing && continues_escape_string));

                    let backslash_escapes = matches!(current, '\'' | '"')
                        && (rules.backslash_escapes || escape_prefixed);

                    let mut token = Token::new(TokenKind::Quoted);

                    if current != '\'' {
                        token.identifier_text = Some(String::new());
                    }

                    tokens.push(token);
                    state = ScanState::Quoted {
                        close,
                        backslash_escapes,
                    };
                    index += 1;
                    continue;
                }

                if current == '$'
                    && rules.dollar_quotes
                    && !previous_is_identifier
                    && !(rules.server_lexing
                        && index
                            .checked_sub(1)
                            .and_then(char_at)
                            .is_some_and(|previous| !previous.is_ascii()))
                    && let Some(tag_len) = dollar_tag_len(&chars, index, rules.server_lexing)
                {
                    tokens.push(Token::new(TokenKind::Quoted));
                    state = ScanState::DollarQuoted {
                        tag_start: index,
                        tag_len,
                    };
                    index += tag_len;
                    continue;
                }

                let starts_word = current.is_alphanumeric()
                    || current == '_'
                    || (current == '$' && !rules.dollar_quotes);

                if starts_word {
                    let mut word = String::new();

                    while let Some(character) = char_at(index).filter(|&c| is_identifier_char(c)) {
                        word.push(character.to_ascii_uppercase());
                        index += 1;
                    }

                    tokens.push(Token::new(TokenKind::Word(word)));
                    continue;
                }

                tokens.push(Token::new(TokenKind::Symbol(current)));
                index += 1;
            }

            ScanState::LineComment => {
                if current == '\n' {
                    escape_string_gap = escape_string_gap.map(|_| true);
                    state = ScanState::Normal;
                }

                index += 1;
            }

            ScanState::BlockComment { depth } => {
                if current == '*' && next == Some('/') {
                    state = if depth == 1 {
                        ScanState::Normal
                    } else {
                        ScanState::BlockComment { depth: depth - 1 }
                    };
                    index += 2;
                } else if rules.nested_block_comments && current == '/' && next == Some('*') {
                    state = ScanState::BlockComment { depth: depth + 1 };
                    index += 2;
                } else {
                    index += 1;
                }
            }

            ScanState::Quoted {
                close,
                backslash_escapes,
            } => {
                if backslash_escapes && current == '\\' {
                    index += 2;
                    continue;
                }

                if current == close {
                    if next == Some(close) {
                        push_identifier_char(&mut tokens, close);
                        index += 2;
                        continue;
                    }

                    if rules.escape_string_prefix && backslash_escapes && close == '\'' {
                        escape_string_gap = Some(false);
                    }

                    state = ScanState::Normal;
                } else {
                    push_identifier_char(&mut tokens, current);
                }

                index += 1;
            }

            ScanState::DollarQuoted { tag_start, tag_len } => {
                let closes =
                    (0..tag_len).all(|step| char_at(index + step) == char_at(tag_start + step));

                if closes {
                    state = ScanState::Normal;
                    index += tag_len;
                } else {
                    index += 1;
                }
            }
        }
    }

    (tokens, state)
}

#[cfg(test)]
mod tests;
