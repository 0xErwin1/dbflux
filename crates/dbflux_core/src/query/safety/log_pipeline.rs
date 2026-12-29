use dbflux_policy::ExecutionClassification;

/// The commands a Logs Insights or PPL query can start with. None of them
/// starts a SQL statement.
const PIPELINE_COMMANDS: &[&str] = &[
    "anomaly",
    "dedup",
    "diff",
    "display",
    "fields",
    "filter",
    "filterindex",
    "head",
    "limit",
    "parse",
    "pattern",
    "search",
    "sort",
    "source",
    "stats",
    "unmask",
    "unnest",
    "where",
];

/// Rates a log pipeline query (Logs Insights or PPL), which can only read.
///
/// `None` when the text does not start with a pipeline command, so SQL typed
/// into the same editor is left to the SQL rules.
pub fn classify_log_pipeline(query: &str) -> Option<ExecutionClassification> {
    let code = query
        .lines()
        .map(str::trim_start)
        .find(|line| !line.is_empty() && !line.starts_with('#'))?;

    let mut command = code.split_whitespace().next()?.to_ascii_lowercase();
    // PPL writes its source as `source=name`.
    if command.starts_with("source=") {
        command.truncate("source".len());
    }

    PIPELINE_COMMANDS
        .contains(&command.as_str())
        .then_some(ExecutionClassification::Read)
}
