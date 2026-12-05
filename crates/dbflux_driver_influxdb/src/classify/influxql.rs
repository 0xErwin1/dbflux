use dbflux_core::ExecutionClassification;

use super::{INFLUXQL_RULES, Token, rate_both_readings, split_statements};

/// Rates InfluxQL by its most dangerous statement. `SELECT ... INTO` writes,
/// and text with a single `:` is Flux that was sniffed as InfluxQL (named
/// arguments), which is not a read.
pub(crate) fn classify_influxql(query: &str) -> ExecutionClassification {
    rate_both_readings(
        query,
        INFLUXQL_RULES,
        ExecutionClassification::Write,
        classify_tokens,
    )
}

fn classify_tokens(tokens: &[Token]) -> ExecutionClassification {
    let classification = split_statements(tokens)
        .into_iter()
        .map(classify_statement)
        .fold(
            ExecutionClassification::Metadata,
            ExecutionClassification::max,
        );

    if has_single_colon(tokens) {
        classification.max(ExecutionClassification::Write)
    } else {
        classification
    }
}

/// InfluxQL only has `::` (type casts); a lone `:` names a Flux argument.
fn has_single_colon(tokens: &[Token]) -> bool {
    tokens.iter().enumerate().any(|(index, token)| {
        let before = index
            .checked_sub(1)
            .and_then(|before| tokens.get(before))
            .is_some_and(|token| token.is_symbol(':'));
        let after = tokens
            .get(index + 1)
            .is_some_and(|token| token.is_symbol(':'));

        token.is_symbol(':') && !before && !after
    })
}

fn classify_statement(tokens: &[Token]) -> ExecutionClassification {
    let Some((first, rest)) = tokens.split_first() else {
        return ExecutionClassification::Metadata;
    };

    match first.word() {
        Some("show") => ExecutionClassification::Metadata,
        Some("select") if tokens.iter().any(|token| token.word() == Some("into")) => {
            ExecutionClassification::Write
        }
        Some("select") => ExecutionClassification::Read,
        // `EXPLAIN ANALYZE` executes the statement, so the statement decides.
        Some("explain") => {
            let statement = match rest.split_first() {
                Some((token, tail)) if token.word() == Some("analyze") => tail,
                _ => rest,
            };

            classify_statement(statement).max(ExecutionClassification::Metadata)
        }
        Some("delete" | "drop") => ExecutionClassification::Destructive,
        _ => ExecutionClassification::Write,
    }
}
