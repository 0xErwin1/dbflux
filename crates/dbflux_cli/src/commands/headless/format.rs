//! Output format names accepted on the command line.

use std::path::Path;

use clap::ValueEnum;
use dbflux_export::{ExportFormat, available_formats};

use dbflux_core::QueryResultShape;

/// Formats `--format` accepts. Extensions of the export engine's formats
/// (`md`, `txt`, `bin`, `b64`) are accepted as aliases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum FormatName {
    /// Comma-separated values.
    Csv,
    /// Pretty-printed JSON.
    Json,
    /// JSON on one line.
    JsonCompact,
    /// A Markdown table.
    #[value(alias = "md")]
    Markdown,
    /// Plain text, for results that are text.
    #[value(alias = "txt")]
    Text,
    /// Raw bytes, for binary results.
    #[value(alias = "bin")]
    Binary,
    /// Hexadecimal dump, for binary results.
    Hex,
    /// Base64, for binary results.
    #[value(alias = "b64")]
    Base64,
}

impl FormatName {
    pub(super) fn export_format(self) -> ExportFormat {
        match self {
            Self::Csv => ExportFormat::Csv,
            Self::Json => ExportFormat::JsonPretty,
            Self::JsonCompact => ExportFormat::JsonCompact,
            Self::Markdown => ExportFormat::Markdown,
            Self::Text => ExportFormat::Text,
            Self::Binary => ExportFormat::Binary,
            Self::Hex => ExportFormat::Hex,
            Self::Base64 => ExportFormat::Base64,
        }
    }

    fn from_export_format(format: ExportFormat) -> Self {
        match format {
            ExportFormat::Csv => Self::Csv,
            ExportFormat::JsonPretty => Self::Json,
            ExportFormat::JsonCompact => Self::JsonCompact,
            ExportFormat::Markdown => Self::Markdown,
            ExportFormat::Text => Self::Text,
            ExportFormat::Binary => Self::Binary,
            ExportFormat::Hex => Self::Hex,
            ExportFormat::Base64 => Self::Base64,
        }
    }

    fn token(self) -> String {
        self.to_possible_value()
            .map(|value| value.get_name().to_string())
            .unwrap_or_default()
    }

    /// The format whose file extension `path` has, when there is one.
    pub(super) fn from_path(path: &Path) -> Option<ExportFormat> {
        let extension = path.extension()?.to_str()?.to_ascii_lowercase();
        Self::value_variants()
            .iter()
            .map(|name| name.export_format())
            .find(|format| format.extension() == extension)
    }
}

/// Every name `--format` accepts, for error messages.
pub(super) fn all_names() -> String {
    FormatName::value_variants()
        .iter()
        .map(|name| name.token())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Names of the formats `shape` can be exported in, for error messages.
pub(super) fn allowed_names(shape: &QueryResultShape) -> String {
    available_formats(shape)
        .iter()
        .map(|format| FormatName::from_export_format(*format).token())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Picks the format for one result. A requested format must be available for
/// the result's shape. Without a request, CSV is used when the shape allows
/// it (`text` is not valid for tabular results) and otherwise the shape's
/// first format.
pub(super) fn choose(
    shape: &QueryResultShape,
    requested: Option<ExportFormat>,
) -> Result<ExportFormat, String> {
    let allowed = available_formats(shape);
    match requested {
        Some(format) if allowed.contains(&format) => Ok(format),
        Some(format) => Err(format!(
            "format '{}' is not available for this result; allowed formats: {}",
            FormatName::from_export_format(format).token(),
            allowed_names(shape)
        )),
        None if allowed.contains(&ExportFormat::Csv) => Ok(ExportFormat::Csv),
        None => allowed
            .first()
            .copied()
            .ok_or_else(|| "no export format is available for this result".to_string()),
    }
}
