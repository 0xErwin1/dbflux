//! The driver config of an imported connection whose values were left out.

use dbflux_core::{DbConfig, DbDriver, FormFieldDef, FormFieldKind, FormValues};

/// Marks the text stand-ins, so they can be found in the built config.
const STAND_IN_MARKER: &str = "dbflux-import-empty";

/// A value of the shape the driver validates for an empty field: the form's
/// usual number for a numeric one, otherwise a marked placeholder. `full_url`
/// puts a user and a path in a URL, which some drivers require and others refuse.
fn stand_in(field: &FormFieldDef, full_url: bool) -> String {
    let numeric = [&field.default_value, &field.placeholder]
        .into_iter()
        .find(|text| text.parse::<u64>().is_ok());
    if let Some(number) = numeric {
        return number.clone();
    }
    if let Some((scheme, _)) = field.placeholder.split_once("://") {
        let scheme = if scheme == "http" { "https" } else { scheme };
        let host = format!("{STAND_IN_MARKER}.invalid:1");
        return if full_url {
            format!("{scheme}://{STAND_IN_MARKER}@{host}/{STAND_IN_MARKER}")
        } else {
            format!("{scheme}://{host}")
        };
    }
    match &field.kind {
        FormFieldKind::Number => "1".to_string(),
        FormFieldKind::Select { options } => options
            .iter()
            .map(|option| &option.value)
            .find(|value| **value == field.default_value)
            .or_else(|| options.first().map(|option| &option.value))
            .cloned()
            .unwrap_or_default(),
        _ => STAND_IN_MARKER.to_string(),
    }
}

/// Which of the `left_empty` fields one attempt fills, and how.
#[derive(Clone, Copy)]
struct StandIns {
    required_only: bool,
    include_secrets: bool,
    full_url: bool,
}

/// Attempts in order of preference. The required-only ones come last and serve
/// drivers whose optional fields exclude each other.
const STAND_IN_ATTEMPTS: [StandIns; 6] = {
    const fn attempt(required_only: bool, include_secrets: bool, full_url: bool) -> StandIns {
        StandIns {
            required_only,
            include_secrets,
            full_url,
        }
    }
    [
        attempt(false, false, false),
        attempt(false, false, true),
        attempt(false, true, false),
        attempt(true, false, false),
        attempt(true, false, true),
        attempt(true, true, false),
    ]
};

/// Builds the driver config of an imported connection.
///
/// A driver refuses a required field that is empty, but a connection whose
/// references were left out must still import. The config is then built with a
/// stand-in in each `left_empty` field and the marked stand-ins are blanked;
/// a number keeps the stand-in, which is the form's usual value. Secret fields
/// get one only if the build still fails, since a driver may refuse a secret
/// that was never there (a password over plain HTTP). A driver that refuses
/// every attempt gets the values stored as they are, so the connection is never
/// lost; the import empties them first.
pub fn build_imported_config(
    driver: &dyn DbDriver,
    values: &FormValues,
    left_empty: &[String],
) -> Result<DbConfig, String> {
    match driver.build_config(values) {
        Ok(config) => return Ok(config),
        Err(error) if left_empty.is_empty() => return Err(error.to_string()),
        Err(_) => {}
    }

    let Some(built) = config_with_stand_ins(driver, values, left_empty) else {
        return Ok(DbConfig::External {
            kind: driver.kind(),
            values: values.clone(),
        });
    };

    let mut json = serde_json::to_value(built).map_err(|e| e.to_string())?;
    blank_stand_ins(&mut json);
    serde_json::from_value(json).map_err(|e| e.to_string())
}

/// The first config the driver accepts, as the values are or with stand-ins.
pub fn config_with_stand_ins(
    driver: &dyn DbDriver,
    values: &FormValues,
    left_empty: &[String],
) -> Option<DbConfig> {
    driver.build_config(values).ok().or_else(|| {
        STAND_IN_ATTEMPTS.iter().find_map(|attempt| {
            driver
                .build_config(&with_stand_ins(driver, values, left_empty, *attempt))
                .ok()
        })
    })
}

fn with_stand_ins(
    driver: &dyn DbDriver,
    values: &FormValues,
    left_empty: &[String],
    attempt: StandIns,
) -> FormValues {
    let form = driver.form_definition();
    let mut filled = values.clone();

    for field in left_empty.iter().filter_map(|id| form.field(id)) {
        let secret = matches!(
            field.kind,
            FormFieldKind::Password | FormFieldKind::WriteOnly
        );
        let wanted = field.kind != FormFieldKind::Checkbox
            && (attempt.include_secrets || !secret)
            && (!attempt.required_only || field.required);
        if wanted && filled.get(&field.id).is_none_or(String::is_empty) {
            filled.insert(field.id.clone(), stand_in(field, attempt.full_url));
        }
    }

    filled
}

fn blank_stand_ins(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) if text.contains(STAND_IN_MARKER) => text.clear(),
        serde_json::Value::Array(items) => items.iter_mut().for_each(blank_stand_ins),
        serde_json::Value::Object(map) => map.values_mut().for_each(blank_stand_ins),
        _ => {}
    }
}
