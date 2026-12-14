//! Conversions between the date picker's calendar dates and `chrono` dates.
//!
//! The date picker (gpui-component) speaks `jiff::civil::Date`, while the
//! rest of DBFlux computes time ranges with `chrono`.

use dbflux_core::chrono::{Datelike, NaiveDate};
use jiff::civil;

/// The `chrono` date for a picker date, or `None` when it is out of range.
pub fn to_naive_date(date: civil::Date) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt(
        i32::from(date.year()),
        u32::try_from(date.month()).ok()?,
        u32::try_from(date.day()).ok()?,
    )
}

/// The picker date for a `chrono` date, or `None` when it is out of range.
pub fn from_naive_date(date: NaiveDate) -> Option<civil::Date> {
    civil::Date::new(
        i16::try_from(date.year()).ok()?,
        i8::try_from(date.month()).ok()?,
        i8::try_from(date.day()).ok()?,
    )
    .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_a_date() {
        let naive = NaiveDate::from_ymd_opt(2026, 4, 24).unwrap();
        let picker = from_naive_date(naive).unwrap();

        assert_eq!(picker, civil::date(2026, 4, 24));
        assert_eq!(to_naive_date(picker), Some(naive));
    }

    #[test]
    fn rejects_years_outside_the_picker_range() {
        let naive = NaiveDate::from_ymd_opt(200_000, 1, 1).unwrap();

        assert_eq!(from_naive_date(naive), None);
    }
}
