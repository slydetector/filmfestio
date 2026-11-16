//! Calendar logic for seed planning, per docs/04 Phase 1 (seed strategy).
//!
//! Pure and date-injected: production passes today's UTC date; tests pass a
//! fixed one. No clock reads here — the module is fully unit-testable.

use jiff::Span;
use jiff::civil::Date;

/// Planning window in days (docs/04, seed strategy).
pub const DAYS_BACK: i64 = 84;

/// Candidate download dates: one per day from `today` back through
/// `today - DAYS_BACK`, newest first (85 candidates, newest first).
///
/// The first candidate with a file in the seed cache is the winner; a
/// "not found" response advances to the next day.
pub fn plan_dates(requested: Option<Date>, today: Date) -> Vec<Date> {
    let newest = requested.unwrap_or(today);
    (0..=DAYS_BACK)
        .map(|back| newest - Span::new().days(back))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(y: i16, m: i8, d: i8) -> Date {
        Date::new(y, m, d).unwrap()
    }

    #[test]
    fn plans_85_days_newest_first() {
        let today = date(2026, 11, 16);
        let plan = plan_dates(None, today);
        assert_eq!(plan.len(), 85);
        assert_eq!(plan[0], today);
        assert_eq!(plan[1], date(2026, 11, 15));
        assert_eq!(plan[84], date(2026, 8, 24)); // today - 84 days
    }

    #[test]
    fn respects_requested_date() {
        let requested = date(2026, 6, 1);
        let plan = plan_dates(Some(requested), date(2026, 11, 16));
        assert_eq!(plan[0], requested);
        assert_eq!(plan[1], date(2026, 5, 31));
        assert_eq!(plan.len(), 85);
    }
}
