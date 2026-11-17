//! Small shared helpers.

/// Humanize a duration in seconds for log lines and the UI: `30s`,
/// `23m45s`, `3h4m21s`. Second granularity; omits zero units (but keeps `0s`
/// for a sub-second value).
pub fn humanize_secs(secs: f64) -> String {
    let total = secs.max(0.0) as i64;
    let (h, m, s) = (total / 3600, (total % 3600) / 60, total % 60);
    let mut parts: Vec<String> = Vec::new();
    if h > 0 {
        parts.push(format!("{h}h"));
    }
    if m > 0 {
        parts.push(format!("{m}m"));
    }
    if s > 0 || parts.is_empty() {
        parts.push(format!("{s}s"));
    }
    parts.join("")
}
