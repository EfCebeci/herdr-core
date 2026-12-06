//! Agent-neutral scheduled runs with optional preflight readiness probes.
//! Pure decision logic and validation live here; persistence is in `store`
//! and daemon execution is in `runner`.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use time::{Date, OffsetDateTime, Time};

pub mod runner;
pub mod store;
#[cfg(test)]
mod tests;

fn default_enabled() -> bool {
    true
}

fn default_max_late_minutes() -> u32 {
    5
}

fn default_timeout_secs() -> u64 {
    60
}

fn default_probe_timeout_ms() -> u64 {
    5_000
}

/// Optional command checked before firing a scheduled run.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct ProbeConfig {
    /// Shell line run before firing; must print one JSON object and exit 0.
    pub command: String,
    /// Timeout for the probe command in milliseconds (default 5000).
    #[serde(default = "default_probe_timeout_ms")]
    pub timeout_ms: u64,
    /// Skip if `secondary_used_percent` is at or above this limit (`0..=100`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_secondary_percent: Option<f64>,
    /// Maximum observation age in seconds when `resets_at_epoch` is omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_secs: Option<u64>,
}

/// One recurring daily UTC schedule targeting a template.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct Schedule {
    pub id: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Target UTC clock time (`HH:MM`).
    pub daily_at_utc: String,
    /// Minutes before `daily_at_utc` when the run should fire (`0..=1439`).
    #[serde(default)]
    pub lead_minutes: u32,
    /// Minutes after the scheduled fire time still accepted (`0..=720`).
    #[serde(default = "default_max_late_minutes")]
    pub max_late_minutes: u32,
    /// Template name to run in isolation when triggered.
    pub template: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe: Option<ProbeConfig>,
    /// Timeout in seconds for the fired isolated run (default 60).
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    /// Monotonic revision incremented on create/replace to reject stale in-flight runs.
    #[serde(default)]
    pub revision: u64,
}

/// Vendor-neutral JSON output expected from a preflight probe command.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct ProbeReading {
    /// `"ok"` when readable; any other value fails closed (`unknown_state`).
    pub status: String,
    /// Unix epoch seconds when the underlying source measurement was observed.
    #[serde(default)]
    pub observed_at_epoch: Option<u64>,
    /// Whether the primary window is currently active.
    #[serde(default)]
    pub window_active: Option<bool>,
    /// Unix epoch seconds when the primary window resets (if known).
    #[serde(default)]
    pub resets_at_epoch: Option<u64>,
    /// Secondary quota percentage used (`0..=100`), if applicable.
    #[serde(default)]
    pub secondary_used_percent: Option<f64>,
    /// Unix epoch seconds when the secondary limit resets (if known).
    #[serde(default)]
    pub secondary_resets_at_epoch: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ProbeOutcome {
    NotConfigured,
    Reading(ProbeReading),
    Error(String),
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SkipReason {
    Disabled,
    MissedWindow,
    AlreadyAttempted,
    UnknownState,
    AlreadyActive,
    SecondaryLimitReached,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Decision {
    Wait { next_fire_epoch: u64, target_window_key: String },
    Fire { target_window_key: String, fire_epoch: u64 },
    Skip { target_window_key: String, reason: SkipReason, detail: String },
}

/// Persistent audit entry for one schedule evaluation/execution attempt.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct RunRecord {
    pub schedule_id: String,
    pub target_window_key: String,
    pub decided_at_epoch: u64,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowCandidate {
    pub target_window_key: String,
    pub target_epoch: u64,
    pub fire_epoch: u64,
    pub expire_epoch: u64,
}

/// Parse `"HH:MM"` into `(hour, minute)`.
pub fn parse_hh_mm(spec: &str) -> Result<(u8, u8), String> {
    let (h, m) = spec.split_once(':').ok_or_else(|| format!("daily_at_utc {spec:?}: expected HH:MM"))?;
    if h.len() != 2 || m.len() != 2 || !h.bytes().all(|b| b.is_ascii_digit()) || !m.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("daily_at_utc {spec:?}: expected two-digit HH:MM"));
    }
    let hour: u8 = h.parse().map_err(|_| format!("invalid hour in {spec:?}"))?;
    let minute: u8 = m.parse().map_err(|_| format!("invalid minute in {spec:?}"))?;
    if hour > 23 || minute > 59 {
        return Err(format!("daily_at_utc {spec:?}: out of 00:00..23:59 range"));
    }
    Ok((hour, minute))
}

/// Validate a schedule definition before persisting or evaluating it.
pub fn validate_schedule(s: &Schedule) -> Result<(), String> {
    if s.id.is_empty() || s.id.len() > 64 || !s.id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!("invalid schedule id {:?}: use 1..=64 ASCII letters, digits, '-' or '_'", s.id));
    }
    parse_hh_mm(&s.daily_at_utc)?;
    if s.lead_minutes > 1439 {
        return Err(format!("lead_minutes {} must be <= 1439", s.lead_minutes));
    }
    if s.max_late_minutes > 720 {
        return Err(format!("max_late_minutes {} must be <= 720", s.max_late_minutes));
    }
    if !crate::templates::valid_name(&s.template) {
        return Err(format!("invalid template name {:?}", s.template));
    }
    if !(1..=600).contains(&s.timeout_secs) {
        return Err(format!("timeout_secs {} must be in 1..=600", s.timeout_secs));
    }
    if let Some(p) = &s.probe {
        if p.command.trim().is_empty() {
            return Err("probe.command must not be empty".into());
        }
        if !(100..=60_000).contains(&p.timeout_ms) {
            return Err(format!("probe.timeout_ms {} must be in 100..=60000", p.timeout_ms));
        }
        if let Some(pct) = p.max_secondary_percent
            && (!pct.is_finite() || !(0.0..=100.0).contains(&pct))
        {
            return Err(format!("probe.max_secondary_percent {pct} must be in 0..=100"));
        }
    }
    Ok(())
}

fn candidate_for_date(date: Date, hour: u8, minute: u8, s: &Schedule) -> Result<WindowCandidate, String> {
    let time = Time::from_hms(hour, minute, 0).map_err(|e| e.to_string())?;
    let target_dt = OffsetDateTime::new_utc(date, time);
    let target_epoch = u64::try_from(target_dt.unix_timestamp()).map_err(|_| "negative target epoch".to_string())?;
    let lead_secs = u64::from(s.lead_minutes) * 60;
    let late_secs = u64::from(s.max_late_minutes) * 60;
    let fire_epoch = target_epoch.saturating_sub(lead_secs);
    let expire_epoch = fire_epoch.saturating_add(late_secs);
    let target_window_key =
        format!("{:04}-{:02}-{:02}T{:02}:{:02}Z", date.year(), u8::from(date.month()), date.day(), hour, minute);
    Ok(WindowCandidate { target_window_key, target_epoch, fire_epoch, expire_epoch })
}

/// Produce up to 4 UTC candidate windows around `now_epoch` (yesterday through +2 days),
/// skipping neighbor dates outside the valid Unix epoch / calendar range.
pub fn candidate_windows(s: &Schedule, now_epoch: u64) -> Result<Vec<WindowCandidate>, String> {
    let (hour, minute) = parse_hh_mm(&s.daily_at_utc)?;
    let now_ts = i64::try_from(now_epoch).map_err(|_| "now_epoch overflow".to_string())?;
    let today = OffsetDateTime::from_unix_timestamp(now_ts).map_err(|e| e.to_string())?.date();
    let mut out = Vec::with_capacity(4);
    for offset in [-1i64, 0, 1, 2] {
        let Some(day) = today.checked_add(time::Duration::days(offset)) else { continue };
        if let Ok(cand) = candidate_for_date(day, hour, minute, s) {
            out.push(cand);
        }
    }
    if out.is_empty() {
        return Err("no valid schedule window for timestamp".into());
    }
    Ok(out)
}

/// Earliest future `fire_epoch` across all enabled schedules after `now_epoch`.
pub fn next_wake_epoch(schedules: &[Schedule], now_epoch: u64) -> Option<u64> {
    schedules
        .iter()
        .filter(|s| s.enabled)
        .filter_map(|s| select_candidate(s, now_epoch).ok()?.1.map(|c| c.fire_epoch))
        .min()
}

/// Returns `(latest_due, next_future)` so sleep wakeups only evaluate the most recent due window.
pub fn select_candidate(
    s: &Schedule,
    now_epoch: u64,
) -> Result<(Option<WindowCandidate>, Option<WindowCandidate>), String> {
    let cands = candidate_windows(s, now_epoch)?;
    let latest_due = cands.iter().filter(|c| c.fire_epoch <= now_epoch).max_by_key(|c| c.fire_epoch).cloned();
    let next_future = cands.iter().filter(|c| c.fire_epoch > now_epoch).min_by_key(|c| c.fire_epoch).cloned();
    Ok((latest_due, next_future))
}

fn skip(cand: &WindowCandidate, reason: SkipReason, detail: impl Into<String>) -> Decision {
    Decision::Skip { target_window_key: cand.target_window_key.clone(), reason, detail: detail.into() }
}

/// Pure fail-closed evaluation of one schedule against the current epoch,
/// persisted attempt state, and preflight probe outcome.
pub fn evaluate(
    s: &Schedule,
    now_epoch: u64,
    already_attempted: bool,
    probe: &ProbeOutcome,
) -> Result<Decision, String> {
    validate_schedule(s)?;
    let (latest_due, next_future) = select_candidate(s, now_epoch)?;
    if !s.enabled {
        let key = latest_due
            .as_ref()
            .or(next_future.as_ref())
            .map_or_else(|| "disabled".into(), |c| c.target_window_key.clone());
        return Ok(Decision::Skip {
            target_window_key: key,
            reason: SkipReason::Disabled,
            detail: "schedule is disabled".into(),
        });
    }
    let Some(cand) = latest_due else {
        let next = next_future.ok_or_else(|| "no future schedule window".to_string())?;
        return Ok(Decision::Wait { next_fire_epoch: next.fire_epoch, target_window_key: next.target_window_key });
    };
    const MISS_ROLLOVER_SECS: u64 = 12 * 3600;
    if now_epoch > cand.expire_epoch.saturating_add(MISS_ROLLOVER_SECS)
        && let Some(next) = next_future
    {
        return Ok(Decision::Wait { next_fire_epoch: next.fire_epoch, target_window_key: next.target_window_key });
    }
    if already_attempted {
        return Ok(skip(&cand, SkipReason::AlreadyAttempted, "already attempted for this window"));
    }
    if now_epoch > cand.expire_epoch {
        return Ok(skip(
            &cand,
            SkipReason::MissedWindow,
            format!("past fire window by {}s (max_late {}m)", now_epoch - cand.expire_epoch, s.max_late_minutes),
        ));
    }
    let Some(probe_cfg) = &s.probe else {
        return Ok(Decision::Fire { target_window_key: cand.target_window_key, fire_epoch: cand.fire_epoch });
    };
    let reading = match probe {
        ProbeOutcome::NotConfigured => {
            return Ok(skip(&cand, SkipReason::UnknownState, "probe required but missing"));
        }
        ProbeOutcome::Error(err) => {
            return Ok(skip(&cand, SkipReason::UnknownState, err.clone()));
        }
        ProbeOutcome::Reading(r) => r,
    };
    if reading.status != "ok" {
        return Ok(skip(&cand, SkipReason::UnknownState, format!("probe status {:?}", reading.status)));
    }
    let check_age = || -> Result<(), &'static str> {
        if let Some(max_age) = probe_cfg.max_age_secs {
            let valid = reading.observed_at_epoch.is_some_and(|obs| obs <= now_epoch && now_epoch - obs <= max_age);
            if !valid {
                return Err("probe observation is missing, stale, or in the future");
            }
        }
        Ok(())
    };
    match reading.window_active {
        Some(true) => {
            if reading.resets_at_epoch.is_some_and(|reset| reset <= now_epoch) {
                // Previous window already expired; safe to start a fresh one.
            } else {
                if reading.resets_at_epoch.is_none()
                    && let Err(msg) = check_age()
                {
                    return Ok(skip(&cand, SkipReason::UnknownState, msg));
                }
                return Ok(skip(&cand, SkipReason::AlreadyActive, "window is already active"));
            }
        }
        Some(false) => {
            if reading.resets_at_epoch.is_none()
                && let Err(msg) = check_age()
            {
                return Ok(skip(&cand, SkipReason::UnknownState, msg));
            }
        }
        None => {
            return Ok(skip(&cand, SkipReason::UnknownState, "probe omitted window_active"));
        }
    }
    if let Some(limit) = probe_cfg.max_secondary_percent {
        let secondary_expired = reading.secondary_resets_at_epoch.is_some_and(|reset| reset <= now_epoch);
        if !secondary_expired {
            match reading.secondary_used_percent {
                Some(pct) if pct.is_finite() && (0.0..=100.0).contains(&pct) => {
                    if pct >= limit {
                        return Ok(skip(
                            &cand,
                            SkipReason::SecondaryLimitReached,
                            format!("secondary usage {pct:.1}% >= {limit:.1}%"),
                        ));
                    }
                }
                _ => {
                    return Ok(skip(&cand, SkipReason::UnknownState, "missing or invalid secondary_used_percent"));
                }
            }
        }
    }
    Ok(Decision::Fire { target_window_key: cand.target_window_key, fire_epoch: cand.fire_epoch })
}
