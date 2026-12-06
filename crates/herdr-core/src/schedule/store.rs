//! Atomic persistence for schedules, active dedup markers, and bounded run history.

use super::{RunRecord, Schedule};
use crate::paths::{read_state, write_atomic};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};

const MAX_RUNS: usize = 500;
const DEDUP_RETENTION_SECS: u64 = 12 * 3600;

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct ScheduleStore {
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    #[serde(default)]
    pub next_revision: u64,
}

/// Durable dedup marker kept separately from display history (`MAX_RUNS`),
/// pruned only after the target window has passed its rollover horizon.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AttemptMarker {
    pub schedule_id: String,
    pub target_window_key: String,
    pub expire_epoch: u64,
    pub decided_at_epoch: u64,
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct RunStore {
    #[serde(default)]
    pub runs: Vec<RunRecord>,
    #[serde(default)]
    pub attempts: Vec<AttemptMarker>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClaimOutcome {
    Claimed,
    AlreadyAttempted,
    StaleSchedule(&'static str),
}

pub fn schedules_path(state_dir: &Path) -> PathBuf {
    state_dir.join("schedules.json")
}

pub fn runs_path(state_dir: &Path) -> PathBuf {
    state_dir.join("schedule-runs.json")
}

pub fn load_schedules(state_dir: &Path) -> io::Result<ScheduleStore> {
    read_state(&schedules_path(state_dir))
}

pub fn save_schedules(state_dir: &Path, store: &ScheduleStore) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(store).map_err(io::Error::other)?;
    write_atomic(&schedules_path(state_dir), &bytes)
}

/// Disable all persisted schedules on a cloned disk so the clone cannot fire
/// duplicate jobs alongside the original machine until explicitly re-enabled.
pub fn disable_all_schedules(state_dir: &Path) -> io::Result<()> {
    let path = schedules_path(state_dir);
    if !path.exists() {
        return Ok(());
    }
    let mut store = load_schedules(state_dir)?;
    let mut changed = false;
    for sched in &mut store.schedules {
        if sched.enabled {
            sched.enabled = false;
            store.next_revision = store.next_revision.max(sched.revision) + 1;
            sched.revision = store.next_revision;
            changed = true;
        }
    }
    if changed {
        save_schedules(state_dir, &store)?;
    }
    Ok(())
}

pub fn load_runs(state_dir: &Path) -> io::Result<RunStore> {
    read_state(&runs_path(state_dir))
}

pub fn save_runs(state_dir: &Path, store: &RunStore) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(store).map_err(io::Error::other)?;
    write_atomic(&runs_path(state_dir), &bytes)
}

pub fn has_attempt(runs: &RunStore, schedule_id: &str, target_window_key: &str) -> bool {
    runs.attempts.iter().any(|a| a.schedule_id == schedule_id && a.target_window_key == target_window_key)
        || runs.runs.iter().any(|r| {
            r.schedule_id == schedule_id
                && r.target_window_key == target_window_key
                && matches!(r.outcome.as_str(), "attempted" | "fired" | "spawn_failed")
        })
}

fn push_attempt(
    store: &mut RunStore,
    schedule_id: &str,
    target_window_key: &str,
    expire_epoch: u64,
    decided_at_epoch: u64,
) {
    store.attempts.retain(|a| {
        !(decided_at_epoch >= a.decided_at_epoch
            && decided_at_epoch > a.expire_epoch.saturating_add(DEDUP_RETENTION_SECS))
    });
    store.attempts.push(AttemptMarker {
        schedule_id: schedule_id.to_string(),
        target_window_key: target_window_key.to_string(),
        expire_epoch,
        decided_at_epoch,
    });
    store.runs.push(RunRecord {
        schedule_id: schedule_id.to_string(),
        target_window_key: target_window_key.to_string(),
        decided_at_epoch,
        outcome: "attempted".into(),
        reason: None,
        exit_code: None,
    });
    if store.runs.len() > MAX_RUNS {
        let drop_n = store.runs.len() - MAX_RUNS;
        store.runs.drain(..drop_n);
    }
}

/// Write-ahead attempt marker persisted BEFORE launching a scheduled process.
/// Verifies under the schedule lock that the schedule still exists, is enabled (when required),
/// and matches `expected_revision` so `schedule rm`, disable, or replace during a slow probe
/// cannot launch a stale command.
#[allow(clippy::too_many_arguments)]
pub fn claim_attempt_write_ahead(
    state_dir: &Path,
    schedule_id: &str,
    expected_revision: u64,
    require_enabled: bool,
    target_window_key: &str,
    expire_epoch: u64,
    decided_at_epoch: u64,
) -> io::Result<ClaimOutcome> {
    let schedules = load_schedules(state_dir)?;
    let Some(current) = schedules.schedules.iter().find(|s| s.id == schedule_id) else {
        return Ok(ClaimOutcome::StaleSchedule("removed"));
    };
    if require_enabled && !current.enabled {
        return Ok(ClaimOutcome::StaleSchedule("disabled"));
    }
    if current.revision != expected_revision {
        return Ok(ClaimOutcome::StaleSchedule("replaced"));
    }
    let mut store = load_runs(state_dir)?;
    if has_attempt(&store, schedule_id, target_window_key) {
        return Ok(ClaimOutcome::AlreadyAttempted);
    }
    push_attempt(&mut store, schedule_id, target_window_key, expire_epoch, decided_at_epoch);
    save_runs(state_dir, &store)?;
    Ok(ClaimOutcome::Claimed)
}

/// Low-level write-ahead marker helper for tests and direct dedup checks.
#[cfg(test)]
pub fn record_attempt_write_ahead(
    state_dir: &Path,
    schedule_id: &str,
    target_window_key: &str,
    expire_epoch: u64,
    decided_at_epoch: u64,
) -> io::Result<bool> {
    let mut store = load_runs(state_dir)?;
    if has_attempt(&store, schedule_id, target_window_key) {
        return Ok(false);
    }
    push_attempt(&mut store, schedule_id, target_window_key, expire_epoch, decided_at_epoch);
    save_runs(state_dir, &store)?;
    Ok(true)
}

/// Update the latest matching write-ahead `"attempted"` entry with its final outcome,
/// exit code, or failure reason.
pub fn finish_attempt(
    state_dir: &Path,
    schedule_id: &str,
    target_window_key: &str,
    outcome: &str,
    exit_code: Option<i32>,
    error: Option<String>,
) -> io::Result<()> {
    let mut store = load_runs(state_dir)?;
    if let Some(entry) =
        store.runs.iter_mut().rev().find(|r| {
            r.schedule_id == schedule_id && r.target_window_key == target_window_key && r.outcome == "attempted"
        })
    {
        entry.outcome = outcome.to_string();
        entry.exit_code = exit_code;
        if let Some(err) = error {
            entry.reason = Some(err);
        }
        save_runs(state_dir, &store)?;
    }
    Ok(())
}
