//! Atomic persistence for schedules and write-ahead run attempts.

use super::{RunRecord, Schedule};
use crate::paths::{read_state, write_atomic};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};

const MAX_RUNS: usize = 500;

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct ScheduleStore {
    #[serde(default)]
    pub schedules: Vec<Schedule>,
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct RunStore {
    #[serde(default)]
    pub runs: Vec<RunRecord>,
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

pub fn load_runs(state_dir: &Path) -> io::Result<RunStore> {
    read_state(&runs_path(state_dir))
}

pub fn save_runs(state_dir: &Path, store: &RunStore) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(store).map_err(io::Error::other)?;
    write_atomic(&runs_path(state_dir), &bytes)
}

pub fn has_attempt(runs: &RunStore, schedule_id: &str, target_window_key: &str) -> bool {
    runs.runs
        .iter()
        .any(|r| r.schedule_id == schedule_id && r.target_window_key == target_window_key && r.outcome == "fired")
}

/// Write-ahead attempt marker persisted BEFORE launching a scheduled process.
/// Returns `Ok(false)` if an attempt for `(schedule_id, target_window_key)` already exists.
/// If disk persistence fails, returns `Err` so the caller never launches an unrecorded run.
pub fn record_attempt_write_ahead(
    state_dir: &Path,
    schedule_id: &str,
    target_window_key: &str,
    decided_at_epoch: u64,
) -> io::Result<bool> {
    let mut store = load_runs(state_dir)?;
    if has_attempt(&store, schedule_id, target_window_key) {
        return Ok(false);
    }
    store.runs.push(RunRecord {
        schedule_id: schedule_id.to_string(),
        target_window_key: target_window_key.to_string(),
        decided_at_epoch,
        outcome: "fired".into(),
        reason: None,
        exit_code: None,
    });
    if store.runs.len() > MAX_RUNS {
        let drop_n = store.runs.len() - MAX_RUNS;
        store.runs.drain(..drop_n);
    }
    save_runs(state_dir, &store)?;
    Ok(true)
}

/// Update the latest matching write-ahead `"fired"` entry with its exit code or failure reason.
pub fn finish_attempt(
    state_dir: &Path,
    schedule_id: &str,
    target_window_key: &str,
    exit_code: Option<i32>,
    error: Option<String>,
) -> io::Result<()> {
    let mut store = load_runs(state_dir)?;
    if let Some(entry) = store
        .runs
        .iter_mut()
        .rev()
        .find(|r| r.schedule_id == schedule_id && r.target_window_key == target_window_key && r.outcome == "fired")
    {
        entry.exit_code = exit_code;
        if let Some(err) = error {
            entry.reason = Some(err);
        }
        save_runs(state_dir, &store)?;
    }
    Ok(())
}
