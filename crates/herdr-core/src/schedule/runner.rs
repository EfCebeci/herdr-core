//! Background scheduler loop, probe execution, and isolated template runs.

use super::{
    Decision, ProbeConfig, ProbeOutcome, ProbeReading, Schedule, evaluate, next_wake_epoch, select_candidate,
    store::{self, ClaimOutcome},
};
use crate::api::ExecParams;
use crate::rpc::RpcError;
use crate::runtime::{Core, now_ms};
use schemars::JsonSchema;
use serde::Serialize;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

const MAX_TICK: Duration = Duration::from_secs(15);

#[derive(Serialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct EvalReport {
    pub schedule_id: String,
    pub now_epoch: u64,
    pub decision: Decision,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe_summary: Option<String>,
    pub executed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

fn summarize_probe(outcome: &ProbeOutcome) -> Option<String> {
    match outcome {
        ProbeOutcome::NotConfigured => None,
        ProbeOutcome::Error(e) => Some(format!("error: {e}")),
        ProbeOutcome::Reading(r) => {
            Some(format!("status={} active={:?} secondary={:?}", r.status, r.window_active, r.secondary_used_percent))
        }
    }
}

pub async fn run_probe(core: &Arc<Core>, probe: &ProbeConfig) -> ProbeOutcome {
    let params = ExecParams {
        argv: Vec::new(),
        line: Some(probe.command.clone()),
        on: None,
        cwd: None,
        env: Vec::new(),
        timeout: Some(probe.timeout_ms as f64 / 1000.0),
        input: None,
        stdin: false,
    };
    let res = match crate::exec::run(core, params, false).await {
        Ok(r) => r,
        Err(e) => return ProbeOutcome::Error(e.message),
    };
    if res.timed_out {
        return ProbeOutcome::Error("probe timed out".into());
    }
    if res.code != Some(0) {
        let stderr = crate::put::decode(&res.stderr)
            .and_then(|b| String::from_utf8(b).ok())
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        return ProbeOutcome::Error(format!("probe exited with {:?}: {stderr}", res.code));
    }
    let Some(bytes) = crate::put::decode(&res.stdout) else {
        return ProbeOutcome::Error("probe stdout was not valid base64".into());
    };
    let Ok(text) = String::from_utf8(bytes) else {
        return ProbeOutcome::Error("probe stdout was not UTF-8".into());
    };
    match serde_json::from_str::<ProbeReading>(text.trim()) {
        Ok(reading) => ProbeOutcome::Reading(reading),
        Err(e) => ProbeOutcome::Error(format!("invalid probe JSON: {e}")),
    }
}

/// Runs the scheduled template in an isolated `exec` child (never touches live user terminals).
pub async fn fire_schedule(core: &Arc<Core>, sched: &Schedule) -> Result<Option<i32>, String> {
    let core_load = core.clone();
    let tpl_name = sched.template.clone();
    let task = sched.task.clone();
    let (argv, input) = tokio::task::spawn_blocking(move || -> Result<(Vec<String>, Option<String>), String> {
        let tpl = crate::templates::load(&core_load.paths, &tpl_name)
            .map_err(|e| e.message)?
            .ok_or_else(|| format!("template {:?} not found", tpl_name))?;
        let cfg = crate::config::load(&core_load.paths.config).map_err(|e| e.message)?;
        let argv = crate::templates::command_argv(&tpl, &cfg).map_err(|e| e.message)?;
        let msg = crate::templates::first_message(&tpl, task.as_deref().unwrap_or(""));
        let input = (!msg.is_empty()).then(|| crate::put::encode(msg.as_bytes()));
        Ok((argv, input))
    })
    .await
    .map_err(|e| format!("template load join failed: {e}"))??;
    let params = ExecParams {
        argv,
        line: None,
        on: None,
        cwd: sched.cwd.clone(),
        env: Vec::new(),
        timeout: Some(sched.timeout_secs as f64),
        input,
        stdin: false,
    };
    let res = crate::exec::run(core, params, false).await.map_err(|e| e.message)?;
    if res.timed_out {
        return Err("scheduled run timed out".into());
    }
    Ok(res.code)
}

async fn load_already_attempted(
    core: &Arc<Core>,
    schedule_id: &str,
    target_window_key: &str,
) -> Result<bool, RpcError> {
    let state_dir = core.paths.state.clone();
    let sid = schedule_id.to_string();
    let key = target_window_key.to_string();
    tokio::task::spawn_blocking(move || {
        let runs = store::load_runs(&state_dir)?;
        Ok::<bool, io::Error>(store::has_attempt(&runs, &sid, &key))
    })
    .await
    .map_err(|e| RpcError::internal(format!("schedule task join failed: {e}")))?
    .map_err(|e| RpcError::internal(format!("cannot read schedule runs: {e}")))
}

fn is_shutting_down(core: &Core) -> bool {
    core.lock().stopping || core.restart.load(Ordering::SeqCst)
}

/// Evaluates one schedule at `now_override` (or live wall-clock time when `None`),
/// running its preflight probe only when due. In live mode, re-reads wall-clock
/// time after the probe and verifies schedule existence, enabled state, and
/// revision atomically under `schedule_lock` before persisting the write-ahead
/// `"attempted"` marker and spawning the template.
pub async fn evaluate_schedule(
    core: &Arc<Core>,
    sched: &Schedule,
    now_override: Option<u64>,
    dry_run: bool,
) -> Result<EvalReport, RpcError> {
    let clock = || now_override.unwrap_or_else(|| now_ms() / 1000);
    let pre_now = clock();

    // 1. Pre-check without running the probe if disabled, not due, late, or already attempted.
    let pre_attempted = match select_candidate(sched, pre_now).map_err(RpcError::invalid_params)? {
        (Some(cand), _) if sched.enabled => {
            let _guard = core.schedule_lock.lock().await;
            load_already_attempted(core, &sched.id, &cand.target_window_key).await?
        }
        _ => false,
    };
    let pre_decision =
        evaluate(sched, pre_now, pre_attempted, &ProbeOutcome::NotConfigured).map_err(RpcError::invalid_params)?;
    let needs_probe = matches!(&pre_decision, Decision::Skip { reason: super::SkipReason::UnknownState, .. })
        && sched.probe.is_some();
    let can_fire_without_probe = matches!(&pre_decision, Decision::Fire { .. }) && sched.probe.is_none() && !dry_run;
    if !needs_probe && !can_fire_without_probe {
        return Ok(EvalReport {
            schedule_id: sched.id.clone(),
            now_epoch: pre_now,
            decision: pre_decision,
            probe_summary: None,
            executed: false,
            exit_code: None,
        });
    }

    // 2. Run preflight probe outside locks when configured.
    let probe_outcome = if needs_probe {
        match &sched.probe {
            Some(cfg) => run_probe(core, cfg).await,
            None => ProbeOutcome::NotConfigured,
        }
    } else {
        ProbeOutcome::NotConfigured
    };
    let probe_summary = summarize_probe(&probe_outcome);

    // 3. Re-read wall clock (in live mode), re-evaluate, and atomically verify + claim write-ahead under single lock.
    let (post_now, decision, claimed_key) = {
        let _guard = core.schedule_lock.lock().await;
        let post_now = clock();
        let (latest_due, _) = select_candidate(sched, post_now).map_err(RpcError::invalid_params)?;
        let attempted = match &latest_due {
            Some(cand) => load_already_attempted(core, &sched.id, &cand.target_window_key).await?,
            None => false,
        };
        let decision = evaluate(sched, post_now, attempted, &probe_outcome).map_err(RpcError::invalid_params)?;
        match &decision {
            Decision::Fire { target_window_key, .. } if !dry_run => {
                if is_shutting_down(core) {
                    return Err(RpcError::new("unavailable", "the core is stopping", ""));
                }
                let state_dir = core.paths.state.clone();
                let sid = sched.id.clone();
                let rev = sched.revision;
                let key = target_window_key.clone();
                let key_for_store = key.clone();
                let expire_epoch = latest_due.as_ref().map_or(post_now, |c| c.expire_epoch);
                let claim = tokio::task::spawn_blocking(move || {
                    store::claim_attempt_write_ahead(
                        &state_dir,
                        &sid,
                        rev,
                        true,
                        &key_for_store,
                        expire_epoch,
                        post_now,
                    )
                })
                .await
                .map_err(|e| RpcError::internal(format!("schedule write-ahead join failed: {e}")))?
                .map_err(|e| RpcError::internal(format!("schedule write-ahead persistence failed: {e}")))?;
                match claim {
                    ClaimOutcome::Claimed => (post_now, decision, Some(key)),
                    ClaimOutcome::AlreadyAttempted => (
                        post_now,
                        Decision::Skip {
                            target_window_key: key,
                            reason: super::SkipReason::AlreadyAttempted,
                            detail: "already attempted for this window".into(),
                        },
                        None,
                    ),
                    ClaimOutcome::StaleSchedule(why) => (
                        post_now,
                        Decision::Skip {
                            target_window_key: key,
                            reason: super::SkipReason::Disabled,
                            detail: format!("schedule {why} before launch"),
                        },
                        None,
                    ),
                }
            }
            _ => (post_now, decision, None),
        }
    };

    let Some(target_window_key) = claimed_key else {
        return Ok(EvalReport {
            schedule_id: sched.id.clone(),
            now_epoch: post_now,
            decision,
            probe_summary,
            executed: false,
            exit_code: None,
        });
    };

    let run_res = fire_schedule(core, sched).await;
    let (exit_code, err_msg) = match run_res {
        Ok(code) => (code, None),
        Err(e) => (None, Some(e)),
    };
    let finish_res = {
        let _guard = core.schedule_lock.lock().await;
        let state_dir = core.paths.state.clone();
        let sid = sched.id.clone();
        let key = target_window_key.clone();
        let outcome = if err_msg.is_none() { "fired" } else { "spawn_failed" };
        let err_copy = err_msg.clone();
        tokio::task::spawn_blocking(move || store::finish_attempt(&state_dir, &sid, &key, outcome, exit_code, err_copy))
            .await
    };
    let persist_err = match finish_res {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(format!("failed to persist schedule run outcome: {e}")),
        Err(e) => Some(format!("schedule outcome persistence task failed: {e}")),
    };
    if let Some(pe) = &persist_err {
        let _ = writeln!(io::stderr(), "core: schedule {}: {pe}", sched.id);
    }
    if let Some(e) = err_msg {
        let msg = match persist_err {
            Some(pe) => format!("{e}; {pe}"),
            None => e,
        };
        return Err(RpcError::new("spawn_failed", msg, "check template and command"));
    }
    if let Some(pe) = persist_err {
        return Err(RpcError::internal(format!("schedule command exited ({exit_code:?}) but {pe}")));
    }
    Ok(EvalReport {
        schedule_id: sched.id.clone(),
        now_epoch: post_now,
        decision,
        probe_summary,
        executed: true,
        exit_code,
    })
}

struct InFlightGuard {
    set: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    id: String,
    core: Arc<Core>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.id);
        if self.core.scheduler_tasks.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.core.scheduler_done.notify_waiters();
        }
    }
}

/// Compute sleep duration until the earliest upcoming `fire_epoch` (with 10ms margin
/// past the target second boundary so `max_late_minutes = 0` fires on time), capped at `MAX_TICK`.
pub(crate) fn sleep_until_next_wake(schedules: &[Schedule], now_millis: u64) -> Duration {
    let now_epoch = now_millis / 1000;
    let Some(next_epoch) = next_wake_epoch(schedules, now_epoch) else {
        return MAX_TICK;
    };
    let target_ms = next_epoch.saturating_mul(1000).saturating_add(10);
    let wait_ms = target_ms.saturating_sub(now_millis).max(10);
    Duration::from_millis(wait_ms).min(MAX_TICK)
}

/// Daemon background loop evaluating persisted schedules until core shutdown or restart.
pub async fn run_scheduler(core: Arc<Core>) {
    let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<String>::new()));
    loop {
        if is_shutting_down(&core) {
            return;
        }
        let schedules = {
            let _guard = core.schedule_lock.lock().await;
            let state_dir = core.paths.state.clone();
            tokio::task::spawn_blocking(move || store::load_schedules(&state_dir)).await.ok().and_then(Result::ok)
        };
        let sleep_for = match schedules {
            Some(store) => {
                let sleep_for = sleep_until_next_wake(&store.schedules, now_ms());
                for sched in store.schedules.into_iter().filter(|s| s.enabled) {
                    if is_shutting_down(&core) {
                        return;
                    }
                    {
                        let mut active = in_flight.lock().unwrap_or_else(|p| p.into_inner());
                        if !active.insert(sched.id.clone()) {
                            continue;
                        }
                    }
                    core.scheduler_tasks.fetch_add(1, Ordering::SeqCst);
                    let guard = InFlightGuard { set: in_flight.clone(), id: sched.id.clone(), core: core.clone() };
                    let core_task = core.clone();
                    tokio::spawn(async move {
                        let _guard = guard;
                        if let Err(e) = evaluate_schedule(&core_task, &sched, None, false).await {
                            let _ = writeln!(io::stderr(), "core: schedule {}: {}", sched.id, e.message);
                        }
                    });
                }
                sleep_for
            }
            None => MAX_TICK,
        };
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = core.schedule_changed.notified() => {}
        }
    }
}
