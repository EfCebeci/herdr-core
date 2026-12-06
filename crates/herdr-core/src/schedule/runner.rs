//! Background scheduler loop, probe execution, and isolated template runs.

use super::{Decision, ProbeConfig, ProbeOutcome, ProbeReading, Schedule, evaluate, select_candidate, store};
use crate::api::ExecParams;
use crate::rpc::RpcError;
use crate::runtime::{Core, now_ms};
use schemars::JsonSchema;
use serde::Serialize;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

const TICK: Duration = Duration::from_secs(15);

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
    let tpl = crate::templates::load(&core.paths, &sched.template)
        .map_err(|e| e.message)?
        .ok_or_else(|| format!("template {:?} not found", sched.template))?;
    let cfg = crate::config::load(&core.paths.config).map_err(|e| e.message)?;
    let argv = crate::templates::command_argv(&tpl, &cfg).map_err(|e| e.message)?;
    let msg = crate::templates::first_message(&tpl, sched.task.as_deref().unwrap_or(""));
    let input = (!msg.is_empty()).then(|| crate::put::encode(msg.as_bytes()));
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

/// Evaluates one schedule at `now_epoch`, running its preflight probe only when due.
/// When `!dry_run`, persists the write-ahead attempt BEFORE spawning the template.
pub async fn evaluate_schedule(
    core: &Arc<Core>,
    sched: &Schedule,
    now_epoch: u64,
    dry_run: bool,
) -> Result<EvalReport, RpcError> {
    // 1. Pre-check without running the probe if disabled, not due, late, or already attempted.
    let pre_attempted = match select_candidate(sched, now_epoch).map_err(RpcError::invalid_params)? {
        (Some(cand), _) if sched.enabled => {
            let _guard = core.schedule_lock.lock().await;
            load_already_attempted(core, &sched.id, &cand.target_window_key).await?
        }
        _ => false,
    };
    let pre_decision =
        evaluate(sched, now_epoch, pre_attempted, &ProbeOutcome::NotConfigured).map_err(RpcError::invalid_params)?;
    let skip_probe = match &pre_decision {
        Decision::Wait { .. } | Decision::Fire { .. } => true,
        Decision::Skip { reason, .. } => *reason != super::SkipReason::UnknownState,
    };
    if skip_probe && sched.probe.is_none() {
        // No probe needed; only `Fire` remains to possibly execute.
        if let Decision::Fire { target_window_key, .. } = &pre_decision
            && !dry_run
        {
            let key = target_window_key.clone();
            return execute_write_ahead(core, sched, &key, now_epoch, pre_decision, None).await;
        }
        return Ok(EvalReport {
            schedule_id: sched.id.clone(),
            now_epoch,
            decision: pre_decision,
            probe_summary: None,
            executed: false,
            exit_code: None,
        });
    }
    if skip_probe {
        return Ok(EvalReport {
            schedule_id: sched.id.clone(),
            now_epoch,
            decision: pre_decision,
            probe_summary: None,
            executed: false,
            exit_code: None,
        });
    }

    // 2. Run preflight probe outside locks.
    let probe_outcome = match &sched.probe {
        Some(cfg) => run_probe(core, cfg).await,
        None => ProbeOutcome::NotConfigured,
    };
    let probe_summary = summarize_probe(&probe_outcome);

    // 3. Re-check under single writer lock and decide.
    let decision = {
        let _guard = core.schedule_lock.lock().await;
        let attempted = match select_candidate(sched, now_epoch).map_err(RpcError::invalid_params)? {
            (Some(cand), _) => load_already_attempted(core, &sched.id, &cand.target_window_key).await?,
            _ => false,
        };
        evaluate(sched, now_epoch, attempted, &probe_outcome).map_err(RpcError::invalid_params)?
    };

    if let Decision::Fire { target_window_key, .. } = &decision
        && !dry_run
    {
        let key = target_window_key.clone();
        return execute_write_ahead(core, sched, &key, now_epoch, decision, probe_summary).await;
    }

    Ok(EvalReport {
        schedule_id: sched.id.clone(),
        now_epoch,
        decision,
        probe_summary,
        executed: false,
        exit_code: None,
    })
}

async fn execute_write_ahead(
    core: &Arc<Core>,
    sched: &Schedule,
    target_window_key: &str,
    now_epoch: u64,
    decision: Decision,
    probe_summary: Option<String>,
) -> Result<EvalReport, RpcError> {
    let recorded = {
        let _guard = core.schedule_lock.lock().await;
        let state_dir = core.paths.state.clone();
        let sid = sched.id.clone();
        let key = target_window_key.to_string();
        tokio::task::spawn_blocking(move || store::record_attempt_write_ahead(&state_dir, &sid, &key, now_epoch))
            .await
            .map_err(|e| RpcError::internal(format!("schedule write-ahead join failed: {e}")))?
            .map_err(|e| RpcError::internal(format!("schedule write-ahead persistence failed: {e}")))?
    };

    if !recorded {
        return Ok(EvalReport {
            schedule_id: sched.id.clone(),
            now_epoch,
            decision: Decision::Skip {
                target_window_key: target_window_key.to_string(),
                reason: super::SkipReason::AlreadyAttempted,
                detail: "already attempted for this window".into(),
            },
            probe_summary,
            executed: false,
            exit_code: None,
        });
    }

    let run_res = fire_schedule(core, sched).await;
    let (exit_code, err_msg) = match run_res {
        Ok(code) => (code, None),
        Err(e) => (None, Some(e)),
    };
    {
        let _guard = core.schedule_lock.lock().await;
        let state_dir = core.paths.state.clone();
        let sid = sched.id.clone();
        let key = target_window_key.to_string();
        let err_copy = err_msg.clone();
        let _ = tokio::task::spawn_blocking(move || store::finish_attempt(&state_dir, &sid, &key, exit_code, err_copy))
            .await;
    }
    if let Some(e) = err_msg {
        return Err(RpcError::new("spawn_failed", e, "check template and command"));
    }
    Ok(EvalReport { schedule_id: sched.id.clone(), now_epoch, decision, probe_summary, executed: true, exit_code })
}

struct InFlightGuard {
    set: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    id: String,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.id);
    }
}

/// Daemon background loop evaluating persisted schedules until core shutdown.
pub async fn run_scheduler(core: Arc<Core>) {
    let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<String>::new()));
    loop {
        if core.lock().stopping {
            return;
        }
        let schedules = {
            let _guard = core.schedule_lock.lock().await;
            let state_dir = core.paths.state.clone();
            tokio::task::spawn_blocking(move || store::load_schedules(&state_dir)).await.ok().and_then(Result::ok)
        };
        if let Some(store) = schedules {
            for sched in store.schedules.into_iter().filter(|s| s.enabled) {
                if core.lock().stopping {
                    return;
                }
                {
                    let mut active = in_flight.lock().unwrap_or_else(|p| p.into_inner());
                    if !active.insert(sched.id.clone()) {
                        continue;
                    }
                }
                let guard = InFlightGuard { set: in_flight.clone(), id: sched.id.clone() };
                let core_task = core.clone();
                tokio::spawn(async move {
                    let _guard = guard;
                    let now_epoch = now_ms() / 1000;
                    if let Err(e) = evaluate_schedule(&core_task, &sched, now_epoch, false).await {
                        let _ = writeln!(io::stderr(), "core: schedule {}: {}", sched.id, e.message);
                    }
                });
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(TICK) => {}
            _ = core.schedule_changed.notified() => {}
        }
    }
}
