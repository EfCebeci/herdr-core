//! `schedule.*` API types and handlers.

use super::{Ctx, RpcError};
use crate::schedule::runner::{EvalReport, evaluate_schedule};
use crate::schedule::store::{ScheduleStore, load_runs, load_schedules, save_schedules};
use crate::schedule::{ProbeConfig, RunRecord, Schedule, validate_schedule};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::io;

fn default_max_late() -> u32 {
    5
}

fn default_timeout_secs() -> u64 {
    60
}

fn default_probe_timeout_ms() -> u64 {
    5_000
}

#[derive(Serialize, Deserialize, JsonSchema, clap::Args)]
pub struct ScheduleAddParams {
    /// Stable identifier (1..=64 ASCII letters, digits, '-' or '_').
    pub id: String,
    /// Target UTC clock time (`HH:MM`).
    #[arg(long = "at", value_name = "HH:MM")]
    pub daily_at_utc: String,
    /// Template name to run in isolation.
    pub template: String,
    /// Minutes before `daily_at_utc` when firing begins (default 0).
    #[arg(long = "lead", default_value_t = 0)]
    #[serde(default)]
    pub lead_minutes: u32,
    /// Minutes after fire time still accepted after sleep/downtime (default 5).
    #[arg(long = "max-late", default_value_t = 5)]
    #[serde(default = "default_max_late")]
    pub max_late_minutes: u32,
    /// Optional task appended to the template body.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    /// Working directory for the scheduled run.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Timeout in seconds for the scheduled run (default 60).
    #[arg(long = "timeout", default_value_t = 60)]
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    /// Optional preflight probe command returning status JSON on stdout.
    #[arg(long = "probe")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_command: Option<String>,
    /// Timeout in milliseconds for the preflight probe (default 5000).
    #[arg(long = "probe-timeout-ms", default_value_t = 5000)]
    #[serde(default = "default_probe_timeout_ms")]
    pub probe_timeout_ms: u64,
    /// Skip firing when `secondary_used_percent >= limit` (`0..=100`).
    #[arg(long = "max-secondary-percent")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_secondary_percent: Option<f64>,
    /// Max probe observation age in seconds when `resets_at_epoch` is omitted.
    #[arg(long = "probe-max-age-secs")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_max_age_secs: Option<u64>,
    /// Create the schedule in a disabled state.
    #[arg(long)]
    #[serde(default)]
    pub disabled: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, clap::Args)]
pub struct ScheduleRemoveParams {
    /// Schedule id to remove.
    pub id: String,
}

#[derive(Serialize, JsonSchema)]
pub struct ScheduleRemoveResult {
    pub removed: String,
}

#[derive(Serialize, JsonSchema)]
pub struct ScheduleListResult {
    pub schedules: Vec<Schedule>,
    pub recent_runs: Vec<RunRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keeps_running_after_logout: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, clap::Args)]
pub struct ScheduleTestParams {
    /// Schedule id to evaluate.
    pub id: String,
    /// Evaluate timing and probe without persisting or running the template.
    #[arg(long)]
    #[serde(default)]
    pub dry_run: bool,
    /// Override current UTC epoch seconds (for deterministic simulation).
    #[arg(long = "now-epoch")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_epoch: Option<u64>,
}

fn lifecycle_hint(keeps_running_after_logout: Option<bool>) -> Option<String> {
    if keeps_running_after_logout == Some(false) {
        Some("core stops on logout unless linger is enabled; scheduled jobs only fire while core is running".into())
    } else {
        Some("scheduled jobs fire while this core daemon is running".into())
    }
}

fn require_local(core: Ctx<'_>) -> Result<(), RpcError> {
    if super::from_afar(core) {
        return Err(RpcError::new("denied", "manage schedules from this core's local console", ""));
    }
    Ok(())
}

pub(super) async fn schedule_add(core: Ctx<'_>, p: ScheduleAddParams) -> Result<Schedule, RpcError> {
    require_local(core)?;
    if p.probe_command.is_none()
        && (p.max_secondary_percent.is_some()
            || p.probe_max_age_secs.is_some()
            || p.probe_timeout_ms != default_probe_timeout_ms())
    {
        return Err(RpcError::invalid_params(
            "probe options (--max-secondary-percent, --probe-max-age-secs, --probe-timeout-ms) require --probe",
        ));
    }
    let probe = p.probe_command.map(|command| ProbeConfig {
        command,
        timeout_ms: p.probe_timeout_ms,
        max_secondary_percent: p.max_secondary_percent,
        max_age_secs: p.probe_max_age_secs,
    });
    let sched = Schedule {
        id: p.id,
        enabled: !p.disabled,
        daily_at_utc: p.daily_at_utc,
        lead_minutes: p.lead_minutes,
        max_late_minutes: p.max_late_minutes,
        template: p.template,
        task: p.task,
        cwd: p.cwd,
        probe,
        timeout_secs: p.timeout_secs,
        revision: 0,
    };
    validate_schedule(&sched).map_err(RpcError::invalid_params)?;
    let _guard = core.schedule_lock.lock().await;
    let state_dir = core.paths.state.clone();
    let mut to_save = sched;
    let saved = tokio::task::spawn_blocking(move || -> io::Result<Schedule> {
        let mut store: ScheduleStore = load_schedules(&state_dir)?;
        let max_rev = store.schedules.iter().map(|s| s.revision).max().unwrap_or(0);
        store.next_revision = store.next_revision.max(max_rev) + 1;
        to_save.revision = store.next_revision;
        store.schedules.retain(|existing| existing.id != to_save.id);
        store.schedules.push(to_save.clone());
        store.schedules.sort_by(|a, b| a.id.cmp(&b.id));
        save_schedules(&state_dir, &store)?;
        Ok(to_save)
    })
    .await
    .map_err(|e| RpcError::internal(format!("schedule add join failed: {e}")))?
    .map_err(|e| RpcError::internal(format!("cannot save schedules: {e}")))?;
    core.schedule_changed.notify_one();
    Ok(saved)
}

pub(super) async fn schedule_list(core: Ctx<'_>, _: super::Empty) -> Result<ScheduleListResult, RpcError> {
    require_local(core)?;
    let (keeps_running_after_logout, _) = crate::platform::logout_linger();
    let _guard = core.schedule_lock.lock().await;
    let state_dir = core.paths.state.clone();
    let (schedules, runs) = tokio::task::spawn_blocking(move || {
        let s = load_schedules(&state_dir)?;
        let r = load_runs(&state_dir)?;
        Ok::<_, io::Error>((s.schedules, r.runs))
    })
    .await
    .map_err(|e| RpcError::internal(format!("schedule list join failed: {e}")))?
    .map_err(|e| RpcError::internal(format!("cannot read schedules: {e}")))?;
    let start = runs.len().saturating_sub(20);
    Ok(ScheduleListResult {
        schedules,
        recent_runs: runs[start..].to_vec(),
        keeps_running_after_logout,
        hint: lifecycle_hint(keeps_running_after_logout),
    })
}

pub(super) async fn schedule_remove(core: Ctx<'_>, p: ScheduleRemoveParams) -> Result<ScheduleRemoveResult, RpcError> {
    require_local(core)?;
    let _guard = core.schedule_lock.lock().await;
    let state_dir = core.paths.state.clone();
    let id = p.id.clone();
    let removed = tokio::task::spawn_blocking(move || -> io::Result<bool> {
        let mut store = load_schedules(&state_dir)?;
        let before = store.schedules.len();
        store.schedules.retain(|s| s.id != id);
        if store.schedules.len() == before {
            return Ok(false);
        }
        save_schedules(&state_dir, &store)?;
        Ok(true)
    })
    .await
    .map_err(|e| RpcError::internal(format!("schedule remove join failed: {e}")))?
    .map_err(|e| RpcError::internal(format!("cannot save schedules: {e}")))?;
    if !removed {
        return Err(RpcError::new("not_found", format!("no schedule {:?}", p.id), "see `hc schedule ls`"));
    }
    core.schedule_changed.notify_one();
    Ok(ScheduleRemoveResult { removed: p.id })
}

pub(super) async fn schedule_test(core: Ctx<'_>, p: ScheduleTestParams) -> Result<EvalReport, RpcError> {
    require_local(core)?;
    let sched = {
        let _guard = core.schedule_lock.lock().await;
        let state_dir = core.paths.state.clone();
        let id = p.id.clone();
        tokio::task::spawn_blocking(move || -> io::Result<Option<Schedule>> {
            let store = load_schedules(&state_dir)?;
            Ok(store.schedules.into_iter().find(|s| s.id == id))
        })
        .await
        .map_err(|e| RpcError::internal(format!("schedule test join failed: {e}")))?
        .map_err(|e| RpcError::internal(format!("cannot read schedules: {e}")))?
    }
    .ok_or_else(|| RpcError::new("not_found", format!("no schedule {:?}", p.id), "see `hc schedule ls`"))?;

    evaluate_schedule(core, &sched, p.now_epoch, p.dry_run).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Call, CoreInfo, Empty};
    use crate::paths::Paths;
    use crate::runtime::Core;
    use std::sync::Arc;

    #[tokio::test]
    async fn schedule_methods_deny_remote_home_connections() {
        let root = crate::test_tmp().join(format!("hc-sched-auth-{}", crate::platform::random_hex()));
        let paths = Paths {
            state: root.join("state"),
            config: root.join("config.toml"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
        };
        paths.create_dirs().unwrap();
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
        let home_conn = Arc::new(crate::wire::Conn::for_home());
        let call = Call { core: &core, conn: Some(&home_conn), plain: None, can_wait: true };

        assert_eq!(schedule_list(&call, Empty {}).await.err().unwrap().kind, "denied");
        assert_eq!(schedule_remove(&call, ScheduleRemoveParams { id: "a".into() }).await.err().unwrap().kind, "denied");
        assert_eq!(
            schedule_test(&call, ScheduleTestParams { id: "a".into(), dry_run: true, now_epoch: None })
                .await
                .err()
                .unwrap()
                .kind,
            "denied"
        );
        assert_eq!(
            schedule_add(
                &call,
                ScheduleAddParams {
                    id: "a".into(),
                    daily_at_utc: "09:00".into(),
                    template: "warmup".into(),
                    lead_minutes: 0,
                    max_late_minutes: 5,
                    task: None,
                    cwd: None,
                    timeout_secs: 60,
                    probe_command: None,
                    probe_timeout_ms: 5000,
                    max_secondary_percent: None,
                    probe_max_age_secs: None,
                    disabled: false,
                },
            )
            .await
            .err()
            .unwrap()
            .kind,
            "denied"
        );

        drop(core);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn schedule_add_rejects_probe_guards_without_probe_command() {
        let root = crate::test_tmp().join(format!("hc-sched-guard-{}", crate::platform::random_hex()));
        let paths = Paths {
            state: root.join("state"),
            config: root.join("config.toml"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
        };
        paths.create_dirs().unwrap();
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
        let call = Call { core: &core, conn: None, plain: None, can_wait: true };

        let err1 = schedule_add(
            &call,
            ScheduleAddParams {
                id: "a".into(),
                daily_at_utc: "09:00".into(),
                template: "warmup".into(),
                lead_minutes: 0,
                max_late_minutes: 5,
                task: None,
                cwd: None,
                timeout_secs: 60,
                probe_command: None,
                probe_timeout_ms: 5000,
                max_secondary_percent: Some(85.0),
                probe_max_age_secs: None,
                disabled: false,
            },
        )
        .await
        .err()
        .unwrap();
        assert_eq!(err1.kind, "invalid_params");

        let err2 = schedule_add(
            &call,
            ScheduleAddParams {
                id: "b".into(),
                daily_at_utc: "09:00".into(),
                template: "warmup".into(),
                lead_minutes: 0,
                max_late_minutes: 5,
                task: None,
                cwd: None,
                timeout_secs: 60,
                probe_command: None,
                probe_timeout_ms: 5000,
                max_secondary_percent: None,
                probe_max_age_secs: Some(600),
                disabled: false,
            },
        )
        .await
        .err()
        .unwrap();
        assert_eq!(err2.kind, "invalid_params");

        drop(core);
        let _ = std::fs::remove_dir_all(&root);
    }
}
