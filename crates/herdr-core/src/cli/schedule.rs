//! `hc schedule ...`: manage and test scheduled isolated runs.

use super::*;

#[derive(clap::Subcommand)]
pub(super) enum ScheduleCmd {
    /// Add or replace a daily UTC schedule.
    Add(ScheduleAddParams),
    /// List configured schedules and recent attempts.
    Ls,
    /// Remove a schedule by id.
    Rm(ScheduleRemoveParams),
    /// Evaluate (or dry-run) one schedule now or at a simulated UTC epoch.
    Test(ScheduleTestParams),
}

pub(super) fn run(action: ScheduleCmd, call: &dyn Fn(&str, Value) -> Result<Value, RpcError>) -> Result<Out, RpcError> {
    match action {
        ScheduleCmd::Add(p) => {
            let r = call("schedule.add", to(&p))?;
            let human = format!(
                "scheduled {} (daily_at_utc={}, lead={}m, template={})",
                r["id"].as_str().unwrap_or("?"),
                r["daily_at_utc"].as_str().unwrap_or("?"),
                r["lead_minutes"].as_u64().unwrap_or(0),
                r["template"].as_str().unwrap_or("?"),
            );
            Ok(Out { json: r, human })
        }
        ScheduleCmd::Ls => {
            let r = call("schedule.list", json!({}))?;
            Ok(Out { human: format_list(&r), json: r })
        }
        ScheduleCmd::Rm(p) => {
            let r = call("schedule.remove", to(&p))?;
            let human = format!("removed {}", r["removed"].as_str().unwrap_or("?"));
            Ok(Out { json: r, human })
        }
        ScheduleCmd::Test(p) => {
            let r = call("schedule.test", to(&p))?;
            Ok(Out { human: format_test(&r), json: r })
        }
    }
}

fn format_list(r: &Value) -> String {
    let mut lines = Vec::new();
    let schedules = r["schedules"].as_array().map(Vec::as_slice).unwrap_or_default();
    if schedules.is_empty() {
        lines.push("no schedules configured".into());
    } else {
        for s in schedules {
            let state = if s["enabled"] == false { "disabled" } else { "enabled" };
            let probe = if s.get("probe").is_some_and(|p| !p.is_null()) { " +probe" } else { "" };
            lines.push(format!(
                "{:<18} {} UTC (lead {}m, late {}m) -> {}{} [{}]",
                s["id"].as_str().unwrap_or("?"),
                s["daily_at_utc"].as_str().unwrap_or("?"),
                s["lead_minutes"].as_u64().unwrap_or(0),
                s["max_late_minutes"].as_u64().unwrap_or(0),
                s["template"].as_str().unwrap_or("?"),
                probe,
                state
            ));
        }
    }
    if let Some(hint) = r["hint"].as_str() {
        lines.push(format!("note: {hint}"));
    }
    lines.join("\n")
}

fn format_test(r: &Value) -> String {
    let id = r["schedule_id"].as_str().unwrap_or("?");
    let dec = &r["decision"];
    let action = dec["action"].as_str().unwrap_or("?");
    let key = dec["target_window_key"].as_str().unwrap_or("?");
    match action {
        "fire" => format!(
            "{id} [{key}]: fire (executed={}, exit_code={:?})",
            r["executed"].as_bool().unwrap_or(false),
            r["exit_code"].as_i64()
        ),
        "skip" => format!(
            "{id} [{key}]: skip ({} - {})",
            dec["reason"].as_str().unwrap_or("?"),
            dec["detail"].as_str().unwrap_or("")
        ),
        "wait" => format!("{id} [{key}]: wait until {}", dec["next_fire_epoch"].as_u64().unwrap_or(0)),
        _ => format!("{id}: {action}"),
    }
}
