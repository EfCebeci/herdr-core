use super::*;
use crate::api::CoreInfo;
use crate::paths::Paths;
use crate::runtime::Core;

fn sample_schedule() -> Schedule {
    Schedule {
        id: "morning-warmup".into(),
        enabled: true,
        daily_at_utc: "09:00".into(),
        lead_minutes: 120,
        max_late_minutes: 5,
        template: "warmup".into(),
        task: Some("Reply OK.".into()),
        cwd: None,
        probe: Some(ProbeConfig {
            command: "echo probe".into(),
            timeout_ms: 5000,
            max_secondary_percent: Some(85.0),
            max_age_secs: None,
        }),
        timeout_secs: 60,
        revision: 1,
    }
}

fn utc(y: i32, m: u8, d: u8, hh: u8, mm: u8, ss: u8) -> u64 {
    let date = time::Date::from_calendar_date(y, time::Month::try_from(m).unwrap(), d).unwrap();
    let t = time::Time::from_hms(hh, mm, ss).unwrap();
    time::OffsetDateTime::new_utc(date, t).unix_timestamp() as u64
}

fn ok_probe(window_active: bool, resets_at_epoch: Option<u64>, secondary_used_percent: Option<f64>) -> ProbeOutcome {
    ProbeOutcome::Reading(ProbeReading {
        status: "ok".into(),
        observed_at_epoch: Some(utc(2026, 12, 6, 6, 59, 0)),
        window_active: Some(window_active),
        resets_at_epoch,
        secondary_used_percent,
        secondary_resets_at_epoch: None,
    })
}

#[test]
fn pure_decision_covers_timing_boundaries_midnight_wrap_and_fail_closed_guards() {
    let s = sample_schedule();
    // Target 09:00 UTC, lead 120m -> fire at 07:00 UTC, expire at 07:05:00 UTC.
    let early = utc(2026, 12, 6, 6, 59, 59);
    assert_eq!(
        evaluate(&s, early, false, &ok_probe(false, None, Some(40.0))).unwrap(),
        Decision::Wait { next_fire_epoch: utc(2026, 12, 6, 7, 0, 0), target_window_key: "2026-12-06T09:00Z".into() }
    );

    // Exact boundary at 07:05:00 -> still fires.
    let exact_late = utc(2026, 12, 6, 7, 5, 0);
    assert_eq!(
        evaluate(&s, exact_late, false, &ok_probe(false, None, Some(84.9))).unwrap(),
        Decision::Fire { target_window_key: "2026-12-06T09:00Z".into(), fire_epoch: utc(2026, 12, 6, 7, 0, 0) }
    );

    // 1 second past max_late -> missed_window.
    let too_late = utc(2026, 12, 6, 7, 5, 1);
    assert!(matches!(
        evaluate(&s, too_late, false, &ok_probe(false, None, Some(40.0))).unwrap(),
        Decision::Skip { reason: SkipReason::MissedWindow, .. }
    ));

    // Already attempted for this window -> already_attempted.
    assert!(matches!(
        evaluate(&s, utc(2026, 12, 6, 7, 1, 0), true, &ok_probe(false, None, Some(40.0))).unwrap(),
        Decision::Skip { reason: SkipReason::AlreadyAttempted, .. }
    ));

    // Active window with future reset -> already_active.
    assert!(matches!(
        evaluate(&s, utc(2026, 12, 6, 7, 1, 0), false, &ok_probe(true, Some(utc(2026, 12, 6, 10, 0, 0)), Some(40.0)))
            .unwrap(),
        Decision::Skip { reason: SkipReason::AlreadyActive, .. }
    ));

    // Overnight log had window_active=true, but resets_at_epoch <= now -> old window closed, safe to fire!
    assert_eq!(
        evaluate(&s, utc(2026, 12, 6, 7, 1, 0), false, &ok_probe(true, Some(utc(2026, 12, 6, 5, 0, 0)), Some(40.0)))
            .unwrap(),
        Decision::Fire { target_window_key: "2026-12-06T09:00Z".into(), fire_epoch: utc(2026, 12, 6, 7, 0, 0) }
    );

    // Secondary limit exact boundary: 85.0% -> skipped; expired secondary reset -> allowed!
    assert!(matches!(
        evaluate(&s, utc(2026, 12, 6, 7, 1, 0), false, &ok_probe(false, None, Some(85.0))).unwrap(),
        Decision::Skip { reason: SkipReason::SecondaryLimitReached, .. }
    ));
    let expired_secondary = ProbeOutcome::Reading(ProbeReading {
        status: "ok".into(),
        observed_at_epoch: Some(utc(2026, 12, 5, 20, 0, 0)),
        window_active: Some(false),
        resets_at_epoch: None,
        secondary_used_percent: Some(99.0),
        secondary_resets_at_epoch: Some(utc(2026, 12, 6, 6, 0, 0)),
    });
    assert!(matches!(
        evaluate(&s, utc(2026, 12, 6, 7, 1, 0), false, &expired_secondary).unwrap(),
        Decision::Fire { .. }
    ));

    // Fail-closed on probe errors, unknown status, missing/NaN/out-of-range percentages.
    for bad in [
        ProbeOutcome::Error("timeout".into()),
        ProbeOutcome::Reading(ProbeReading {
            status: "unknown".into(),
            observed_at_epoch: None,
            window_active: Some(false),
            resets_at_epoch: None,
            secondary_used_percent: Some(10.0),
            secondary_resets_at_epoch: None,
        }),
        ok_probe(false, None, None),
        ok_probe(false, None, Some(f64::NAN)),
        ok_probe(false, None, Some(101.0)),
    ] {
        assert!(
            matches!(
                evaluate(&s, utc(2026, 12, 6, 7, 1, 0), false, &bad).unwrap(),
                Decision::Skip { reason: SkipReason::UnknownState, .. }
            ),
            "{bad:?}"
        );
    }

    // UTC midnight wrap-around: 00:30 UTC target with 60m lead fires on 2026-12-06T23:30Z with key 2026-12-07T00:30Z.
    let midnight = Schedule { daily_at_utc: "00:30".into(), lead_minutes: 60, ..sample_schedule() };
    assert_eq!(
        evaluate(&midnight, utc(2026, 12, 6, 23, 30, 0), false, &ok_probe(false, None, Some(10.0))).unwrap(),
        Decision::Fire { target_window_key: "2026-12-07T00:30Z".into(), fire_epoch: utc(2026, 12, 6, 23, 30, 0) }
    );

    // Extreme lead_minutes=1439 with 00:00 UTC still finds a valid next_future window (offset +2).
    let max_lead =
        Schedule { daily_at_utc: "00:00".into(), lead_minutes: 1439, max_late_minutes: 5, ..sample_schedule() };
    assert!(matches!(
        evaluate(&max_lead, utc(2026, 12, 6, 18, 0, 0), false, &ok_probe(false, None, Some(10.0))).unwrap(),
        Decision::Wait { .. }
    ));

    // Reject future observed_at_epoch when max_age_secs is configured (never treat future as age 0).
    let with_age = Schedule {
        probe: Some(ProbeConfig {
            command: "echo probe".into(),
            timeout_ms: 5000,
            max_secondary_percent: None,
            max_age_secs: Some(600),
        }),
        ..sample_schedule()
    };
    let future_probe = ProbeOutcome::Reading(ProbeReading {
        status: "ok".into(),
        observed_at_epoch: Some(utc(2026, 12, 6, 7, 5, 0)),
        window_active: Some(false),
        resets_at_epoch: None,
        secondary_used_percent: None,
        secondary_resets_at_epoch: None,
    });
    assert!(matches!(
        evaluate(&with_age, utc(2026, 12, 6, 7, 1, 0), false, &future_probe).unwrap(),
        Decision::Skip { reason: SkipReason::UnknownState, .. }
    ));

    // Epoch 0 skips negative 1969-12-31 candidate instead of failing.
    assert!(candidate_windows(&s, 0).unwrap().len() >= 3);
    assert!(matches!(evaluate(&s, 0, false, &ProbeOutcome::NotConfigured).unwrap(), Decision::Wait { .. }));

    // Dynamic wakeup targets exact fire_epoch even for max_late_minutes=0 (never skips over 15s tick).
    let tight = Schedule { max_late_minutes: 0, ..sample_schedule() };
    let wake = runner::sleep_until_next_wake(&[tight], utc(2026, 12, 6, 6, 59, 55) * 1000);
    assert!(wake >= std::time::Duration::from_secs(5) && wake <= std::time::Duration::from_millis(5100), "{wake:?}");

    // Reject Windows path traversal / drive-letter template names.
    for bad_tpl in [r"..\secret", r"sub\tpl", r"C:\Windows\tpl", ".hidden", "a/b"] {
        let bad_sched = Schedule { template: bad_tpl.into(), ..sample_schedule() };
        assert!(validate_schedule(&bad_sched).is_err(), "must reject template {bad_tpl:?}");
    }
}

#[test]
fn write_ahead_store_guarantees_at_most_once_past_500_runs_and_across_races() {
    let dir = crate::test_tmp().join(format!("hc-sched-store-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).unwrap();
    let key = "2026-12-06T09:00Z";
    let expire = 2_000;
    assert!(store::record_attempt_write_ahead(&dir, "sched-0", key, expire, 1_000).unwrap());
    assert!(!store::record_attempt_write_ahead(&dir, "sched-0", key, expire, 1_005).unwrap());

    // Push 505 distinct other schedules in the same open window so MAX_RUNS (500) evicts sched-0 from display history.
    for i in 1..=505 {
        assert!(store::record_attempt_write_ahead(&dir, &format!("sched-{i}"), key, expire, 1_010).unwrap());
    }
    let loaded = store::load_runs(&dir).unwrap();
    assert_eq!(loaded.runs.len(), 500, "display history remains bounded at MAX_RUNS");
    assert!(store::has_attempt(&loaded, "sched-0", key), "dedup marker must survive MAX_RUNS trimming");
    assert!(!store::record_attempt_write_ahead(&dir, "sched-0", key, expire, 1_500).unwrap());

    // Verify revision/enabled/existence verification in claim_attempt_write_ahead + clone disabling.
    let sched = sample_schedule();
    store::save_schedules(&dir, &store::ScheduleStore { schedules: vec![sched.clone()], next_revision: 1 }).unwrap();
    assert_eq!(
        store::claim_attempt_write_ahead(&dir, "missing", 1, true, key, expire, 1_500).unwrap(),
        store::ClaimOutcome::StaleSchedule("removed")
    );
    assert_eq!(
        store::claim_attempt_write_ahead(&dir, &sched.id, 99, true, key, expire, 1_500).unwrap(),
        store::ClaimOutcome::StaleSchedule("replaced")
    );
    store::disable_all_schedules(&dir).unwrap();
    assert_eq!(
        store::claim_attempt_write_ahead(&dir, &sched.id, 1, true, key, expire, 1_500).unwrap(),
        store::ClaimOutcome::StaleSchedule("disabled")
    );
    let after_clone = store::load_schedules(&dir).unwrap();
    assert!(!after_clone.schedules[0].enabled);
    assert!(after_clone.schedules[0].revision > 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn runner_refuses_to_spawn_when_write_ahead_fails_and_never_touches_live_terminals() {
    let root = crate::test_tmp().join(format!("hc-sched-runner-{}", crate::platform::random_hex()));
    let paths = Paths {
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let cfg_dir = paths.config.parent().unwrap();
    std::fs::create_dir_all(cfg_dir.join("templates")).unwrap();
    let marker = root.join("fired.txt");
    let cmd = format!("echo ran>>\"{}\"", marker.display());
    std::fs::write(cfg_dir.join("templates/warmup.md"), format!("---\ncommand: {cmd}\n---\n")).unwrap();

    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
    // Create an existing live terminal record to confirm schedule runs never touch it.
    let tid = {
        let mut st = core.lock();
        st.reg
            .create(crate::terminals::NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1)
            .unwrap()
    };

    // Force write-ahead failure by creating a directory where schedule-runs.json would be written.
    let sched = Schedule { probe: None, ..sample_schedule() };
    store::save_schedules(
        &core.paths.state,
        &store::ScheduleStore { schedules: vec![sched.clone()], next_revision: 1 },
    )
    .unwrap();
    std::fs::create_dir_all(core.paths.state.join("schedule-runs.json")).unwrap();
    let now = utc(2026, 12, 6, 7, 1, 0);
    let err = runner::evaluate_schedule(&core, &sched, Some(now), false).await.unwrap_err();
    assert_eq!(err.kind, "internal");
    assert!(!marker.exists(), "must not spawn when write-ahead fails");

    // Restore valid state path, run once, and verify second call is skipped + live terminal untouched.
    std::fs::remove_dir(core.paths.state.join("schedule-runs.json")).unwrap();
    let first = runner::evaluate_schedule(&core, &sched, Some(now), false).await.unwrap();
    assert!(first.executed);
    assert_eq!(first.exit_code, Some(0));
    assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
    let persisted = store::load_runs(&core.paths.state).unwrap();
    assert_eq!(persisted.runs.last().unwrap().outcome, "fired");
    assert_eq!(persisted.runs.last().unwrap().exit_code, Some(0));

    let second = runner::evaluate_schedule(&core, &sched, Some(now + 10), false).await.unwrap();
    assert!(!second.executed);
    assert!(matches!(second.decision, Decision::Skip { reason: SkipReason::AlreadyAttempted, .. }));
    // Even after the fire window expires (07:10 > 07:05), an already-fired window reports AlreadyAttempted, not MissedWindow.
    let after_expire = runner::evaluate_schedule(&core, &sched, Some(utc(2026, 12, 6, 7, 10, 0)), true).await.unwrap();
    assert!(matches!(after_expire.decision, Decision::Skip { reason: SkipReason::AlreadyAttempted, .. }));
    assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
    assert_eq!(core.lock().reg.terminals[&tid].turn, 0);
    assert_eq!(core.lock().reg.terminals.len(), 1);

    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn runner_aborts_launch_if_schedule_removed_during_probe_and_reports_finish_persist_error() {
    let root = crate::test_tmp().join(format!("hc-sched-race-{}", crate::platform::random_hex()));
    let paths = Paths {
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let cfg_dir = paths.config.parent().unwrap().to_path_buf();
    std::fs::create_dir_all(cfg_dir.join("templates")).unwrap();
    let marker = root.join("should-not-run.txt");
    std::fs::write(
        cfg_dir.join("templates/warmup.md"),
        format!("---\ncommand: echo ran>>\"{}\"\n---\n", marker.display()),
    )
    .unwrap();

    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
    let probe_cmd = if cfg!(windows) {
        r#"powershell -NoProfile -Command "Start-Sleep -Milliseconds 350; Write-Output '{\"status\":\"ok\",\"window_active\":false}'""#
    } else {
        r#"sleep 0.35; printf '{"status":"ok","window_active":false}\n'"#
    };
    let sched = Schedule {
        id: "racer".into(),
        probe: Some(ProbeConfig {
            command: probe_cmd.into(),
            timeout_ms: 5000,
            max_secondary_percent: None,
            max_age_secs: None,
        }),
        ..sample_schedule()
    };
    store::save_schedules(
        &core.paths.state,
        &store::ScheduleStore { schedules: vec![sched.clone()], next_revision: 1 },
    )
    .unwrap();

    let core_rm = core.clone();
    let rm_task = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        let _guard = core_rm.schedule_lock.lock().await;
        store::save_schedules(&core_rm.paths.state, &store::ScheduleStore { schedules: vec![], next_revision: 1 })
            .unwrap();
    });

    let now = utc(2026, 12, 6, 7, 1, 0);
    let report = runner::evaluate_schedule(&core, &sched, Some(now), false).await.unwrap();
    rm_task.await.unwrap();
    assert!(!report.executed, "removed schedule must not launch after probe");
    assert!(matches!(report.decision, Decision::Skip { reason: SkipReason::Disabled, .. }));
    assert!(!marker.exists());

    // Now test finish_attempt persistence error propagation: template replaces schedule-runs.json with a directory.
    let runs_file = core.paths.state.join("schedule-runs.json");
    let sabotage_cmd = if cfg!(windows) {
        let p = runs_file.display().to_string().replace('\'', "''");
        format!(
            r#"powershell -NoProfile -Command "Remove-Item -LiteralPath '{p}' -Force; New-Item -ItemType Directory -Path '{p}' | Out-Null""#
        )
    } else {
        format!(r#"rm -f "{0}" && mkdir -p "{0}""#, runs_file.display())
    };
    std::fs::write(cfg_dir.join("templates/sabotage.md"), format!("---\ncommand: {sabotage_cmd}\n---\n")).unwrap();
    let sab = Schedule { id: "sab".into(), template: "sabotage".into(), probe: None, revision: 2, ..sample_schedule() };
    store::save_schedules(&core.paths.state, &store::ScheduleStore { schedules: vec![sab.clone()], next_revision: 2 })
        .unwrap();
    let err = runner::evaluate_schedule(&core, &sab, Some(now), false).await.unwrap_err();
    assert_eq!(err.kind, "internal", "caller must be notified when finish_attempt fails to persist: {err:?}");

    // Verify live mode refreshes wall-clock now_epoch AFTER a slow probe instead of reusing pre-probe time.
    let before = crate::runtime::now_ms() / 1000;
    let dt = time::OffsetDateTime::from_unix_timestamp(before as i64).unwrap();
    let slow_probe = if cfg!(windows) {
        r#"powershell -NoProfile -Command "Start-Sleep -Milliseconds 1100; Write-Output '{\"status\":\"ok\",\"window_active\":false}'""#
    } else {
        r#"sleep 1.1; printf '{"status":"ok","window_active":false}\n'"#
    };
    let live_sched = Schedule {
        id: "live-clock".into(),
        daily_at_utc: format!("{:02}:{:02}", dt.hour(), dt.minute()),
        lead_minutes: 0,
        max_late_minutes: 5,
        probe: Some(ProbeConfig {
            command: slow_probe.into(),
            timeout_ms: 5000,
            max_secondary_percent: None,
            max_age_secs: None,
        }),
        ..sample_schedule()
    };
    std::fs::remove_dir(core.paths.state.join("schedule-runs.json")).unwrap();
    let live_rep = runner::evaluate_schedule(&core, &live_sched, None, true).await.unwrap();
    assert!(live_rep.now_epoch > before, "post-probe clock must advance: {} <= {}", live_rep.now_epoch, before);

    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}
