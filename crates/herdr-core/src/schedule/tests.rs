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

    // Reject Windows path traversal / drive-letter template names.
    for bad_tpl in [r"..\secret", r"sub\tpl", r"C:\Windows\tpl", ".hidden", "a/b"] {
        let bad_sched = Schedule { template: bad_tpl.into(), ..sample_schedule() };
        assert!(validate_schedule(&bad_sched).is_err(), "must reject template {bad_tpl:?}");
    }
}

#[test]
fn write_ahead_store_guarantees_at_most_once_across_reloads() {
    let dir = crate::test_tmp().join(format!("hc-sched-store-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).unwrap();
    assert!(store::record_attempt_write_ahead(&dir, "morning", "2026-12-06T09:00Z", 1000).unwrap());
    assert!(!store::record_attempt_write_ahead(&dir, "morning", "2026-12-06T09:00Z", 1005).unwrap());
    assert!(store::has_attempt(&store::load_runs(&dir).unwrap(), "morning", "2026-12-06T09:00Z"));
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
    std::fs::create_dir_all(core.paths.state.join("schedule-runs.json")).unwrap();
    let sched = Schedule { probe: None, ..sample_schedule() };
    let now = utc(2026, 12, 6, 7, 1, 0);
    let err = runner::evaluate_schedule(&core, &sched, now, false).await.unwrap_err();
    assert_eq!(err.kind, "internal");
    assert!(!marker.exists(), "must not spawn when write-ahead fails");

    // Restore valid state path, run once, and verify second call is skipped + live terminal untouched.
    std::fs::remove_dir(core.paths.state.join("schedule-runs.json")).unwrap();
    let first = runner::evaluate_schedule(&core, &sched, now, false).await.unwrap();
    assert!(first.executed);
    assert_eq!(first.exit_code, Some(0));
    assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);

    let second = runner::evaluate_schedule(&core, &sched, now + 10, false).await.unwrap();
    assert!(!second.executed);
    assert!(matches!(second.decision, Decision::Skip { reason: SkipReason::AlreadyAttempted, .. }));
    // Even after the fire window expires (07:10 > 07:05), an already-fired window reports AlreadyAttempted, not MissedWindow.
    let after_expire = runner::evaluate_schedule(&core, &sched, utc(2026, 12, 6, 7, 10, 0), true).await.unwrap();
    assert!(matches!(after_expire.decision, Decision::Skip { reason: SkipReason::AlreadyAttempted, .. }));
    assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
    assert_eq!(core.lock().reg.terminals[&tid].turn, 0);
    assert_eq!(core.lock().reg.terminals.len(), 1);

    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}
