# Passive Preflight Probes for `hc schedule`

`herdr-core` stays agent-neutral: it schedules isolated template runs and optionally executes a user-supplied preflight probe command before firing.

## Probe JSON Contract

The probe command must print one JSON object on stdout and exit `0`:

```json
{
  "status": "ok",
  "observed_at_epoch": 1700000000,
  "window_active": false,
  "resets_at_epoch": 1700018000,
  "secondary_used_percent": 42.0,
  "secondary_resets_at_epoch": 1700500000
}
```

### Fail-Closed Decision Rules
- If the probe exits non-zero, times out, prints invalid JSON, or sets `"status": "unknown"`, `hc schedule` skips (`unknown_state`).
- If `"window_active": true` and `resets_at_epoch` is in the future (or missing), `hc schedule` skips (`already_active`). If `resets_at_epoch <= now`, the old window has already reset and firing is allowed.
- If `--max-secondary-percent` is configured and `secondary_used_percent >= limit` (with `secondary_resets_at_epoch` absent or in the future), `hc schedule` skips (`secondary_limit_reached`).
- Each `(schedule_id, target_window_key)` is persisted write-ahead to `schedule-runs.json` **before** launching the isolated template process, guaranteeing at-most-once execution per window.

## Example: Zero-Token Codex Session Probe

Pass the template name positionally and use an absolute path for `--probe` (preflight probes execute with `$HOME` as their working directory):

```sh
hc schedule add warmup-0900 \
  --at 09:00 \
  warmup \
  --lead 120 \
  --max-late 5 \
  --task "Reply OK." \
  --probe "python3 /path/to/herdr-core/examples/probes/codex-passive-probe.py" \
  --max-secondary-percent 85

hc schedule test warmup-0900 --dry-run
hc schedule ls
```
