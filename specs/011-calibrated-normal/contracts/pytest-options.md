# Contract: session options (pytest)

Added to `resilience_tests/test_scenarios.py` sessions (group "resilience"):

| Option | Meaning |
|---|---|
| `--calibrate-if-needed` | with `--common-workload` / `--attach-workload`: when no valid calibration exists at session start, calibrate after the warm-up; when the session's calibration stops fitting for an expected reason (too old, data grown past its range), re-calibrate under guards. Without it, the session refuses with the command to calibrate. |
| `--calibration-minutes N` | measured span of a calibration made by the session (default 120, NEEDS SIGN-OFF) |

Unchanged: `--cooldown`, `--workload-health-wait` (now waits for normal against the calibration).

Behaviour without a common workload (scenarios with their own workload): unchanged, disclosed as
"not checked against a calibration (own workload)".
