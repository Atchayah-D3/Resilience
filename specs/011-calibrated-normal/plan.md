# Implementation Plan: Calibrated "normal" for the common workload

**Branch**: `scenario-attach-workload` (spec dir `011-calibrated-normal`) | **Date**: 2026-12-08 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/011-calibrated-normal/spec.md`; design and two team
reviews in `docs/normal-calibration-proposal.md` (v3).

## Summary

Measure "normal" once, on purpose: a **calibration** runs the common workload at its rate with no
fault for about 2 hours, derives high-normal p99 and low-normal TPS for every window length the
checks use (from the workload's own 1-second samples, the same ones the checks read), and is stored
as a JSON record on the harness host with a **fingerprint** of the database state. Attached scenario
runs then check every baseline, the wait before it, the health check between scenarios and the
"back to normal" verdict against it; a stale or mismatched calibration is refused (unexpected
change) or re-measured under guards (expected change, when asked). The scenario's own baseline
stays the ruler for its impact measures. Every value not in the Framework is a named constant
marked NEEDS SIGN-OFF.

## Technical Context

**Language/Version**: Python 3.11 (the harness)

**Primary Dependencies**: existing only: asyncpg (inside the PostgreSQL adapter only), asyncssh
(`execution/remote.py`), pydantic (profile, catalog), pytest. No new packages.

**Storage**: JSON files on the harness host under `<driver_host.run_dir>/calibrations/`; nothing in
the target database.

**Testing**: pytest unit tests with fakes (pure functions, orchestrator pieces, session runner);
live runs on the lab target `e2-u22-3` (`.14`) per the quickstart.

**Target Platform**: harness VM1 (Linux) driving the target `.14` over SSH and the database
protocol.

**Project Type**: test harness (library + CLI + pytest plugin).

**Performance Goals**: a check against the calibration costs at most a file read and a histogram
merge (milliseconds); a calibration run is ~2 h measured plus warm-up.

**Constraints**: never a false pass; NOT_MEASURED fails; adapter seam (engine knowledge only in
`adapters/postgresql/`); observe-only on the target except the recorded/restored scenario settings
already practised; leave the target as found; scenario-ID-free behaviour.

**Scale/Scope**: one target, one standard common workload calibrated first; window lengths 60 s,
2 min, 10 min (any catalog baseline length ≤ calibration length / 10).

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle | How this design complies | Status |
|---|---|---|
| I. A test is data | Calibration values live in records, not in scenarios; scenarios name no host/tool; the window lengths served come from the catalog's own baseline durations. | Pass |
| II. Anything unbuilt refuses | No calibration, a mismatched one, or a window length it cannot serve → the scenario is refused before anything changes on the target; never a weaker check substituted. | Pass |
| III. Never a false pass (NON-NEGOTIABLE) | A baseline not normal is never judged (wait, re-measure once, abort); a check that cannot be computed is NOT_MEASURED and fails; a refused or flagged calibration is never used; "back to normal" must hold against both own baseline and calibration. Each new criterion gets a negative test that fails for the right reason. | Pass |
| IV. Framework is the source of truth | The multiples (TPS ≥ 80%, p99 ≤ 1.5×, 60 s) cite Framework §6.2; every other number (percentiles, separate windows, keep-up share, age, drift guard, data/dead-row slack, logging-only list, other-load flag) is a named constant marked NEEDS SIGN-OFF. | Pass (sign-off pending, declared) |
| V. The adapter seam | PostgreSQL state (version, settings, sizes, dead rows) through a new adapter method; machine and service figures through the OS/SSH probe layer; orchestrator, calibration maths and session runner engine-agnostic; no scenario-ID branches. | Pass |
| VI. Leave the target as found | The calibration only observes. `--with-settings-of` applies a scenario's settings through the existing ledgered server-settings driver (restored by cleanup or the kill switch). Note: Principle VI's text still says configuration is observed only; the team's record/change/restore practice needs the amendment already noted for server settings (not introduced by this feature). | Pass, amendment noted |
| VII. Evidence integrity | Every run records the calibration used, the values compared and the outcome; every session report lists the calibrations used or made with old vs new values. | Pass |

## Project Structure

### Documentation (this feature)

```text
specs/011-calibrated-normal/
├── plan.md              # this file
├── research.md          # Phase 0 decisions
├── data-model.md        # calibration record, fingerprint, check result
├── quickstart.md        # live validation on e2-u22-3
├── contracts/
│   ├── calibrate-cli.md         # the calibrate command
│   ├── calibration-record.md    # the stored JSON record
│   └── pytest-options.md        # session options added
└── tasks.md             # /speckit-tasks
```

### Source Code (repository root)

```text
resilience_tests/
├── execution/workload/
│   ├── calibration.py         # NEW: record, normal values, acceptance, drift, fingerprint fit, store, checks (pure + file I/O)
│   ├── recovered.py           # Reference gains `source`; reference_from_calibration(); describe() names the source
│   └── attached.py            # AttachedWorkload.calibration: recovery() compares with it when set
├── execution/probes/
│   ├── service_load.py        # NEW: machine CPU, steal, the database service's own CPU (cgroup), other load; machine fingerprint
│   └── activity.py            # unchanged (db_activity samples feed background-event counts)
├── adapters/
│   ├── base.py                # NEW interface method: state_fingerprint()
│   └── postgresql/adapter.py  # state_fingerprint(): version, base settings, database size, dead/live rows
├── control/
│   ├── calibrate.py           # NEW: the calibration run (library + CLI `python -m resilience_tests.control.calibrate`)
│   ├── common_workload.py     # session: ensure a calibration at start, fit check before each scenario, guarded re-calibration
│   └── orchestrator.py        # init: load and verify the calibration; baseline samplers + background flags; pre_fault: calibration
│                              #   baseline check, wait + re-measure once; verdict: effective baseline (both)
├── test_scenarios.py, conftest.py   # --calibrate-if-needed, --calibration-minutes
└── reporting/templates/index.html.j2   # session calibrations listed
tests/
├── test_calibration.py               # NEW: maths, acceptance, drift, fit, store, checks
├── test_calibration_run.py           # NEW: calibrate command with fakes
├── test_service_load.py              # NEW: probe parsing
├── test_back_to_normal.py            # calibration as the reference
├── test_common_workload.py           # session flows
└── test_orchestrator*.py / test_attached_workload.py   # baseline check, re-measure, verdict, refusal
```

**Structure Decision**: the existing single-project harness layout; new modules sit next to the code
they extend (`execution/workload/` for workload maths, `execution/probes/` for OS sampling,
`control/` for run control and CLIs).

## Phase 0 and Phase 1 outputs

- [research.md](research.md): 14 decisions (scope, storage, sources, windows, fingerprint, fit
  classification, session and orchestrator integration, CLI, testing).
- [data-model.md](data-model.md): CalibrationRecord, NormalValues, Fingerprint, Fit, CalibrationCheck,
  SessionCalibrationLog; states of a record (refused / flagged / accepted / approved).
- [contracts/](contracts/): the calibrate command, the record format, the pytest options.
- [quickstart.md](quickstart.md): live validation steps on `e2-u22-3`.

## Post-design Constitution Check

Re-checked after Phase 1: no new violations. The only open item is the constitution amendment for
recorded/restored server settings (Principle VI), which predates this feature and is reused, not
extended, by `--with-settings-of`.

## Complexity Tracking

No constitution violation needs justifying. The design adds three modules and changes five; the
alternatives (a rolling reference; judging against the calibration alone) were rejected in the
proposal (options D and E).
