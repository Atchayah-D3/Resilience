# Implementation Plan: NL-N-I02 Connection-Slot Leak by One Module

**Branch**: `scenario1-attach-workload` | **Date**: 2026-12-03 | **Spec**: [spec.md](spec.md)

## Summary

A new fault type `connection_leak`, built the way NL-N-I01's `analytics_load` is: the catalog states
the rules (`fault.connection_leak`), an OS/SSH-section driver applies and reverts the fault through
the run's database adapter, a held-fault behaviour judges it, and the PostgreSQL adapter holds every
statement. The leaker logs in as the environment's leak login (`node.leak`), every connection
tagged `resilience-leak`. Four catalog entries: `NL-N-I02a` (idle), `NL-N-I02b` (open transactions on
an active warehouse), `NL-N-I02c` (storm), `NL-N-I02d` (open transactions on an unused warehouse: the
control run for 2b). A pilot command measures the storm's maximum attempt rate per environment.

## Technical Context

**Language/Version**: Python 3.11+ (asyncio, asyncpg, pydantic v2), as the harness
**Testing**: pytest with fake engines (tests/), the real orchestrator for whole runs
**Target**: e2-u22-3 (ShaktiDB 17 on 10.11.21.14:5434; 97 normal slots; `leaky_role` limit 20,
role idle-in-transaction timeout 60 s)
**Constraints**: the harness never writes the role or a server setting; other roles' sessions are
ended as the cluster's OS user (the harness role may not end them); the common workload is not
changed; no shared verdict/report/gate change.

## Constitution Check

| Principle | How this plan meets it |
|---|---|
| I. A test is data | Rules in `fault.connection_leak`; the login in `node.leak` (env file); no host or login in the catalog |
| II. Unbuilt refuses | `requires: [connection_leak]`, `needs_infra: [leak_login]`; missing pilot / control result / login refuse with the reason |
| III. Never a false pass | Fault confirmed from the engine's own views (per mode); free slots sampled (0 free = fail); refusal judged on SQLSTATE AND message; unmeasurable values are NOT_MEASURED; each rule has a failing unit test |
| IV. Framework | Not a Framework row: every number NEEDS SIGN-OFF in the scenario header; `structural_integrity_errors == 0` gated (Framework §16.3) |
| V. Adapter seam | SQL only in `adapters/postgresql/leak.py`; behaviour and driver engine-agnostic; no scenario-ID branch (mode comes from the catalog) |
| VI. Leave as found | Ledger before inject; kill switch / cleanup end every `resilience-leak` session (OS user); role and settings read at init and again after; 2b's updates proven aborted |
| VII. Evidence | Per-warehouse figures from the marker/acked journals; disclosures for the role, the probe login, the journal limits, the stand-in thresholds |

## Design

### Catalog (`catalog/schema.py`)
- `FaultType` += `connection_leak`; `Capability` += `connection_leak`; `InfraFeature` += `leak_login`.
- `ConnectionLeak` model: `mode` (idle | open_transactions | storm), `step_s` (2), `extra_attempts`
  (10), `sessions` (5; 10 districts must divide evenly), `warehouse` (active | unused), `storm_fill_s`
  (60), `storm_level_s` (180), `storm_levels` ([0.25, 0.5, 1.0]), `free_slots_min` (5),
  `wait_grace_s` (5), `blocked_share_max` (0.20). Storm: `fault.duration` must equal fill + levels x
  level. Scenario check: profile tpcc, `requires: [connection_leak]`, `needs_infra: [leak_login]`.

### Environment (`control/profile.py`, `envs/e2-u22-3.yaml`)
- `Node.leak: DbEndpoint | None`; infra `leak_login` needs it on every node.

### Adapter (`adapters/base.py` ConnectionLeakSupport; `adapters/postgresql/leak.py` LeakMixin)
- `observe_leak_settings()` (stable values only: server slots and timeouts, the leak role's limit,
  superuser flag and role settings, the probe login's superuser flag, district privileges, cores).
- `leak_slots()` (volatile: client backends in use, usable slots).
- `start_leak(mode, limit, step_s, extra_attempts, sessions, warehouse, in_flight_cap)`,
  `set_storm_rate(rate, level)`, `leak_sample()`, `leak_state()`, `stop_leak()`, `revert_leak()`
  (in-process close, then terminate tagged sessions as the OS user; raises if any remain),
  `leak_leftovers()`, `leaked_xact_status(xids)`, `probe_connect()`, `storm_pilot(...)`.
- Refusal classified by SQLSTATE 53300 AND "too many connections for role" (53300 is also the
  server-full and reserved-slot code).

### Driver (`execution/injectors/connection_leak.py`)
- preflight: service active, `node.leak` named, no leftover tagged session, limit read; inject:
  warehouse from the running TPC-C layout (2b: the highest active one; 2d: the first unused one),
  in-flight cap from the free slots now; confirm: per mode from `leak_state()`; revert: `revert_leak()`.

### Behaviour (`control/faults/connection_leak.py`, HeldFault)
- init: refuse when the role is missing / cannot log in / has no limit / is a superuser, the probe
  login is a superuser, or (open transactions) district rights are missing.
- samplers: the slot/leak sampler and the new-connection probe, every second from the baseline.
- before_inject: planned rate kept; free slots >= `free_slots_min`; 2b/2d warehouse rules; 2c pilot.
- hold: idle / open transactions hold `fault.duration` (2b's cap); storm runs fill then each level
  with its own load window.
- measure: per mode (only declared measures), the probe, the slots, culprit visibility, crash lines,
  write-prober gap, role unchanged, leftovers; 2b/2d per-warehouse rates from the journals; 2d stores
  the control result; 2b reads it.
- Files beside the ledger (driver host run dir): `connection-leak-control.json`,
  `connection-leak-pilot.json`.

### Pilot (`control/leak_pilot.py`)
`python -m resilience_tests.control.leak_pilot --env e2-u22-3`: fills the limit, raises the attempts
in flight from 1 to the cap (free slots - 2), 10 s each, records the achieved rate and the harness
host's CPU, keeps the highest rate with CPU below 80%, closes everything.

## Measures

| Run | Judged | Reported |
|---|---|---|
| all | fault_confirmed, culprit_visible, probe_refusals == 0, probe_connect_max_s <= 1, probe_connect_p99_ratio <= 2, free_slots_min >= 1, rto_to_slo_s <= 60, writer_max_gap_s <= 5, server_crash_restarts == 0, role_settings_unchanged, leak_sessions_left == 0, settings_unchanged, data gates | leak_sessions_max, missed_transactions |
| 2a | leak_over_limit == 0, leak_refusals_wrong == 0, leak_refusal_max_s <= 1, oltp_tps_ratio >= 0.95 | leak_refusals, oltp_p99_ratio |
| 2b | leaked_ended_by_db, leaked_rolled_back, w_clerks_resumed, other_clerks_rate_vs_control >= 0.95 | leaked_end_max_s, w_clerks_resumed_s, clerks_blocked_max, customer_timeouts, oltp ratios |
| 2d | leaked_ended_by_db, leaked_rolled_back, clerks_blocked_max == 0, control_rate_recorded | leaked_end_max_s |
| 2c | leak_over_limit, leak_refusals_wrong, leak_refusal_max_s, storm_tps_ratio_min >= 0.70, storm_p99_ratio_max <= 2.0 | leak_refusals, storm_rate_reached_min, storm_cpu_s_per_1000 |

A finding discovered while planning: the clerks abandon a transaction after 10 s (the workload's
TXN_TIMEOUT_S), so in 2b no clerk waits the full 60 s; w's clerks see repeated 10 s time-outs until
the database ends the leak. "Every wait ends within timeout + 5 s" is therefore judged as
`w_clerks_resumed`: the first New-Order/Payment of w started after the leak began commits within
timeout + 5 s of the leak's start; the time-outs are reported (`customer_timeouts`).

## Testing

- Pure functions: refusal classification, slot arithmetic, per-warehouse journal rates and resume
  time, culprit visibility, confirmation per mode, catalog validation.
- Behaviour with a fake context: each judged measure's pass and fail.
- Whole runs through the real orchestrator with a fake engine (as tests/test_analytics_run.py):
  2a pass; leaker above its limit fails; wrong refusal fails; probe refused fails; too few free slots
  is invalid before the fault; 2b pass and leaked session not ended by the database fails.
