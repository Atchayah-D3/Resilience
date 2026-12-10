# Tasks: Calibrated "normal" for the common workload

**Input**: `specs/011-calibrated-normal/` (spec.md, plan.md, research.md, data-model.md, contracts/, quickstart.md)

**Tests**: required by the constitution (Principle III: every new criterion has a negative test that
fails for the reason under test). Tests come before the code they cover within each phase.

**Format**: `- [ ] Tnnn [P?] [USn?] description with file path`

## Phase 1: Setup

- [X] T001 Confirm the prerequisites are in the working tree: the server-settings reload fix (`resilience_tests/adapters/postgresql/configuration.py`, `_await_back_to_normal` in `resilience_tests/control/orchestrator.py`) and the clerk give-up fix (`CANCEL_WAIT_S`, `TPCC_TXN_TIMEOUT_S` in `resilience_tests/execution/workload/driver.py`)

## Phase 2: Foundational (blocks every story)

- [X] T002 [P] Tests for the calibration maths in `tests/test_calibration.py`: sliding windows and separate-window counts; high-normal = 95th percentile of window p99s, low-normal = 5th percentile of window TPS; one freak window does not set the bar; a length with fewer than 10 separate windows is not served; acceptance refuses a span below 95% of the rate, with errors above 1%, a second without commits or a long sample gap; drift ±25% flags, ±10% accepts; fit classifies each static difference as unexpected, age and growth as expected, a dead-row backlog as backlog; store round-trip, newest usable record chosen, refused/flagged never loaded, unknown format ignored
- [X] T003 Implement `resilience_tests/execution/workload/calibration.py`: NEEDS SIGN-OFF constants (`HIGH_NORMAL_PERCENTILE=95`, `LOW_NORMAL_PERCENTILE=5`, `MIN_SEPARATE_WINDOWS=10`, `SLIDE_STEP_S=10`, `KEEP_UP_SHARE=0.95`, `DRIFT_GUARD=0.20`, `MAX_AGE_S=7 days`, `DATA_LOWER_SLACK=0.05`, backlog rule, `OTHER_LOAD_FLAG_POINTS=10`, `LOGGING_ONLY_SETTINGS`); `normal_values()`, `served_lengths()`, `acceptance()`, `drift()`, `static_hash()`, `fit()`, `CalibrationStore` (dir under `driver_host.run_dir/calibrations`, save/list/load_usable/approve), `check_window()` and `effective_baseline()` (Framework §6.2 multiples)
- [X] T004 [P] Tests in `tests/test_back_to_normal.py`: a reference built from a calibration carries its source, is needed before any fault, and `describe()` names the calibration
- [X] T005 Extend `resilience_tests/execution/workload/recovered.py`: `Reference.source`, `reference_from_calibration(record, window_s)`, `describe()` naming the source
- [X] T006 [P] Tests in `tests/test_service_load.py`: parsing `/proc/stat` and `cpu.stat` deltas into machine busy %, steal %, service % and other %; the machine/limits fingerprint parsed from `nproc`, `/proc/meminfo` and `systemctl show`
- [X] T007 Implement `resilience_tests/execution/probes/service_load.py`: `ServiceLoadSampler` (5 s, one SSH connection, emits `service_load/sample`, `unavailable` once) and `machine_fingerprint(node)`
- [X] T008 Add `state_fingerprint()` to the adapter interface in `resilience_tests/adapters/base.py` and implement it in `resilience_tests/adapters/postgresql/adapter.py` (engine version, base settings from configuration file/command line, database size, dead and live rows)
- [X] T009 Implement `current_fingerprint()` in `resilience_tests/execution/workload/calibration.py`: adapter state + machine + workload used settings and clerk constants + run settings; and `run_settings_of(server_settings)` keeping only non-logging-only settings

## Phase 3: User Story 1 - Measure normal once and keep it (P1)

**Goal**: a calibration command that measures, accepts or refuses, compares with the previous record, and stores it.
**Independent test**: run it against a fake workload folder; a kept-up span is stored `accepted`; a slow one `refused`; a drifted one `flagged`.

- [X] T010 [P] [US1] Tests in `tests/test_calibration_run.py`: the run reads the workload's samples for its span, derives normal values for the served lengths, refuses before measuring on an outstanding ledger entry or a dead-row backlog, stores refused/flagged/accepted records, `--approve` turns flagged into approved, exit codes 0/1/2
- [X] T011 [US1] Implement `resilience_tests/control/calibrate.py`: `async calibrate(profile, node, folder, minutes, catalog, run_settings=None, ...)` (attach or start the workload, wait past warm-up, sample db activity and service load during the span, build and judge the record, store) and the CLI (`--env --config --minutes --with-settings-of --list --approve`)

## Phase 4: User Story 2 - Judge every baseline against measured normal (P1)

**Goal**: attached runs refuse without a valid calibration and never judge a baseline that is not normal.
**Independent test**: orchestrator tests with a fake calibration and fake samples.

- [X] T012 [P] [US2] Tests in `tests/test_calibrated_baseline.py`: refusal in init before server settings when no record fits (command named); a baseline 3× high-normal → wait, re-measure once, abort with the reason, no verdict; a normal second baseline → the fault proceeds; a baseline with p99 above the old file limit is not refused by that limit when calibrated; a window length the record does not serve → NOT_MEASURED abort; the first scenario's pre-baseline wait compares with the calibration
- [X] T013 [US2] In `resilience_tests/control/orchestrator.py` init: compute the fingerprint, load the usable record (run settings from the scenario), refuse when none or when the baseline length is not served, set `attached.calibration`, record `facts.calibration`
- [X] T014 [US2] In `resilience_tests/execution/workload/attached.py`: `AttachedWorkload.calibration`; `recovery()` compares with `reference_from_calibration()` when set (needed before any fault too)
- [X] T015 [US2] In `resilience_tests/control/orchestrator.py`: extract the baseline measurement into `_measure_baseline()`; in `_p_pre_fault` when calibrated: the calibration check replaces the file p99 limit, the rate floor stays; on failure wait until normal, re-measure once, re-check, abort

## Phase 5: User Story 3 - Health and verdict against the calibration (P2)

**Goal**: one definition of normal between scenarios and after the fault.

- [X] T016 [P] [US3] Tests: `wait_for_health` with a calibrated workload waits until normal against it (`tests/test_back_to_normal.py`); the verdict's effective baseline makes a recovery within 1.5× of a slow baseline but above 1.5× high-normal "not back to normal" and keeps impact measures on the own baseline (`tests/test_calibrated_baseline.py`)
- [X] T017 [US3] In `resilience_tests/control/orchestrator.py`: `_recovery_baseline()` (effective baseline) used where recovery and decomposition are computed; facts record both bounds

## Phase 6: User Story 4 - A whole session from one command (P2)

**Goal**: the session ensures a calibration, checks the fit before every scenario, re-calibrates under guards when asked, stops on unexpected changes, and lists calibrations in the report.

- [X] T018 [P] [US4] Tests in `tests/test_common_workload.py`: no record and no option → unhealthy with the command; no record with the option → calibrates then runs; data grown → guarded re-calibration only when the ledger is clean and health passes; a changed base setting → stops naming it; summary lists calibrations
- [X] T019 [US4] In `resilience_tests/control/common_workload.py`: `ensure_calibration()` after start, fit check and guarded re-calibration in `before_scenario`, health check with the calibration, `calibrations` in `summary()`
- [X] T020 [US4] Options `--calibrate-if-needed` and `--calibration-minutes` in `resilience_tests/conftest.py`, wired in `resilience_tests/test_scenarios.py`; calibrations listed in `resilience_tests/reporting/templates/index.html.j2`

## Phase 7: User Story 5 - Know why a baseline looked the way it did (P3)

- [X] T021 [P] [US5] Tests in `tests/test_calibrated_baseline.py`: checkpoints above the calibration's maximum for the window, more autovacuum workers than ever seen, and other load 10 points above the calibration's 95th percentile are each flagged in facts and disclosures and never refuse the scenario
- [X] T022 [US5] In `resilience_tests/control/orchestrator.py`: start `ServiceLoadSampler` with the baseline samplers; after the baseline compute its background events and other load from the stream and flag them against the record

## Phase 8: Polish

- [X] T023 [P] Document the calibration in `README.md` and `CLAUDE.md` (command, where records live, session options) and mark `docs/normal-calibration-proposal.md` as implemented by `specs/011-calibrated-normal`
- [X] T024 Run the full unit suite and the catalog checks; fix regressions
- [ ] T025 Live validation per `specs/011-calibrated-normal/quickstart.md` on `e2-u22-3` (by the engineer)

## Phase 9: Follow-ups from the first live run (9 Dec 2026)

- [X] T026 Record the machine during a calibration (FR-003 was only partly met: only the other load's 95th percentile was kept): host stats (CPU by kind, iowait, steal, run queue, swap) and the service-load probe (now also available memory and the database service's own memory) summarised in `record["machine"]`, raw samples in `<id>-machine.jsonl.gz`; each baseline's machine figures beside them in `facts.baseline_machine` (`resilience_tests/execution/workload/calibration.py`, `resilience_tests/control/calibrate.py`, `resilience_tests/execution/probes/service_load.py`, `resilience_tests/control/orchestrator.py`)
- [X] T027 Refuse a calibration while a scenario runs on the workload (an open run_start) or when any scenario mark falls inside its span, instead of relying on the acceptance check (`calibration.scenario_problems`, `control/calibrate.py`)
- [X] T028 Record the lab change `max_wal_size` 1GB → 8GB (D3) in `docs/infra-requirements.md`; ignore `reports/gate.txt` and `reports/runs/` in `.gitignore`

- [X] T029 Baseline check against the edge of normal itself: p99 ≤ high-normal, TPS ≥ low-normal (`BASELINE_P99_FACTOR`, `BASELINE_TPS_SHARE` = 1.0, NEEDS SIGN-OFF), replacing 1.5× / 80% which counted the tolerance twice (3a on 9 Dec: bound 177.9 ms → 118.6 ms, 1,510 → 1,888 TPS); the wait, the health check and the verdict keep the Framework §6.2 multiples (`resilience_tests/execution/workload/calibration.py`, tests)
- [X] T030 Drift guard compares only with the same database state (`CalibrationStore.latest_for`, same `static_hash`), as FR-007 says; `previous_for_workload` removed (9 Dec: a calibration at 896 TPS was flagged "−53%" against one at 1,997 TPS) (`resilience_tests/control/calibrate.py`, tests)
- [X] T031 The service's memory split from cgroup `memory.stat`: processes (anon), shared buffers (shmem), file cache (file − shmem); `memory.current` counts reclaimable cache and exceeded available memory (`resilience_tests/execution/probes/service_load.py`, `calibration.machine_summary`, summary line, tests)
- [X] T032 `--withdraw RECORD --reason TEXT`: a record found wrong is taken out of use (status `withdrawn`, never loaded or compared with, kept as evidence); 10 Dec: the calibration after the capacity test on unreloaded data had p99 > 100 ms in 8-17% of seconds for its whole span and was accepted only because nothing earlier matched (`CalibrationStore.withdraw`, `resilience_tests/control/calibrate.py`, tests)
- [X] T033 Before the baseline is measured again, wait until the workload's own last baseline-length window lies inside the calibrated edge of normal (`_await_inside_edge`, `INSIDE_EDGE_WAIT_S` 600 s, `calibration.last_window`); not settled in time: abort without measuring again (10 Dec: 3b re-measured at once, in the tail of 3a's validate phase) (`resilience_tests/control/orchestrator.py`, tests)
- [X] T034 Dead-row backlog judged per table against autovacuum itself: dead rows past 1.5x the table's own autovacuum trigger, no vacuum running, none for 10 min (`calibration.vacuum_backlog`, `VACUUM_BEHIND_FACTOR`, `VACUUM_BEHIND_S`, NEEDS SIGN-OFF; adapter `VACUUM_STATE_SQL` in `state_fingerprint`); replaces "dead-row share above 1.5x what the calibration saw" (10 Dec: refused normal running at 8.1% and 7.97%); a calibration is refused on a backlog even with no earlier record (`resilience_tests/control/calibrate.py`, tests)
- [X] T035 A dead-row backlog before a scenario is waited out (`BACKLOG_WAIT_S` 900 s, `BACKLOG_POLL_S` 30 s, NEEDS SIGN-OFF), at session start too; still behind: only that scenario is not run (`not_run`) and the session goes on; unexpected changes still stop the session; waits and not-run scenarios on index.html (`resilience_tests/control/common_workload.py`, `resilience_tests/test_scenarios.py`, `reporting/templates/index.html.j2`, tests)
- [X] T036 Review fixes: a scenario mark during a calibration refuses it at the next progress minute, not after the whole span; a record's `constants` name the baseline edge and the autovacuum rule too; a zero autovacuum trigger is judged, never a crash (`resilience_tests/control/calibrate.py`, `calibration.vacuum_backlog`, tests)
- [X] T037 Reloading the data inside a session instead of re-calibrating: `--fresh-load` (reload at the session start), `--reload-if-grown` (the only misfit is data grown past the calibration's size range: reload, the same calibration fits again; `calibration.only_grew`, `fit()["expected_kinds"]`), `--reload-before-each-scenario` (every scenario after the first on fresh data, one session and one report). A reload stops the workload (its end checks kept on index.html, a failed one shown as a problem), starts it with `--fresh-load` (service `_run`/`client.start`), waits past the warm-up and checks the fit again; refused for a workload the session did not start or with an outstanding ledger entry (`control/common_workload.py`, `conftest.py`, `test_scenarios.py`, `execution/workload/service/{client,cli}.py`, `index.html.j2`, tests)

## Dependencies

- Phase 2 blocks everything. US1 (T010-T011) and US2 (T012-T015) can proceed in parallel after it;
  US3 needs T014; US4 needs T011 and T014; US5 needs T007 and T013.
- Within each story: tests first, then code.

## Parallel examples

- T002, T004, T006 (different test files) together; then T003, T005, T007, T008 (different modules).
- After Phase 2: T010/T011 (US1) alongside T012-T015 (US2).

## Implementation strategy

MVP = Phase 2 + US1 + US2: a stored calibration and baselines judged against it. Then US3 (one
definition of normal), US4 (one-command sessions), US5 (flags). Each story keeps the suite green.
