# Tasks: NL-N-E01 CPU and Disk Limit on the Database Service (A1 + I9)

**Input**: `specs/015-nl-n-e01-resource-limit/` (spec.md, plan.md, research.md, data-model.md,
contracts/, quickstart.md)

**Tests**: required (constitution III, SC-002): every rule gets a test that fails for its own reason,
written before the code it tests and seen failing first.

**Organization**: by user story (spec.md): US1 CPU limit and proportion (P1), US2 lift, restore,
recovery and data (P1), US3 disk limit (P2), US4 monitoring and report-only evidence (P2).

## Format: `[ID] [P?] [Story] Description`

- **[P]**: can run in parallel (different files, no dependency on an unfinished task)
- **[Story]**: US1-US4; setup, foundational and polish tasks carry none

---

## Phase 1: Setup (the external-scenario IDs)

**Purpose**: `NL-N-E01a` must be a valid scenario ID before any catalog file can load.

- [X] T001 Test first in tests/test_catalog_e01.py: `NL-N-E01a`..`E01d` match the scenario-ID pattern and are lettered variants allowed; `NL-N-E01b` is found by the reference pattern in a description; a lettered Framework row (`NL-N-02a`) is still refused; an `E` scenario, like an `I` one, is left out of the Framework reconciliation and cannot be `env_sensitive` (NL-N is split entirely into internal `I` and external `E` sub-categories, the standards; no `NL-N-0x` entries)
- [X] T002 Extend `SCENARIO_ID_RE` and `SCENARIO_REF_RE` in catalog/schema.py with an external marker `E` beside `I` (`(?P<internal>I)?` becomes a kind group `I` or `E`), a property `external`, the variant rule ("only an internal or external scenario is run in lettered variants"), the reconciliation filter `if not sc.internal and not sc.external`, the env-sensitive refusal for `E` as for `I`, and the comment above the pattern explaining the two sub-categories (`I` internal: contention inside the database; `E` external: contention from outside it; their Framework source cited in `see_also`)
- [X] T003 [P] The same `E` alternative in the scenario-ID pattern of resilience_tests/reporting/cases.py (shared reporting code: a one-pattern change, agreed 31 Dec 2026 as the FR-024 exception, needed so reports and JUnit find `NL-N-E01a`) with a case in tests/test_catalog_e01.py

**Checkpoint**: `python -m catalog.schema --partial` still passes; T001 passes.

---

## Phase 2: Foundational (blocking prerequisites)

**Purpose**: the catalog vocabulary, the env-profile switches and the cgroup parsers every story uses.

- [X] T004 Tests first in tests/test_catalog_e01.py for the `ResourceLimit` checks, each refused for its own reason: `resource_limit` given with another fault type; fault type `resource_limit` without the block; `duration: permanent`; `section` not `os_ssh`; cpu with both or neither of `level_pct` / `level_of_measured_use`; cpu with `write_iops`; disk without `write_iops`; disk with a level field; `level_pct` outside 1-800; `level_of_measured_use` outside (0, 1); `needs_infra` without `service_limits`
- [X] T005 In catalog/schema.py: `InfraFeature` + `"service_limits"` (comment: "sudo systemctl set-property on the node's unit; cgroup v2 with the cpu and io controllers"); model `ResourceLimit` with fields exactly as data-model.md ("resource: cpu | disk_write_iops", "level_pct: int 1-800", "level_of_measured_use: float (0, 1)", "write_iops: int > 0", "confirm_within_s: float, default 60", "disk_at_limit_min: float, default 0.9", "zero_loss_below: float, default 0.05"); `Fault.resource_limit: ResourceLimit | None`; the checks of T004 in `Fault._driver_section` and the scenario validator
- [X] T006 [P] Tests first in tests/test_cgroup_parse.py with the texts read on BDB-QA-U22-3 on 30 Dec 2026 (`cpu.stat` with `usage_usec 74986593344` ... `nr_periods 0`, `cpu.max` `max 100000`, an empty `io.max`) and limited forms (`50000 100000`; `253:0 rbps=max wbps=max riops=max wiops=600`; an `io.stat` line `253:0 rbytes=... wbytes=... rios=... wios=... dbytes=0 dios=0`); a malformed or missing field raises, never returns 0
- [X] T007 [P] New resilience_tests/execution/cgroup.py: `parse_cpu_stat`, `parse_io_stat` (per `maj:min`), `parse_cpu_max` (quota_us or None for `max`, period_us), `parse_io_max` (per device: wiops / riops / wbps / rbps, `max` as None), `parse_proc_stat_cpu` (first line jiffies), `parse_pid_cgroup` (the `0::` path), `expected_cpu_max(pct)` (`f"{pct * 1000} 100000"`), `cgroup_dir(control_group)` (`/sys/fs/cgroup` + path)
- [X] T008 [P] `Alerting.source` literal + `"prometheus"` in resilience_tests/control/profile.py (the source class comes in US4; until then a profile naming it fails at load with the reason), with a profile test in tests/test_catalog_e01.py

**Checkpoint**: unit tests of T001-T008 pass; catalog checks pass.

---

## Phase 3: User Story 1 - A CPU limit throttles the database, and the slowdown stays in proportion (P1) MVP

**Goal**: NL-N-E01a/b/c apply a runtime CPU limit to the database's unit after the guard, prove it
landed, derive E01b/E01c from the measured use, and judge amplification, probe, crash.

**Independent test**: tests/test_resource_limit_driver.py and tests/test_resource_limit_fault.py
pass; NL-N-E01a validates in the catalog.

### Tests for User Story 1 (write first, see them fail)

- [X] T009 [P] [US1] tests/test_resource_limit_driver.py with a fake RemoteHost answering canned files: preflight passes when `/proc/<pid>/cgroup` is `0::/system.slice/shaktidb-resilience.service`; refused (FaultNotLanded) when it names another unit, when `postmaster.pid` cannot be read, when the unit is not active, when `cpu.max` is `50000 100000`, when `io.max` has `wiops=600`, when a `/run/systemd/system.control/<unit>.d/` drop-in exists; `inject` sends `sudo systemctl set-property --runtime shaktidb-resilience.service CPUQuota=50%` (through `privileged`, unit quoted, no `sh -c`); `confirm` with `cpu.max` read back as `max 100000` reverts and raises FaultNotLanded; `confirm` re-runs the guard
- [X] T010 [P] [US1] tests/test_resource_limit_fault.py, each rule failing for its own reason: E01b level from 1.3 cores = 104%, E01c = 78% (floor); a derived level of 0 = invalid; expected loss 0.615 with real loss 0.70 gives amplification 1.14 (pass) and 0.85 gives 1.38 (fail); expected loss 0.03 (below 0.05) uses `limit_tps_ratio_zero_loss` (0.97 pass, 0.93 fail) and amplification is NOT_APPLICABLE; `fault_confirmed` false when `nr_throttled` does not grow within 60 s of T0; `nr_throttled` growing in the baseline = invalid; probe at 5.2 s fails `probe_max_s <= 5`; a failed probe counts as over 5 s; a postmaster start-time change counts as a crash; no `cgroup` events in the hold = NOT_MEASURED (never 0); efficiency = (1 - TPS loss) / expected TPS ratio

### Implementation for User Story 1

- [X] T011 [US1] New resilience_tests/execution/injectors/resource_limit.py: `OsSshResourceLimitDriver` (`driver_name = "os_ssh"`, `fault_types = {"resource_limit"}`) per contracts/driver.md: `preflight` (unit active, `ControlGroup`, guard, no leftover limit, `*_before`), `aim_at` (`limit_pct`), `inject` (guard again, `set-property --runtime`), `confirm` (read back `cpu.max`, guard again, revert and FaultNotLanded on mismatch), `revert` (clear `CPUQuota=` and `IOWriteIOPSMax=`, read back, `cpu.stat` twice 3 s apart, raise when a limit still reads back); every command via `privileged(...)` or plain reads, profile fields `shlex.quote`d; register it in resilience_tests/execution/injectors/__init__.py
- [X] T012 [US1] New resilience_tests/control/faults/resource_limit.py: `CgroupSampler` (one `RemoteHost` held open from the baseline to the end of the recovery watch; every 1 s `cat <cg>/cpu.stat <cg>/io.stat; head -1 /proc/stat`, parsed with execution/cgroup.py; events `cgroup` with `late_s`, `cgroup_unavailable` on error, reconnect) and the connect probe sampler reusing the adapter's `probe_connect` (as connection_leak.py's `ProbeSampler`)
- [X] T013 [US1] `ResourceLimitFault(HeldFault)` in resilience_tests/control/faults/resource_limit.py, registered in resilience_tests/control/faults/__init__.py: `samplers`; `baseline_started` / `baseline_ended` (cores used from `usage_usec`, CPU per transaction from the baseline TPS; the offered rate from `ctx.attached_rate_tps`); `before_inject` (the level: `level_pct` or floor(`level_of_measured_use` x cores x 100), invalid at 0, `ctx.aim_fault_at({"limit_pct": n})`, facts `limit_pct` and `limit_derivation`); `measure` (fault_confirmed, expected_tps_ratio, expected_loss, limit_tps_loss, amplification or NOT_APPLICABLE, limit_tps_ratio_zero_loss or NOT_APPLICABLE, efficiency, throttled_share, throttled_s, probe_max_s, server_crash_restarts); `run_invalid` (leftover throttling in the baseline, derived level 0, baseline missed the planned rate, workload driver loop late as 2c's rules)
- [X] T014 [US1] catalog/NL/NL-N-E01a.yaml (`{resource: cpu, level_pct: 50}`), catalog/NL/NL-N-E01b.yaml (`level_of_measured_use: 0.8`), catalog/NL/NL-N-E01c.yaml (`0.6`) per contracts/catalog-entry.md: header comment citing Framework NL-N-02, the briefing card A1 + I9 and spec 015, the Framework row cited in the header comment and as "Framework §10.6" in the description (`see_also` takes catalog scenarios only), `needs_infra: [service_limits]`, `duration: 360`, the common `accept` list plus `amplification <= 1.25` and `limit_tps_ratio_zero_loss >= 0.95`, every number except data safety marked NEEDS SIGN-OFF

**Checkpoint**: US1 tests pass; `python -m catalog.schema --partial` passes with E01a-c.

---

## Phase 4: User Story 2 - The limit is lifted, verified gone, and service and data are intact (P1)

**Goal**: removal verified on release, at cleanup and from the kill switch; back to normal as 1a;
checkpoints, WAL directory and data safety judged.

**Independent test**: the US2 cases in tests/test_resource_limit_fault.py and
tests/test_resource_limit_driver.py pass.

### Tests for User Story 2 (write first)

- [X] T015 [P] [US2] In tests/test_resource_limit_driver.py: `revert` on a unit without a limit succeeds (idempotent); `revert` raises when `cpu.max` still reads `50000 100000`; `revert` reports `throttled_growth_after > 0` as not restored; `revert` after the database restarted during the hold (a new postmaster pid, still in the unit) clears the limit; the kill switch's `revert_outstanding` reverts a `resource_limit` ledger entry through `resolve_by_name("os_ssh", "os_ssh", profile, "resource_limit")` with the fake host
- [X] T016 [P] [US2] In tests/test_resource_limit_fault.py: `limit_restored` false when the revert detail shows a limit left or the counter still growing; `slo_tps_fraction()` is 0.95 and `slo_tps_window_s()` the sustain period (as analytics.py); a checkpoint started in the hold without a completion gives `checkpoints_incomplete == 1`; a WAL-directory peak of 1.6 x `max_wal_size` fails `wal_dir_peak_ratio <= 1.5`

### Implementation for User Story 2

- [X] T017 [US2] In resilience_tests/control/faults/resource_limit.py: `limit_restored` from the release detail; `slo_tps_fraction` / `slo_tps_window_s` as analytics.py; `phase_extension_s("recovery")` for a 300 s watch that ends when the customers are back; checkpoints and WAL directory by reusing bulk_load.py's `checkpoint_records`, `WalDirSampler` and the adapter's checkpoint counters and log parser (imported, not copied); the adapter methods they call (`observe_load_settings`, `checkpoint_log_entry`, `wal_directory_bytes`) stay in 5a's `BulkLoadSupport` group (decided while implementing: no change to 5a's code); on an engine whose adapter lacks them the hold's checkpoint and WAL measures are NOT_MEASURED and init refuses with the reason, never a pass; `max_wal_size` read in `observe_settings`
- [X] T018 [US2] `summary_lines` in resilience_tests/control/faults/resource_limit.py: the level and its derivation; `cpu.max` / `io.max` before, applied, after; the throttled share and time; expected vs actual TPS, amplification (or the zero-loss rule) and efficiency; the slowest probe; each checkpoint in the hold with its duration; back to normal; the disclosures of FR-023 added to `ctx.disclosures`

**Checkpoint**: US1 + US2 tests pass: E01a-c are complete in code.

---

## Phase 5: User Story 3 - A disk-write limit slows commits, and the cause is visible (P2)

**Goal**: NL-N-E01d puts `IOWriteIOPSMax=<pgdata> 600` on the unit and confirms it by the write rate
at the limit and the commit-flush waits.

**Independent test**: the US3 cases pass; NL-N-E01d validates.

- [X] T019 [P] [US3] Tests first in tests/test_resource_limit_driver.py: `inject` for disk sends `"IOWriteIOPSMax=/var/lib/resilience/pgdata 600"` (quoted as one argument); `confirm` records the `maj:min` of the `io.max` line with `wiops=600`; a read-back without it reverts and raises
- [X] T020 [P] [US3] Tests first in tests/test_resource_limit_fault.py: writes per second averaging 70% of the limit gives `fault_confirmed` false; 95% with the commit-flush wait share above the baseline's gives true; 95% without the wait rise gives false; the device's `io.stat` line is the one the read-back named; `amplification` and the zero-loss rule are NOT_APPLICABLE on the disk run; TPS and p99 are reported, not gated
- [X] T021 [US3] Disk path in resilience_tests/execution/injectors/resource_limit.py (`IOWriteIOPSMax=`, read-back device) and in resilience_tests/control/faults/resource_limit.py (`disk_writes_per_s_mean` from `wios` on the read-back device, `walsync_wait_share_baseline` / `_hold` from the run's `db_activity` samples counting `IO:WALSync` as analytics.py's `wait_evidence` reads them, `disk_device`, the disk `fault_confirmed`)
- [X] T022 [US3] catalog/NL/NL-N-E01d.yaml (`{resource: disk_write_iops, write_iops: 600}`) per contracts/catalog-entry.md

**Checkpoint**: all four entries validate; US1-US3 tests pass.

---

## Phase 6: User Story 4 - The throttling is visible to monitoring, and the report shows it (P2)

**Goal**: the counters reach Prometheus through node_exporter's text-file collector; one alert rule;
the report shows alerted yes/no and MTTD, never judged.

**Independent test**: tests/test_alert_source_prometheus.py passes; a run with `alerting.source:
none` reports "not recorded" and the same verdict.

- [X] T023 [P] [US4] Tests first in tests/test_alert_source_prometheus.py with fake HTTP answers: a firing sample gives `{"fired": True, "first_firing_wall_s": t}`; no firing sample while the throttling series has samples gives `fired: False`; no throttling series at all gives `fired: None` with the reason; Prometheus unreachable gives `fired: None`
- [X] T024 [US4] `PrometheusAlertSource` (`name = "prometheus"`) in resilience_tests/observability/alerts.py, registered in `_SOURCES`, using resilience_tests/observability/http_client.py: `query_range` on `observability.prometheus_url` for `ALERTS{alertname=..., alertstate="firing", env=..., node=...}` at 1 s steps over the window, the throttling series' presence checked before answering False
- [X] T025 [US4] In resilience_tests/control/faults/resource_limit.py: `throttling_alerted` via `ctx.alert_measure("throttling_alerted", "DatabaseCPUThrottled", t0_wall, end_of_watch_wall)` and `throttling_mttd_s` (first firing - T0) for the CPU runs, both report-only (not in any `accept`), with a test in tests/test_resource_limit_fault.py that a NOT_MEASURED alert leaves the verdict unchanged
- [X] T026 [P] [US4] New infra/monitoring/cgroup-textfile.sh (POSIX sh, no root; reads the unit's `cpu.stat`, writes `db_cgroup_cpu_*{unit="..."}` to `db_cgroup.prom.tmp`, renames to `db_cgroup.prom`, removes it when the cgroup is gone, sleeps 1 s) and infra/monitoring/cgroup-textfile.service (User=node_exporter, Restart=always), with the metric names exactly as contracts/monitoring.md
- [X] T027 [P] [US4] New infra/monitoring/prometheus-rules/resilience.yml (alert `DatabaseCPUThrottled`: `increase(db_cgroup_cpu_throttled_periods_total[15s]) > 0`); `rule_files` written by resilience_tests/observability/scrape_config.py, with its test
- [X] T028 [P] [US4] The throttling series (`db_cgroup_cpu_usage_seconds_total`, `..._periods_total`, `..._throttled_periods_total`, `..._throttled_seconds_total`) in resilience_tests/observability/metrics.py and a panel in resilience_tests/observability/dashboard.py; regenerate infra/monitoring/grafana/dashboards/resilience-run.json with `python -m resilience_tests.observability.dashboard --out ...`
- [X] T029 [US4] Operator section "Throttling counters (text-file collector)" in infra/monitoring/README.md: the folder, the node_exporter option, installing the script and its unit, the check (`curl -s localhost:9100/metrics | grep db_cgroup_cpu`), the Prometheus reload, and how to undo it

**Checkpoint**: all unit tests pass; the alert is report-only everywhere.

Implementation notes (31 Dec 2026): the 1-second samplers live in resilience_tests/execution/probes/resource_limit.py (a fault behaviour may not hold an SSH connection itself: tests/test_fault_behaviours.py); a failed health probe is its own gate `probe_failures == 0`; the drop-in folder under /run/systemd/system.control is recorded as evidence only, because a cleared property keeps its file.

---

## Phase 7: Polish and live validation

- [ ] T030 Run on the harness VM: `.venv/bin/python -m pytest tests -q` and `.venv/bin/python -m catalog.schema --partial` (all pass)
- [X] T031 Update docs/selected-noisy-neighbour-scenarios.md section 6 (IDs NL-N-E01a-d, the levels 80% / 60% of measured use replacing 200% / 150%, the 1.25 rule with the 5% zero-loss floor, alert report-only) and the "Next candidates" line of CLAUDE.md
- [ ] T032 After the VM checks (`sudo -l /usr/bin/systemctl set-property --runtime shaktidb-resilience.service CPUQuota=50%` exit 0; ShaktiDB running with its TPC-C data; the other clusters idle): add `service_limits` to `infra` and `alerting.source: prometheus` to envs/e2-u22-3.yaml
- [ ] T033 Live: a dry run of NL-N-E01a with `--stop-before-fault`, then one run each of E01a-E01d on e2-u22-3 (one scenario per session), the kill switch checked after one deliberately interrupted run (`cpu.max` back to `max 100000`)
- [ ] T034 3 runs per level and a results document like docs/code-improvement/p99-analysis-5a-5b-1a.md

---

## Dependencies and Execution Order

- **Setup (T001-T003)**: first; the catalog cannot load `E` IDs without it.
- **Foundational (T004-T008)**: after Setup; blocks every story.
- **US1 (T009-T014)**: after Foundational. MVP.
- **US2 (T015-T018)**: after US1 (same behaviour and driver files).
- **US3 (T019-T022)**: after US1 (extends the driver and behaviour); independent of US2's summary.
- **US4 (T023-T029)**: the alert source, monitoring files and dashboard (T023, T024, T026-T029) only
  need Foundational and can run beside US1-US3; T025 needs T013.
- **Polish (T030-T034)**: after all stories; T032-T034 need the VM (ShaktiDB back, sudo checked).

Within each story: the tests first (seen failing), then the code, then the catalog entries.

## Parallel Opportunities

- T003, T006-T008 in parallel (different files).
- In US1: T009 and T010 together; then T011 (driver) and T012 (sampler) touch different files.
- US4's T023, T026, T027, T028 in parallel with each other and with US1-US3.

## Implementation Strategy

1. **MVP**: Setup + Foundational + US1 + US2 = NL-N-E01a complete and safe (limit applied, judged,
   removed, verified). Stop and validate with unit tests.
2. Add US3 (E01d, the disk run).
3. Add US4 (the alert evidence and the operator's monitoring steps).
4. Polish and the live runs once ShaktiDB is back on e2-u22-3.
