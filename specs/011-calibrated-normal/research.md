# Research: Calibrated "normal" for the common workload

Each decision: what was chosen, why, and the alternatives considered. Background and the team's two
reviews: `docs/normal-calibration-proposal.md` (v3).

## R1. Which runs are checked against a calibration

- **Decision**: every scenario run **attached to the common workload** (sessions with
  `--common-workload` or `--attach-workload`), including a session with a single scenario. Runs
  that drive their own workload (the older NL-C/NL-M scenarios) keep today's checks and disclose
  "not checked against a calibration (own workload)".
- **Rationale**: a calibration describes one workload's behaviour; the common workload is the one
  every R5 scenario runs on. "A scenario run alone" in the spec is a single scenario on the common
  workload. Calibrating each scenario's private workload is a separate, larger change.
- **Alternatives**: require a calibration for every run (rejected: every own-workload scenario would
  need its own 2-hour calibration before any run, out of scope).

## R2. Where records live

- **Decision**: JSON files on the harness host, `<driver_host.run_dir>/calibrations/`, one file per
  calibration (`calibration-<workload>-<UTC time>.json`), found by scanning.
- **Rationale**: evidence belongs on the driver host (Arch §6.2; the run folders and the injection
  ledger are already there); a record must survive a data reload of the target; the target is
  observed, not written.
- **Alternatives**: the target's meta table, as the capacity test does (rejected: lost on reload,
  and a write to the target).

## R3. What a calibration measures from

- **Decision**: the common workload's own 1-second samples (`metrics-1s.jsonl` in its run folder:
  commits, summable latency histograms, errors, drops, unknown outcomes), plus the `db_activity`
  snapshots (checkpoints, autovacuum workers, dead/live rows) and the new service-load samples,
  for the measured span.
- **Rationale**: the checks read exactly these samples, so calibration and checks compare like with
  like (same rate, same latency definition, same histogram buckets).
- **Alternatives**: a separate measuring driver (rejected: different clients, different numbers).

## R4. Normal values and window lengths

- **Decision**: for each window length served, sliding windows every `SLIDE_STEP_S = 10` s over the
  measured span; each window's p99 from the merged histograms and its TPS from commits/seconds;
  **high-normal p99** = 95th percentile of the window p99s, **low-normal TPS** = 5th percentile of
  the window TPS values (NEEDS SIGN-OFF). A length is served only if the span holds at least
  `MIN_SEPARATE_WINDOWS = 10` separate windows of it (NEEDS SIGN-OFF). Lengths served: 60 s (the
  Framework §6.2 window used by health and wait checks) plus every distinct baseline duration in the
  catalog that fits.
- **Rationale**: the agreed design; 95th/5th leave rare-but-normal windows in and freak windows out;
  10 separate windows is the review's rule.
- **Alternatives**: maximum and minimum (one freak window sets the bar); sub-windows for 10-minute
  baselines with "at most 1 of 5 above" (rejected by the engineer in favour of 2-hour calibrations).

## R5. Calibration acceptance and drift

- **Decision**: accept only if measured TPS ≥ `KEEP_UP_SHARE = 0.95` × the workload's configured
  rate over the span, failed transactions ≤ the workload's own `MAX_ERROR_SHARE` (1%; business
  rollbacks are not errors), no second without a commit, no sample gap longer than the analysis
  bound, and every served length has enough separate windows. Compare with the latest accepted record
  for the same database state (same static fingerprint; a different rate is a different state, 9 Dec 2026): any served length whose high-normal p99 or low-normal TPS differs by more
  than `DRIFT_GUARD = 0.20` in either direction → status **flagged** (stored, not used until a person
  approves it with `--approve`). NEEDS SIGN-OFF: 0.95, 0.20.
- **Rationale**: a calibration that did not keep up would set "normal" too slow; drift either way
  means something changed or the previous calibration was taken on a bad day.

## R6. Background events and other load

- **Decision**: a new OS probe samples every 5 s over SSH: `/proc/stat` (busy and steal jiffies) and
  the database service's cgroup `cpu.stat` (`usage_usec`; cgroup path from
  `systemctl show -p ControlGroup --value <service>`, readable without root). It emits
  `service_load/sample` with machine busy %, steal %, service % and **other %** (machine busy minus
  the service, in % of all cores). `db_activity` samples give checkpoint counts and autovacuum
  workers. The calibration stores, per served length, the highest checkpoints-per-window and the
  highest autovacuum-worker count seen, and the 95th percentile of other load. A baseline exceeding
  any of these is **flagged** in facts and disclosures, never refused (`OTHER_LOAD_FLAG_POINTS = 10`
  percentage points above the calibration's 95th percentile, NEEDS SIGN-OFF).
- **Rationale**: the review's points 3 and 9 (record and flag first; refusal threshold later, from
  data).

## R7. The fingerprint

- **Decision**: two parts.
  - **Static part** (any difference is a different database state): engine version; base server
    settings (every setting whose source is a configuration file or the command line, name → value);
    target CPU count and memory; the database service's limits (`CPUQuotaPerSecUSec`, `MemoryMax`,
    `MemoryHigh`, `CPUWeight`, `IOWeight` from `systemctl show`); the workload's behaviour (its used
    settings: profile, clerks, rate, latency origin, session settings, TPC-C layout; and the clerk
    constants: give-up limits, cancel wait, sample interval, transaction mix minimums); the run
    settings (a scenario's speed-affecting server settings, empty for the normal record). Hashed
    (SHA-256 of canonical JSON) for lookup; the parts are kept for naming differences.
  - **Ranges**: database size seen during calibration (valid from `DATA_LOWER_SLACK = 5%` below its
    minimum up to its maximum); dead-row share seen (recorded for the
    reports); age ≤ `MAX_AGE_S = 14 days` (7 until 21 Dec 2026). NEEDS SIGN-OFF. A **backlog** is judged per table against
    autovacuum itself (10 Dec 2026): dead rows past `VACUUM_BEHIND_FACTOR = 1.5` × the table's
    autovacuum trigger, no vacuum running on it and none for `VACUUM_BEHIND_S = 600` s.
- **Rationale**: the review's points 3 and 5; behaviour constants fingerprinted automatically
  (cannot be forgotten, a log-message change does not force a re-calibration).

## R8. Fit classification

- **Decision**: `fit(record, current)` returns problems in three kinds:
  **expected** (age passed; database grown above the range) → re-calibrate when asked;
  **unexpected** (any static difference: version, settings, machine, limits, workload behaviour,
  run settings) → stop, naming each difference;
  **backlog** (a table autovacuum has fallen behind on, `vacuum_backlog`) → stop with the reason
  (waiting for autovacuum is a later improvement).
  At session start, "no record matches the static part" is **missing** → calibrate when asked,
  else refuse with the command.

## R9. Session integration (`control/common_workload.py`)

- **Decision**: after the workload runs past its warm-up, `ensure_calibration()`: use the newest
  accepted/approved record matching the static fingerprint and ranges; otherwise calibrate now
  (`--calibrate-if-needed`), else mark the session unhealthy with the command. `before_scenario`:
  cooldown → fit check against the session's record (a backlog → waited out, `BACKLOG_WAIT_S` 900 s
  looking every `BACKLOG_POLL_S` 30 s; still there → only this scenario not run, the session goes on;
  an unexpected change → the session stops; only grown data with `--reload-if-grown` → a guarded reload
  of the data (10 Dec 2026), the same calibration fits again; other expected → guarded re-calibration when asked:
  only with no outstanding ledger entry and after the health check passes; result used only if
  accepted) → health check against the calibration. The first scenario's health check is the
  session-start check (replaces the session reference). Each calibration used or made is appended
  to the session summary, shown on `index.html`.

## R10. Orchestrator integration

- **Decision**:
  - **init**, right after attaching and **before** any server setting is applied: compute the
    current fingerprint (with the scenario's speed-affecting settings as run settings), load the
    matching valid record, refuse (PhaseAbort) if none or if it cannot serve the baseline's window
    length; hand it to the attached workload so `recovery()` compares with it (first scenario
    included).
  - **baseline**: start the service-load sampler with the other samplers; after the baseline,
    compute background events and other load in the window and flag them.
  - **pre_fault**: when calibrated, the hand-written p99 limit no longer decides; the baseline must
    have p99 ≤ high-normal and TPS ≥ low-normal for its window length (the edge of normal itself; changed
    on 9 Dec 2026 from 1.5× / 80%, which counted the tolerance twice: with one re-measure a healthy baseline
    is wrongly aborted about 0.25% of the time), plus the existing rate floor. If not: wait until the workload's own last baseline-length window is inside the edge of normal (bounded, 10 min; added 10 Dec 2026), then the existing back-to-normal wait, measure the baseline once more
    (the measuring part of the baseline phase, extracted), check again, abort if it fails.
  - **verdict**: the recovery is judged against an **effective baseline**: TPS = max(baseline,
    low-normal), p99 = min(baseline, high-normal) for the baseline's length, so "back to normal"
    holds against both (FR-017) without changing `rto_decomposer`.

## R11. `recovered.py`

- **Decision**: `Reference` gains `source` ("workload reference" / "calibration <id>");
  `reference_from_calibration(record, window_s=60)` builds one from the record's 60 s normal values
  (p99 = high-normal, TPS = low-normal); `AttachedWorkload.recovery()` uses it when a calibration is
  set (needed even before any fault). `describe()` names the source.

## R12. The calibrate command

- **Decision**: `python -m resilience_tests.control.calibrate --env ENV --config WORKLOAD.yaml
  [--minutes 120] [--with-settings-of SCENARIO] [--approve RECORD] [--list]`. Attaches to the running
  common workload if it is the configured one, else starts it and stops it at the end. Refuses on an
  outstanding ledger entry or a dead-row backlog. Exit 0 accepted/approved, 1 refused, 2 flagged.
  `--with-settings-of` applies the scenario's speed-affecting settings through the ledgered
  server-settings driver and restores them after.

## R13. Pytest options

- **Decision**: `--calibrate-if-needed` (allow calibration at session start and guarded
  re-calibration), `--calibration-minutes` (default 120). No option to switch the check off.

## R14. Testing

- **Decision**: unit tests for every rule with fakes, each new criterion with a negative case that
  fails for the reason under test (constitution III): normal values on synthetic samples (a freak
  window does not set the bar; too few separate windows refuses the length); acceptance (not kept up
  → refused); drift (+25% → flagged, −25% → flagged); fit (each static difference → unexpected; age
  and growth → expected; backlog); baseline check (3× → abort after one re-measure; one checkpoint →
  accepted); effective baseline (row 3 of the proposal's table → not back to normal); refusal before
  server settings; session flows. Live: quickstart on `e2-u22-3`.
