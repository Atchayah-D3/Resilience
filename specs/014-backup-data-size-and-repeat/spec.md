# Feature Specification: Backup at peak on comparable data -- size rule, longer watch, job variants, repeated sessions

**Feature Branch**: `scenario-attach-workload` (spec directory `014-backup-data-size-and-repeat`)

**Created**: 2026-12-18 (written after the implementation: commits `2268fd1`, `5660ec3`, `f0df20b`)

**Status**: Implemented and run live (15-18 Dec 2026)

**Input**: User descriptions, in order:
1. "If we run with 1 or 2 parallel jobs only, will the TPS and the p99 work properly?" -> job variants.
2. "My lead told that if the % of deviation is consistent, then we can make it as the threshold" and
   "all the 5 runs are initially reloaded right? If this scenario runs after another scenario, then it
   will have different size of db ... what to do now?" -> the size rule and a longer watch.
3. "I want another 6b three runs without the reload between each one and have to analyse that" ->
   `--repeat` and `--allow-data-growth`.

**Framework position**: no new pass line. Back to normal stays Framework §6.2 (60 s). The 5% size
limit is **NEEDS SIGN-OFF**.

## Clarifications

### Session 2026-12-16/17

- Q: Why a size rule? -> A: A backup's cost grows with what it copies and how long it holds its
  snapshot. Lines set on data near the loaded size (30 GB) are not comparable on grown data. Five
  6b runs on fresh data gave TPS lost 24-29%; the rule keeps every run in that regime.
- Q: Grown against what? -> A: The approved calibration's loaded size (`ranges.database_bytes[0]`).
  Unknown size or no calibration: not ok (never assumed fine).
- Q: What happens when the data grew more? -> A: A session that started the workload reloads the data
  first; a session attached to someone else's workload does not run the scenario (says why). A run
  started on its own aborts with "reload the data first".
- Q: How long is back to normal watched? -> A: `recovery_watch_s` (default 600 s) after the job ends;
  the watch ends as soon as the service is back to normal. The line stays 60 s (Framework §6.2);
  the watch only shows when it does recover.
- Q: Studying grown data on purpose? -> A: `--allow-data-growth` turns the size rule off for a
  session, discloses it in every run's report, and records the growth; `--repeat N` runs the
  selected scenarios N times on one workload (rounds A, B, A, B ...).

## Requirements

- **FR-001**: `Scenario.max_data_growth_pct` (0-100, optional). Set to 5 on NL-N-I06a/b/e/f.
- **FR-002**: The run records `facts.calibration.loaded_bytes` and `facts.data_growth_at_start`
  {ok, growth_pct, size, loaded, max_pct, allowed}; above the limit it aborts unless allowed.
- **FR-003**: The common-workload session checks the size before such a scenario (`size_checks` in its
  summary) and reloads or skips as clarified.
- **FR-004**: Backup faults measure `data_growth_at_dump_pct` (the size at the job's start) and
  print it in the summary.
- **FR-005**: `LogicalBackup.recovery_watch_s` and `PhysicalBackup.recovery_watch_s` (60-3600 s,
  default 600) extend the recovery phase by watch + sustain window + slack - the profile's bound.
- **FR-006**: Scenario variants NL-N-I06e (1 job) and NL-N-I06f (2 jobs): copies of 6b with the same
  pass lines.
- **FR-007**: `--repeat N` (N >= 1; test ids end `-r1..-rN`) and `--allow-data-growth` (pytest options).
  With allowed growth the run discloses "Run on grown data on purpose ... not a verdict on them".

## Success Criteria

- **SC-001**: Unit tests for each rule (common workload, calibrated baseline, logical backup).
- **SC-002**: Live: 6b on fresh data, its size check passes; 6b repeated with allowed growth shows
  the growth per run. Both done (results in tasks.md).
