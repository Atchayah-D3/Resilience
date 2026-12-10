# Data Model: Calibrated "normal"

## CalibrationRecord

One measurement of normal for one database state. Stored as one JSON file (format:
[contracts/calibration-record.md](contracts/calibration-record.md)).

| Field | Meaning | Rule |
|---|---|---|
| `id` | `calibration-<workload>-<UTC time>` | unique; the file name without `.json` |
| `created_wall`, `span_wall` | when it was made; the measured span `[from, to]` | span after the workload's warm-up |
| `workload` | the workload settings file name and its used settings | from the workload service's info |
| `fingerprint` | see Fingerprint | taken at the start of the span |
| `ranges` | `database_bytes` [min, max], `dead_share` [min, max] seen in the span | from db state samples |
| `normal` | `{window_s: NormalValues}` for each served length | only lengths with ≥ `MIN_SEPARATE_WINDOWS` separate windows |
| `background` | `{window_s: {max_checkpoints, max_autovacuum_workers}}`, `other_load_p95_pct` | from db_activity and service_load samples |
| `machine` | CPU busy, iowait, steal, run queue, swap in/out (vmstat); the database service's own CPU and memory (total, and split into processes, shared buffers and file cache), the other software's CPU, available memory (service_load): median, p95, max (available memory also p5, min) | recorded, never judged; raw samples in `<id>-machine.jsonl.gz` |
| `acceptance` | `{kept_up_share, error_share, seconds_without_commit, longest_gap_s, problems[]}` | |
| `previous` | id of the latest accepted/approved record for the same database state (same `static_hash`: a different rate or setting is a different state, never compared), and the drift per length | |
| `status` | `refused` / `flagged` / `accepted` / `approved` | see states |
| `reasons` | why refused or flagged | non-empty unless accepted/approved |
| `constants` | the values used (percentiles, windows, keep-up, drift, slack) | so a record shows what it was judged by |

**States**: `refused` (acceptance failed; kept on disk for evidence, never used) · `flagged` (drift
beyond the guard; never used automatically) · `accepted` (usable) · `approved` (a flagged record a
person approved with `--approve`; usable) · `withdrawn` (a record a person found wrong, e.g. measured on a disturbed
database, taken out of use with `--withdraw ID --reason`; kept with who, when, why and its former status;
never loaded or compared with again). Only `accepted` and `approved` are ever loaded for checks.

## NormalValues (per window length)

| Field | Meaning |
|---|---|
| `window_s` | the window length |
| `separate_windows`, `sliding_windows` | how many of each the span held |
| `high_normal_p99_ms` | 95th percentile of the sliding windows' p99 |
| `low_normal_tps` | 5th percentile of the sliding windows' TPS |
| `median_p99_ms`, `median_tps` | for the report |

## Fingerprint

| Part | Contents | Kind of difference |
|---|---|---|
| `engine` | version string | unexpected |
| `settings` | base server settings `{name: value}` (source: configuration file / command line) | unexpected |
| `machine` | target CPU count, memory kB | unexpected |
| `limits` | the database service's CPU/memory/IO limits | unexpected |
| `workload` | used settings + clerk constants | unexpected |
| `run_settings` | a scenario's speed-affecting server settings (normally `{}`) | unexpected |
| `static_hash` | SHA-256 of the canonical JSON of the six parts above | lookup key |
| (current only) `database_bytes`, `dead_share`, `vacuum`, `now` | size and age compared with the record's `ranges` and age; `vacuum` (per table: dead rows, autovacuum trigger, vacuuming now, seconds since the last vacuum) judged on its own | growth/age: expected; a table autovacuum is behind on: backlog |

## Fit

`fit(record, current) -> {ok, expected[], unexpected[], backlog[]}`: `ok` only when all three lists
are empty. Each entry names the part and both values.

## CalibrationCheck (one comparison)

| Field | Meaning |
|---|---|
| `what` | `health`, `before_baseline`, `baseline`, `verdict_bound` |
| `calibration_id`, `window_s` | which record and length |
| `p99_ms`, `tps` | the values compared |
| `p99_bound_ms`, `tps_min` | baseline check: high-normal, low-normal (the edge of normal itself); wait before the baseline and health check: 1.5 × high-normal, 0.8 × low-normal (Framework §6.2 multiples) |
| `outcome` | `normal` / `not_normal` / `not_measured` (a missing value or length: fails) |

## SessionCalibrationLog

A list in the session summary: `{id, when, why ("stored", "calibrated: none valid",
"re-calibrated: data grew", ...), status, normal (60 s and baseline lengths), previous id, drift}`.
