# Research: NL-N-I05a Bulk Load / Checkpoint Storm

Decisions the spec left to the plan, each with what was considered.

## R1. Where the WAL rate and the checkpoint counters come from

- **Decision**: the existing database activity sampler (`db_activity/sample`, every second:
  `wal_lsn_bytes`, `checkpoints.{timed, requested, write_time_ms, sync_time_ms, buffers_written}`,
  `dead_tuples`, `longest_transaction_s`) for the evidence and the baseline WAL rate; the loader's
  progress poll (one query a second: WAL position, `pg_stat_progress_copy`) for the stop decision.
- **Rationale**: FR-022 (reuse); the sampler already runs from the baseline to validate.
- **Alternatives**: a second per-second WAL sampler in 5a (duplicate evidence, more load).

## R2. Checkpoint start, completion and duration

- **Decision**: the server log the harness already tails (`log_line` events), parsed by an adapter
  method (`checkpoint_log_entry`): `checkpoint starting: <flags>` and `checkpoint complete: ...
  total=N s`. Pairs are taken in order (one checkpointer). A checkpoint is "forced by WAL" when its
  flags include `wal`. The log tailer runs until cleanup, so the measure step waits (bounded) for the
  last completion line.
- **Rationale**: PostgreSQL 17's `pg_stat_checkpointer` has no completed-checkpoint count; the log is
  the only per-checkpoint record (`log_checkpoints` is on; off: not measured, a finding).
- **Alternatives**: `pg_control_checkpoint()` (superuser / pg_monitor; gives only the last one).

## R3. The WAL directory's size

- **Decision**: `du -sbH <pgdata>/pg_wal` as the cluster's OS user over SSH every 10 s, from the
  baseline to validate (a sampler of the behaviour); unreadable is recorded, never a number.
- **Rationale**: the harness login has no pg_monitor for `pg_ls_waldir()`; `-H` follows a `pg_wal`
  that is a link to another volume.

## R4. The loader

- **Decision**: a process of its own (multiprocessing, spawn), as 2c's storm: one asyncpg connection
  as the loader login (`application_name = resilience-loader`), one `COPY resilience_load.order_import
  (<columns>) FROM STDIN (FORMAT csv)` fed from an async generator that reads the data file in 1 MiB
  blocks cut at a line end, again and again. One statement is one transaction: the rows are committed
  when the COPY ends. It records its own CPU and event-loop lag every second.
- **Rationale**: the harness's main loop (log reader, samplers, probes) must neither slow the load nor
  be slowed by it (2c's lesson, 9 Dec 2026). Counting newlines per block counts the rows sent exactly.
- **Alternatives**: `psql \copy` over SSH from the target (the load would then come from the target
  host itself, not a client); batches (that is run 5b).

## R5. When the load ends

- **Decision**: the behaviour asks the loader to finish (end the COPY at a line end: commit) when the
  WAL written since the COPY started reaches `wal_target_x_max_wal_size` x `max_wal_size` (read from
  the server), or when `fault.duration` is reached; the loader ends it itself at the row cap. T1 is
  the commit.
- **Rationale**: the WAL target is the point of the test; the caps protect the disk and the session.

## R6. The row cap the run uses, and the disk guard

- **Decision**: the run's row cap is `min(row_cap, row_cap_margin x WAL target / pilot WAL bytes per
  row)` (margin 1.25). Before the fault the data filesystem must have, free:
  `run cap x pilot disk bytes per row` (table + both indexes) `+ max(0, 1.5 x max_wal_size - pg_wal
  now)` `+ disk_reserve_gb` (10 GB: the session's TPC-C growth, the end checks' temporary tables and a
  margin); and the used share afterwards must stay below the environment's standing abort
  (`safety.max_data_fs_used_pct`). Otherwise the run is invalid.
- **Rationale**: SC-004 (refused before, never stopped by the standing abort). With the catalog's 100 M
  rows alone the worst case (~20 GB + WAL + reserve) would refuse runs the WAL target never needs.
- **Alternatives**: the catalog cap alone (refuses most runs on 44 GB free); no guard (spec forbids).

## R7. What "fault confirmed" is

- **Decision**: from the load's own record (driver): the COPY committed with at least one row, and the
  server's requested-checkpoint counter rose by at least `forced_checkpoints_min` between the COPY's
  start and its commit. The storm's strength against the baseline (`load_wal_rate_ratio >= 5`) and the
  forced checkpoints in the log (`forced_checkpoints_logged >= 3`) are their own rules.
- **Rationale**: the driver's confirmation sees the target, not the run's events; both other rules
  still stop a pass.

## R8. TPC-C response-time rule

- **Decision**: `capacity.RESPONSE_LIMIT_MS` (New-Order, Payment, Order-Status, Delivery 5 s;
  Stock-Level 20 s, Clause 5.2.5.3) on the worst one-second p90 of each type in the load window
  (`load_response_time_ok`), the capacity check's conservative reading.
- **Rationale**: FR-022 (reuse). Every second within its limit implies the window's 90% is, so the
  reading can fail a good run but never pass a bad one. Delivery runs interactively here: 5 s, not the
  80 s of a deferred Delivery (the spec said 80 s; corrected).

## R9. Limits from the server inside the rules

- **Decision**: measures `checkpoint_timeout_s`, `max_wal_size_bytes`, `back_to_normal_limit_s`
  (`checkpoint_timeout_s + 60`); rules compare measures (`rto_to_slo_s <= back_to_normal_limit_s`,
  `wal_dir_peak_ratio <= 1.5`, `checkpoint_over_timeout == 0`).
- **Rationale**: a typed-in 300 s would be wrong the day the operator changes the setting.

## R10. Cleanup handles

- **Decision**: the schema `resilience_load` (harness-owned, holds only the load table) and the tag
  `resilience-loader`. Revert, idempotent and from a fresh process: stop the in-process loader if any
  (an unfinished COPY is rolled back), end tagged sessions as the cluster's OS user, `DROP SCHEMA
  resilience_load CASCADE`. The next run's preflight does the same before it starts.

## R11. The pilot

- **Decision**: `python -m resilience_tests.control.load_pilot --env <profile>`, with NO workload:
  generates the data file when missing (refuses below 10 GB free on the harness), loads it for 60 s
  into a fresh load table, measures WAL bytes per row, disk bytes per row (table + indexes), rows/s and
  WAL MB/s, the loader's CPU, drops the table, stores per node in `<run_dir>/bulk-load-pilot.json` with
  what it depends on (pilot version, harness host, CPUs, server version, the file's rows and seed). A
  run refuses a missing pilot or one whose identity differs. The pilot reports when its WAL rate is
  below 5 x `--baseline-wal-mb-s` (default 7, recent runs).

## R12. Held-back cleanup

- **Decision**: evidence only: the rise of `dead_tuples` and the longest transaction over the load
  window, from the activity samples.
