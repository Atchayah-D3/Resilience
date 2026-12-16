# Data Model: NL-N-I05a

## Catalog: `fault.bulk_load` (BulkLoad)

| Field | Default | Rule |
|---|---|---|
| `wal_target_x_max_wal_size` | 3.0 | > 0; the load ends once this x `max_wal_size` of WAL was written since the COPY started (NEEDS SIGN-OFF) |
| `row_cap` | 100000000 | >= 1; most rows sent (NEEDS SIGN-OFF) |
| `row_cap_margin` | 1.25 | >= 1; the run's cap is at most this x the rows the pilot says the WAL target needs |
| `file_rows` | 8500000 | >= 1000; rows in the data file (about 1 GB); must equal the file's own record |
| `passes_max` | null | >= 1 or null (as many as the WAL target needs) |
| `forced_checkpoints_min` | 3 | >= 1; checkpoints forced by WAL during the load, by the server's counter (fault_confirmed) and in the log (forced_checkpoints_ok) (NEEDS SIGN-OFF) |
| `wal_rate_ratio_min` | 5.0 | > 0; the WAL rate in the load's first minute against the baseline's (load_wal_rate_ok) (NEEDS SIGN-OFF) |
| `first_minute_s` | 60 | > 0; the window of the WAL-rate rule |
| `disk_reserve_gb` | 10 | >= 0; free space kept beyond the load and the WAL growth (NEEDS SIGN-OFF) |

`fault.duration` (seconds) is the time cap. Catalog checks: `bulk_load` needs `requires: [bulk_load]`,
`needs_infra: [loader_login]`, `workload.profile: tpcc`, and seconds in `fault.duration`.

## Environment: `node.loader` (DbEndpoint)

The operator's loader login (`loader_role`), password in `~/.pgpass`. Required by infra `loader_login`.

## Load table (target, harness-owned)

`resilience_load.order_import`: `import_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY`, `w_id int`,
`d_id int`, `o_id int`, `ol_number int`, `item_id int`, `supply_w_id int`, `quantity int`,
`amount numeric(6,2)`, `delivery_d timestamptz`, `dist_info char(24)`, `note text`;
`WITH (autovacuum_enabled = false)`; index `order_import_item_id` on `item_id`. Grants to the loader
login: USAGE on the schema, INSERT on the table. Lifecycle: created by the driver's inject, counted and
dropped in validate, dropped again by cleanup / the next init / the kill switch.

## Data file (harness host)

`<driver_host.run_dir>/bulk-load/order-import.csv` (CSV, no header, the columns above except
`import_id`) and `order-import.json`: `{version, seed, rows, bytes, sha256, created_wall}`.

## Pilot record (harness host)

`<driver_host.run_dir>/bulk-load-pilot.json`, per node: `pilot_version`, `harness_host`, `harness_cpus`,
`server_version`, `file_rows`, `file_seed`, `measured_wall`, `seconds`, `rows`, `rows_per_s`,
`wal_bytes`, `wal_bytes_per_row`, `wal_mb_s`, `disk_bytes_per_row`, `loader_cpu_pct_mean`,
`loader_cpu_pct_max`.

## Run records (results.json facts)

- `bulk_load`: the injection detail (table, login, run cap, file, pids, t0).
- `load_progress` events (per second during the load): `wal_bytes`, `rows_sent`, `tuples_processed`,
  `phase`.
- `bulk_load/wal_dir` events (every 10 s): `bytes` (or `wal_dir_unavailable` with the error).
- facts: `load_guard` (the disk guard's figures), `load_pilot`, `hold` (the load window, ended_by),
  `load_finish`, `bulk_load_state`, `load_wal_rates_mb_s`, `load_checkpoints` (each: start, flags,
  completed, duration), `load_cycles` (per forced checkpoint: WAL-directory peak, duration, customers'
  p99), `load_p90_max_ms`, `loader_load`, `load_held_back`, `load_rows` (sent / copied / in table),
  `load_table_at_check`, `load_revert`. The loader login's attributes are part of `settings_unchanged`.

## Measures

Judged: `fault_confirmed`, `load_wal_rate_ok`, `forced_checkpoints_ok`, `oltp_tps_ratio`,
`oltp_p99_ratio`, `load_response_time_ok`, `checkpoints_incomplete`, `checkpoint_over_timeout`,
`wal_dir_peak_ratio`, `load_rows_difference`, `rto_to_slo_s` vs `back_to_normal_limit_s`,
`load_table_checked`, `writer_max_gap_s`, `server_crash_restarts`, `loader_sessions_left`, `load_table_left`, `settings_unchanged`, and the data-safety gates.
Reported: `load_wal_rate_ratio`, `forced_checkpoints_logged`, `load_rows_sent`, `load_rows_in_table`, `load_passes`, `load_duration_s`, `load_wal_bytes`,
`baseline_wal_mb_s`, `load_wal_mb_s`, `forced_checkpoints_counter`, `checkpoint_max_s`,
`wal_dir_peak_bytes`, `loader_cpu_pct_mean`, `dead_tuples_held_back`, `checkpoint_timeout_s`,
`max_wal_size_bytes`, `back_to_normal_limit_s`.

## States of the load (loader process `phase`)

`connected` -> `streaming` -> (`finishing` ->) `committed` | `failed` | `aborted`; `ended_by`:
`wal_target`, `time_cap`, `row_cap`, `passes`, `error`, `abort`.
