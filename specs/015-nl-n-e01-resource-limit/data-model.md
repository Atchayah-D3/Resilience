# Data Model: NL-N-E01 CPU and Disk Limit (A1 + I9)

## Catalog: `fault.resource_limit` (new model `ResourceLimit`)

| Field | Type | Rule |
|---|---|---|
| `resource` | `cpu` \| `disk_write_iops` | required |
| `level_pct` | int 1-800 | CPU only: a fixed CPUQuota (E01a: 50); exactly one of `level_pct` / `level_of_measured_use` for cpu |
| `level_of_measured_use` | float (0, 1) | CPU only: the factor of the baseline's measured cores (E01b 0.8, E01c 0.6) |
| `write_iops` | int > 0 | disk only (E01d: 600) |
| `confirm_within_s` | float, default 60 | CPU fault confirmation window (NEEDS SIGN-OFF) |
| `disk_at_limit_min` | float, default 0.9 | disk: hold's mean writes/s over the limit (NEEDS SIGN-OFF) |
| `zero_loss_below` | float, default 0.05 | expected loss under this counts as 0 (NEEDS SIGN-OFF) |

Schema checks: `resource_limit` present iff `type == resource_limit`; `fault.duration` seconds
(held); `section: os_ssh`; cpu needs one level field and no `write_iops`; disk needs `write_iops`
and no level field; `needs_infra` includes `service_limits`.

## Env profile

- `InfraFeature`: + `service_limits` ("sudo systemctl set-property on the node's unit; cgroup v2 with
  the cpu and io controllers").
- `alerting.source`: + `prometheus` (uses `observability.prometheus_url`).
- Node: existing `service`, `pgdata`, `ssh`, `os_user`; nothing new.

## Driver detail (injection ledger, `facts["resource_limit"]`)

| Key | Meaning |
|---|---|
| `unit`, `control_group` | the unit and its cgroup path |
| `postmaster_pid`, `pid_cgroup` | the guard's evidence (before and at read-back) |
| `property` | `CPUQuota=50%` or `IOWriteIOPSMax=<pgdata> 600` as sent |
| `cpu_max_before` / `io_max_before` | read at init (must be no limit) |
| `cpu_max_applied` / `io_max_applied`, `device` | read back after applying |
| `cpu_max_after` / `io_max_after`, `throttled_growth_after` | read back after removal |
| `applied_at_wall_s`, `removed_at_wall_s` | times |

## Events (`events.jsonl`, source `resource_limit`)

| Kind | Fields |
|---|---|
| `cgroup` | `usage_usec`, `nr_periods`, `nr_throttled`, `throttled_usec`, `io` {device: rbytes, wbytes, rios, wios}, `host_cpu` (/proc/stat jiffies), `late_s` |
| `cgroup_unavailable` | `error` |
| `probe` | as the leak probe: `ok`, `connect_s`, `query_s`, `error` |
| `wait_sample` | reused from the analytics sampler: wait events of non-harness backends |
| checkpoint / WAL-directory events | reused from 5a's samplers |

## Facts and measures

| Measure | Gated in `accept` | Definition |
|---|---|---|
| `fault_confirmed` | `== true` | CPU: `nr_throttled` grew within `confirm_within_s` of T0; disk: mean writes/s over the hold >= `disk_at_limit_min` x limit and commit-flush wait share above the baseline |
| `baseline_cores_used` | reported | baseline usage_usec difference / seconds / 1e6 |
| `cpu_per_txn_ms` | reported | cores used / baseline TPS x 1000 |
| `limit_pct`, `limit_derivation` | reported | the level and how it was derived |
| `expected_tps_ratio`, `expected_loss` | reported | D8 |
| `limit_tps_loss` | reported | 1 - `oltp_tps_ratio` |
| `amplification` | `<= 1.25` (CPU runs; NOT_APPLICABLE when expected loss counts as 0, and on the disk run) | `limit_tps_loss / expected_loss` |
| `limit_tps_ratio_zero_loss` | `>= 0.95` (only when expected loss counts as 0; NOT_APPLICABLE otherwise) | `oltp_tps_ratio` |
| `efficiency` | reported | `(1 - limit_tps_loss) / expected_tps_ratio` |
| `throttled_share`, `throttled_s` | reported | Δnr_throttled / Δnr_periods; Δthrottled_usec / 1e6 over the hold |
| `disk_writes_per_s_mean`, `disk_device` | reported | over the hold, from io.stat on the read-back device |
| `walsync_wait_share_baseline` / `_hold` | reported | share of sampled backends in the commit-flush wait |
| `probe_max_s` | `<= 5` | slowest probe in the hold (a failed probe counts as > 5) |
| `server_crash_restarts` | `== 0` | reused |
| `checkpoints_incomplete` | `== 0` | reused from 5a |
| `wal_dir_peak_ratio` | `<= 1.5` | reused from 5a |
| `limit_restored` | `== true` | read back after removal == no limit, and nr_throttled stopped growing |
| `rto_to_slo_s` | `<= 60` | shared decomposer, 1a's rule |
| `oltp_p99_ratio` | reported | from `HeldFault` |
| `throttling_alerted` | reported | alert source answer |
| `throttling_mttd_s` | reported | first firing - T0 |
| data safety, `writer_max_gap_s` | as all NL-N | reused |

## State transitions of the limit

`none (init, verified)` -> `applied (read back)` -> `removed (read back, counter quiet)`; any failure
to read back after applying -> revert -> invalid; failure to remove -> error status, ledger entry
`revert_failed`, kill switch named.
