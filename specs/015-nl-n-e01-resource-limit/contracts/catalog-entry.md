# Contract: the four catalog entries

All four: `tier: node_local`, `category: NL-N`, `applies_to: [standalone]`, `requires:
[transactional_markers, structural_integrity_check, tpcc_workload]`, `needs_infra: [service_limits]`,
the common TPC-C workload block as NL-N-I05a's, steady state 10 min baseline + 5 min warm-up,
`fault.type: resource_limit`, `section: os_ssh`, `target: primary`, `duration: 360`.

| ID | `fault.resource_limit` | Extra `accept` |
|---|---|---|
| NL-N-E01a | `{resource: cpu, level_pct: 50}` | `amplification <= 1.25`, `limit_tps_ratio_zero_loss >= 0.95` |
| NL-N-E01b | `{resource: cpu, level_of_measured_use: 0.8}` | as E01a |
| NL-N-E01c | `{resource: cpu, level_of_measured_use: 0.6}` | as E01a |
| NL-N-E01d | `{resource: disk_write_iops, write_iops: 600}` | none beyond the common list |

Common `accept` (every entry):

```yaml
accept:
  - fault_confirmed == true
  - probe_max_s <= 5
  - probe_failures == 0
  - server_crash_restarts == 0
  - checkpoints_incomplete == 0
  - wal_dir_peak_ratio <= 1.5
  - limit_restored == true
  - rto_to_slo_s <= 60
  - writer_max_gap_s <= 5
  - rpo_txn == 0
  - corruption_count == 0
  - structural_integrity_errors == 0     # Framework §16.3
  - partial_commits == 0
  - tpcc_consistency_violations == 0
  - aborted_markers_present == 0
```

A predicate on a measure that is NOT_APPLICABLE for the entry (amplification on the zero-loss path,
the zero-loss rule otherwise) passes as not applicable, never as a number (predicates.py's existing
NOT_APPLICABLE handling).

Report-only measures (listed under `measure:`, absent from `accept`): `baseline_cores_used`,
`cpu_per_txn_ms`, `limit_pct`, `expected_tps_ratio`, `expected_loss`, `limit_tps_loss`, `efficiency`,
`throttled_share`, `throttled_s`, `disk_writes_per_s_mean`, `walsync_wait_share_baseline`,
`walsync_wait_share_hold`, `oltp_tps_ratio`, `oltp_p99_ratio`, `throttling_alerted`,
`throttling_mttd_s`, `missed_transactions`.

The header comment of each file cites Framework NL-N-02, the briefing card A1 + I9, spec 015, and
marks every number except data safety NEEDS SIGN-OFF. `see_also` names only catalog scenarios
(NL-N-I05a); the Framework row is cited in the header and as "Framework §10.6" in the description.
E01d is P1 (the lead's test 9 disk limit); E01a-c are P0 (Framework NL-N-02).
