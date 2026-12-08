# Contract: the calibration record

One JSON object per file, `<driver_host.run_dir>/calibrations/<id>.json`. Fields as in
[../data-model.md](../data-model.md). Example (values illustrative):

```json
{
  "format": 1,
  "id": "calibration-oltp-common-20261209T081500Z",
  "created_wall": 1796803500.0,
  "span_wall": [1796803800.0, 1796811000.0],
  "workload": {"file": "oltp-common.yaml", "used": {"profile": "tpcc", "concurrency": 64, "rate_tps": 1200}},
  "fingerprint": {
    "engine": "PostgreSQL 17.11 ...",
    "settings": {"max_wal_size": "1024", "shared_buffers": "131072"},
    "machine": {"cpus": 8, "mem_kb": 15990000},
    "limits": {"CPUQuotaPerSecUSec": "infinity", "MemoryMax": "infinity"},
    "workload": {"used": {"...": "..."}, "constants": {"tpcc_txn_timeout_s": 120.0, "cancel_wait_s": 2.0}},
    "run_settings": {},
    "static_hash": "3f9a..."
  },
  "ranges": {"database_bytes": [37500000000, 38900000000], "dead_share": [0.004, 0.031]},
  "normal": {
    "60":  {"window_s": 60,  "separate_windows": 120, "sliding_windows": 715, "high_normal_p99_ms": 95.0,  "low_normal_tps": 1150.0, "median_p99_ms": 58.0, "median_tps": 1188.0},
    "120": {"window_s": 120, "separate_windows": 60,  "sliding_windows": 709, "high_normal_p99_ms": 88.0,  "low_normal_tps": 1160.0, "median_p99_ms": 57.0, "median_tps": 1188.0},
    "600": {"window_s": 600, "separate_windows": 12,  "sliding_windows": 661, "high_normal_p99_ms": 74.0,  "low_normal_tps": 1175.0, "median_p99_ms": 60.0, "median_tps": 1188.0}
  },
  "background": {"per_window": {"120": {"max_checkpoints": 15, "max_autovacuum_workers": 3}}, "other_load_p95_pct": 4.2},
  "acceptance": {"kept_up_share": 0.991, "error_share": 0.0, "seconds_without_commit": 0, "longest_gap_s": 1.0, "problems": []},
  "previous": {"id": null, "drift": {}},
  "status": "accepted",
  "reasons": [],
  "constants": {"high_normal_percentile": 95, "low_normal_percentile": 5, "min_separate_windows": 10,
                "slide_step_s": 10, "keep_up_share": 0.95, "drift_guard": 0.2, "max_age_s": 604800}
}
```

**Compatibility**: `format` is raised on any incompatible change; a record of an unknown format is
not used (treated as missing).
