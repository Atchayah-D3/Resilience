# Tasks: NL-N-I06c (physical backup, CPU-limited)

- [X] T001 Schema `cpu_share`, optional `process_max`
- [X] T002 Adapter prefix on the backup command
- [X] T003 Driver: core count, allowed cores, taskset probe, pinned command, affinity check
- [X] T004 Behaviour: `backup_cpu_limited`, calibrated p99 (6a too), disclosure, summary
- [X] T005 Scenario `catalog/NL/NL-N-I06c.yaml`
- [X] T006 Tests `tests/test_physical_backup_cpu.py` (16; a broken affinity check fails them)
- [ ] T007 Live run after 6a's infrastructure and first live run (spec 013 T011-T014)
