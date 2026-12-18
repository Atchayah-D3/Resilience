# Tasks: NL-N-I06b Backup at Peak

- [X] T001 Catalog schema: `logical_backup` fault type, `LogicalBackup` config, capability, infra feature (`catalog/schema.py`)
- [X] T002 Profile: `Node.backup_dir`, infra check; lab profile entry (`control/profile.py`, `envs/e2-u22-3.yaml`)
- [X] T003 Generic hooks: `FaultBehaviour.before_validate`, `FaultInjector.progress`, `RunContext.fault_progress`; orchestrator calls `before_validate` first in validate
- [X] T004 Adapter `BackupMixin`: dump / listing / read-back command lines, tagged sessions, database size, per-table vacuum state (`adapters/postgresql/backup.py`, `adapter.py`)
- [X] T005 Driver `OsSshLogicalBackupDriver`: preflight disk guard, inject, progress, confirm, revert (`execution/injectors/backup.py`)
- [X] T006 Behaviour `LogicalBackupFault`: sampler, hold, T1, cleanup wait, measures, disclosures, summary (`control/faults/backup.py`)
- [X] T007 Scenario file `catalog/NL/NL-N-I06b.yaml`
- [X] T008 Kill switch reverts a crashed run's dump (ledger detail only): generic, through the driver's revert (`killswitch.py` resolve_by_name); covered by a test
- [X] T009 Tests: schema, driver (commands, guard, revert path safety), behaviour (each pass line, NOT_MEASURED cases), catalog
- [X] T010 Full suite, catalog checks, docs (`docs/infra-requirements.md`: the operator's dump directory)
- [X] T011 Live run on the lab target (15 Dec 2026, `NL-N-I06b-20261215T025756Z-ad4700`): FAILED for real -- dump exit 0, 489 s, 10 GB, read back whole, cleanup in 45 s, data safe; customers TPS lost 26.3%, p99 41x (CPU 85%: dump with compression on the 8-core database server)
- [X] T012 Back to normal judged over a whole 60 s window (`slo_tps_window_s`), as NL-N-I03: the live run's per-second check never held on the quiet baseline, so rto_to_slo_s was not measured
- [X] T013 Cause of the slow recovery (17-18 Dec): dead rows the dump's snapshot leaves in stock (~2.27 M) and customer (~0.47 M); autovacuum's 20% trigger does not reach them for hours. Experiment (not a harness feature): VACUUM of both right after the dump, 4 runs -> back to normal in 181, 104, 400, 58 s, against > 11 min without. Report: `docs/6b-backup-at-peak-findings.md`
- [ ] T014 Lead decisions: backup alone or backup + cleanup; lines from the runs (TPS lost) or keep as a known failure
