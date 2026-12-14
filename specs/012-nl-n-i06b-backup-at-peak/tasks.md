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
- [ ] T011 Live run on the lab target (the user)
