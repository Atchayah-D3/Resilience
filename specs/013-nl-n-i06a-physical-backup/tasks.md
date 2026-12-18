# Tasks: NL-N-I06a Backup at Peak (physical)

- [X] T001 Schema: fault type, capability, infra feature, `PhysicalBackup` config (`catalog/schema.py`)
- [X] T002 Profile: `PhysicalBackupSetup`, validators (`control/profile.py`)
- [X] T003 Adapter interface `PhysicalBackupSupport` and `PhysicalBackupMixin`; structure test updated
- [X] T004 Driver `OsSshPhysicalBackupDriver` with disk guards and revert
- [X] T005 Shared `BackupAtPeakFault` base; `LogicalBackupFault` moved onto it (6b unchanged)
- [X] T006 Behaviour `PhysicalBackupFault`, WAL sampler, measures, summary
- [X] T007 `run_server_settings` in the run, calibration loader and `calibrate --with-settings-of`
- [X] T008 Scenario file `catalog/NL/NL-N-I06a.yaml`
- [X] T009 Tests `tests/test_physical_backup.py` (37) and the fault-behaviour lists; full suite passed on VM1 (1479 passed)
- [X] T010 Size rule and recovery watch (spec 014) applied to 6a too
- [ ] T011 Infrastructure: data disk, pgBackRest installed, stanza and repository, `physical_backup_repo` in the profile
- [ ] T012 Check the assumed pgBackRest options on the lab (spec Assumptions)
- [ ] T013 Calibration with the archiving settings (`calibrate --with-settings-of NL-N-I06a`)
- [ ] T014 Live run on the lab target
