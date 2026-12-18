# Implementation Plan: NL-N-I06a Backup at Peak (physical)

**Spec**: [spec.md](spec.md) · **Date**: 2026-12-15

## Summary

A new fault type `physical_backup`, built on the 6b code: the shared `BackupAtPeakFault` base holds
the fault, judges the customers and back to normal; 6a adds WAL archiving, the repository checks and
the restore check.

## Design

| Part | File | What |
|---|---|---|
| Catalog | `catalog/schema.py` | `FaultType`/`Capability` `physical_backup`, `InfraFeature` `physical_backup_repo`, `PhysicalBackup` config, validator |
| Scenario | `catalog/NL/NL-N-I06a.yaml` | lines of FR-005 |
| Profile | `control/profile.py` | `PhysicalBackupSetup`, `Node.physical_backup`, port check |
| Adapter | `adapters/base.py` (`PhysicalBackupSupport`), `adapters/postgresql/physical_backup.py` | archive settings, tool command lines, sessions, info/verify, restore check, row counts, archiver and WAL state, server start time; `find_backup` |
| Driver | `execution/injectors/physical_backup.py` | preflight with disk guards, inject, confirm, revert (`removable()`) |
| Behaviour | `control/faults/backup.py` (shared base), `control/faults/physical_backup.py` | archiving settings via `environment_server_settings`, WAL sampler (source `wal_archiving`), measures |
| Shared | `control/faults/base.py`, `orchestrator.py`, `calibrate.py` | `run_server_settings()` = catalog settings + the behaviour's environment settings, used by the run, the calibration loader and `calibrate --with-settings-of` |

## Constitution check

| Principle | How |
|---|---|
| I. A test is data | tool, stanza, paths and port come from the profile; the catalog names none |
| II. Unbuilt refuses | no setup / feature / capability: skipped or refused |
| III. Never a false pass | backup found by annotation or start time, never "newest"; restore proved by a started server and row counts; NOT_MEASURED otherwise |
| IV. Framework | p99 1.2x (NL-N-06), rto §6.2, integrity §16.3; others NEEDS SIGN-OFF |
| V. Adapter seam | all tool and SQL knowledge in the adapter |
| VI. Leave as found | archive settings recorded and restored; restore dir and server removed; the repository's backup is the stanza's to expire (disclosed) |
| VII. Evidence | backup info, verify output, restore result, WAL samples in facts and events |
