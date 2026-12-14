# Implementation Plan: NL-N-I06b Backup at Peak

**Spec**: [spec.md](spec.md) · **Date**: 2026-12-14

## Summary

A new fault type `logical_backup`: an os_ssh driver runs `pg_dump` on the target as a held fault;
its behaviour holds the fault until the dump ends, judges the customers' load over the dump, the
dump's completion and validity, and the cleanup after it.

## Technical context

Python 3.11, asyncio, asyncssh (RemoteHost), asyncpg; pytest with fakes. Target: Rocky Linux 9,
ShaktiDB 17 (`/usr/pgsql-17.11.1.0/bin`), sudo without shells (`remote.privileged`).

## Design

| Part | File | What |
|---|---|---|
| Catalog | `catalog/schema.py` | `FaultType` + `logical_backup`; `LogicalBackup` config; `Capability` `logical_backup`; `InfraFeature` `backup_scratch_dir` |
| Scenario | `catalog/NL/NL-N-I06b.yaml` | attached to the common workload; measures and accept lines of FR-005..FR-010 |
| Profile | `control/profile.py`, `envs/e2-u22-3.yaml` | `Node.backup_dir`; infra `backup_scratch_dir` requires it |
| Adapter | `adapters/postgresql/backup.py` (`BackupMixin`), `adapter.py` | the `pg_dump` / `pg_restore` command lines (PostgreSQL knowledge), tagged sessions (count, end as superuser), database size, per-table vacuum state (shared with the calibration's backlog guard) |
| Driver | `execution/injectors/backup.py` | preflight (disk guard), inject (start the dump job over SSH, T0 when tagged sessions are seen), `progress`, confirm (sessions seen), revert (end sessions, remove the dump directory; idempotent, from the ledger) |
| Behaviour | `control/faults/backup.py` | `HeldFault` subclass: vacuum-state sampler from the baseline on, hold until the dump ends (cap), T1 = dump end, `before_validate` cleanup wait, measures, disclosures, summary |
| Orchestrator | `control/orchestrator.py`, `control/faults/base.py`, `context.py`, `injectors/base.py` | generic hooks only: `FaultBehaviour.before_validate()`, `FaultInjector.progress()`, `RunContext.fault_progress()` |

## Constitution check

| Principle | How |
|---|---|
| I. A test is data | the scenario YAML names no host, path or tool; the dump directory and OS user come from the profile |
| II. Anything unbuilt refuses | missing `backup_dir` / infra / capability: skipped or refused with the reason; disk too small: refused before the fault |
| III. Never a false pass | fault confirmed needs three independent signals; the cleanup check is NOT_MEASURED when no table crossed its trigger; the dump's validity is a full read-back plus every TPC-C table's data in the listing |
| IV. Framework as source | rto (Framework §6.2), integrity (§16.3); every other threshold NEEDS SIGN-OFF |
| V. Adapter seam | PostgreSQL commands and SQL only in the adapter; the behaviour and driver are engine-agnostic |
| VI. Leave the target as found | tagged sessions ended, dump directory removed, both re-read in validate; nothing configured is written; the kill switch reverts from the ledger |
| VII. Evidence | dump exit status, duration, size, listing, read-back result, vacuum-state samples and disk reads in facts and events |
