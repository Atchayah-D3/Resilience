# Implementation Plan: NL-N-I05a Bulk Load / Checkpoint Storm (run 5a)

**Branch**: chosen by the owner | **Date**: 2026-12-16 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/013-nl-n-i05a-bulk-load/spec.md`

## Summary

A new held fault type, `bulk_load`: a loader process of its own logs in as the operator's loader login
and streams a 1 GB CSV file, again and again, into one `COPY ... FROM STDIN` into a harness-owned,
indexed load table, as one transaction, next to the running common TPC-C workload. The harness ends
the COPY (commit) once 3 x `max_wal_size` of WAL has been written since the load started, or at the
row cap, or at `fault.duration` (30 min). The load window (COPY start to commit) is measured like
every held fault's hold; T1 is the commit. The behaviour then judges the storm (WAL rate, forced
checkpoints), the checkpoints (all completed, none over `checkpoint_timeout`), the WAL directory's
peak, the rows, the customers, the return to normal and data safety. It reuses what the harness
already samples: the WAL position and checkpoint counters every second (db_activity), the server
log (log_line), the TPC-C response-time limits and the back-to-normal judgement.

## Technical Context

**Language/Version**: Python 3.11+ (the harness)

**Primary Dependencies**: asyncpg (COPY FROM STDIN from an async iterator), pydantic (catalog), asyncssh
(through `RemoteHost` for `du` / `df`), multiprocessing (spawn) for the loader process

**Storage**: the target's PostgreSQL 17 (ShaktiDB 17.11); files on the harness host (data file, pilot)

**Testing**: pytest with fake engines (`tests/`), as specs 005-010

**Target Platform**: harness VM BDB-QA-U22-2 against target BDB-QA-U22-3 (`envs/e2-u22-3.yaml`)

**Project Type**: test harness (catalog + orchestrator plug-ins)

**Performance Goals**: the loader must push at least 5x the baseline WAL rate (~35 MB/s today); one COPY
stream, so the target's one backend and its disk set the pace, not the harness

**Constraints**: target data filesystem 97 GB with 44 GB free, shared with the OS and pg_wal; harness
disk 15 GB free; 4 harness CPUs shared with the workload driver; nothing written to the target's
configuration

**Scale/Scope**: up to 100 M rows (~20 GB with the indexes), 24 GB of WAL, 5-6 forced checkpoints

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle | How 5a meets it |
|---|---|
| I. A test is data | `catalog/NL/NL-N-I05a.yaml` states the load (`fault.bulk_load`: WAL target, row cap, file rows, forced-checkpoint minimum) and every rule; no host, login or tool in it. The loader login is `node.loader` in the env profile, with infra feature `loader_login`. |
| II. Anything unbuilt refuses | `requires: [bulk_load]` (a new capability the PostgreSQL adapter declares) and `needs_infra: [loader_login]`: skipped with the reason where missing. No pilot, no data file, a superuser or missing login, too little disk: refused before the fault, never a weaker load. |
| III. Never a false pass | Every judged measure is NOT_MEASURED with a reason when it cannot be taken (no log lines: checkpoint completion not measured; `du` unreadable: WAL directory not measured). The fault is confirmed from the target (the COPY's own row count, the server's requested-checkpoint counter), and the storm's strength has its own rules. A harness-limited load is invalid, not a pass. Each rule has a unit test that fails for its own reason. |
| IV. Framework is the source | Not a Framework row: every threshold is NEEDS SIGN-OFF in the catalog header; `structural_integrity_errors == 0` is gated (Framework §16.3), with the integrity check covering the load table. |
| V. Adapter seam | All SQL, COPY, `pg_stat_*`, log-line formats, `du`/`df` paths: in `adapters/postgresql/bulk_load.py` and its loader process. The behaviour and driver see only `BulkLoadSupport` (adapters/base.py). No scenario-ID branch. |
| VI. Leave the target as found | Ledger intent before the table is created; the load table lives in the harness schema `resilience_load` (stable handle) and every loader session is tagged `resilience-loader`, so cleanup, the next run's init and the kill switch (fresh process) end the sessions and drop the schema. Server settings and the loader login are read, never written, and compared at the end. |
| VII. Evidence integrity | RPO from the workload's journals as every attached scenario; disclosures: data source (1 GB file sent N times), one transaction, the two indexes, no separate WAL volume, held-back cleanup, thresholds NEEDS SIGN-OFF. |

Result: PASS (no violation to justify).

## Design decisions (details in [research.md](research.md))

1. **Stop rule in the main harness, row cap in the loader.** The behaviour polls the loader's progress
   every second (WAL since the COPY started, rows sent, phase) and asks it to finish at the WAL target
   or `fault.duration`; the loader ends the COPY itself at the row cap.
2. **The row cap the run uses** is `min(row_cap, row_cap_margin x WAL target / the pilot's WAL per row)`,
   so the disk guard's worst case is what the loader can actually write.
3. **Fault confirmed** (driver, from the load's own state): the COPY committed with at least one row and
   the server's requested-checkpoint counter rose by at least `forced_checkpoints_min` between the
   COPY's start and its commit. The WAL rate against the baseline and the forced checkpoints in the
   server log are their own rules (`load_wal_rate_ratio >= 5`, `forced_checkpoints_logged >= 3`):
   the driver sees neither the baseline nor the log. Either failing means the run cannot pass.
4. **Limits read from the server are measures** (`checkpoint_timeout_s`, `max_wal_size_bytes`,
   `back_to_normal_limit_s`), and the catalog compares measures (`rto_to_slo_s <= back_to_normal_limit_s`).
5. **TPC-C response-time rule**: the workload's own limits (`RESPONSE_LIMIT_MS`: New-Order, Payment,
   Order-Status, Delivery 5 s; Stock-Level 20 s) judged as the capacity check judges them, on the worst
   one-second p90 of each type in the load window (stricter than the window's 90%: never a false pass).
   Delivery runs interactively in this workload, so its 5 s applies, not the 80 s of a deferred
   Delivery (spec corrected).

## Project Structure

### Documentation (this feature)

```text
specs/013-nl-n-i05a-bulk-load/
├── spec.md
├── plan.md              # this file
├── research.md
├── data-model.md
├── quickstart.md
├── checklists/requirements.md
└── tasks.md
```

### Source Code (repository root)

```text
catalog/schema.py                                   # bulk_load fault type, capability, infra, BulkLoad model
catalog/NL/NL-N-I05a.yaml                           # the scenario
resilience_tests/control/profile.py                 # Node.loader (+ loader_login check)
resilience_tests/adapters/base.py                   # BulkLoadSupport interface group, capability
resilience_tests/adapters/postgresql/bulk_load.py   # BulkLoadMixin: table, loader, readings, revert
resilience_tests/adapters/postgresql/load_process.py # the loader process (COPY from the data file)
resilience_tests/adapters/postgresql/adapter.py     # mixin + capability added
resilience_tests/execution/workload/load_file.py    # the data file: fixed seed, meta, disk check
resilience_tests/execution/injectors/bulk_load.py   # os_ssh driver: preflight, inject, confirm, revert
resilience_tests/execution/injectors/__init__.py    # registers it
resilience_tests/control/faults/bulk_load.py        # BulkLoadFault (HeldFault): hold, measures, report
resilience_tests/control/faults/__init__.py         # registers it
resilience_tests/control/load_pilot.py              # pilot command (generates the file if missing)
tests/test_bulk_load.py                             # units: schema, helpers, rules, adapter parsing
tests/test_bulk_load_run.py                         # through the orchestrator with a fake engine
```

**Structure Decision**: the layout of scenario 2 (connection_leak): behaviour, driver, adapter mixin,
separate process, pilot command, two test files.

## Complexity Tracking

No constitution violation; nothing to justify.
