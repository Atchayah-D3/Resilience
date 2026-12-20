# Implementation Plan: NL-N-I05b Staging Reload (run 5b)

**Branch**: chosen by the owner | **Date**: 2026-12-18 | **Spec**: [spec.md](spec.md)

## Summary

5b is a new **mode** of the existing `bulk_load` fault (spec 013), not a new fault type: `mode: import` is 5a
and 5c, `mode: reload` is 5b. The loader process gets a round loop (`BEGIN; TRUNCATE; COPY` one pass of the
file; `COMMIT`, again and again); the adapter gets a second harness table, the plain staging table; the
behaviour stops the load on time instead of a WAL target, proves the storm by the WAL rate, judges the
rounds, and watches recovery up to 15 minutes. The pilot also measures the plain table. Everything else
(login, data file, init checks, disk guard, samplers, checkpoint parsing, cleanup, kill switch) is reused.

## Technical Context

Python 3.11, asyncpg, pydantic, multiprocessing (spawn); pytest with fake engines; target ShaktiDB 17 on
e2-u22-3; the same constraints as spec 013 (one shared data disk, 4 harness CPUs, settings never written).

## Constitution Check

| Principle | How 5b meets it |
|---|---|
| I. A test is data | `catalog/NL/NL-N-I05b.yaml` (mode, duration, finish cap, minimum rounds, rules); no host or login in it |
| II. Anything unbuilt refuses | same capability and infra as 5a; no plain-table pilot, no data file, too little disk, a failed test login: refused at init |
| III. Never a false pass | every round's COPY count and the final table count are checked; NOT_MEASURED fails; the storm is proved by measured WAL rates; each rule has a failing test |
| IV. Framework is the source | not a Framework row: NEEDS SIGN-OFF everywhere but `structural_integrity_errors == 0` |
| V. Adapter seam | TRUNCATE, COPY, table DDL and grants in the PostgreSQL adapter and its loader process only |
| VI. Leave the target as found | the staging table lives in the harness schema `resilience_load`, dropped by cleanup, the next init and the kill switch; sessions tagged `resilience-loader` |
| VII. Evidence integrity | per-round evidence; disclosures (plain table, one transaction per round, TRUNCATE's lock, storm proof by WAL rate) |

Result: PASS.

## Design decisions

1. **One fault type, two modes.** `fault.bulk_load.mode` (`import` default, `reload`). In `reload` mode
   `batch_rows` is refused; `wal_target_x_max_wal_size` and `row_cap` are not used; `round_finish_cap_s`
   (120) and `min_rounds` (2) apply.
2. **The round loop is in the loader process.** Each round: a transaction, `TRUNCATE`, one COPY of one pass of
   the file, commit. A "finish" means no new round; the harness waits up to `round_finish_cap_s` for the round
   in progress, then cancels it (CopyFail: the round's transaction rolls back, the table keeps the previous
   round). Each round's record: start, TRUNCATE seconds, rows sent, COPY count, commit time, outcome.
3. **Stopping and T1.** The behaviour stops starting rounds at `fault.duration`; T1 is the last commit.
4. **Storm proof.** `load_wal_rate_ok` (first minute) and `load_wal_rate_sustained_ok` (whole load), both
   against `wal_rate_ratio_min` x the baseline. Forced checkpoints are reported only (not in `accept`).
5. **Recovery watch** up to 15 minutes in `reload` mode (5a unchanged until the lead decides).
6. **Pilot.** `load_pilot` takes the table kind; the pilot command measures `import`, `staging` or both and
   keeps each node's figures (the staging figures under `staging`, with their own identity).
7. **Disk guard** in `reload` mode: two copies of one file's table (the old files remain until the next
   checkpoint after the round's commit) + the WAL directory's growth + the reserve.

## Project Structure

```text
catalog/schema.py                                    # BulkLoad.mode, round_finish_cap_s, min_rounds; checks
catalog/NL/NL-N-I05b.yaml                            # the scenario
resilience_tests/adapters/base.py                    # table kind / mode arguments
resilience_tests/adapters/postgresql/bulk_load.py    # staging table DDL and grants; per-kind readings; pilot kind
resilience_tests/adapters/postgresql/load_process.py # the round loop
resilience_tests/execution/injectors/bulk_load.py    # mode-aware preflight, inject, confirm
resilience_tests/control/faults/bulk_load.py         # reload: time stop, rounds, WAL-rate proof, long watch
resilience_tests/control/load_pilot.py               # --table import|staging|both, merged records
tests/test_bulk_load.py, tests/test_bulk_load_run.py # 5b tests next to 5a's
```

## Complexity Tracking

None.
