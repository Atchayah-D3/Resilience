# Tasks: NL-N-I05b Staging Reload (run 5b)

**Input**: `specs/014-nl-n-i05b-staging-reload/` (spec.md, plan.md)

**Tests**: required (constitution III): every rule gets a case that fails for its own reason.

## Phase 1: Foundational

- [X] T001 `BulkLoad.mode` (`import` | `reload`), `round_finish_cap_s`, `min_rounds`, and their checks in catalog/schema.py
- [X] T002 Table kind and mode arguments in the interface (resilience_tests/adapters/base.py)

## Phase 2: User Story 1-2 - rounds, storm, customers, rows (P1)

- [X] T003 [US1] The round loop in the loader process (TRUNCATE + COPY of one pass + commit; finish = no new round; cancel the round in progress; per-round records) in resilience_tests/adapters/postgresql/load_process.py
- [X] T004 [US1] The staging table (DDL, grants USAGE/INSERT/TRUNCATE), per-kind readings and the reload start/finish in resilience_tests/adapters/postgresql/bulk_load.py
- [X] T005 [US1] Mode-aware driver: table kind, start in reload mode, confirm by rounds in resilience_tests/execution/injectors/bulk_load.py
- [X] T006 [US1] Behaviour in reload mode: plain-table pilot, disk guard of two tables, stop on time, finish cap, T1 at the last commit, WAL-rate proof, round measures, rows, table checked without indexes in resilience_tests/control/faults/bulk_load.py
- [X] T007 [US1] The scenario catalog/NL/NL-N-I05b.yaml

## Phase 3: User Story 3 - checkpoints, WAL directory, recovery (P1)

- [X] T008 [US3] Per-round evidence (length, rows/s, WAL, TRUNCATE time, dead rows, customers' p99 around the commit) and the 15-minute recovery watch in resilience_tests/control/faults/bulk_load.py

## Phase 4: User Story 4-5 - cleanup, pilot (P1/P2)

- [X] T009 [US4] Cleanup, kill switch and leftovers cover the staging table in resilience_tests/adapters/postgresql/bulk_load.py
- [X] T010 [US5] The pilot measures the plain table (`--table`), merged per node in resilience_tests/control/load_pilot.py

## Phase 5: Tests

- [X] T011 Unit tests: catalog rules, round loop (rounds, cancel at the cap, a failed round), confirmation by rounds, round measures, WAL-rate proof, rows, disk guard, summary in tests/test_bulk_load.py
- [X] T012 Through the orchestrator: a passing reload run, a short round, a failed round, too few rounds, the storm too weak on average in tests/test_bulk_load_run.py
- [X] T013 5a and 5c tests unchanged and passing; catalog checks

## Phase 6: Live (owner)

- [ ] T014 The plain-table pilot on e2-u22-3 (no workload)
- [ ] T015 Live run of NL-N-I05b on e2-u22-3, fresh data, same layout and rate as 5a run A
