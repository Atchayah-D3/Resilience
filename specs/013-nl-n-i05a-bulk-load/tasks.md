# Tasks: NL-N-I05a Bulk Load / Checkpoint Storm (run 5a)

**Input**: `specs/013-nl-n-i05a-bulk-load/` (spec.md, plan.md, research.md, data-model.md, quickstart.md)

**Tests**: required (constitution III, SC-002): every rule gets a case that fails for its own reason.

## Phase 1: Setup

- [X] T001 Spec corrections from the plan (Delivery 5 s, fault confirmation split) in specs/013-nl-n-i05a-bulk-load/spec.md

## Phase 2: Foundational (blocking)

- [X] T002 Catalog vocabulary: fault type `bulk_load`, capability `bulk_load`, infra `loader_login`, model `BulkLoad` and its checks in catalog/schema.py
- [X] T003 `Node.loader` endpoint and the `loader_login` check in resilience_tests/control/profile.py
- [X] T004 `BulkLoadSupport` interface group (refusing defaults) and `Capability.BULK_LOAD` in resilience_tests/adapters/base.py
- [X] T005 [P] The data file: fixed-seed generator, meta record, harness-disk refusal in resilience_tests/execution/workload/load_file.py

## Phase 3: User Story 1 - the storm and the customers (P1)

**Goal**: the load runs as one COPY until the WAL target, and the customers are judged over it.
**Independent test**: tests/test_bulk_load_run.py passes and fails a short storm for its own reason.

- [X] T006 [US1] The loader process (spawn, pipe, COPY from line-cut blocks, row cap, finish/abort, own CPU) in resilience_tests/adapters/postgresql/load_process.py
- [X] T007 [US1] `BulkLoadMixin` (settings and login, table, start/progress/finish, state, log-line parser, `du`/`df`, rows, revert, leftovers) in resilience_tests/adapters/postgresql/bulk_load.py; mixin and capability in resilience_tests/adapters/postgresql/adapter.py
- [X] T008 [US1] os_ssh driver (preflight with leftover removal, inject, confirm_load, revert) in resilience_tests/execution/injectors/bulk_load.py; registered in resilience_tests/execution/injectors/__init__.py
- [X] T009 [US1] `BulkLoadFault` (init checks, pilot and disk guard, hold until the WAL target, T1 at commit, storm and customer measures, invalid rules) in resilience_tests/control/faults/bulk_load.py; registered in resilience_tests/control/faults/__init__.py
- [X] T010 [US1] The scenario catalog/NL/NL-N-I05a.yaml

## Phase 4: User Story 2 - checkpoints, WAL directory, back to normal (P1)

- [X] T011 [US2] Checkpoint pairing from the log, the bounded wait for the last completion, per-cycle evidence, WAL-directory sampler and peak, back-to-normal limit in resilience_tests/control/faults/bulk_load.py

## Phase 5: User Story 3 - rows, integrity coverage, nothing left (P1)

- [X] T012 [US3] Rows sent vs found, `load_table_checked`, role and settings unchanged, revert and leftovers in validate in resilience_tests/control/faults/bulk_load.py

## Phase 6: User Story 4 - the pilot (P2)

- [X] T013 [US4] The pilot command (file when missing, 60 s sample, identity, store, exit code) in resilience_tests/control/load_pilot.py

## Phase 7: Tests

- [X] T014 [P] Unit tests: catalog rules, data file, log parsing, pairing, cycles, disk guard, run cap, confirmation, invalid rules, summary in tests/test_bulk_load.py
- [X] T015 Through the orchestrator with a fake engine: pass, and each rule failing for its reason, invalid runs, the kill switch in tests/test_bulk_load_run.py

## Phase 8: Polish

- [X] T016 Full unit suite and `python -m catalog.schema --partial` pass
- [ ] T017 Docs: CLAUDE.md (scenario, owner), README/infra notes only with the owner's consent
- [ ] T018 Live run of NL-N-I05a on e2-u22-3 after the operator creates `loader_role` (owner)

## Phase 9: The control run (added 17 Dec 2026)

- [X] T019 `fault.bulk_load.batch_rows` in catalog/schema.py; the loader's feed and COPY loop commit one batch after another, continuing in the file (resilience_tests/adapters/postgresql/load_process.py); passed through the interface, adapter and driver; disclosure and summary say batches or one transaction
- [X] T020 The control scenario catalog/NL/NL-N-I05c.yaml (5a plus `batch_rows: 100000`)
- [X] T021 Tests: batches send exactly one COPY's rows, each committed; finish and abort between batches; the control equals 5a but for the batch size; a run of it (tests/test_bulk_load.py, tests/test_bulk_load_run.py)
- [ ] T022 Live run of NL-N-I05c on e2-u22-3 with the same layout and rate as run A (owner)

## Phase 10: Checks at init (added 18 Dec 2026)

- [X] T023 A test login as the loader login at init (`loader_login_check` in the interface and the PostgreSQL adapter); the data file, pilot and disk guard checked at init in `check_ready` and again before the load (resilience_tests/control/faults/bulk_load.py)
- [X] T024 Tests: a failed login and a disk that cannot fit are refused in init, before the baseline; the disk checked again before the load (tests/test_bulk_load.py, tests/test_bulk_load_run.py)

## Dependencies

T002-T005 before everything; T006 before T007; T007 before T008-T009; T009 before T011-T012; T013
after T007; T014-T015 alongside; T018 needs the operator's login.
