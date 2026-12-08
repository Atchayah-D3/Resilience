# Tasks: NL-N-I02 Connection-Slot Leak by One Module

**Input**: [spec.md](spec.md), [plan.md](plan.md)

## Phase 1: Setup (catalog and environment vocabulary)

- [X] T001 Add `connection_leak` to FaultType and Capability, `leak_login` to InfraFeature, the `ConnectionLeak` model and its scenario checks in catalog/schema.py
- [X] T002 Add `Node.leak` and the `leak_login` infra check in resilience_tests/control/profile.py; `Capability.CONNECTION_LEAK` in resilience_tests/adapters/base.py
- [X] T003 Add the `leak` endpoint and `leak_login` infra to envs/e2-u22-3.yaml

## Phase 2: Foundational (adapter interface and PostgreSQL side)

- [X] T004 Add the ConnectionLeakSupport interface (refusing defaults) to resilience_tests/adapters/base.py
- [X] T005 Implement LeakMixin in resilience_tests/adapters/postgresql/leak.py and mix it into PostgreSQLAdapter (adapter.py), declaring Capability.CONNECTION_LEAK
- [X] T006 Driver OsSshConnectionLeakDriver in resilience_tests/execution/injectors/connection_leak.py, registered for os_ssh; import it where the analytics driver is imported

## Phase 3: User Story 1 - idle leak (2a) (P1)

- [X] T007 [US1] Behaviour ConnectionLeakFault in resilience_tests/control/faults/connection_leak.py: init checks, samplers (slots, probe), budget check, hold, the common and 2a measures, summary block, disclosures; register in control/faults/__init__.py
- [X] T008 [US1] catalog/NL/NL-N-I02a.yaml
- [X] T009 [P] [US1] Unit tests: pure functions and the 2a measures (tests/test_connection_leak.py)

## Phase 4: User Stories 2 and 3 - leaked transactions (2b) and control (2d) (P1)

- [X] T010 [US2] Open-transaction measures: confirmation, ended by the database, rolled back, journal rates, resume time, control result store/read (connection_leak.py)
- [X] T011 [US2] catalog/NL/NL-N-I02b.yaml and catalog/NL/NL-N-I02d.yaml
- [X] T012 [P] [US2] Unit tests for 2b/2d (tests/test_connection_leak.py)

## Phase 5: User Story 4 - storm (2c) (P2)

- [X] T013 [US4] Storm levels in the behaviour (per-level windows, rates, CPU per 1,000 refusals); the pilot command resilience_tests/control/leak_pilot.py
- [X] T014 [US4] catalog/NL/NL-N-I02c.yaml
- [X] T015 [P] [US4] Unit tests for 2c and the pilot's choice (tests/test_connection_leak.py)

## Phase 6: User Story 5 and polish

- [X] T016 [US5] Whole runs through the real orchestrator with a fake engine (tests/test_connection_leak_run.py)
- [X] T017 Kill switch: revert ends tagged sessions from a fresh adapter (covered by T016)
- [X] T018 Catalog checks and the full unit suite pass; quickstart.md with the live-run steps
- [ ] T019 (user) 2c pilot and live runs of NL-N-I02d, NL-N-I02b, NL-N-I02a, NL-N-I02c on e2-u22-3

## Dependencies

T001-T003 -> T004-T006 -> T007-T009 -> T010-T012 -> T013-T015 -> T016-T018 -> T019 (user)
