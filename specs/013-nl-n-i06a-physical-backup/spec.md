# Feature Specification: NL-N-I06a Backup at Peak (physical backup with WAL archiving, run 6a)

**Feature Branch**: `scenario-attach-workload` (spec directory `013-nl-n-i06a-physical-backup`)

**Created**: 2026-12-15 (written after the implementation, commit `4efebff`)

**Status**: Implemented; live run blocked by infrastructure (no physical-backup repository yet)

**Input**: User description: "Implement the 6a scenario now and verify, then we will do the 6c." --
R5 internal scenario I6, run 6a: a full physical backup (pgBackRest, its default settings) with WAL
archiving runs on the target while the customers work.

**Source documents**:
- `docs/r5-internal-scenarios-plan.md`, section 6.4 (flow and pass lines of 6a).
- `docs/r5-internal-scenarios-explained.md`, section 5 (I6).
- Framework NL-N-06 row (backup at peak): "OLTP p99 impact < 20%; backup completes; no failover
  triggered".

**Framework position**: internal scenario of category NL-N, ID `NL-N-I06a`, modelled on the
Framework's NL-N-06 row. The p99 line (1.2x) is the Framework's; back to normal is Framework §6.2;
the data-safety gates are Framework §16.3. Every other threshold is **NEEDS SIGN-OFF**. Priority P1.

## Clarifications

### Session 2026-12-15

- Q: Which tool? -> A: The environment's physical-backup tool, named by the node
  (`node.physical_backup.tool`, pgBackRest in the lab plan). The catalog never names it.
- Q: Who sets up the stanza and repository? -> A: The operator, once (infrastructure feature
  `physical_backup_repo`). The run never creates or deletes a stanza or repository; the backup it
  takes stays there and the stanza's retention expires it.
- Q: How is WAL archived? -> A: The run switches `archive_mode`/`archive_command` on before the
  baseline (a restart; the command names the node's tool and stanza) and restores the recorded
  settings after the run. A calibration with the same settings is required
  (`calibrate --with-settings-of NL-N-I06a`).
- Q: How is the run's backup found in the repository? -> A: By the annotation the run gives it; when
  the listing has no annotations, by its start time. Never "the newest".
- Q: How is "usable" proved? -> A: Listed (full, not marked bad), the tool's `verify` passes, and a
  restore into a scratch directory, where a server is started on a separate local port with
  archiving off; it must end recovery, have every TPC-C table, and the same warehouse, district and
  item row counts as the live database.
- Q: "No failover triggered" on a single server? -> A: `server_restarts == 0` (the postmaster's start
  time unchanged).

## User Scenarios & Testing

### User Story 1 - The customers stay served while a physical backup runs (Priority: P1)

**Independent Test**: one session on the common workload (fresh load), scenario NL-N-I06a alone, on
an environment with the `physical_backup_repo` feature.

**Acceptance Scenarios**:

1. **Given** archiving on and a calibrated baseline, **When** the backup starts, **Then** within 60 s
   its sessions are seen, disk reads in its first minute are at least 2x the baseline's, and WAL is
   archived during the backup.
2. **Given** the backup ends, **Then** it ended with exit 0 within its cap, is listed full and not
   bad, verifies, and restores to a server that starts with the right row counts.
3. **Given** the backup ran, **Then** p99 (all types) stayed at most 1.2x the baseline, TPS lost at
   most 5 points, each type's p99 at most 1.5x.
4. **Given** archiving ran, **Then** no new archive failure and pg_wal at most 1.5x `max_wal_size`.
5. **Given** the run ends, **Then** the server never restarted, service back to normal within 60 s
   of the backup's end, nothing lost or damaged, no backup session and no restore directory left,
   the WAL settings as found.

### Edge Cases

- No physical-backup setup on the node, or the feature missing: skipped (needs_infra) / refused.
- The tool's own `check` fails (WAL does not reach the repository): refused before the fault.
- Not enough free space (repository: factor x (backup + archive fraction) x DB size; restore dir:
  factor x DB size; summed when both are on one filesystem): refused before the fault.
- A restore directory or backup session from an earlier run: refused; the kill switch removes it.
- The listing has no annotation and two backups started near the run's: not found -> NOT_MEASURED.
- The restore port equals the database or client port: refused by the profile.

## Requirements

### Functional Requirements

- **FR-001**: Fault type `physical_backup` with config `process_max`, `expected_backup_fraction`,
  `expected_archive_fraction`, `disk_guard_factor`, `disk_read_ratio_min`, `restore_timeout_s`,
  `recovery_watch_s`; `fault.duration` is the cap (seconds).
- **FR-002**: Profile `node.physical_backup` (tool, stanza, config, repo_dir, restore_dir,
  restore_port), absolute paths; the infra feature requires it.
- **FR-003**: Preflight: service running, tool `check` passes, disk guards, no leftovers.
- **FR-004**: Inject: full backup, start fast, `process_max`, annotated with the run; T0 when its
  sessions are seen (60 s), else the fault did not land.
- **FR-005**: Measures as listed in the scenario file (fault_confirmed, backup_finished/listed/
  verified/restorable, customer lines, archive_failures_new, pg_wal_ratio_max, server_restarts,
  leftovers, settings_unchanged, data_growth_at_dump_pct) plus the common gates.
- **FR-006**: Revert (also from the ledger, kill switch): end the tool's sessions, stop the restore
  server, remove only the run's `resilience-restore-*` directory under `restore_dir`.
- **FR-007**: Back to normal watched up to `recovery_watch_s` after the backup (ends when normal).

## Success Criteria

- **SC-001**: Unit tests show each line fails for the right reason (37 tests, `tests/test_physical_backup.py`).
- **SC-002**: A live run on a target with a repository completes with a verdict, nothing left behind.
  **Not yet done**: waits for the data disk and pgBackRest (`docs/infra-requirements.md`).

## Assumptions

- pgBackRest command options (`--stanza`, `--type=full`, `--start-fast`, `--process-max`,
  `--annotation`, `info --output=json`, `verify`, `restore --set ... --type=immediate`, `check`,
  `archive-push %p`) are assumed from its documentation, **not yet checked on the lab**; the first
  live run must confirm them.
- Its sessions carry `application_name` `pgBackRest [backup]`.
