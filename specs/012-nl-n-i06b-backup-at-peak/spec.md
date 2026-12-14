# Feature Specification: NL-N-I06b Backup at Peak (logical backup, run 6b)

**Feature Branch**: `scenario-attach-workload` (spec directory `012-nl-n-i06b-backup-at-peak`)

**Created**: 2026-12-14

**Status**: Draft

**Input**: User description: "Implement R5 internal scenario I6, run 6b: a full logical backup
(`pg_dump`, 4 parallel jobs) runs on the target while the customers work. The customers must stay
served, the backup must finish and be usable, and the database must clean up after it. Run 6a
(physical backup with WAL archiving) comes later; 6c and 6d are optional."

**Source documents**:
- `docs/r5-internal-scenarios-plan.md`, section 6.4 (flow and pass lines of 6b) and decision D4
  (6b first).
- `docs/r5-internal-scenarios-explained.md`, section 5 (I6: fault, confirmation, minute by minute,
  pass lines, false-pass guards).

**Framework position**: modelled on the Framework's NL-N-06 row (backup at peak). Internal
scenario of category NL-N, ID `NL-N-I06b`. Every threshold except the data-safety gates
(Framework §16.3) and "back to normal" (Framework §6.2) is marked **NEEDS SIGN-OFF**. Priority P1.

## Clarifications

### Session 2026-12-14

- Q: Where is the dump written? → A: On the target, in a directory the operator creates once and
  gives to the cluster's OS user (`node.backup_dir`, infrastructure feature `backup_scratch_dir`).
  Each run writes `<backup_dir>/resilience-backup-<run id>` and removes it in cleanup.
- Q: How does `pg_dump` authenticate? → A: As the cluster's OS user on the local socket (the lab's
  `local all all trust`), run by full path with `sudo -u <os_user>`, like `pg_amcheck`. No password
  is stored anywhere.
- Q: How long may the dump run? → A: `fault.duration` is the cap (NEEDS SIGN-OFF; the plan asks for
  3x a pilot's time on an idle database). At the cap the dump is stopped and the run fails.
- Q: How is "p99 of each transaction type" judged? → A: The workload has exact window percentiles
  only for all types together. All types: the exact window p99 over the dump against the baseline
  (`oltp_p99_ratio <= 1.5`). Per type: the median of the per-second p99 during the dump against the
  same median in the baseline (`customer_type_p99_ratio_max <= 1.5`, NEEDS SIGN-OFF), so a rare type
  (Delivery, Stock-Level) cannot hide behind the frequent ones.
- Q: When is the cleanup after the dump judged? → A: At the very start of validate, before the
  integrity and TPC-C checks (their long queries would themselves hold cleanup back). Up to 15
  minutes (NEEDS SIGN-OFF).
- Q: What does "cleaned" mean for the small hot tables (warehouse, district), which sit above their
  autovacuum trigger between their once-a-minute vacuums even in normal running? → A: For every
  table that went past its trigger during the dump: autovacuum has run on it since the dump ended,
  and its dead rows are back to at most the larger of its trigger and its own peak in the baseline.

## User Scenarios & Testing

### User Story 1 - The customers stay served while a full backup runs (Priority: P1)

A full logical backup runs on the database server at peak load. The operator needs to know that
the customers keep their throughput and response times, that the backup completes and can be read
back, and that the database cleans up the dead rows the backup's long snapshot held back.

**Independent Test**: one session on the common workload (fresh load), scenario NL-N-I06b alone.

**Acceptance Scenarios**:

1. **Given** the common workload at its normal rate and a calibrated normal baseline, **When** the
   dump starts, **Then** within one minute its tagged sessions are seen on the server and the
   target's disk reads are at least twice the baseline's.
2. **Given** the dump is running, **When** it ends, **Then** it ended with exit status 0 within its
   cap, and the whole dump reads back without error.
3. **Given** the dump ran, **Then** the customers lost at most 5 points of TPS, and their p99 (all
   types, and each type) stayed at most 1.5x the baseline.
4. **Given** the dump held back cleanup, **Then** within 15 minutes after it ended autovacuum
   cleaned every table that went past its trigger, and the service was back to normal within 60 s.
5. **Given** the run ends, **Then** no tagged session and no dump directory is left, no setting
   changed, and nothing was lost or damaged.

### Edge Cases

- Not enough free disk for the dump: refused before the fault (disk guard), never started.
- A dump directory left by a crashed run: refused before the fault; the kill switch removes it.
- The dump fails early (permissions, disk): `dump_finished` false; the run fails.
- The dump only listed its table of contents: the whole dump is read back, and every TPC-C table's
  data must be in it.
- No table went past its trigger during the dump: the fault is not confirmed, and the cleanup check
  is NOT_MEASURED (fails) -- never a vacuous pass.
- The harness crashes during the dump: the kill switch ends the tagged sessions (as the cluster's
  superuser) and removes the dump directory.

## Requirements

### Functional Requirements

- **FR-001**: The catalog MUST describe the scenario as data: fault type `logical_backup` with
  `jobs`, `expected_dump_fraction`, `disk_guard_factor` and `cleanup_wait_s`; `fault.duration` is
  the cap.
- **FR-002**: Before the fault, the driver MUST verify the service runs, `node.backup_dir` exists and
  is writable by the cluster's OS user, the run's dump directory does not exist, and the free space
  of its filesystem is at least `disk_guard_factor x expected_dump_fraction x database size`.
- **FR-003**: The fault MUST run `pg_dump` in directory format with `jobs` parallel jobs on the
  target, every connection tagged `application_name = resilience-backup`, and return T0 once the
  tagged sessions are seen on the server (otherwise the fault did not land).
- **FR-004**: The fault is held until the dump ends or the cap passes; at the cap the tagged
  sessions are ended. T1 is the moment the dump ended; the customers' load is measured from T0 to T1.
- **FR-005**: `fault_confirmed` MUST require all three: tagged sessions seen, disk reads in the first
  minute at least 2x the baseline's mean, and at least one customer-updated table (stock, customer,
  district, warehouse) past its autovacuum trigger before the dump ended.
- **FR-006**: `dump_finished`: exit status 0 before the cap. `dump_valid`: the listing holds the data
  of every TPC-C table AND the whole dump reads back (`pg_restore` to `/dev/null`) with exit 0.
- **FR-007**: `customer_tps_lost_pct` = 100 x (1 - TPS during the dump / baseline TPS);
  `oltp_p99_ratio` (exact, all types) and `customer_type_p99_ratio_max` (per type, as clarified).
- **FR-008**: `dead_rows_cleaned` as clarified, judged at the start of validate; a table never past
  its trigger is not judged; none past it is NOT_MEASURED.
- **FR-009**: Leftovers: `backup_sessions_left == 0`, `dump_dir_removed == true`; `settings_unchanged`
  over the autovacuum settings the cleanup depends on (observed, never written).
- **FR-010**: The common gates: `rto_to_slo_s <= 60` (Framework §6.2, from T1), `rpo_txn`,
  `corruption_count`, `structural_integrity_errors` (Framework §16.3), `partial_commits`,
  `tpcc_consistency_violations`, `aborted_markers_present`, all `== 0`.
- **FR-011**: The kill switch MUST revert from the ledger alone: end tagged sessions, remove the dump
  directory (only a path under `node.backup_dir` named `resilience-backup-*`).

### Key Entities

- **Dump job**: the `pg_dump` process on the target (exit status, duration, size, dump directory).
- **Vacuum state**: per table dead rows, autovacuum trigger, vacuum running, last vacuum, counts.

## Success Criteria

- **SC-001**: A live run on the lab target completes with a verdict (pass or a real fail), every
  measure taken or NOT_MEASURED with a reason, nothing left on the target.
- **SC-002**: Unit tests show each pass line fails for the right reason (no vacuous pass).

## Assumptions

- The operator creates `node.backup_dir` once (`sudo mkdir`, owned by the cluster's OS user).
- The dump goes to the target's own disk (shared with the database): disclosed; it makes the test
  harsher than a backup to separate storage.
- 6a, 6c and 6d are out of scope here.
