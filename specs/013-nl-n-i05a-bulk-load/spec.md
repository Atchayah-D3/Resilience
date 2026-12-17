# Feature Specification: NL-N-I05a Bulk Load / Checkpoint Storm (run 5a: one big import)

**Feature Branch**: chosen by the owner (spec directory `013-nl-n-i05a-bulk-load`; 011 and 012 are
taken on `scenario-attach-workload`)

**Created**: 2026-12-16

**Status**: Draft

**Owner**: atchayah

**Input**: User description: "Scenario I5 run 5a of the noisy-neighbour briefing, catalog entry
NL-N-I05a, attached to the running common TPC-C workload. One big data import (a nightly ETL) writes
WAL so fast that the database forces checkpoint after checkpoint. The loader is an operator-created
login; it streams one CSV file repeatedly into one COPY into a harness-owned, indexed load table, as
one transaction, until 3 x max_wal_size of WAL has been written. Pass only if the storm really
happened, the customers kept their service, every checkpoint completed, the WAL directory stayed
bounded, every row arrived, the service was back to normal soon after, and nothing was lost or
damaged."

**Source documents**:

- `docs/Resilience_Noisy_Neighbour_Scenario_Briefing.pdf`, card I5 "Bulk load / checkpoint storm"
  (internal, maintenance).
- `docs/selected-noisy-neighbour-scenarios.md`, section 5 (I5): runs 5a and 5b, what is taken and by
  whom, what the database feels, the pass line this spec refines.

**Framework position**: not a Framework row. It is an internal scenario of category NL-N, ID
`NL-N-I05a` in the style of `NL-N-I01a/b`, `NL-N-I02a-d` and `NL-N-I03a-d`. Every threshold except
the data-safety gates (Framework §16.3) is marked **NEEDS SIGN-OFF**. Priority P1 (proposed).

**Out of scope here**: run 5b (repeated truncate-and-reload of a staging table, specified later),
any change to the target's server settings, a separate WAL volume.

## Clarifications

### Session 2026-12-16 (decisions taken before this spec)

- Q: What is loaded? → A: An import of archived order lines into a staging table that looks like
  TPC-C's `order_line`: `resilience_load.order_import` (`import_id` numbered by the table, `w_id`,
  `d_id`, `o_id`, `ol_number`, `item_id`, `supply_w_id`, `quantity`, `amount`, `delivery_d`,
  `dist_info`, a ~40-character `note`), about 120 bytes per row. Created by the harness before the
  fault, autovacuum off on it (so a vacuum after the load is never mistaken for slow recovery),
  dropped at cleanup.
- Q: With or without indexes? → A: With a primary key on `import_id` and an index on `item_id`
  (100,000 distinct values in random order). Index inserts then land all over the index: after each
  checkpoint the first change to every index page writes a whole page into the WAL, and each
  checkpoint has many scattered pages to write. This is a realistic import into an indexed production
  table and a stronger checkpoint storm than a plain table, and it needs less disk for the same WAL.
  (A plain staging table is kept for 5b.)
- Q: Where do the rows come from? → A: One CSV file of about 1 GB (about 8-9 million rows, every
  column except `import_id`) generated once on the harness host with a fixed seed and reused, its row
  count stored with it. The harness VM (BDB-QA-U22-2) has 15 GB free, so a file of the whole load
  (~13 GB) would leave too little room for the run's own journals. The file is sent repeatedly within one COPY; the
  table numbers the rows, so the file need not hold unique numbers. Rows in the file and passes are
  settings: a bigger file sent once can replace it later without a code change.
- Q: One transaction or batches? → A: One transaction: one COPY of everything, committed at the end,
  as a simple nightly import does it. While it runs, the database may not clean dead rows anywhere
  that so old a transaction could still need; that held-back cleanup in the TPC-C tables is a real
  effect of big single-transaction imports and is recorded as evidence.
- Q: How much is loaded? → A: Until the WAL written since the load started reaches 3 x
  `max_wal_size` (the plan's figure; 24 GB today), read from the server, not typed in. With
  `checkpoint_completion_target` 0.9 a checkpoint is forced about every `max_wal_size` / 1.9 =
  4.3 GB, so 24 GB forces 5-6 checkpoints: several complete cycles, so a slow worsening shows. Caps:
  100 million rows (about 20 GB with the indexes, protects the disk) and 30 minutes. The earlier 2x
  proposal was for a plain table, which needs more rows (and disk) per GB of WAL.
- Q: The workload? → A: The common TPC-C workload (`workloads/oltp-common.yaml`, 64 clerks, the
  harness role, a fixed rate at 60% of measured capacity), attached, as scenarios 1-3.
- Q: Does the integrity check include the load table? → A: Yes. An index built during a checkpoint
  storm must come out intact; that is part of data safety.

### Session 2026-12-17 (after the first two live runs)

- Q: The customers lost most of their throughput in both live runs (TPS 0.38 with 4 active warehouses,
  0.52 with 7), while dead rows rose from 3.5 to 13.5 million behind the import's one 20-27 minute
  transaction, and the import itself slowed after 3-4 minutes. Was it the WAL / checkpoint storm or the
  long transaction? → A: A control run, `NL-N-I05c`: everything as 5a (login, data file, indexed table,
  WAL target, caps, pilot, disk guard, customers, rules), except that the loader ends the COPY and
  commits every 100,000 rows (`fault.bulk_load.batch_rows`, NEEDS SIGN-OFF) and goes on where the last
  COPY stopped in the file, so no transaction stays open longer than one batch. Run with the same layout
  and rate as 5a; its results are compared with 5a's rule by rule.

## Target facts (read on e2-u22-3, 15 December 2026)

| Fact | Value |
|---|---|
| `max_wal_size` / `min_wal_size` | 8192 MB / 80 MB |
| `checkpoint_timeout` / `checkpoint_completion_target` | 300 s / 0.9 (a forced checkpoint about every 4.3 GB of WAL) |
| `full_page_writes` / `wal_compression` | on / off |
| `wal_level` / `synchronous_commit` / `wal_buffers` / `log_checkpoints` | replica / on / 16 MB / on |
| Data directory (target BDB-QA-U22-3, 10.11.21.14) | `/var/lib/resilience/pgdata`, on the root filesystem shared with the OS: 97 GB, 44 GB free |
| `pg_wal` | 6.1 GB; no separate WAL volume |
| Baseline WAL rate (recent runs) | about 7 MB/s |
| Harness VM (BDB-QA-U22-2) root filesystem | 47 GB, 15 GB free |
| `pg_stat_checkpointer` | has `num_timed`, `num_requested`, `write_time`, `sync_time`, `buffers_written` (no count of completed checkpoints: completion comes from the server log) |

## User Scenarios & Testing *(mandatory)*

The "user" is the database reliability engineer who must tell the product team whether a big
nightly import, running next to the customers, keeps the database serving them, and whether the
database's own checkpointing copes.

### User Story 1 - A big import forces a checkpoint storm, and the customers keep their service (Priority: P1)

Run 5a (`NL-N-I05a`): next to the running customers, the loader imports rows into the indexed load
table through one COPY, as one transaction, until 3 x `max_wal_size` of WAL has been written. The
database must force checkpoint after checkpoint; the customers must keep their throughput and their
response times within the agreed bounds.

**Why this priority**: it is the scenario's question: does a big import starve the customers of the
disk and WAL they share?

**Independent Test**: Run NL-N-I05a on the lab target. It passes only if the storm really happened
(the WAL rate in the load's first minute at least 5x the baseline, at least 3 checkpoints forced by
WAL during the load) and the customers kept at least 70% of their TPS, at most 2x their p99, and 90%
of each transaction type within its TPC-C limit.

**Acceptance Scenarios**:

1. **Given** the load running, **When** its first minute is measured, **Then** the WAL rate is at
   least 5x the baseline's WAL rate; otherwise the fault is not confirmed and the run cannot pass.
2. **Given** the load, **When** it ends, **Then** at least 3 checkpoints forced by WAL started during
   it (the requested-checkpoint counter and the server log agree); fewer means the fault is not
   confirmed.
3. **Given** the load window, **When** the customers are measured, **Then** their TPS is at least 70%
   of the baseline and their p99 at most 2x the baseline; a value outside fails the run.
4. **Given** the load window, **When** each TPC-C transaction type is measured, **Then** 90% of its
   transactions finish within its limit (New-Order, Payment, Order-Status, Delivery 5 s; Stock-Level
   20 s: the workload's own TPC-C limits; Delivery runs interactively here, so its 5 s applies, not the
   80 s of a deferred Delivery), judged on the worst one-second p90 of each type; one type outside
   fails the run.
5. **Given** the loader's own process at or above 80% of a core in the load, or the workload driver's
   event loop late by 0.1 s or more, **When** the WAL rate falls short, **Then** the run is invalid
   (the harness was the limit), never a pass and never a database failure.

---

### User Story 2 - Every checkpoint completes, the WAL directory stays bounded, and service returns (Priority: P1)

During and after the load, every checkpoint the database starts must finish within
`checkpoint_timeout`, the WAL directory must not grow past 1.5 x `max_wal_size`, and once the load
has committed, the customers must be back to normal within `checkpoint_timeout` + 60 s.

**Why this priority**: an unfinished or ever-longer checkpoint, or a WAL directory that keeps
growing, is the storm's real danger (longer crash recovery, a full disk).

**Independent Test**: Run NL-N-I05a. It passes only if every checkpoint started from the load's start
to the end of the recovery watch completed (from the server log), none took longer than
`checkpoint_timeout`, the WAL directory's peak stayed at most 1.5 x `max_wal_size`, and the customers
were back to normal within `checkpoint_timeout` + 60 s of the commit.

**Acceptance Scenarios**:

1. **Given** a checkpoint started during the load, **When** the recovery watch ends, **Then** the
   server log shows it completed; a started checkpoint without a completion fails the run.
2. **Given** a completed checkpoint, **When** its duration is read from the log, **Then** it is at
   most `checkpoint_timeout`; a longer one fails the run.
3. **Given** the WAL directory sampled during the load and recovery, **When** its peak is compared,
   **Then** it is at most 1.5 x `max_wal_size` (12 GB today); a larger peak fails, and a directory
   that could not be measured is not measured (fails), never assumed small.
4. **Given** the load committed, **When** the customers are watched, **Then** they are back to normal
   (TPS and p99 as the other NL-N scenarios judge it) within `checkpoint_timeout` + 60 s; later fails.
5. **Given** each checkpoint cycle (from one forced checkpoint's start to the next), **When** the
   report is written, **Then** it shows the cycle's WAL-directory peak, checkpoint duration and the
   customers' p99, so a worsening from cycle to cycle is visible even when no limit is crossed.

---

### User Story 3 - Every row arrives, nothing is damaged, and nothing is left behind (Priority: P1)

After the commit, the load table holds exactly the rows sent; the usual data-safety checks pass, with
the integrity check including the load table and its two indexes; cleanup leaves no loader session
and no load table, and the loader's login and every server setting are unchanged.

**Why this priority**: a load that loses rows or leaves a damaged index, or a test that leaves debris
on the target, is worse than a slow one.

**Independent Test**: Run NL-N-I05a. It passes only if rows in the table equal rows sent, rpo_txn,
corruption_count, structural_integrity_errors, partial_commits, tpcc_consistency_violations and
aborted_markers_present are all 0, there was no crash, the write prober's longest gap was at most
5 s, and after cleanup no `resilience-loader` session and no load table remain.

**Acceptance Scenarios**:

1. **Given** the COPY committed, **When** the table's rows are counted, **Then** they equal the rows
   the loader sent; any difference fails the run.
2. **Given** the end checks, **When** the integrity check runs, **Then** it covers the load table and
   both its indexes and finds no error (Framework §16.3).
3. **Given** cleanup, or the kill switch after a crashed run, **When** it ends, **Then** no session
   tagged `resilience-loader` is left and the load table is gone; a leftover fails the cleanup check.
4. **Given** the loader login's settings and the server settings read at init, **When** they are read
   again at cleanup, **Then** they are unchanged.

---

### User Story 4 - The load is prepared once and shown able to create the storm (Priority: P2)

Before the first run on a machine, the harness generates the data file once (fixed seed, about 1 GB,
its row count stored) and runs a pilot: a short sample load that measures the WAL written per row and
the WAL rate the loader can push. The pilot empties the table afterwards.

**Why this priority**: without it, the disk guard cannot estimate the load and a run could fall short
of the storm because of the harness, wasting a session.

**Independent Test**: Generate the file and run the pilot on the lab target without a workload. The
file has the stored row count and the same content on every generation; the pilot reports WAL bytes
per row and the WAL rate reached, and leaves the load table empty.

**Acceptance Scenarios**:

1. **Given** a harness disk on which the file would leave less than 10 GB free, **When** the
   generator is asked to write it, **Then** it refuses and says how much space it needs.
2. **Given** the file already present with its row count, **When** a run starts, **Then** it is
   reused, not generated again.
3. **Given** the pilot's WAL rate below 5x the environment's baseline WAL rate, **When** the pilot
   ends, **Then** it reports that the harness cannot create the storm (before any run is spent).
4. **Given** no pilot result for the node, **When** NL-N-I05a starts, **Then** the run is refused as
   invalid with the pilot command.

### Edge Cases

- **The loader login is missing, cannot log in or is a superuser**: refused at init as invalid (a
  superuser would also hide limits a real ETL login has).
- **Not enough free disk on the target**: before the fault, free space must cover the worst case
  (the row cap times the pilot's bytes per row for the table and its indexes) + the WAL directory
  growing to 1.5 x `max_wal_size` + the session's TPC-C growth + the end checks' temporary tables + a
  margin; otherwise the run is invalid. The standing disk abort stays during the run.
- **The WAL target is not reached before the row cap or 30 minutes**: the load ends there and
  commits; the fault-confirmation rule (at least 3 forced checkpoints) then decides.
- **The COPY fails or is cancelled**: the whole load is undone (one transaction); the rows check is
  not met; cleanup drops the table, which also frees its space.
- **A crash or restart of the database during the load**: recorded as a crash (fails), the load is
  lost; the kill switch drops the table on the next run.
- **The baseline missed the planned rate**: invalid, as in the other NL-N scenarios.
- **Checkpoint log lines missing** (`log_checkpoints` off, or the log not reaching the harness):
  checkpoint completion and duration are not measured (fail), never assumed complete.
- **The WAL directory size unreadable**: not measured (fail).
- **A checkpoint still running at the end of the recovery watch**: the watch waits for it, bounded;
  if it never completes, the completion check fails.

## Requirements *(mandatory)*

### Functional Requirements

**Setup and validity**

- **FR-001**: The scenario MUST be one catalog entry, `NL-N-I05a`, of a new fault type for a bulk
  load, attached to the running common TPC-C workload; behaviour comes only from the entry's fields.
- **FR-002**: The loader MUST log in as the environment's loader login (`node.loader`, infrastructure
  feature `loader_login`), every connection tagged `application_name = resilience-loader`; a scenario
  run without the feature is skipped with the reason.
- **FR-003**: At init the harness MUST read, never write: `max_wal_size`, `min_wal_size`,
  `checkpoint_timeout`, `checkpoint_completion_target`, `full_page_writes`, `wal_compression`,
  `wal_level`, `log_checkpoints`, and the loader login's attributes (exists, can log in, not a
  superuser, its role settings); it MUST refuse the run as invalid when the login is missing, cannot
  log in or is a superuser, and record a finding when `log_checkpoints` is off.
- **FR-004**: Before the fault the harness MUST check the target's free disk against the worst case
  described in Edge Cases and refuse the run as invalid when it does not fit; it MUST check that the
  pilot exists for the node, else refuse with the pilot command.
- **FR-005**: The harness MUST create the load table before the fault (the columns listed in
  Clarifications, the primary key, the `item_id` index, autovacuum off on the table), grant the
  loader login only what the load needs (use of the schema, insert into the table), and drop it at
  cleanup and from the kill switch.

**The data and the pilot**

- **FR-006**: The data file MUST be generated once on the harness host with a fixed seed (the same
  content every time), about 1 GB, every column except `import_id`, with its row count stored beside
  it; reused while present; the generator MUST refuse when the file would leave less than 10 GB free
  on the harness disk (NEEDS SIGN-OFF). Rows in the file and the number of passes MUST be settings.
- **FR-007**: The pilot MUST load a sample into the load table, measure WAL bytes per row (from the
  server's WAL position) and the WAL rate the loader reached, store both per node with what they were
  measured on, and empty the table afterwards.

**The fault**

- **FR-008**: The loader MUST run in a process of its own, apart from the harness's event loop (as
  2c's storm), and record its own CPU per second.
- **FR-009**: The loader MUST open one COPY into the load table from the harness (all columns except
  `import_id`), as one transaction, sending the file again and again, and end it and commit when the
  WAL written since the load's start reaches 3 x `max_wal_size` (read from the server), or 100 million
  rows were sent, or 30 minutes passed (all NEEDS SIGN-OFF); it MUST count the rows it sent.
- **FR-010**: During the load and recovery the harness MUST record every second the WAL position
  (hence the WAL rate), the checkpoint counters (requested, timed, write and sync times, buffers
  written) and the COPY's progress; every 10 s the WAL directory's size (over the OS route the
  harness already uses, since the harness login cannot read it from SQL); and each checkpoint's
  start, completion and duration from the server log.

**Judging**

- **FR-011**: The fault MUST be confirmed only when the COPY committed with at least one row and the
  server's requested-checkpoint counter rose by at least 3 during the load; the WAL rate in the load's
  first minute MUST be at least 5x the baseline's WAL rate, and at least 3 checkpoints forced by WAL
  MUST appear in the server log during the load, each its own rule (NEEDS SIGN-OFF). Any of the three
  failing means the run cannot pass. (The driver that confirms the fault sees the target, not the
  baseline or the log: plan.md, decision 3.)
- **FR-012**: The customers MUST be judged over the load window (from the load's start to its
  commit): TPS at least 70% and p99 at most 2x the baseline (the p99 rule's exact form follows the
  lead's decision taken for 2c), and 90% of each TPC-C transaction type within its limit (the
  workload's own limits, worst one-second p90 per type; NEEDS SIGN-OFF).
- **FR-013**: Every checkpoint started from the load's start to the end of the recovery watch MUST
  have completed, none longer than `checkpoint_timeout`; the recovery watch MUST last until the last
  checkpoint started during the load has completed, bounded (NEEDS SIGN-OFF).
- **FR-014**: The WAL directory's peak MUST be at most 1.5 x `max_wal_size` (NEEDS SIGN-OFF).
- **FR-015**: Rows in the load table after the commit MUST equal the rows the loader sent.
- **FR-016**: The customers MUST be back to normal within `checkpoint_timeout` + 60 s of the commit,
  judged as the other NL-N scenarios judge back to normal (NEEDS SIGN-OFF).
- **FR-017**: The data-safety gates MUST hold: rpo_txn, corruption_count, structural_integrity_errors
  (Framework §16.3, with the integrity check covering the load table and its two indexes),
  partial_commits, tpcc_consistency_violations and aborted_markers_present all 0; no crash; the write
  prober's longest gap at most 5 s.
- **FR-018**: The run MUST be invalid (measures kept, no verdict) when the WAL rate fell short because
  the harness was the limit: the loader process at or above 80% of a core in the load, or the
  workload driver's event loop late by 0.1 s or more (as 2c's rules).
- **FR-019**: Cleanup and the kill switch MUST end every `resilience-loader` session and drop the
  load table; cleanup MUST check that none is left and that the loader login and server settings are
  unchanged.

**Evidence and report**

- **FR-020**: The report MUST show the WAL rate (baseline, first minute, whole load), the forced and
  timed checkpoints with each one's duration, per checkpoint cycle the WAL-directory peak, the
  checkpoint duration and the customers' p99, the WAL directory's peak, the rows sent and loaded, the
  load's duration and passes, the loader process's CPU, and the dead rows held back in the TPC-C
  tables during the load.
- **FR-021**: The report MUST disclose: the data source (a 1 GB file sent N times), one transaction,
  the table's two indexes, no separate WAL volume (WAL, data files and the OS share one disk), the
  held-back cleanup, and that every threshold is NEEDS SIGN-OFF.
- **FR-022**: No change MUST be made to the shared verdict, report or gate code or to other owners'
  faults; the existing samplers (WAL position, checkpoint counters, disk usage, the `max_wal_size`
  reading, the TPC-C response-time rule, back to normal) MUST be reused.

### Key Entities

- **Loader login**: the operator's login for the import (`loader_role`), not a superuser; reached
  through `node.loader`; read, never written.
- **Load table**: `resilience_load.order_import`, harness-owned, with a primary key and an `item_id`
  index; lives only for one run.
- **Data file**: about 1 GB of order-line rows on the harness host, fixed seed, row count stored;
  sent N times per run.
- **Pilot record**: per node, the WAL bytes per row and the WAL rate the loader reached, with when
  and on what it was measured.
- **Load window**: from the COPY's start to its commit; the customers are judged over it.
- **Checkpoint cycle**: from one checkpoint forced by WAL to the next; the unit of per-cycle evidence.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: On the lab target, one run of NL-N-I05a forces at least 3 checkpoints by WAL and reaches
  at least 5x the baseline WAL rate in its first minute, within one session of at most about 90
  minutes (baseline, load, recovery, end checks).
- **SC-002**: Every pass and validity rule has a unit test that fails for the right reason (for
  example: 2 forced checkpoints, a checkpoint that never completes, a 13 GB WAL directory peak, one
  row missing, too little disk, the loader at 85% of a core).
- **SC-003**: After any run, including an aborted one followed by the kill switch, no loader session
  and no load table remain on the target, and the loader login and server settings are unchanged.
- **SC-004**: The target's data filesystem never falls below the margin the disk guard reserves during
  a run; a run that would not fit is refused before the fault, not stopped by the standing abort.
- **SC-005**: A reader of the report can tell, without other files, how many checkpoints the load
  forced, how long each took, whether the WAL directory or the customers' latency worsened from cycle
  to cycle, and whether every row arrived.
- **SC-006**: A run in which the harness, not the database, limited the load ends invalid, never as a
  pass and never as a database failure.

## Assumptions

- The common TPC-C workload is attached as in scenarios 1-3; one scenario per session, with a VACUUM
  of the busy TPC-C tables before it (dead rows otherwise disturb the baseline).
- The target is ShaktiDB 17 (PostgreSQL 17): `pg_stat_checkpointer` exists and has no completed-
  checkpoint count, so completion comes from the server log, which already reaches the harness.
- The harness can read the WAL directory's size as the cluster's OS user over SSH (done by hand on
  15 Dec 2026: `sudo du` works).
- The baseline WAL rate is measured in each run's own baseline, not taken from this spec's 7 MB/s.
- The integrity check's longer time (the load table and its indexes, a few GB) fits the validate
  phase.
- The single transaction's held-back cleanup makes the customers slower than the WAL alone would;
  this is part of what a big single-transaction import does, not a harness artefact.

## Dependencies and Blockers

- **The operator creates `loader_role`**: a login, not a superuser, a `pg_hba.conf` line from the
  harness host, its password in `~/.pgpass` on the harness host. Without it the run is skipped.
- **The lead's decision on the p99 rule** (2c's short-window flips): FR-012's p99 form follows it.
- **Lead sign-off** of every NEEDS SIGN-OFF number: 5x WAL rate, 3 forced checkpoints, 3 x
  `max_wal_size`, the 100-million-row and 30-minute caps, 70% TPS, 2x p99, 1.5 x `max_wal_size`,
  `checkpoint_timeout` + 60 s, 10 GB free on the harness, 80% of a core, 0.1 s driver lag.
- **Disk**: 44 GB free on the target's shared root filesystem; the pilot's bytes per row confirm that
  the worst case fits, otherwise the size falls back to 2 x `max_wal_size`.
