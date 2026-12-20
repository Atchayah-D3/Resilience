# Feature Specification: NL-N-I05b Staging Reload (run 5b: a staging table emptied and reloaded)

**Feature Branch**: chosen by the owner (spec directory `014-nl-n-i05b-staging-reload`)

**Created**: 2026-12-18

**Status**: Draft

**Owner**: atchayah

**Input**: User description: "Scenario I5 run 5b: next to the running common TPC-C workload, the loader login
keeps a plain staging table fresh: round after round it empties the table and loads the harness's data file
again, each round one transaction, for 10 minutes. Pass only if the storm really happened, the customers kept
their service, every round loaded the whole file, every checkpoint completed, the WAL directory stayed bounded,
the service was back to normal soon after, and nothing was lost, damaged or left behind."

**Source documents**:

- `docs/Resilience_Noisy_Neighbour_Scenario_Briefing.pdf`, card I5 "Bulk load / checkpoint storm".
- `docs/selected-noisy-neighbour-scenarios.md`, section 5 (I5): "5b | empties the table and loads the file
  again, round after round | 10 min", and the pass line shared with 5a.
- `specs/013-nl-n-i05a-bulk-load/`: run 5a and its control 5c, whose code and lessons 5b reuses.

**Framework position**: not a Framework row. Internal scenario of category NL-N, ID `NL-N-I05b`. Every
threshold except the data-safety gates (Framework §16.3) is **NEEDS SIGN-OFF**. Priority P1 (proposed).

**Out of scope here**: an indexed staging table, building indexes after each load, any change to the
target's server settings, a separate WAL volume.

## Clarifications

### Session 2026-12-18 (decisions taken before this spec)

- Q: Which table? → A: A separate **plain staging table**, `resilience_load.order_staging`: the data file's
  columns, **no primary key and no index**, autovacuum off on it. Staging tables are usually built that way
  (loaded whole, read whole), and it makes 5b different from 5a: every row is written only once, at the end
  of the table, so the WAL is close to the rows' own size (5a: a primary key and a random-order index).
- Q: What is one round? → A: **One transaction: `BEGIN; TRUNCATE; COPY` one whole pass of the data file;
  `COMMIT`.** The usual reload: readers never see an empty table. A round lasts about 30-60 s (measured by
  the pilot), so no transaction stays open long (5a: one of 20-27 minutes).
- Q: How much per round? → A: **One pass of the existing 1 GB data file** (8.5 million rows), the same file
  as 5a.
- Q: When does the load stop? → A: **After `fault.duration` (600 s, the plan's 10 minutes).** The round in
  progress at that moment may finish, at most `round_finish_cap_s` (120 s) longer; otherwise it is cancelled
  and rolled back, and the table keeps the previous round's rows. Rounds start back to back.
- Q: How is the storm proved? → A: **By its WAL rate, which is stable:** at least 5x the baseline's in the
  load's first minute **and** on average over the whole load. Forced checkpoints are reported as evidence,
  not judged: in 5a the count flipped between 2 and 3 by a few MB at the threshold (runs of 16 and 18 Dec
  2026). Proposed to the lead for 5a too; NEEDS SIGN-OFF.
- Q: How long is recovery watched? → A: The rule stays "back to normal within `checkpoint_timeout` + 60 s",
  but the harness **keeps watching up to 15 minutes** after the load, so the real time is always measured
  (5a: 44 s, 144 s, and once not seen within the 426 s watched). Proposed to the lead for 5a too.
- Q: The pilot? → A: The existing pilot also measures the plain staging table (WAL bytes per row, disk bytes
  per row, rows/s), stored separately from the indexed table's figures.
- Q: Everything else? → A: As 5a: the same loader login, tag, data file, init checks (a test login, the data
  file, the pilot, the disk guard), customers' rules, checkpoint and WAL-directory rules, data safety,
  cleanup and kill switch.

## User Scenarios & Testing *(mandatory)*

The "user" is the database reliability engineer who must tell the product team whether a staging table
reloaded again and again next to the customers keeps the database serving them.

### User Story 1 - A steady reload storm, and the customers keep their service (Priority: P1)

For 10 minutes, the loader empties the staging table and loads the whole data file again, one transaction
per round. The WAL rate must stay many times the baseline's; the customers must keep their throughput and
response times within the agreed bounds.

**Why this priority**: it is the scenario's question.

**Independent Test**: Run NL-N-I05b on the lab target. It passes only if the WAL rate was at least 5x the
baseline's in the first minute and on average over the load, at least 2 rounds committed, and the
customers kept at least 70% of their TPS, at most 2x their p99, and TPC-C's response-time limits.

**Acceptance Scenarios**:

1. **Given** the load running, **When** its first minute and its whole length are measured, **Then** the
   WAL rate is at least 5x the baseline's in both; otherwise the storm is not proved and the run cannot pass.
2. **Given** the load, **When** it ends, **Then** at least 2 rounds committed and none failed; otherwise the
   fault is not confirmed.
3. **Given** the load window (the first round's start to the last commit), **When** the customers are
   measured, **Then** TPS is at least 70% and p99 at most 2x the baseline's, and the worst one-second p90 of
   each transaction type is within its TPC-C limit (New-Order, Payment, Order-Status, Delivery 5 s;
   Stock-Level 20 s).
4. **Given** the loader's own process at 80% of a core or more, or the workload driver's loop 0.1 s late or
   more, **When** the storm falls short, **Then** the run is invalid, never a pass or a database failure.

---

### User Story 2 - Every round loads the whole file, and the table ends complete (Priority: P1)

Each round's COPY must load every row of the file, and after the load the staging table must hold exactly
one file's rows: the last committed round's.

**Why this priority**: a reload that loses rows, or leaves the table half-filled or empty, is a data failure.

**Independent Test**: Run NL-N-I05b. It passes only if every committed round's COPY count equals the file's
rows, no round failed, and the table holds exactly the file's rows at the end.

**Acceptance Scenarios**:

1. **Given** a committed round, **When** its COPY's own count is read, **Then** it equals the file's rows.
2. **Given** the load over, **When** the table's rows are counted, **Then** they equal the file's rows.
3. **Given** a round that failed (an error) or was cancelled past the finish cap, **When** the run is judged,
   **Then** it is recorded; a failed round fails the run; a cancelled last round leaves the previous round's
   rows, which the final count checks.

---

### User Story 3 - Checkpoints complete, the WAL directory stays bounded, service returns (Priority: P1)

As in 5a: every checkpoint started from the load's start to the end of the recovery watch completes within
`checkpoint_timeout`, the WAL directory stays at most 1.5 x `max_wal_size`, and the customers are back to
normal within `checkpoint_timeout` + 60 s of the last commit, the real time always measured.

**Independent Test**: Run NL-N-I05b. It passes only if no checkpoint is left incomplete or longer than
`checkpoint_timeout`, the WAL directory's peak is at most 1.5 x `max_wal_size`, and back to normal is
within the limit.

**Acceptance Scenarios**:

1. **Given** checkpoints during the load and recovery, **When** the server log is read, **Then** each
   started one completed, none longer than `checkpoint_timeout`.
2. **Given** the WAL directory sampled every 10 s, **When** its peak is compared, **Then** it is at most
   1.5 x `max_wal_size`; unreadable is not measured (fails).
3. **Given** the last commit, **When** the customers are watched for up to 15 minutes, **Then** the time
   back to normal is measured and must be within `checkpoint_timeout` + 60 s.
4. **Given** each round, **When** the report is written, **Then** it shows the round's length, rows/s, WAL
   written, how long its `TRUNCATE` took, the customers' p99 around its commit and the dead rows, so slow
   seconds caused by a round's end are visible.

---

### User Story 4 - Nothing lost, damaged or left behind (Priority: P1)

As in 5a: the data-safety gates pass, with the integrity check covering the staging table; cleanup and
the kill switch leave no loader session and no staging table; the loader login and the server settings
are unchanged.

**Independent Test**: Run NL-N-I05b and its cleanup; and the kill switch after a crashed run.

**Acceptance Scenarios**:

1. **Given** the end checks, **When** `pg_amcheck` runs, **Then** it covers the staging table and finds
   nothing (Framework §16.3).
2. **Given** cleanup or the kill switch, **When** it ends, **Then** no `resilience-loader` session and no
   staging table remain.

---

### User Story 5 - The pilot measures the plain table (Priority: P2)

The pilot command, which already measures the indexed table for 5a, also loads the plain staging table for
a short time and stores its WAL bytes per row, disk bytes per row and rows/s separately.

**Independent Test**: Run the pilot on the lab target with no workload; its record holds both tables'
figures; a 5b run uses the plain table's.

**Acceptance Scenarios**:

1. **Given** no plain-table pilot for the node, **When** NL-N-I05b starts, **Then** it is refused as
   invalid with the pilot command.
2. **Given** a plain-table pilot whose WAL rate is below 5x the baseline WAL rate given to the pilot,
   **When** the pilot ends, **Then** it reports that the harness cannot create the storm.

### Edge Cases

- **Fewer than 2 rounds in 10 minutes** (the database much slower than the pilot): the fault is not confirmed;
  if the loader process was busy, the run is invalid instead.
- **A round fails** (an error from the server): it is rolled back (the table keeps the previous round), the
  load stops, and the run fails on `load_rounds_failed == 0`.
- **The 10 minutes end mid-round**: the round finishes if it can within 120 s, otherwise it is cancelled and
  rolled back; the final count then checks the previous round's rows.
- **The `TRUNCATE` waits for a lock** on the staging table: only the harness uses it, so a wait means a
  leftover session; its time is recorded per round, and the next run's preflight ends leftover sessions.
- **A crash or restart during a round**: recorded as a crash (fails); the round is rolled back.
- **Checkpoint lines or the WAL directory size unreadable**: not measured (fails), as in 5a.
- **Not enough disk**: the disk guard (at init and before the load) counts two copies of the table (the old
  files remain until the round commits and the next checkpoint removes them), the WAL directory's growth to
  1.5 x `max_wal_size`, and the reserve.

## Requirements *(mandatory)*

### Functional Requirements

**Setup and validity**

- **FR-001**: The scenario MUST be one catalog entry, `NL-N-I05b`, of fault type `bulk_load` in a new
  `reload` mode (5a and 5c stay the `import` mode), attached to the running common TPC-C workload.
- **FR-002**: The loader MUST log in as the environment's loader login (`node.loader`), every connection
  tagged `resilience-loader`, as in 5a.
- **FR-003**: At init the harness MUST read (never write) the WAL and checkpoint settings and the loader
  login, make a test login, check the data file and the plain-table pilot, and run the disk guard; any
  failure refuses the run as invalid in seconds. The data file, pilot and disk guard MUST be checked again
  right before the load.
- **FR-004**: The harness MUST create the staging table before the load (the data file's columns, no
  primary key, no index, autovacuum off) and grant the loader login only what a reload needs: USAGE on the
  schema, INSERT and TRUNCATE on the table; and drop it at cleanup and from the kill switch.

**The load**

- **FR-005**: The loader MUST run in a process of its own and repeat rounds back to back from the load's
  start: each round one transaction (`BEGIN; TRUNCATE; COPY` one whole pass of the file; `COMMIT`).
- **FR-006**: After `fault.duration` (600 s, NEEDS SIGN-OFF) no new round MUST start; the round in progress
  MUST finish within `round_finish_cap_s` (120 s, NEEDS SIGN-OFF) or be cancelled and rolled back.
- **FR-007**: For every round the harness MUST record its start, the `TRUNCATE`'s duration, the rows sent,
  the COPY's own count, its commit time (or its failure), the WAL written, the dead rows at its commit, and
  the customers' p99 in the 10 s around its commit.
- **FR-008**: During the load and recovery the harness MUST record what 5a records: the WAL position and
  checkpoint counters every second, the COPY's progress, the WAL directory's size every 10 s, and each
  checkpoint's start, completion and duration from the server log.

**Judging**

- **FR-009**: The fault MUST be confirmed only when at least 2 rounds committed and none failed (NEEDS
  SIGN-OFF).
- **FR-010**: The storm MUST be proved by the WAL rate: at least 5x the baseline's in the load's first
  minute and on average over the whole load (NEEDS SIGN-OFF). The forced checkpoints MUST be reported, not
  judged.
- **FR-011**: The customers MUST be judged over the load window as in 5a: TPS at least 70%, p99 at most 2x
  the baseline (its form pending the lead's decision), and the worst one-second p90 of each type within its
  TPC-C limit (NEEDS SIGN-OFF).
- **FR-012**: Every committed round's COPY count MUST equal the file's rows, and the table MUST hold exactly
  the file's rows after the load.
- **FR-013**: As in 5a: every checkpoint started from the load's start to the end of the recovery watch
  completed, none longer than `checkpoint_timeout`; the WAL directory's peak at most 1.5 x `max_wal_size`
  (NEEDS SIGN-OFF).
- **FR-014**: Back to normal MUST be within `checkpoint_timeout` + 60 s of the last commit (NEEDS SIGN-OFF),
  and the recovery watch MUST last up to 15 minutes so the time is always measured.
- **FR-015**: The data-safety gates MUST hold as in 5a, with `pg_amcheck` covering the staging table; no
  crash; the write prober's longest gap at most 5 s.
- **FR-016**: The run MUST be invalid (measures kept, no verdict) when the workload driver's loop ran 0.1 s
  late during the load, or the storm fell short while the loader process averaged 80% of a core or more.
- **FR-017**: Cleanup and the kill switch MUST end every `resilience-loader` session and drop the staging
  table; cleanup MUST check that none is left and that the login and settings are unchanged.

**Evidence and report**

- **FR-018**: The report MUST show the per-round table, the WAL rates (baseline, first minute, whole load),
  the checkpoints (forced and timed, each with its duration), the WAL directory's peak, the rows, the
  customers, the back-to-normal time, and the loader's CPU.
- **FR-019**: The report MUST disclose: a plain staging table without indexes, each round one transaction of
  `TRUNCATE` + COPY of one file, the `TRUNCATE`'s exclusive lock on the staging table only, the data source,
  no separate WAL volume, the storm proved by the WAL rate (forced checkpoints reported only), and that every
  threshold is NEEDS SIGN-OFF.
- **FR-020**: 5a's modules MUST be reused (login, data file, pilot, disk guard, samplers, checkpoint parsing,
  cleanup); no change to the shared verdict, report or gate code or to other owners' faults; 5a's and 5c's
  behaviour MUST stay as it is.

### Key Entities

- **Staging table**: `resilience_load.order_staging`, harness-owned, the file's columns, no keys or indexes.
- **Round**: one transaction of `TRUNCATE` + COPY of one pass of the file, committed; its record.
- **Load window**: from the first round's start to the last commit.
- **Pilot record (plain table)**: per node, WAL and disk bytes per row and rows/s of the plain table.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: On the lab target, one run of NL-N-I05b completes at least 2 rounds and keeps a WAL rate of at
  least 5x the baseline's, within one session of at most about 75 minutes.
- **SC-002**: Every rule and validity check has a unit test that fails for its own reason (for example: a
  round short by one row, a failed round, one round only, the WAL rate falling to 4x on average, a cancelled
  last round, a busy loader).
- **SC-003**: After any run, including one ended by the kill switch, no loader session and no staging table
  remain, and the login and settings are unchanged.
- **SC-004**: A reader of the report can tell, round by round, how long each round took, how much WAL it
  wrote and whether the customers slowed around its commit.
- **SC-005**: 5a's and 5c's results and tests are unchanged by 5b's code.

## Assumptions

- The common TPC-C workload is attached as for 5a, on the same layout and rate; one scenario per session,
  starting on freshly loaded data.
- The plain table's rows are written in order, so WAL per row is close to the row's size (the pilot measures
  it); a round of 8.5 million rows takes about 30-60 s on the lab target.
- With `wal_level = replica`, a COPY into a table truncated in the same transaction is still fully WAL-logged
  (the WAL-skipping optimisation needs `wal_level = minimal`), so the storm is real.
- The staging table and its old files take at most about two file's worth of disk (~3 GB), far less than 5a.

## Dependencies and Blockers

- **The lead**: the p99 rule's form (as for 5a and 5c); the stable storm proof and the 15-minute recovery
  watch, proposed here and for 5a; every NEEDS SIGN-OFF number.
- **The plain-table pilot** run once on the lab target (no workload) before the first 5b run.
- No new infrastructure: the loader login, data file and disk room already exist for 5a.
