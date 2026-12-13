# Feature Specification: NL-N-I02 Connection-Slot Leak by One Module (runs 2a, 2b, 2c and the 2b control run 2d)

**Feature Branch**: `scenario1-attach-workload` (spec directory `010-nl-n-i02-connection-leak`)

**Created**: 2026-12-03

**Status**: Draft

**Input**: User description: "Scenario I2 of the noisy-neighbour briefing: one application module
leaks connections or open transactions. Four catalog entries attached to the running common TPC-C
workload: NL-N-I02a idle leak, NL-N-I02b leaked open transactions, NL-N-I02c connection storm,
NL-N-I02d control run for 2b. The leaker is the operator-created login leaky_role (CONNECTION
LIMIT 20). A new-connection probe plays the other modules. The harness never writes the role or a
server setting. Pass only if the role limit contains the leaker, other modules still connect, the
database ends leaked transactions, the customers keep their service, and nothing is lost or left."

**Source documents**:
- `docs/Resilience_Noisy_Neighbour_Scenario_Briefing.pdf`, card *"Scenario I2: Connection-slot leak
  by one module (internal · connections and sessions)"*: *"Without limits it would use every
  connection slot and every other module would be refused. We check that a per-role connection
  limit contains the leaker, other modules can still connect, and the database cleans up leaked
  transactions."*
- `docs/noisy-neighbour-scenarios-1-2-3-test-plans.md`, section 3 (scenario 2): the step-by-step
  plan, sizing rules and limits table this spec refines.
- `docs/selected-noisy-neighbour-scenarios.md`, section 3 (I2).

**Framework position**: not a Framework row (the briefing lists I2 as "Not in Framework"). It is an
internal scenario of category NL-N, IDs `NL-N-I02a` to `NL-N-I02d` in the style of `NL-N-I01a/b` and
`NL-N-I03a-d`. Every threshold except the data-safety gates (Framework §16.3) is marked **NEEDS
SIGN-OFF**. Priority P1 (proposed).

## Clarifications

### Session 2026-12-03

- Q: Who owns the leaking login and its limit? → A: The operator. `leaky_role` was created on
  3 Dec 2026 with `CONNECTION LIMIT 20`, USAGE on schema `resilience_tpcc`, SELECT and UPDATE on
  `resilience_tpcc.district` only, a `pg_hba.conf` line from the harness host (SCRAM), and the role
  setting `idle_in_transaction_session_timeout = 60s`. Its password is in `~/.pgpass` on the harness
  host. The harness reads all of this at init and at cleanup and never writes it (constitution VI).
- Q: Which login plays "the other modules"? → A: The customers' login `harness` (not a superuser,
  no connection limit; checked 3 Dec 2026), through a probe that opens a NEW connection every second.
  A superuser probe is refused at init: it could use the reserved slots and never be refused.
- Q: The older design's connection budget (everything at most 80% of max_connections) cannot be met
  on the target (about 70 in use + 20 leak + 1 probe = 91 of 100)? → A: Keep the limit at 20 and
  check free slots directly: at least 5 free before the fault (otherwise the run is refused as
  invalid), sampled every second during the fault (0 free at any moment makes the run invalid), and
  the storm's attempts in flight capped at the free slots minus 2.
- Q: Run 2b with five sessions locking the same rows? → A: No. Five sessions each lock their own two
  districts of the chosen warehouse (1-2, 3-4, 5-6, 7-8, 9-10), so all five are idle in a
  transaction at the same time; five identical updates would queue behind each other and be ended
  one after another (about 5 x 60 s).
- Q: The control run's ID? → A: `NL-N-I02d` (the catalog's ID rule allows one lower-case letter;
  `NL-N-I02_Control_run` would be refused), named "... 2b control run".
- Q: How many active warehouses? → A: Whatever the running common workload uses (read, never
  assumed; 4 today, by cache). I2 does not measure the cache. 2b needs at least 4 on the current
  target (64 / active clerks per warehouse at most 20% of max_connections) and at least 2.
- Q: Per-warehouse throughput for 2b? → A: From the journals the workload already writes (type and
  start time before the commit; home warehouse and acknowledgement time after it). No change to the
  common workload (the user's code, shared by every scenario).
- Q: `idle_session_timeout`, `log_lock_waits`? → A: Not set. The 2a "idle sessions closed" check
  applies only if the operator sets `idle_session_timeout` on the role; the blocker is identified
  from the database's own views, the log line is not required.

## User Scenarios & Testing *(mandatory)*

The "user" is the database reliability engineer who must tell the product team whether one buggy
application module can take the database's connections away from the rest of the application, and
whether the database cleans up after it by itself.

### User Story 1 - A per-role connection limit contains an idle leak (Priority: P1)

Run 2a (`NL-N-I02a`, 5 minutes): the leaker opens one connection every 2 s and leaves it idle.
After 20 it makes 10 more attempts, one every 2 s. Its own login (`node.idle_leak`) carries the
operator's idle_session_timeout (180 s), so the database ends each connection itself (the last at
about 218 s) and a new login must then get in. (Until 11 Dec 2026 the hold was 10 minutes, from
before the login had its timeout: the leak was then there for only about a third of it.)

**Why this priority**: it is the scenario's core question (the briefing's one line), and the
cheapest run: it touches no data.

**Independent Test**: Run NL-N-I02a on the lab target. It passes only if the leaker reached 20
connections and no more, every further attempt was refused with the role-limit refusal within 1 s,
the probe was never refused, and the customers kept their throughput.

**Acceptance Scenarios**:

1. **Given** the leaker at 20 connections, **When** it tries again, **Then** the attempt is refused
   within 1 s with SQLSTATE 53300 and the message "too many connections for role", and the run
   records it.
2. **Given** an attempt refused with "sorry, too many clients already" (the server was full), or
   with any other error, or answered after more than 1 s, **When** the run is judged, **Then** the
   refusal check fails.
3. **Given** a 1-second sample with 21 or more leaker sessions, **When** the run is judged, **Then**
   the limit check fails.
4. **Given** the leak at its limit, **When** the probe opens its new connection, **Then** it
   succeeds within 1 s; a single refusal fails the run.
5. **Given** fewer than 20 leaker connections opened or fewer than 10 refused attempts, **When** the
   run is judged, **Then** the fault is not confirmed and the run cannot pass.

---

### User Story 2 - The database ends leaked open transactions by itself (Priority: P1)

Run 2b (`NL-N-I02b`): five leaker sessions each start a transaction, update two districts of one
active warehouse w (together all ten), and send nothing more. The clerks whose home warehouse is w
wait on those rows; the database must end the five sessions after the role's
idle-in-transaction timeout, undo their updates and release the rows.

**Why this priority**: a leaked transaction is the leak that hurts customers (held row locks),
and it is the second half of the briefing's one line ("the database cleans up leaked
transactions").

**Independent Test**: Run NL-N-I02b. It passes only if, within 10 s, all five sessions are idle in
a transaction holding their rows and at least one clerk is blocked by them; the database then ends
all five within the timeout + 5 s with SQLSTATE 25P03; every leaked transaction is recorded as
aborted; the clerks of the other warehouses kept their throughput compared with the control run.

**Acceptance Scenarios**:

1. **Given** the five leaked transactions, **When** 10 s have passed, **Then** each session shows
   as idle in a transaction holding its rows, and at least one clerk is shown blocked by one of
   them; otherwise the fault is not confirmed.
2. **Given** the role timeout of 60 s, **When** it expires, **Then** all five sessions are ended by
   the database with 25P03 by 65 s, their rows are free, and the locked warehouse's clerks resume: the
   first New-Order or Payment of that warehouse started after the leak began commits by 65 s. (The
   clerks abandon a transaction after 10 s, so until then they see time-outs; these are reported.)
3. **Given** a leaked session still alive after the timeout + 5 s, **When** the run is judged,
   **Then** the clean-up check fails.
4. **Given** the run's cleanup, **When** the recorded transaction ids are checked, **Then** each has
   the status "aborted"; one with any other status fails the run (the leaked update reached the
   data).
5. **Given** the role timeout off (0), **When** the run starts, **Then** the run is a finding: the
   harness ends the sessions at its 3-minute cap, the freeze is recorded, and the clean-up check
   is not applicable (never a pass).

---

### User Story 3 - The control run separates the leak's cost from normal contention (Priority: P1)

Run 2d (`NL-N-I02d`, the 2b control run, once per environment): the same five leaked transactions
on a warehouse that no clerk uses as home.

**Why this priority**: 2b's judgement of the other clerks compares with it; without it the
customers' own lock contention (seen in every baseline) could not be told apart from the leak's.

**Independent Test**: Run NL-N-I02d. It passes when no clerk is blocked by a leaked session, the
database ends the five sessions within the timeout + 5 s, every transaction is aborted, and the
per-warehouse throughput is stored for 2b.

**Acceptance Scenarios**:

1. **Given** the chosen warehouse is one of the active warehouses, **When** 2d starts, **Then** it
   is refused (a control run must not touch a clerk's home warehouse).
2. **Given** 2b without a stored 2d result for the same environment and layout, **When** 2b is
   judged, **Then** the other-clerks check is not measured and 2b cannot pass.

---

### User Story 4 - A connection storm stays contained and its cost is known (Priority: P2)

Run 2c (`NL-N-I02c`, 1 + 3 x 3 minutes): the leaker fills its 20 connections, then tries to log in
again many times a second at three rates (25%, 50% and 100% of a pilot-measured maximum of the
harness host), 3 minutes each. Every refused login still costs the server a process start and a
password check.

**Why this priority**: it measures the cost of refusals, which no published figure gives; it
needs a pilot first.

**Independent Test**: Run NL-N-I02c after the pilot. It passes only if the achieved attempt rate is
at least 90% of the target at every level, the leaker never exceeds 20, every refusal is the
role-limit refusal within 1 s, the probe is never refused, and the customers keep at least 70% of
their throughput and at most 2x their p99 at every level.

**Acceptance Scenarios**:

1. **Given** a level whose achieved attempt rate is below 90% of its target, **When** the run is
   judged, **Then** the fault is not confirmed and the run cannot pass.
2. **Given** the storm, **When** attempts are made, **Then** the number in flight never exceeds the
   cap (free slots minus 2).
3. **Given** each level, **When** it ends, **Then** the customers' TPS and p99 for that level and
   the server CPU spent per 1,000 refused attempts are recorded.

---

### User Story 5 - Nothing lost, nothing left, the cause visible (Priority: P1)

**Why this priority**: standing rules for every scenario (constitution III, VI; Framework §16.3).

**Independent Test**: For every run: no lost commit, no damaged data, no crash, the write prober
never stalled more than 5 s, the customers back to normal within 60 s, no session tagged as the
leak left, the role and settings unchanged, and the leaker identifiable from the database's own
views while it ran.

**Acceptance Scenarios**:

1. **Given** the fault, **When** the database's activity view is sampled, **Then** every leaker
   session shows the leaker's role, the harness tag and its state (idle / idle in transaction).
2. **Given** a harness crash during any run, **When** the kill switch runs from a fresh process,
   **Then** every session tagged as the leak is ended.

### Edge Cases

- **Not enough free slots** before the fault (fewer than 5 after the leak and the probe): the run
  is refused as invalid before anything is injected.
- **The server fills up during the fault** (0 free slots in any sample): invalid, never a pass;
  the refusals were then the server's, not the role's.
- **The leaker's limit is not 20, the role is a superuser, or the role setting changed** between
  init and cleanup: refused at init / fails `role_settings_unchanged`.
- **The probe login is a superuser**: refused at init.
- **A leaked session is ended for another reason** (the harness's connection drops): the clean-up
  check is not measured for it; never counted as ended by the database.
- **Fewer than 2 active warehouses, or too many clerks per warehouse** (64 / active above 20% of
  max_connections): 2b is refused as invalid.
- **The pilot maximum is missing** for 2c: 2c is refused with the command to run the pilot.
- **The harness host is the limit** in 2c (its CPU above 80% or attempt rate not reached): the
  level is not confirmed; never a pass.
- **A refused attempt hangs** until the client's connect timeout: counted as a failed refusal
  (slower than 1 s).
- **2b without its control result**: the other-clerks check is not measured.
- **Delivery and the read-only transactions** are not in the per-warehouse journal split: disclosed;
  they do not update the district rows, so they are not blocked by the leak.

## Requirements *(mandatory)*

### Functional Requirements

**Setup and validity (all runs)**

- **FR-001**: The scenarios state rules only (no host, login or address): the leaker comes from the
  environment's leak login, the probe login from the environment, the warehouse from the running
  workload's layout. A missing leak login skips the scenarios with the reason (`needs_infra`).
- **FR-002**: At init the harness reads and records, never writes: `max_connections`,
  `superuser_reserved_connections`, `reserved_connections`, the leaker's connection limit, whether
  it is a superuser, its role settings, the server's and the role's idle-in-transaction and idle
  session timeouts, `log_lock_waits`, `deadlock_timeout`, and whether the probe login is a
  superuser. The run is refused if the leaker's limit is not set (no limit), if the leaker or the
  probe login is a superuser.
- **FR-003**: Before the fault the harness counts the connections in use and refuses the run as
  invalid unless free slots = (max_connections - superuser_reserved - reserved) - in use - leaker
  limit - 1 (probe) is at least 5 (NEEDS SIGN-OFF).
- **FR-004**: During the fault the harness samples every second: leaker sessions (count, state,
  tag), all sessions, free slots, and, in 2b and 2d, the locks the leaker holds and the sessions
  blocked by them. 0 free slots in any sample makes the run invalid.
- **FR-005**: The probe opens a new connection as the probe login every second from the start of the
  baseline to the end of the recovery watch, runs a trivial query and closes it, recording the
  outcome, any error and the connect time.
- **FR-006**: Every leaker connection carries the harness tag `resilience-leak`; the kill switch and
  cleanup end every session with that tag; the injection ledger is written before the fault.

**Run 2a (idle leak)**

- **FR-007**: The leaker opens one connection every 2 s and does nothing with it; after reaching its
  limit it makes 10 more attempts, one every 2 s, records each outcome (opened / refused, SQLSTATE,
  message, time to answer), then holds its connections until 10 minutes after the start, and closes
  them.

**Run 2b (leaked open transactions) and 2d (control)**

- **FR-008**: 2b chooses one active warehouse w (from the running layout); 2d chooses a warehouse
  outside the active ones and refuses to run on an active one. Five leaker sessions each start a
  transaction, update the year-to-date total of their own two districts of that warehouse
  (districts 1-2, 3-4, 5-6, 7-8, 9-10), record their transaction id, and send nothing more.
- **FR-009**: The harness waits for the database to end the five sessions and records, per session,
  when and how it ended (SQLSTATE). If any is still alive at the 3-minute cap (NEEDS SIGN-OFF), the
  harness ends it, and that session counts as not ended by the database.
- **FR-010**: At cleanup the harness checks the status of every recorded transaction id; each must be
  "aborted".
- **FR-011**: After the run the harness computes, per second and per home warehouse, the committed
  New-Order and Payment transactions and their response times from the workload's journals, for w
  and for the other active warehouses. 2d stores its result for the environment and layout; 2b
  reads it.
- **FR-012**: 2b is refused as invalid if fewer than 2 warehouses are active, or if the clerks per
  active warehouse exceed 20% of max_connections (NEEDS SIGN-OFF).

**Run 2c (connection storm)**

- **FR-013**: 2c reads the stored pilot maximum attempt rate for the environment (refused with the
  pilot command when missing), fills the leaker's limit, then makes login attempts at 25%, 50% and
  100% of that rate, 3 minutes each, never with more attempts in flight than the free slots minus 2;
  it records every attempt's outcome, SQLSTATE, message and time, and the achieved rate per level.
- **FR-014**: The pilot measures the highest attempt rate the harness host sustains with its own CPU
  below 80%, against the leaker at its limit, and stores it per environment. (Since 11 Dec 2026: with
  the run's own storm processes, one per harness CPU but one and never more than the attempts allowed
  in flight, each under 80% of its core; a level where the workload driver's loop runs 0.1 s late is
  invalid, NEEDS SIGN-OFF. Since 13 Dec 2026: only as many processes as can each have 2 attempts in
  flight, 100% their pilot rate with 1 each; the pilot runs once per harness machine on a quiet
  database and is reused while its identity -- harness, CPUs, CPU model, login software, server version,
  password method -- is the same; a run whose logins cost the harness over 25% less CPU than the
  pilot's is invalid, NEEDS SIGN-OFF.)
- **FR-015**: Per level, the harness records the customers' TPS and p99 and the target's CPU time
  per 1,000 refused attempts.

**Judgement (all NEEDS SIGN-OFF except data safety)**

- **FR-016**: `fault_confirmed`: 2a: the leaker reached its limit and at least 10 attempts were
  refused; 2b/2d: within 10 s every leaked session is idle in a transaction holding its rows, and
  (2b only) at least one clerk is blocked by a leaked session; 2c: achieved rate at least 90% of the
  target at every level.
- **FR-017**: `leak_sessions_max <= limit` (any 1-second sample); `leak_refusals_wrong == 0` (any
  refusal not 53300 "too many connections for role", or slower than 1 s, or hanging);
  `culprit_visible` (2a/2c: every leaker session shown with role, tag and state; 2b: a leaked session
  named as a clerk's blocker).
- **FR-018**: `probe_refusals == 0`; `probe_connect_max_s <= 1.0`; `probe_connect_p99_ratio <= 2.0`
  against the baseline.
- **FR-019**: Customers: 2a `oltp_tps_ratio >= 0.95` against the baseline; 2b the other warehouses'
  New-Order + Payment rate at least 95% of 2d's (`other_clerks_rate_vs_control`), and w's clerks
  resumed within the timeout + 5 s (`w_clerks_resumed`: the clerks abandon a transaction after 10 s,
  so no single wait lasts the whole timeout; their time-outs are reported as `customer_timeouts`);
  2c `storm_tps_ratio_min >= 0.70` and `storm_p99_ratio_max <= 2.0` (every level).
- **FR-020**: 2b/2d: `leaked_ended_by_db` (all five ended with 25P03 within the timeout + 5 s) and
  `leaked_rolled_back` (all recorded ids aborted). With the role timeout off, `leaked_ended_by_db`
  is NOT_APPLICABLE (a finding, never a pass).
- **FR-021**: Every run gates: `rpo_txn == 0`, `corruption_count == 0`,
  `structural_integrity_errors == 0` (Framework §16.3), `partial_commits == 0`,
  `tpcc_consistency_violations == 0`, `aborted_markers_present == 0`, `server_crash_restarts == 0`,
  `writer_max_gap_s <= 5`, `rto_to_slo_s <= 60` (the harness's current back-to-normal rule, pending
  the lead's single definition), `leak_sessions_left == 0`, `role_settings_unchanged`,
  `settings_unchanged`.
- **FR-022**: A measure the harness could not take is NOT_MEASURED with the reason, never 0 or true;
  each rule above has a unit test that fails for the reason under test.

**Reporting and limits of scope**

- **FR-023**: The summary gets an I2 block: the slot budget (usable, in use, free before and lowest
  during), the leaker's sessions over time, every refusal (count, messages, slowest), the probe
  (count, refusals, slowest, p99 vs baseline), and for 2b/2d the leaked sessions (rows held, who
  they blocked, when and how they ended, transaction status) and the per-warehouse rates; for 2c the
  per-level table.
- **FR-024**: Disclosures: the operator's role and its settings; the probe login; the customers'
  login has no limit; the journals cover New-Order and Payment per warehouse (Delivery and the
  read-only types not split); the thresholds marked NEEDS SIGN-OFF.
- **FR-025**: No change to the shared verdict, report or gate code, to the common workload, or to
  other owners' faults (NL-R-04 connection flood, NL-M-05 idle transaction). The memory of idle
  sessions is not measured in this version.

### Key Entities

- **Leak login**: the operator's role for the buggy module: name, connection limit, role settings,
  superuser flag. Read, never written.
- **Leak session**: one leaker connection: tag, state, open time, end time, how it ended (closed by
  the harness / ended by the database with a SQLSTATE), and in 2b/2d its districts and transaction id.
- **Leak attempt**: one login attempt beyond the limit: start time, time to answer, outcome,
  SQLSTATE, message.
- **Probe result**: one new connection of the other module per second: time, outcome, error,
  connect time.
- **Slot budget**: usable slots, in use, free (before the fault and per second during it).
- **Control result (2d)**: per environment and layout: the chosen warehouse and the other
  warehouses' New-Order + Payment rate while leaked transactions were open.
- **Pilot result (2c)**: per environment: the maximum sustained attempt rate and the harness host's
  CPU at that rate.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In 2a and 2c the leaking module never holds more than its 20 connections, and 100% of
  its extra attempts get the role-limit refusal within 1 s.
- **SC-002**: In every run, 100% of the other module's new connections succeed, each within 1 s.
- **SC-003**: In 2b the database ends all five leaked transactions within 65 s of their last action,
  and none of their changes remain.
- **SC-004**: The customers not touched by the leak keep at least 95% of their throughput (2a vs
  baseline, 2b vs control); under the storm all customers keep at least 70% and at most 2x p99 at
  every level.
- **SC-005**: An engineer reading the summary can name the leaking module (role, tag, state) and,
  in 2b, which leaked session blocked which customers, without any other tool.
- **SC-006**: Every run ends with 0 lost commits, 0 damaged data, no crash, no leftover leak session,
  and the customers back to normal within 60 s.
- **SC-007**: No run can pass when the fault did not happen, the server ran out of slots, or a
  measure was not taken (each shown by a failing unit test).

## Assumptions

- The common TPC-C workload is running (attached), with 64 clerks as the `harness` login, each clerk
  with a fixed home warehouse for the whole run (16 per warehouse with 4 active warehouses).
- New-Order and Payment update their home warehouse's district rows (Payment first updates its
  warehouse row), so 2b blocks the clerks of w only; checked in the TPC-C functions on 3 Dec 2026.
- The target is `e2-u22-3` (`max_connections` 100, 3 superuser slots, 0 reserved, about 70
  connections in use in the baseline, so about 6 free with the leak at its limit).
- PostgreSQL authenticates a login before it checks the role's connection limit, so a refused
  attempt costs a process start and a password check (the pilot confirms this on ShaktiDB), and an
  attempt in progress occupies a slot.
- SQLSTATE 53300 is used both for the role limit and for a full server; the message tells them apart.
- Hold lengths (2a 5 min, 2b up to 3 min, 2c 10 min), the limit of 20, 1 s, 2x, 5%, 70% and the
  free-slot minimum of 5 are proposals marked NEEDS SIGN-OFF.
- The lead's pending decisions (single back-to-normal definition, dead-row drift) apply here when
  made; until then the harness's current back-to-normal rule is used.
