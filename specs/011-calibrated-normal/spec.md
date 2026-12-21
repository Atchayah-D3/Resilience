# Feature Specification: Calibrated "normal" for the common workload

**Feature Branch**: `scenario-attach-workload` (no branch created; spec directory `specs/011-calibrated-normal`)

**Created**: 2026-12-08

**Status**: Draft (values marked NEEDS SIGN-OFF await the lead)

**Input**: User description: "Calibrated 'normal' for the common workload: one measured definition of
normal, used by every baseline, health and back-to-normal check (shared harness change; design and
both team reviews in docs/normal-calibration-proposal.md v3)." Full description, problem statement,
approach, scope and open decisions as given to `/speckit-specify` on 8 Dec 2026; summarised below.

## Background

Every scenario judges its fault against its **baseline**, the window measured just before the
fault. If the baseline is not normal, every result is measured with a bent ruler: the fault looks
smaller than it is and "back to normal" is easier to reach, a possible **false pass** (Constitution
Principle III). Today:

- The baseline is checked only against hand-written steady-state limits in each scenario file, which
  are far too loose (NL-N-I03a allows a p99 of 3,000 ms; its measured baseline p99 on 3 Dec 2026 was
  63 ms).
- The common workload's session reference (its own figures before the session's first fault) exists
  only from the second scenario of a session on: the first scenario, and a scenario run alone, have
  none.
- The baseline window itself is never compared with the reference, only the 60 s before it.
- Real case (26 Nov 2026): NL-N-I01b's baseline p99 was 40 ms instead of 11 ms, 61 s after
  NL-N-I01a ended, and it passed its limits.
- A baseline may be 1.5× the reference, and the verdict allows 1.5× that baseline: "back to normal"
  can mean 2.25× the undisturbed database.

This feature measures "normal" once, on purpose (a **calibration**), and checks every baseline,
health check and "back to normal" against it. The scenario's own baseline stays as the fresh ruler
for its impact measures.

## User Scenarios & Testing *(mandatory)*

Actors: the **test engineer** who runs scenarios and sessions on the lab target; the **lead** who
signs off verdicts and thresholds; the **scenario owner** whose scenario is judged.

### User Story 1 - Measure normal once and keep it (Priority: P1)

The test engineer runs one calibration of the standard common workload on the lab target. The
harness runs the workload at its normal rate with no fault, records how it behaves (throughput,
response time and their variation, machine CPU and memory, background database work, and the load
from other software on the machine), checks that the calibration itself is trustworthy, and stores
it together with a description of the database state it was measured on.

**Why this priority**: every other story compares against this record; without it nothing can be
judged against a measured normal.

**Independent Test**: run the calibration on the lab target and inspect the stored record: it holds
the normal values for each window length in use, the valid data-size range, its fingerprint and its
acceptance result; a calibration during which the workload could not keep its rate is refused and
not stored.

**Acceptance Scenarios**:

1. **Given** a lab target with the standard common workload able to run at its rate, **When** the
   engineer runs a calibration, **Then** a calibration record is stored with high-normal response
   time and low-normal throughput for every window length the scenarios use, the data-size range it
   covered, and its fingerprint.
2. **Given** a calibration during which the workload delivered less than its acceptance share of
   the configured rate, or had errors or an outage, **When** the calibration ends, **Then** it is
   refused with the reason and no record is stored.
3. **Given** a previous accepted calibration, **When** a new calibration differs from it by more
   than the drift guard (slower or faster), **Then** the new one is flagged for a person to review
   and is not used automatically.
4. **Given** a calibration started on a database with a dead-row backlog outside the steady-state
   range, **When** it is started, **Then** it is refused before measuring, with the reason.

---

### User Story 2 - Judge every baseline against measured normal (Priority: P1)

Before a fault is injected, the harness compares the scenario's measured baseline with the
calibration for the same window length. A baseline that is not normal is never used: the harness
waits until the database is normal again, measures the baseline once more, and aborts the scenario
if it is still not normal. This applies to the first scenario of a session and to a scenario run
alone as well.

**Why this priority**: this is the false-pass gap itself; it is what makes the verdicts trustworthy.

**Independent Test**: with a stored calibration, run a scenario whose baseline is deliberately
disturbed (for example while another load slows the database): the scenario is never judged; run
it again undisturbed: it proceeds to the fault.

**Acceptance Scenarios**:

1. **Given** a valid calibration and a baseline within normal, **When** the baseline check runs,
   **Then** the fault is injected and the comparison is recorded in the run's evidence.
2. **Given** a baseline whose response time is above the allowed multiple of high-normal, **When**
   the baseline check runs, **Then** the harness waits until normal, measures the baseline again
   once, and aborts the scenario if the second baseline is still not normal; the scenario is never
   judged on a non-normal baseline.
3. **Given** the first scenario of a session, **When** its baseline is checked, **Then** it is
   compared with the calibration exactly like any later scenario.
4. **Given** a baseline that holds one ordinary checkpoint, **When** it is checked, **Then** it is
   accepted (normal variation does not abort a healthy baseline).
5. **Given** no valid calibration for the current database state, **When** a scenario starts,
   **Then** it is refused before anything is changed on the target, with the command to calibrate.

---

### User Story 3 - Between scenarios and after the fault, "normal" means the calibration (Priority: P2)

Between scenarios, the harness waits until the common workload is back to the calibrated normal
before the next scenario starts. After a fault, a scenario's "back to normal" verdict must hold
against both its own baseline and the calibration, so recovery can never be declared at a level
clearly worse than real normal.

**Why this priority**: it closes the 2.25× gap and makes "back to normal" one definition across all
checks, the review's open point.

**Independent Test**: run two scenarios in one session; leave the database slowed after the first;
the second does not start until normal against the calibration (or the session stops after the
bound). Feed a recovery that is within 1.5× of a slow baseline but above 1.5× high-normal: the
verdict is "not back to normal".

**Acceptance Scenarios**:

1. **Given** a session with two scenarios, **When** the first ends and the database is still slower
   than the calibrated normal, **Then** the second scenario waits (bounded) and starts only once
   normal, or the session stops with the reason.
2. **Given** a recovery whose response time is within 1.5× of the scenario's own baseline but above
   1.5× the calibration's high-normal, **When** the verdict is computed, **Then** "back to normal"
   is not met.
3. **Given** a recovery within both bounds, **When** the verdict is computed, **Then** "back to
   normal" is met, and the scenario's impact measures are still computed against its own baseline.

---

### User Story 4 - A whole session from one command (Priority: P2)

The engineer starts a session of several scenarios with one command. When the calibration stops
fitting for an expected reason (none yet, too old, data grown past the calibrated range), the
harness calibrates again under guards and continues; when it stops fitting for an unexpected
reason (a configuration changed by someone else, a restore that failed, a database that does not
recover), the session stops with the reason. Every calibration used or made is listed in the
session report.

**Why this priority**: it keeps long sessions running without a person, without letting a disturbed
database become the new normal.

**Independent Test**: start a session with no stored calibration: it calibrates first, then runs the
scenarios. Change a base server setting by hand between two scenarios: the session stops at the
next scenario with the difference named.

**Acceptance Scenarios**:

1. **Given** no valid calibration and the option to calibrate when needed, **When** the session
   starts, **Then** it calibrates after the warm-up and before any fault, and continues.
2. **Given** the data has grown past the calibrated range during a session, **When** the next
   scenario is due, **Then** a guarded re-calibration runs only on a clean target (previous cleanup
   complete, settings restored, health check passed) and is used only if it passes the drift guard.
3. **Given** a base server setting changed by someone else during the session, **When** the next
   scenario is due, **Then** the session stops with the changed setting named, and no calibration is
   made over it.
4. **Given** any session, **When** it ends, **Then** its report lists each calibration used or made:
   when, why, and its values compared with the previous one.

---

### User Story 5 - Know why a baseline looked the way it did (Priority: P3)

Every baseline records the background database work inside it (checkpoints, autovacuum) and the CPU
used by everything on the machine except the database. A baseline that contains an event never seen
during calibration, or clearly more load from other software than during calibration, is flagged in
the report (not refused, for now).

**Why this priority**: explains bad baselines and guards against a calibration taken on a busy day;
the refusal threshold for other load comes later, from data.

**Independent Test**: run a scenario while other software on the target is busy: the report flags
the baseline's other load next to the calibration's.

**Acceptance Scenarios**:

1. **Given** a baseline during which a large autovacuum ran that the calibration never saw,
   **When** the report is written, **Then** the baseline is flagged with that event.
2. **Given** other software using clearly more CPU during the baseline than during calibration,
   **When** the report is written, **Then** the baseline is flagged with both figures, and the
   scenario is not refused for it.

### Edge Cases

- **No calibration at all, or one for another workload**: the scenario is refused before anything
  changes on the target, with the command to calibrate (or the session calibrates first, if asked).
- **Calibration too old**: treated as missing (the age limit catches slow drift nobody named).
- **Data grew past the calibrated range mid-session**: expected misfit, guarded re-calibration, or
  the session stops if re-calibration is not allowed.
- **Dead-row backlog** (a table autovacuum has fallen behind on): before a scenario it is waited out
  for up to 15 minutes, looking every 30 s (NEEDS SIGN-OFF); caught up, the scenario runs; still
  behind, only that scenario is not run (reported with the reason) and the next one is checked again
  after its cooldown. A calibration is never taken on a backlog.
- **Target VM resized, engine upgraded, workload behaviour changed** (for example the clerks'
  give-up limit): the fingerprint no longer matches, a new calibration is required.
- **A scenario with a speed-affecting server setting**: needs its own calibration record taken with
  that setting; refused with the command if none exists. Logging-only settings use the normal record.
- **A restart in init** (a setting that needs one): the baseline is not taken until one whole
  back-to-normal window has passed after the restart and the database is normal against the
  calibration.
- **Calibration interrupted** (network loss, harness host restart): nothing is stored; the partial
  record is discarded and the reason reported.
- **New calibration much faster than the previous one**: flagged like a slower one; a faster normal
  can mean the previous calibration was taken on a busy day, or that the database or load changed.
- **A measure cannot be computed** (missing samples, a gap in the record): NOT_MEASURED, which fails;
  never treated as normal.
- **Calibration and baseline window lengths differ**: the comparison always uses calibration windows
  of the same length as the baseline; a length the calibration cannot serve with enough separate
  windows is refused.

## Requirements *(mandatory)*

### Functional Requirements

**Calibration**

- **FR-001**: The harness MUST provide a calibration run of a named common workload at its normal
  rate with no fault and no test neighbour, preceded by the workload's warm-up.
- **FR-002**: A calibration MUST last long enough to hold at least the agreed number of separate
  windows of the longest window length it serves (NEEDS SIGN-OFF: about 10, i.e. about 2 hours for
  10-minute baselines).
- **FR-003**: A calibration MUST record, for every second: throughput, response-time distribution,
  errors and unknown outcomes; and, for the machine: CPU (by kind, including waiting for disk and
  steal), memory, swap activity, the database service's own CPU, and the CPU used by everything else.
  It MUST also record checkpoints, autovacuum runs, data size and dead-row share over time.
- **FR-004**: From the record, the harness MUST derive for each window length in use a
  **high-normal** response time (NEEDS SIGN-OFF: the 95th percentile of sliding windows) and a
  **low-normal** throughput (NEEDS SIGN-OFF: the 5th percentile).
- **FR-005**: A calibration MUST be accepted only if the workload kept up with its configured rate
  (NEEDS SIGN-OFF: at least about 95% of it), had no errors beyond the workload's normal business
  rollbacks, and no outage; otherwise it MUST be refused with the reason and not stored.
- **FR-006**: A calibration MUST be refused before measuring if the database has a dead-row backlog
  -- a table autovacuum has fallen behind on: dead rows past 1.5x the table's own autovacuum trigger,
  no vacuum running on it and none for 10 minutes (NEEDS SIGN-OFF; changed on 10 Dec 2026 from "the
  dead-row share above what the calibration saw", which refused normal running about an hour after a
  load because autovacuum waits until about 20% of a table is dead); it MUST NOT be taken on a freshly
  vacuumed database by design.
- **FR-007**: A new calibration MUST be compared with the previous accepted one for the same
  fingerprint; a difference beyond the drift guard in either direction (NEEDS SIGN-OFF: e.g. 20% in
  high-normal response time) MUST be flagged and MUST NOT be used automatically.
- **FR-008**: A calibration MUST be stored with a fingerprint of: engine version; target machine CPU
  count and memory; base server settings (excluding a scenario's own temporary, restored settings);
  the database service's CPU and memory limits; the workload's behaviour constants (give-up limit,
  cancel wait, pacing, session settings, transaction mix), derived automatically; the data-size range
  it covered; the dead-row and table/index size range it covered; and its time.
- **FR-009**: A calibration MUST be valid only while its fingerprint matches the current state and
  it is younger than the maximum age (NEEDS SIGN-OFF: 14 days; 7 until 21 Dec 2026).
- **FR-010**: A scenario whose server settings are not all on the agreed logging-only list (NEEDS
  SIGN-OFF: the list) MUST use a calibration taken with those settings applied; the harness MUST be
  able to take such a calibration, applying and restoring the settings as the scenario does.

**Checks against the calibration**

- **FR-011**: Before every scenario, the harness MUST check the current state against the valid
  calibration's fingerprint and MUST refuse the scenario, before changing anything on the target,
  when no valid calibration exists, naming what differs and the command to calibrate.
- **FR-012**: At session start, after the warm-up, the harness MUST compare the running workload with
  the calibration and refuse the session if it is not normal; this replaces the session reference.
- **FR-013**: The health check between scenarios and the wait before each baseline MUST compare the
  last back-to-normal window with the calibration (Framework §6.2: throughput at least 80% and
  response time at most 1.5× of normal, over 60 s), bounded in time, and stop with the reason when
  the bound passes.
- **FR-014**: The baseline check before the fault MUST compare the baseline with the calibration for
  the same window length: response time at most the high-normal and throughput at least the
  low-normal -- the calibrated edge of normal itself, with no second tolerance on top (changed on
  9 Dec 2026 from 1.5× / 80%, which counted the tolerance twice; NEEDS SIGN-OFF) -- plus the existing
  floor of 75% of the configured rate. The wait before the baseline, the health check and the
  back-to-normal verdict keep the Framework §6.2 multiples (1.5×, 80%).
- **FR-015**: A baseline that fails FR-014 MUST NOT be judged: the harness MUST wait until normal --
  until the workload's own last window of the baseline's length lies inside the calibrated edge of
  normal (bounded, 10 min; not settled: abort without measuring again) -- measure the baseline once
  more, and abort the scenario if the second baseline also fails. (10 Dec 2026: measured again at
  once, NL-N-I03b's second baseline fell into the same disturbance, the tail of the previous
  scenario's validate phase.)
- **FR-016**: The scenario's impact measures MUST remain computed against its own baseline.
- **FR-017**: A scenario's "back to normal" verdict MUST require recovery within the Framework §6.2
  bounds of both its own baseline and the calibration.
- **FR-018**: Any check that cannot be computed MUST produce NOT_MEASURED, which fails; a missing
  calibration, missing samples or a gap MUST never be taken as normal.
- **FR-019**: The hand-written response-time limits in the scenarios' steady-state sections MUST no
  longer decide whether a baseline is normal; the rate-based throughput floor remains.

**Sessions and evidence**

- **FR-020**: A session MUST be startable with one command that calibrates when no valid calibration
  exists, if the engineer asks for it.
- **FR-021**: When the calibration stops fitting for an expected reason (too old, data grown past the
  range), the session MUST re-calibrate only on a clean target (previous cleanup complete, settings
  restored, health check passed) and use the result only if it passes FR-005 and FR-007.
- **FR-022**: When the state differs for an unexpected reason (a base setting, limit, engine, machine
  or workload behaviour changed during the session; a restore failed; the database does not
  recover), the session MUST stop with the reason and MUST NOT calibrate over it.
- **FR-023**: Each run's evidence MUST record the calibration used (its identity, values and the
  comparison made); each session report MUST list every calibration used or made, why, and its
  values compared with the previous one.
- **FR-024**: Each baseline MUST record the checkpoints and autovacuum runs inside it and the CPU used
  by everything except the database; the report MUST flag a baseline that contains an event never
  seen in the calibration or clearly more other load than during calibration (NEEDS SIGN-OFF: the
  flag threshold), without refusing the scenario for it.
- **FR-025**: The calibration MUST only observe the target: it MUST NOT change operator
  configuration (beyond FR-010's recorded, restored scenario settings) and MUST leave the target as
  found.

### Key Entities

- **Calibration record**: one accepted measurement of normal for one fingerprint: when and why it
  was taken, its per-second record, its derived normal values per window length, its acceptance
  result, and its comparison with the previous record.
- **Window**: a stretch of consecutive seconds (60 s, 2 min, 10 min, ...) over which throughput and
  response time are computed; separate windows do not overlap, sliding windows start every few
  seconds.
- **Normal values**: for one window length, the high-normal response time and the low-normal
  throughput derived from the calibration's windows.
- **Fingerprint**: the description of the database state a calibration is valid for (FR-008).
- **Calibration check result**: for one baseline, health check or verdict: the values compared, the
  bounds, the calibration used, and the outcome (normal / not normal / NOT_MEASURED).
- **Session calibration log**: the list of calibrations used or made in a session, with reasons and
  comparisons.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In every session, 100% of scenario baselines, including the first scenario's and those
  of scenarios run alone, are checked against a measured normal before their fault.
- **SC-002**: A baseline whose response time is three times its calibrated high-normal is never used
  to judge a fault (0 occurrences in the negative tests and in live runs).
- **SC-003**: Healthy baselines are wrongly refused in no more than about 1 of 50 cases (a baseline
  containing one ordinary checkpoint or autovacuum is accepted).
- **SC-004**: "Back to normal" is never declared for a recovery above 1.5× the calibrated
  high-normal response time.
- **SC-005**: A calibration during which the workload did not keep up with its rate is refused in
  100% of cases.
- **SC-006**: A session of the planned length whose state changes only in expected ways completes
  from a single command without a person stepping in.
- **SC-007**: An unexpected change to the target during a session stops the session at the next
  scenario in 100% of cases, naming what changed.
- **SC-008**: Every session report shows which calibration each scenario was judged against, and
  every calibration's values next to the previous one's.

## Assumptions

- **Prerequisites in place first**: the clerks' give-up fix (server-side cancel, 120 s limit) and the
  server-settings fix (reload instead of restart when allowed, bounded wait before the baseline) are
  committed and live-tested before the first calibration, because the calibration must measure the
  final workload.
- **Standard workload**: `workloads/oltp-common.yaml` (R5 decision D1; chosen by the engineer on
  8 Dec 2026). Scenario 3 (3a-3d) and I2 attach to it as they are; the separate fixed-rate
  `attach-check.yaml` was removed. The feature supports any workload; each has its own calibration.
- **Calibration length**: about 2 hours (the engineer's choice over shorter calibrations with
  sub-window rules); the first calibration doubles as the pilot that measures how normal changes as
  the data grows, which sets the valid data-size range. A pilot as long as the longest planned
  session reduces mid-session re-calibration.
- **Values awaiting sign-off** (NEEDS SIGN-OFF, constitution Principle IV): separate windows per
  calibration (about 10); high-normal and low-normal percentiles (95th / 5th); the calibration's
  keep-up share (about 95%); maximum age (7 days); drift guard (e.g. 20%); the logging-only settings
  list; the other-load flag threshold. The Framework §6.2 multiples (80% throughput, 1.5× response
  time, 60 s) are sourced.
- **Lab limits**: one shared target (a second database and a mail tool cannot be stopped), one disk,
  no snapshot; the calibration describes this lab, not production, and every report says so.
- **Out of scope**: repeated runs of P0 scenarios; a refusal threshold for other load (flag only);
  detecting other load during a fault; changing the scenarios' own "back to normal" share from 95%
  to the Framework's 80% (a separate change, three owners); checking pass lines against calibration
  noise (later).
- **Session reference**: replaced by the session-start check against the calibration (FR-012).
- **Which runs** (plan research R1): every scenario run attached to the common workload, including a
  session with a single scenario ("a scenario run alone" here). Runs that drive their own workload
  keep today's checks and disclose that they were not checked against a calibration.
