# Feature Specification: NL-N-E01 CPU and Disk Limit on the Database Service (A1 + I9, Framework NL-N-02)

**Feature Branch**: `external-noisy-neighbour` (spec directory `015-nl-n-e01-resource-limit`; 011 and 012 are
taken on `scenario-attach-workload`)

**Created**: 2026-12-30

**Status**: Draft

**Owner**: atchayah

**Input**: User description: "Scenario A1 + I9 of the noisy-neighbour briefing, Framework NL-N-02
'cgroup CPU throttling' merged with the lead's test 9. The operating system limits how much CPU (and,
in one run, how many disk writes) the database service may use, while the common TPC-C workload
runs. Four catalog entries: NL-N-E01a (CPU 50%), NL-N-E01b (80% of the database's measured CPU use),
NL-N-E01c (60% of it), NL-N-E01d (600 disk writes per second). Pass only if the limit really landed,
the slowdown stayed in proportion to the cut, health checks were answered, every checkpoint
completed, the limit was removed and verified, the service was back to normal soon after, and
nothing was lost or damaged. The throttling alert and its detection time are reported, never
judged."

**Source documents**:

- Framework (`docs/DistDB-091026-095255.pdf`) row **NL-N-02 cgroup CPU throttling**, P0, Automatic:
  `systemctl set-property postgresql.service CPUQuota=50%`, no container required. Acceptance:
  external contention injected; the database degrades gracefully, no crash, no failover; the
  contention clears and performance returns to baseline; no recovery action needed; `cpu.stat`
  throttling counters exposed and alerted (`nr_throttled` plus `throttled_usec` on cgroup v2).
- The lead's test 9: CPU limit at 2-3 levels plus a disk limit; hold through a checkpoint; slowdown
  in proportion; health probe answered; cause visible; alerted; baseline within T s.
- `docs/Resilience_Noisy_Neighbour_Scenario_Briefing.pdf`, card A1 + I9, and
  `docs/selected-noisy-neighbour-scenarios.md` section 6 (the pass line this spec refines).

**Framework position**: the noisy-neighbour category NL-N is split entirely into two sub-categories
of our own, with no `NL-N-0x` Framework-row entries: **internal** (`NL-N-I<nn>`, contention created
inside the database: reports, leaks, lock pile-ups, bulk loads) and **external** (`NL-N-E<nn>`,
contention from outside the database: service limits, co-tenants, the network). This scenario is the
first external one: `NL-N-E01a` to `NL-N-E01d`, one per level. Like the internal ones, they are not
Framework rows (left out of the catalog's Framework reconciliation, not environment-sensitive); their
source is cited: Framework NL-N-02 (P0) fixes the 50% level and the acceptance in words, named in
each entry's header comment and as "Framework §10.6" in its description (the catalog's cross-reference
check accepts only scenarios that exist in the catalog, and NL-N-02 never will). Every number this spec adds (levels E01b-E01d, the 1.25 amplification, 5 s probes, 60 s
windows, back to normal) is **NEEDS SIGN-OFF**, except the data-safety gates (Framework §16.3).

**Out of scope here**: a real co-tenant VM (A4, request 5), hypervisor CPU steal, memory limits (A2),
network limits (N1), any change to the database's own settings, PostgreSQL as the tested engine
(ShaktiDB only), failover (the target is standalone).

## Clarifications

### Session 2026-12-30 (decisions taken before this spec)

- Q: Which levels? → A: A1 = 50% of one CPU (the Framework's level). The briefing's 9-cpu1 200% and
  9-cpu2 150% are above what the database uses (about 1.3 cores at the planned rate, an estimate),
  so they would cut nothing; they are replaced by 80% (E01b) and 60% (E01c) of the database service's
  own CPU use measured over the run's baseline. 9-disk (E01d) = 600 write operations per second.
- Q: How is "slowdown in proportion" judged? → A: By the service-demand rule of capacity planning
  (CPU used = TPS x CPU per transaction). Expected TPS under a limit = the lesser of the offered rate
  and (the limit / the CPU per transaction measured in the baseline); expected loss = max(0, 1 -
  limit / measured use). Pass when the actual TPS loss over the hold divided by the expected loss
  (amplification) is at most 1.25 (the briefing's number, NEEDS SIGN-OFF). When the expected loss is
  below 5% (counted as 0: too small to tell from the TPS's normal 1-3% movement), the TPS must
  instead stay at least 95% of the baseline (agreed by the owner on 31 Dec 2026, NEEDS SIGN-OFF). Efficiency (actual TPS / expected TPS)
  is shown in the report only.
- Q: Is "alerted" a pass rule? → A: No. Whether the throttling alert fired and its detection time
  (MTTD = alert time - the moment the limit was applied) are shown in the report, never judged
  (Framework §2.3: standalone "does the alert fire" tests are not resilience tests; detection is
  measured inside scenarios; monitoring is context only, Arch §7.1).
- Q: How do the throttling counters reach the monitoring? → A: Through the target's node exporter:
  its text-file collector reads a small file that an unprivileged copy service on the target
  rewrites every second from the database service's `cpu.stat`; one alert rule in the harness host's
  Prometheus watches it. The operator installs it with sudo; the setup steps are documented with
  the existing monitoring setup.
- Q: Back to normal? → A: The same rule as the other internal NL-N scenarios: TPS at least 95% of the
  baseline and p99 at most 1.5x, 60 s straight, reached within 60 s of the limit being lifted
  (`rto_to_slo_s <= 60`, NEEDS SIGN-OFF).
- Q: How are external scenarios named? → A: NL-N is split entirely into internal `I` and external
  `E` sub-categories; these are the standards, and there are no `NL-N-0x` entries. External ones are
  `NL-N-E<nn><variant>` (`E01` = A1 + I9, the first one), treated in the catalog checks like the
  internal ones (not Framework rows, not environment-sensitive), citing their Framework source
  (`NL-N-02`) in the header comment and as "Framework §10.6" in the description. The scenario-ID pattern gains `E` beside `I` in the catalog and in the
  shared report code's copy of it (decided 31 Dec 2026).
- Q: The disk run's proof? → A: The target's kernel has no pressure information, so the disk run is
  confirmed by the database's write operations per second staying near the limit and by the
  commit-flush waits rising above the baseline.

## Target facts (read on e2-u22-3, 30 December 2026)

| Fact | Value |
|---|---|
| Database service (ShaktiDB) | `shaktidb-resilience.service`, its group `/sys/fs/cgroup/system.slice/shaktidb-resilience.service` |
| CPU and disk controllers | `cpu` and `io` enabled at the top and in `system.slice` |
| No limit set | `cpu.max` reads `max 100000`; `io.max` is empty; `nr_periods`, `nr_throttled`, `throttled_usec` present and 0 |
| Pressure information (PSI) | off on this kernel: no `cpu.pressure`, no `io.pressure` |
| Disk | one virtual disk `vda` (252:0); the data directory on the root LVM volume `rl-root` (253:0), shared with the OS and swap |
| Other clusters on the host | three postmasters seen on 30 Dec 2026, two of them started by hand in login sessions |
| CPU | 8 cores; the database used about 1.3 cores at 1,494.7 TPS (estimated from the host's CPU) |
| `checkpoint_timeout` | 300 s |
| Monitoring | node exporter (no options set) and postgres exporter on the target; Prometheus and Grafana on the harness host; no alert rules today |

## User Scenarios & Testing *(mandatory)*

### User Story 1 - A CPU limit throttles the database, and the slowdown stays in proportion (Priority: P1)

Runs E01a, E01b and E01c: next to the running customers, the database service's CPU is limited for
about 6 minutes. The database is paused many times a second once it has used its share. The
customers' throughput must drop no more than 1.25x what the cut predicts, every health check must be
answered within 5 s, and the database must not crash.

**Why this priority**: it is the Framework's P0 question: does a CPU limit only slow the database in
proportion, or does it cause stalls, false health-check timeouts or a crash?

**Independent Test**: Run NL-N-E01a on the lab target. It passes only if the throttling counter grew
during the hold (and not in the baseline), the amplification was at most 1.25, every health probe was
answered within 5 s, and there was no crash.

**Acceptance Scenarios**:

1. **Given** the limit applied, **When** the first 60 s are measured, **Then** the service's
   throttled-period counter has grown; otherwise the fault is not confirmed and the run cannot pass.
2. **Given** the baseline, **When** the throttled-period counter is compared at its start and end,
   **Then** it did not grow; growth means a limit was already in force and the run is invalid.
3. **Given** the hold, **When** the customers' TPS is compared with the expected TPS, **Then** the
   TPS loss divided by the expected loss is at most 1.25; when the expected loss is below 5%, TPS is at
   least 95% of the baseline instead; outside fails the run.
4. **Given** the hold, **When** the health probe (a new connection and a trivial query) runs, **Then**
   every attempt is answered within 5 s; a slower or failed attempt fails the run.
5. **Given** runs E01b and E01c, **When** the limit is chosen, **Then** it is 80% (E01b) or 60% (E01c) of
   the service's CPU use measured over this run's baseline, recorded with how it was derived.
6. **Given** the hold, **When** the database's start time is read again, **Then** it is unchanged
   (no crash).

---

### User Story 2 - The limit is lifted, verified gone, and service and data are intact (Priority: P1)

After the hold, the limit is removed and the harness proves it is gone; the customers must be back to
normal within 60 s; every checkpoint that started during the hold must complete; nothing may be lost
or damaged; and no limit may be left on the target, even after a crashed run.

**Why this priority**: a limit left behind silently degrades every later test and the shared lab; a
test that loses data or leaves the target changed is worse than a slow database.

**Independent Test**: Run NL-N-E01a. It passes only if the limit read back equals the recorded value
after the lift, the throttled-period counter stopped growing, the customers were back to normal
within 60 s, every checkpoint completed, and the data-safety gates are all 0.

**Acceptance Scenarios**:

1. **Given** the hold ended, **When** the limit is removed, **Then** the service's limit reads back
   as the value recorded at init, and the throttled-period counter does not grow afterwards; a
   leftover limit fails the run and is reported as an error until removed.
2. **Given** the limit lifted, **When** the customers are watched, **Then** they are back to normal
   (TPS at least 95%, p99 at most 1.5x the baseline, 60 s straight) within 60 s; later fails.
3. **Given** a checkpoint started during the hold, **When** the recovery watch ends, **Then** it has
   completed; and the WAL directory stayed bounded throughout (as 5a: at most 1.5 x `max_wal_size`).
4. **Given** the end checks, **When** they run, **Then** rpo_txn, corruption_count,
   structural_integrity_errors (Framework §16.3), partial_commits, tpcc_consistency_violations and
   aborted_markers_present are all 0, and the write prober's longest gap was at most 5 s.
5. **Given** a run that crashed or was stopped during the hold, **When** the kill switch runs, **Then**
   it removes the limit and verifies it is gone.

---

### User Story 3 - A disk-write limit slows commits, and the cause is visible (Priority: P2)

Run E01d: the database service may make at most 600 disk write operations per second for about
6 minutes. Commits wait for their log flush and checkpoints take longer. The cause must be visible,
health checks answered, checkpoints completed, and service back to normal after the lift.

**Why this priority**: the lead's test 9 asks for a disk limit too; it is the disk-side twin of the
CPU limit, with the same safety and recovery rules.

**Independent Test**: Run NL-N-E01d. It passes only if the database's write operations per second
stayed near the limit during the hold, commit-flush waits rose above the baseline, every health probe
was answered within 5 s, every checkpoint completed, the limit was removed and verified, back to
normal within 60 s, and the data-safety gates are 0.

**Acceptance Scenarios**:

1. **Given** the disk limit applied, **When** the hold is measured, **Then** the database service's
   write operations per second average at least 90% of the limit, and the commit-flush waits are
   above the baseline's; otherwise the fault is not confirmed (the limit did not cut).
2. **Given** the disk limit, **When** it is read back, **Then** the report shows which device it was
   placed on and its value.
3. **Given** the disk run, **When** it is judged, **Then** the customers' TPS and p99 are reported,
   not judged (the briefing judges proportion for the CPU runs only).

---

### User Story 4 - The throttling is visible to monitoring, and the report shows it (Priority: P2)

During every CPU run, the throttling counters reach the monitoring; an alert watches them. The report
shows whether the alert fired and how long after the limit it fired, the throttled share of periods,
the frozen time, the efficiency and the customers' p99, without judging them.

**Why this priority**: the Framework asks for the counters to be exposed and alerted; it is evidence
of detectability, not a pass rule.

**Independent Test**: With the operator's monitoring setup in place, run NL-N-E01a. The report shows
"alerted: yes" with a detection time; with the monitoring unavailable, it says the alert was not
recorded, and the verdict is unchanged.

**Acceptance Scenarios**:

1. **Given** the monitoring setup in place, **When** a CPU run's limit is applied, **Then** the
   throttling series appears on the run's dashboard and the alert fires; the report gives the alert
   time minus the moment the limit was applied (MTTD).
2. **Given** the monitoring unavailable or without the series, **When** the report is written, **Then**
   it discloses that the alert was not recorded, and the run is judged on its other rules.
3. **Given** a CPU run, **When** the report is written, **Then** it shows the throttled share
   (throttled periods / periods), the frozen time, efficiency (actual / expected TPS) and the p99
   over the hold, each labelled as evidence.

### Edge Cases

- **The service's group does not hold our postmaster** (wrong unit, ShaktiDB stopped, another cluster
  running in its place): refused at init as invalid; the limit is never applied.
- **A limit already in force at init** (`cpu.max` not `max`, `io.max` not empty, or the throttled
  counter growing in the baseline): refused as invalid; the report names the leftover value.
- **sudo refuses the limit command, or the limit cannot be read back as applied**: invalid, never a
  pass; the harness tries to remove whatever was set and verifies.
- **The limit cannot be removed or still reads back after removal**: error status; the kill switch
  is the next step, named in the summary.
- **Measured CPU use below 0.5 cores**: A1's expected loss is 0 (below 5%), so the 95% TPS rule applies.
- **E01b/E01c levels so low that the derived percentage rounds to 0**: invalid (no meaningful level).
- **The database's natural write rate below 600 per second**: E01d's fault is not confirmed; the run
  cannot pass, and the report shows the measured write rate (the level must be lowered by sign-off).
- **The baseline missed the planned rate, or the workload driver's loop was late** (as 2c's rules):
  invalid, never a pass.
- **A crash or restart during the hold**: recorded as a crash (fails); the limit stays on the unit
  across a restart of the service and is removed at cleanup.
- **Prometheus down during the run**: alert evidence not recorded, disclosed; verdict unchanged.
- **The other clusters on the host busy during a run**: they share CPU and disk; their activity is
  disclosed from the host's CPU and disk numbers, not limited.

## Requirements *(mandatory)*

### Functional Requirements

**Setup and validity**

- **FR-001**: The scenario MUST be four catalog entries, `NL-N-E01a` to `NL-N-E01d`, of the existing
  fault type `resource_limit` (resource `cpu` or `disk_write_iops`, a level, a hold of about 360 s
  so the hold spans at least one `checkpoint_timeout`), attached to the running common TPC-C
  workload; behaviour comes only from the entry's fields.
- **FR-002**: The environment MUST declare the database's service unit and a new infrastructure
  feature for applying service limits on the target with sudo; a run without the feature is skipped
  with the reason.
- **FR-003**: Immediately before applying a limit, and again when reading it back, the harness MUST
  confirm that the unit's group holds our postmaster (the process named by the data directory's
  `postmaster.pid`); otherwise the run is invalid and no limit is applied.
- **FR-004**: At init the harness MUST record the unit's current CPU and disk limits and refuse the
  run as invalid when any limit is already in force; it MUST also refuse when the throttled-period
  counter grew during the baseline.

**The fault**

- **FR-005**: The harness MUST apply the limit as a runtime-only service property (not saved across
  a reboot), read it back from the service's group, and treat a value that does not match as the
  limit not applied (invalid).
- **FR-006**: For E01b and E01c the harness MUST measure the service's own CPU use over the baseline
  (CPU time used / baseline seconds = cores used), derive the level (80% or 60% of it, as a whole
  percentage), and record the measured use, the factor and the level.
- **FR-007**: The harness MUST hold the limit for the entry's duration, then remove it (back to the
  value recorded at init), read it back, and verify the throttled-period counter stops growing.
- **FR-008**: Cleanup and the kill switch MUST remove any limit the harness applied and verify it is
  gone; a limit that cannot be removed MUST leave the run in error status.

**Measuring**

- **FR-009**: Every second during the baseline, the hold and the recovery watch the harness MUST
  record the service's CPU counters (CPU time used, periods, throttled periods, throttled time), the
  service's disk write operations and bytes on its device, the host's CPU, the commit-flush wait
  events, the checkpoint counters and the WAL size, plus a health probe (a new connection and a
  trivial query) with its time.
- **FR-010**: The harness MUST compute the CPU per transaction from the baseline (cores used /
  baseline TPS) and, for each CPU run, the expected TPS (the lesser of the offered rate and limit /
  CPU per transaction) and the expected loss (max(0, 1 - limit / measured use)).

**Judging**

- **FR-011**: The fault MUST be confirmed only when, within 60 s of applying the limit, the
  throttled-period counter has grown (CPU runs), or the service's write operations per second
  average at least 90% of the limit over the hold and the commit-flush waits exceed the baseline's
  (disk run) (NEEDS SIGN-OFF).
- **FR-012**: For the CPU runs, the TPS loss over the hold divided by the expected loss MUST be at
  most 1.25; when the expected loss is below 5% (counted as 0), TPS over the hold MUST be at least 95% of the baseline
  (NEEDS SIGN-OFF).
- **FR-013**: Every health probe attempt during the hold MUST be answered within 5 s (NEEDS SIGN-OFF);
  a failed attempt is counted on its own (`probe_failures == 0`), never as a time.
- **FR-014**: There MUST be no crash (the database's start time unchanged); failover is not
  applicable on a standalone target and MUST be disclosed as such.
- **FR-015**: Every checkpoint that started during the hold MUST complete by the end of the recovery
  watch, and the WAL directory MUST stay at most 1.5 x `max_wal_size` (as 5a, NEEDS SIGN-OFF).
- **FR-016**: After the lift, the limit read back MUST equal the value recorded at init.
- **FR-017**: The customers MUST be back to normal within 60 s of the lift, judged as the other
  internal NL-N scenarios judge it (TPS at least 95%, p99 at most 1.5x the baseline, 60 s straight;
  NEEDS SIGN-OFF).
- **FR-018**: The data-safety gates MUST hold: rpo_txn, corruption_count, structural_integrity_errors
  (Framework §16.3), partial_commits, tpcc_consistency_violations and aborted_markers_present all 0;
  the write prober's longest gap at most 5 s.
- **FR-019**: The run MUST be invalid (measures kept, no verdict) when the guard fails, a limit was already in force, the limit could not be applied or read back, the
  derived level is 0, the baseline missed the planned rate, or the workload driver's loop was late
  (as 2c's rules).

**Evidence and report (never pass/fail)**

- **FR-020**: The report MUST show the level and how it was derived, the CPU per transaction, the
  expected and actual TPS, the amplification and the efficiency (actual / expected TPS), the
  throttled share of periods and the throttled time, the p99 over the hold, the health probe's
  slowest answer, the disk writes per second and the device the disk limit was placed on, the
  commit-flush waits, and each checkpoint during the hold with its duration.
- **FR-021**: The report MUST show, as evidence only, whether the throttling alert fired and the
  detection time (alert time - the moment the limit was applied), read from the harness host's
  monitoring; when the monitoring has no data it MUST say so and the run is still judged.
- **FR-022**: The monitoring MUST gain the database service's CPU throttling counters (through the
  target's node exporter text-file collector fed by a small unprivileged copy service, installed by
  the operator) and one alert rule on throttled periods growing, kept with the generated monitoring
  configuration; the run's metric snapshot and dashboard MUST include the series.
- **FR-023**: The report MUST disclose: the limit is a rule on the service, not a real co-tenant;
  the levels and how they were derived; the disk limit's device as read back; no failover on a
  standalone target; the alert evidence comes from the target's node exporter; other clusters share
  the host; every number except data safety is NEEDS SIGN-OFF.
- **FR-024**: No change MUST be made to the shared verdict, report or gate code or to other owners'
  faults; the existing samplers (checkpoints, WAL size, TPC-C response times, back to normal) MUST be
  reused. One exception, agreed by the owner on 31 Dec 2026: the scenario-ID pattern gains an
  external marker `E` beside the internal `I` (`NL-N-E01a`), in the catalog schema and in the one
  copy of that pattern in the shared report code, so reports and JUnit recognise the new IDs; no other
  report, verdict or gate behaviour changes.

### Key Entities

- **Service limit**: the CPU share or disk-write rate on the database's service unit; recorded at
  init, applied for the hold, removed and verified; never left behind.
- **Level**: for E01a a fixed 50%; for E01b/E01c derived from the measured use; for E01d 600 writes per
  second; recorded with its derivation.
- **Measured use**: the service's cores used over the baseline, and the CPU per transaction derived
  from it.
- **Expected TPS / expected loss**: what the cut predicts by the service-demand rule; the basis of
  amplification (judged) and efficiency (reported).
- **Throttling counters**: periods, throttled periods and throttled time of the service; the fault's
  proof and the alert's source.
- **Alert evidence**: alert fired yes/no and detection time; report only.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: On the lab target, each of NL-N-E01a to E01d runs in one session of at most about 45
  minutes (warm-up, baseline, 6-minute hold, recovery watch, end checks) and ends with a verdict or
  a named reason it is invalid.
- **SC-002**: Every pass and validity rule has a unit test that fails for the right reason (for
  example: no throttled periods during the hold, amplification 1.3, a probe at 5.2 s, a limit still
  in force after the lift, a group that does not hold our postmaster, a limit found at init, writes
  at 70% of the disk limit).
- **SC-003**: After any run, including an aborted one followed by the kill switch, the database
  service carries no limit the harness applied (read back and verified).
- **SC-004**: A reader of the report can tell, without other files, the level and its derivation,
  how much of the time the database was throttled, how far the slowdown exceeded the prediction,
  whether health checks were answered, and whether and how fast the monitoring noticed.
- **SC-005**: A run in which the limit did not cut (no throttling, or disk writes below the limit)
  never passes; it ends with the fault not confirmed.
- **SC-006**: The harness never applies a limit to a service whose group does not hold the database
  under test.

## Assumptions

- ShaktiDB runs again on e2-u22-3 as `shaktidb-resilience.service` before any live run (PostgreSQL
  17 ran in its place on 30 Dec 2026).
- The harness's SSH account may run the limit command with sudo (to be confirmed on the VM after the
  implementation, as agreed); the cgroup files are readable without sudo.
- The operator installs the node exporter's text-file collector and the copy service on the target
  after the implementation, as for the postgres exporter on 20 Nov 2026.
- One scenario per session, with the same VACUUM before it as the other NL-N runs.
- The other clusters on the host are idle or stopped during the live runs.
- The common workload's fixed rate (about 1,494.7 TPS) is the offered rate in the expected-TPS rule.

## Dependencies and Blockers

- **ShaktiDB running** on e2-u22-3, with the env profile pointing at it.
- **sudo for the limit command** on the target (check after the implementation).
- **The operator's monitoring setup** (text-file collector option on the node exporter, the copy
  service): needed for the alert evidence only; the runs can be judged without it.
- **Lead sign-off** of every NEEDS SIGN-OFF number: levels 80% / 60% of measured use and 600 writes
  per second, 1.25 amplification, the 5% zero-loss floor with its 95% rule, 5 s probes, 60 s fault
  confirmation, 90% of the disk limit, 1.5 x `max_wal_size`, back to normal within 60 s.
