# Feature Specification: NL-N-I06c Backup at Peak, physical backup limited to a quarter of the CPU cores (run 6c)

**Feature Branch**: `scenario-attach-workload` (spec directory `015-nl-n-i06c-physical-backup-cpu-limit`)

**Created**: 2026-12-18

**Status**: Implemented; live run blocked by the same infrastructure as 6a

**Input**: User description: "Can we implement the 6c now? We already implemented the 6a, 6c is just an
extension of that." -- R5 plan, table of runs: "6c (optional): as 6a, limited to a quarter of the CPU
cores; after 6a; against p99 <= 2x and TPS >= 70%".

**Framework position**: internal scenario NL-N-I06c, modelled on NL-N-06 like 6a. The customer lines are
the R5 plan's for 6c (NEEDS SIGN-OFF); rto Framework §6.2; data safety §16.3. Priority P1 (optional run).

## Clarifications

### Session 2026-12-18

- Q: What does "limited to a quarter of the CPU cores" mean when 6a already runs one process? -> A: One
  process uses at most one core, so a quarter of 8 cores would limit nothing. 6c lets the tool run as many
  parallel processes as a quarter of the cores (2 of 8) and pins them to those cores: a faster backup with
  a hard CPU ceiling.
- Q: How is it limited? -> A: `taskset -c <cores>` around the tool, as the cluster's OS user; every process
  the tool starts inherits the affinity. The highest-numbered cores (core 0 takes most interrupts); at
  least one. The core count is read from the target (`nproc --all`).
- Q: How is it proved? -> A: After the backup's sessions are seen, the affinity of every running backup
  process of the tool (main and workers, the cluster's OS user's) is read; all must equal the allowed
  cores, and at least one must be found (`backup_cpu_limited`).
- Q: Is WAL archiving limited too? -> A: No: archive-push is started by the server. Disclosed.

## Requirements

- **FR-001**: `PhysicalBackup.cpu_share` (0-1]; `process_max` may be null only with it (= allowed cores).
- **FR-002**: Preflight reads the cores, computes the allowed list, and runs `taskset -c <list> true` as
  the cluster's OS user; failure or an unreadable count refuses the run before the fault.
- **FR-003**: The backup command gets the driver's prefix (the adapter adds no OS tool of its own).
- **FR-004**: Inject reads the backup processes' affinity (up to 15 s for at least one); confirm passes it on.
- **FR-005**: Measures `backup_cpu_limited` (judged), `backup_cpu_cores`, `oltp_p99_ms`,
  `oltp_p99_calibrated_ratio` (reported; also added to 6a).
- **FR-006**: Lines: as NL-N-I06a, except `customer_tps_lost_pct <= 30`, `oltp_p99_ratio <= 2`,
  `customer_type_p99_ratio_max <= 2`, plus `backup_cpu_limited == true`.

## Success Criteria

- **SC-001**: Unit tests (16, `tests/test_physical_backup_cpu.py`) show each new line failing for its reason.
- **SC-002**: A live run, once the 6a infrastructure exists. Not yet done.

## Assumptions

- `/usr/bin/taskset` and `/usr/bin/nproc` (util-linux, coreutils) on the target; sudo lets the SSH user run
  taskset as the cluster's OS user (checked in preflight).
- pgBackRest's processes keep "backup" in their command line (main process and `backup:local` workers);
  assumed from its documentation, to be confirmed on the first live run.
