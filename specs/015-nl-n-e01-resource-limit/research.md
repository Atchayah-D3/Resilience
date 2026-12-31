# Research: NL-N-E01 CPU and Disk Limit (A1 + I9)

Decisions below the spec's level. Each: Decision, Rationale, Alternatives considered.

## D1. Setting the limit

- **Decision**: `sudo systemctl set-property --runtime <unit> CPUQuota=<n>%` for the CPU runs and
  `sudo systemctl set-property --runtime <unit> "IOWriteIOPSMax=<pgdata> <n>"` for the disk run, run
  through `privileged(node.ssh, [...])` (plain `sudo` + program on an account without sudo shells).
  The level is a whole percentage (systemd's unit); the disk limit is given the data directory's
  path, so systemd picks the block device itself.
- **Rationale**: the Framework names `systemctl set-property ... CPUQuota=`; `--runtime` writes to
  `/run/systemd/system.control/` and is gone at reboot, so a crash of the harness plus a reboot can
  never leave a permanent limit; giving the path avoids guessing between `rl-root` (253:0) and `vda`
  (252:0).
- **Alternatives**: writing `cpu.max` / `io.max` directly (needs root shell redirection, which this
  sudo forbids; systemd would also overwrite it on the next daemon reload); a persistent
  `set-property` (could outlive the run).

## D2. Reading it back

- **Decision**: read the unit's cgroup files without sudo:
  `/sys/fs/cgroup/<ControlGroup>/cpu.max` (expect `<quota_us> 100000`, e.g. `50000 100000` for 50%)
  and `io.max` (expect a line `<maj:min> ... wiops=<n> ...`). The cgroup path comes from
  `systemctl show -p ControlGroup --value <unit>`. A mismatch is "not applied" (invalid). The device
  in `io.max` is recorded and disclosed and is the device whose `io.stat` line is sampled.
- **Rationale**: the kernel's own file is the proof the limit is in force, not systemd's answer.
- **Alternatives**: `systemctl show -p CPUQuotaPerSecUSec` (systemd's intent, not the kernel's
  state) -- kept as secondary evidence only.

## D3. Removing it

- **Decision**: `set-property --runtime <unit> CPUQuota=` and `IOWriteIOPSMax=` (empty resets), then
  read back: `cpu.max` == `max 100000` and no `wiops=` other than `max` in `io.max`; then 3 s of
  `cpu.stat` with `nr_throttled` not growing. Idempotent; the driver's `revert` does all of it, so
  the kill switch (which reverts through the driver named in the ledger entry) needs no change.
- **Rationale**: init refuses any limit already present (D5), so "the recorded value" is always "no
  limit": restoring is clearing, and verifying is reading `max`.
- **Alternatives**: restoring an arbitrary recorded value (only needed if runs were allowed on a
  limited unit, which the spec refuses).

## D4. The guard without a shell

- **Decision**: two steps, immediately before applying and again at read-back: (1) the postmaster
  pid from the first line of `<pgdata>/postmaster.pid` (privileged `head -1`, as the cluster's OS
  user); (2) `/proc/<pid>/cgroup` (readable by anyone) must be `0::<ControlGroup>` of the env's unit.
  Any other answer refuses (invalid) before a limit is set; at read-back it reverts and fails.
- **Rationale**: the limit is applied to a unit by name, so the danger is limiting the wrong unit,
  not a reused pid. Checking that the unit's cgroup holds our postmaster before and after closes it.
  The account's sudo cannot run `sh -c`, so one combined command is not possible.
- **Alternatives**: one root shell command (forbidden by this sudo); trusting the env's unit name
  alone (three postmasters were on the host on 30 Dec 2026).

## D5. Leftover limits at init

- **Decision**: at init read `cpu.max`, `io.max`, `systemctl show -p CPUQuotaPerSecUSec
  -p IOWriteIOPSMax`, and the `/run/systemd/system.control/<unit>.d/` drop-ins (listing, no sudo
  needed); any limit present refuses the run as invalid, naming it and the kill-switch command. In
  the baseline the sampler's `nr_throttled` must not grow (else invalid after the baseline).
- **Rationale**: a run on an already limited unit measures something else (Principle VI).

## D6. The 1 s sampler

- **Decision**: one `RemoteHost` connection held open for the run (baseline to the end of the
  recovery watch); every second one command: `cat <cg>/cpu.stat <cg>/io.stat; head -1 /proc/stat`
  (no sudo), parsed by `execution/cgroup.py`, emitted as one `cgroup` event with the harness's
  monotonic time and the sample's lateness. A failed read is an `cgroup_unavailable` event, never a
  number; the connection is reopened on error. The connect probe (every second, adapter
  `probe_connect` + `SELECT 1`), wait events and checkpoint counters reuse the existing samplers.
- **Rationale**: an SSH connection per second costs too much and would itself be throttled at the
  target; one held connection keeps a round trip at a few ms.
- **Alternatives**: a remote `while sleep 1` loop streaming lines (`RemoteHost.process`): timestamps
  would come from the target and the loop needs a shell; possible later if lateness shows up.

## D7. Measuring use and deriving E01b/E01c

- **Decision**: cores used = (usage_usec at baseline end - at baseline start) / 1e6 / baseline
  seconds, from the sampler's events. CPU per transaction = cores used / baseline TPS. The level =
  floor(factor x cores used x 100) percent, factor 0.8 (E01b) or 0.6 (E01c); recorded with its
  inputs; 0 or less = invalid. The level is passed to the driver through `aim_fault_at` before
  inject.
- **Rationale**: the service's own counter is exact for ShaktiDB and excludes the other clusters
  that share the host; the host's CPU % (the 1.3-core estimate) includes them.

## D8. Expected loss and amplification

- **Decision**: limit cores = level / 100; expected TPS ratio = min(offered / baseline TPS,
  limit cores / cores used); expected loss = max(0, 1 - expected TPS ratio); TPS loss = 1 -
  `oltp_tps_ratio` (the hold's TPS over the baseline's, from `HeldFault`); amplification = TPS loss /
  expected loss; efficiency = (1 - TPS loss) / expected TPS ratio. Expected loss below 0.05 (agreed by the owner
  on 31 Dec 2026, NEEDS SIGN-OFF) counts as 0: then `limit_tps_ratio >= 0.95` is judged instead, and amplification is
  NOT_APPLICABLE.
- **Rationale**: the service-demand law; the 0.05 floor stops a tiny expected loss (say 1%) from
  turning noise into an amplification of 3; the 95% rule is the scenarios' normal-TPS line.
- **Alternatives**: exactly 0 (fragile at small cuts); efficiency as the gate (the lead wrote the
  1.25 amplification; efficiency is reported).

## D9. Fault confirmation

- **Decision**: CPU: `nr_throttled` grew by at least 1 within 60 s of T0, and the throttled share
  over the hold is reported. Disk: the device's write operations per second (from `io.stat` `wios`)
  averaged over the hold at least 0.9 x the limit, and the share of sampled backends waiting on
  `IO:WALSync` (or the engine's commit-flush wait) over the hold above the baseline's.
- **Rationale**: the kernel counter is direct proof; for the disk the absence of PSI leaves the
  write rate at the limit plus the database's own wait as the evidence.

## D10. Back to normal

- **Decision**: the behaviour returns `slo_tps_fraction() = 0.95` and `slo_tps_window_s() =` the
  sustain period, as analytics.py (1a) does, with the p99 1.5x rule the shared recovery decomposer
  already applies; `rto_to_slo_s <= 60` in `accept`. The recovery watch lasts 300 s so a late return
  is measured, ending as soon as the customers are back.
- **Rationale**: the user's decision: the same rule as the other internal NL-N scenarios.

## D11. The alert source (report only)

- **Decision**: a new `PrometheusAlertSource` (`alerting.source: prometheus`) in
  `observability/alerts.py` asks `<prometheus_url>/api/v1/query_range` for
  `ALERTS{alertname="DatabaseCPUThrottled",alertstate="firing",env=...,node=...}` over the window
  at 1 s steps and answers `{"fired": True/False, "first_firing_wall_s": ..., "note": ...}`; an
  unreachable Prometheus or an absent series answers `fired: None` with the reason. The behaviour
  calls `ctx.alert_measure("throttling_alerted", ...)` and computes `throttling_mttd_s` = first
  firing - T0. Both measures are reported, never in `accept`.
- **Rationale**: the interface exists (alerts.py) with only `none` built; the lab's Checkmk alerting
  is suppressed on the lab hosts (infra-requirements), so the source is our own Prometheus.

## D12. The monitoring files

- **Decision**: `infra/monitoring/cgroup-textfile.sh` (POSIX sh, no root: reads the unit's
  `cpu.stat`, writes `db_cgroup_cpu_*{unit="..."}` lines to `<dir>/db_cgroup.prom.tmp`, renames to
  `db_cgroup.prom`, sleeps 1 s; when the cgroup is gone it removes the file) and its unit
  `cgroup-textfile.service` (User=node_exporter, Restart=always); node_exporter gets
  `--collector.textfile.directory=/var/lib/node_exporter/textfile`; the alert rule
  `increase(db_cgroup_cpu_throttled_periods_total[15s]) > 0` (for 0s) in
  `infra/monitoring/prometheus-rules/resilience.yml`, listed in `rule_files` by `scrape_config.py`.
  Metric names say `db_` not `shaktidb_`, so the same files serve any engine's unit.
- **Rationale**: the user chose option A; the text-file collector is built into node_exporter and
  Prometheus already scrapes it every second.
