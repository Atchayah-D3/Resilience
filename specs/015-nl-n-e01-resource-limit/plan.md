# Implementation Plan: NL-N-E01 CPU and Disk Limit on the Database Service (A1 + I9)

**Branch**: `external-noisy-neighbour` (from `main`, which has the 5a samplers this reuses since 5a
was merged on 30 Dec 2026) | **Date**: 2026-12-30 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/015-nl-n-e01-resource-limit/spec.md`

## Summary

Four catalog entries, `NL-N-E01a` to `NL-N-E01d`, of the existing fault type `resource_limit`, attached
to the running common TPC-C workload. A new os_ssh driver puts a runtime-only systemd limit on the
database's unit (`CPUQuota=` or `IOWriteIOPSMax=`) with sudo, after checking that the unit's cgroup
holds our postmaster, reads it back from the cgroup (`cpu.max` / `io.max`), and removes and verifies
it on release, at cleanup and from the kill switch. A new held-fault behaviour samples the unit's
`cpu.stat` and `io.stat` and the host's `/proc/stat` every second over one held SSH connection,
derives the E01b/E01c levels from the baseline's measured CPU use, and judges: fault confirmed,
amplification (TPS loss / expected loss <= 1.25 by the service-demand rule), health probe <= 5 s,
no crash, checkpoints complete, WAL directory bounded, limit restored, back to normal within 60 s
(as 1a/3a), data safety. Report-only: efficiency, throttled share, p99, and whether the alert fired
with its MTTD, asked of a new `prometheus` alert source. Monitoring gains the throttling counters
through node_exporter's text-file collector (operator setup, documented) and one alert rule.

## Technical Context

**Language/Version**: Python 3.11 (the harness's existing code base)

**Primary Dependencies**: asyncssh (RemoteHost, held connection), asyncpg (adapter: probe, wait
events, checkpoint counters), pydantic (catalog and env schema), the observability package's own `http_client.py`
(urllib) for the Prometheus HTTP API

**Storage**: run evidence in the run directory (`events.jsonl`, `results.json`), the injection ledger;
no database objects are created (the limit lives on the unit)

**Testing**: pytest with fake engines and a fake cgroup (canned `cpu.stat`, `io.stat`, `cpu.max`,
`io.max`, `/proc/<pid>/cgroup` texts behind a fake RemoteHost); catalog checks
(`python -m catalog.schema --partial`)

**Target Platform**: harness on BDB-QA-U22-2 (Rocky 9); target BDB-QA-U22-3, cgroup v2, systemd,
ShaktiDB 17.11.1.0 as `shaktidb-resilience.service`

**Project Type**: test harness (library + pytest entry points + CLI tools)

**Performance Goals**: 1 s sampling without lag: one SSH round trip of three small files per second
on a held connection; the sampler records its own lateness

**Constraints**: the SSH account's sudo runs programs, not shells (`sudo_shell: false`): the guard
and the limit are separate commands; PSI is off on the target; three postmasters on the host; the
limit must never outlive the run

**Scale/Scope**: 4 catalog entries, 1 driver, 1 behaviour, 1 alert source, 2 monitoring files,
about 1,200 lines of code and 800 of tests (estimate)

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle | How this plan meets it |
|---|---|
| I. A test is data | The four runs are catalog entries; `fault.resource_limit` (resource, level or level_of_measured_use) states the fault; no scenario-ID branch anywhere |
| II. Anything unbuilt refuses | `needs_infra: [service_limits]` skips the run where the env lacks it; a resource the driver does not build (memory) is refused by the schema |
| III. Never a false pass | Fault confirmed is gated; an unreadable counter is NOT_MEASURED (fails); the limit not read back = invalid; amplification undefined is handled by an explicit rule, never 0; report-only measures are not in `accept` |
| IV. The Framework is the source | NL-N-02 cited for the fault, 50% and the acceptance; every added number NEEDS SIGN-OFF; `structural_integrity_errors == 0` gated (Framework §16.3) |
| V. The adapter seam | cgroup and systemd work is OS-level: in the os_ssh driver and an OS helper; database reads (probe, wait events, checkpoints) go through the adapter's existing named methods |
| VI. Leave the target as found | The limit is runtime-only, recorded at init, removed and verified on release, cleanup and kill switch; a leftover at init refuses the run; server settings are only read |
| VII. Evidence integrity | Every sample is an event in `events.jsonl` with its time; the read-back values and the derivation of the level are facts; the alert source's answer and reason are kept |

Result: PASS, no violations. Re-checked after Phase 1: PASS (the alert source is additive in
`observability/alerts.py`; no shared verdict, report or gate code changes).

## Project Structure

### Documentation (this feature)

```text
specs/015-nl-n-e01-resource-limit/
├── plan.md              # This file
├── research.md          # Phase 0: decisions D1-D12
├── data-model.md        # Phase 1: entities, facts, measures
├── quickstart.md        # Phase 1: how to validate on e2-u22-3
├── contracts/
│   ├── catalog-entry.md     # fault.resource_limit and the four entries
│   ├── driver.md            # the os_ssh resource-limit driver: preflight/inject/confirm/revert
│   ├── env-profile.md       # service_limits infra feature, alerting.source: prometheus
│   └── monitoring.md        # the .prom file, the alert rule, the alert source's answer
└── tasks.md             # Phase 2 (/speckit-tasks; not created here)
```

### Source Code (repository root)

```text
catalog/
├── schema.py                         # + ResourceLimit model, fault.resource_limit, InfraFeature service_limits
└── NL/NL-N-E01a.yaml ... NL-N-E01d.yaml   # the four entries (new)

resilience_tests/
├── execution/
│   ├── cgroup.py                     # new: parse cpu.stat / io.stat / cpu.max / io.max / /proc/stat, unit cgroup path
│   └── injectors/resource_limit.py   # new: OsSshResourceLimitDriver (guard, set, read back, clear, verify)
├── control/
│   ├── faults/resource_limit.py      # new: ResourceLimitFault(HeldFault) -- sampler, level, measures, summary
│   ├── faults/__init__.py            # + import resource_limit
│   ├── profile.py                    # + infra feature passthrough (schema), nothing else
│   └── killswitch.py                 # unchanged: reverts through the driver found by the ledger entry
├── observability/
│   ├── alerts.py                     # + PrometheusAlertSource (fired + first firing time)
│   ├── metrics.py                    # + db_cpu_throttled_* series
│   ├── scrape_config.py              # + rule_files entry
│   └── dashboard.py                  # + a throttling panel (regenerate the JSON)
infra/monitoring/
├── README.md                         # + "Throttling counters (text-file collector)" operator steps
├── cgroup-textfile.sh                # new: the copy loop (cpu.stat -> .prom, write then rename)
├── cgroup-textfile.service           # new: its unit (User=node_exporter or nobody)
└── prometheus-rules/resilience.yml   # new: alert DatabaseCPUThrottled

envs/e2-u22-3.yaml                    # + infra: service_limits; alerting.source: prometheus

tests/
├── test_cgroup_parse.py              # new
├── test_resource_limit_driver.py     # new: fake RemoteHost / fake cgroup
├── test_resource_limit_fault.py      # new: each rule fails for the right reason
├── test_alert_source_prometheus.py   # new: fake HTTP answers
└── test_catalog_e01.py               # new: the four entries load and validate
```

**Structure Decision**: one driver and one behaviour, in the existing layout (fault behaviours in
`control/faults/`, drivers in `execution/injectors/`), with a small OS helper module for cgroup text
so both the driver and the sampler parse the same way. Reuse, not copy: the connect probe
(`probe_connect`, leak mixin), the wait-event sampling (analytics), the checkpoint counters and log
parser and the WAL-directory sampler (5a's bulk_load mixin), the back-to-normal rule (`slo_tps_*`
hooks as in 1a and 3a), and `HeldFault`'s hold window and load ratios.

## Phases

- **Phase 0** (research.md): the decisions D1-D12 below the spec's level: how the limit is set and
  removed, the guard without a shell, the sampler, the derivation, the amplification edge, the
  alert source, the monitoring files.
- **Phase 1** (data-model.md, contracts/, quickstart.md): the catalog fields, the driver's detail
  and ledger content, the events, measures and facts, the monitoring formats, and the validation run.
- **Phase 2** (`/speckit-tasks`): tests first per rule, then driver, behaviour, catalog, monitoring.

## Complexity Tracking

No Constitution violations to justify.
