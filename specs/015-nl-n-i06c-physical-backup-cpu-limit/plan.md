# Implementation Plan: NL-N-I06c (physical backup, CPU-limited)

**Spec**: [spec.md](spec.md) · **Date**: 2026-12-18

| Part | File | What |
|---|---|---|
| Schema | `catalog/schema.py` | `PhysicalBackup.cpu_share`, `process_max` optional, validator |
| Adapter | `adapters/base.py`, `adapters/postgresql/physical_backup.py` | `physical_backup_command(..., prefix)`; `_tool(prefix=)` |
| Driver | `execution/injectors/physical_backup.py` | `allowed_cpus`, `parse_cpu_list`, `parse_affinities`; `_cpu_limit` (preflight), `_affinities` (inject); confirm passes `cpu_limit` |
| Behaviour | `control/faults/physical_backup.py` | `_cpu_limited`, `_calibrated_p99` reported, disclosure, summary label from the scenario id |
| Scenario | `catalog/NL/NL-N-I06c.yaml` | 6a + cpu_share 0.25, the plan's lines |

## Constitution check

| Principle | How |
|---|---|
| I. A test is data | the share is in the catalog; cores, tool and paths come from the target and profile |
| II. Unbuilt refuses | no taskset / unreadable cores: refused before the fault |
| III. Never a false pass | the limit is read on the running processes; none found is NOT_MEASURED |
| IV. Framework | plan lines NEEDS SIGN-OFF; rto §6.2, integrity §16.3 |
| V. Adapter seam | OS tools (taskset, nproc) in the driver; the adapter only accepts a prefix |
| VI. Leave as found | nothing persistent: the affinity ends with the backup's processes |
| VII. Evidence | cores, allowed list and each process's affinity in facts and the summary |
