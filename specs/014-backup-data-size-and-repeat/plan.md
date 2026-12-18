# Implementation Plan: size rule, longer watch, job variants, repeated sessions

**Spec**: [spec.md](spec.md) · **Date**: 2026-12-18

| Part | File | What |
|---|---|---|
| Schema | `catalog/schema.py` | `Scenario.max_data_growth_pct`; `recovery_watch_s` on both backup configs |
| Calibration | `execution/workload/calibration.py` | `loaded_bytes(record)`, `data_growth(record, size, max_pct)` |
| Run | `control/orchestrator.py` | `_load_calibration`: growth fact, abort or disclosure; `RunOptions.allow_data_growth` |
| Session | `control/common_workload.py` | `_size_rule`, `before_scenario(..., max_data_growth_pct)`, `size_checks` |
| Collection | `resilience_tests/test_scenarios.py`, `resilience_tests/conftest.py` | `--repeat`, `--allow-data-growth`, passing the limit and the option |
| Behaviours | `control/faults/backup.py`, `physical_backup.py` | `_recovery_extension_s` from the watch; `_data_growth()` measure and summary line |
| Catalog | `NL-N-I06a/b/e/f.yaml` | limit 5, watch 600, measure `data_growth_at_dump_pct`; 6e/6f new |

## Constitution check

| Principle | How |
|---|---|
| III. Never a false pass | unknown size -> not ok; allowed growth is disclosed in the report and recorded per run |
| IV. Framework | 60 s back to normal unchanged; 5% NEEDS SIGN-OFF |
| VI. Leave as found | a reload only when the session started the workload; never on someone else's |
| VII. Evidence | growth at start and at the job's start in facts and measures; session summary lists size checks |
