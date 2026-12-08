# Quickstart: validating the calibrated "normal" on e2-u22-3

Prerequisites: the clerk give-up fix and the server-settings reload fix are committed and pulled in
`~/Resilience-G` on VM1; unit tests and catalog checks pass; nobody else is running on `.14`.

## 1. Unit tests

```bash
cd ~/Resilience-G
.venv/bin/python -m pytest tests/test_calibration.py tests/test_calibration_run.py tests/test_service_load.py \
    tests/test_back_to_normal.py tests/test_common_workload.py -q
.venv/bin/python -m pytest tests -q          # full suite before merging
```

## 2. First calibration (doubles as the pilot)

```bash
.venv/bin/python -m resilience_tests.control.calibrate --env e2-u22-3 --config workloads/oltp-common.yaml --minutes 120
```

Expected: exit 0, a record `calibration-oltp-common-<time>.json` with status `accepted`, normal
values for 60 s, 120 s and 600 s, a database-size range, and a dead-row range.
`--list` shows it.

Negative check (optional): calibrate while another load slows `.14`, or with `--minutes 5`: the
10-minute length is not served; a run that did not keep up is `refused`.

## 3. A session judged against it

```bash
.venv/bin/pytest resilience_tests/test_scenarios.py --env e2-u22-3 --common-workload workloads/oltp-common.yaml \
    --scenario NL-N-I03a --scenario NL-N-I03b --report-dir reports -q -rA
```

Expected: both scenarios run; each `results.json` has `facts.calibration` (record id, the baseline
compared with high-normal/low-normal, outcome `normal`), the health and pre-baseline checks name the
calibration as their source, and `index.html` lists the calibration used.

## 4. Refusal and expected/unexpected changes

- Move the record away (or use another workload file) and run without `--calibrate-if-needed`:
  the first scenario is refused before init changes anything, with the calibrate command.
- Run with `--calibrate-if-needed` and no record: the session calibrates first, then runs.
- Change a base server setting by hand between two scenarios (and restore it afterwards!): the
  session stops at the next scenario naming the setting.

## 5. A disturbed baseline is never judged

Start a short extra load on `.14` just before a scenario's baseline: the baseline check fails, the
harness waits until normal, measures once more, and aborts if it is still not normal; the report
says why. No verdict is issued.
