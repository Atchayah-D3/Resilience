# Quickstart: validating NL-N-E01a-d on e2-u22-3

## Before the first run (on BDB-QA-U22-3, once)

1. ShaktiDB running as `shaktidb-resilience.service`, the other clusters idle.
2. sudo allows the limit command (asks only, sets nothing):
   `sudo -l /usr/bin/systemctl set-property --runtime shaktidb-resilience.service CPUQuota=50%`
   -> exit 0.
3. Optional, for the alert evidence: the text-file collector steps in `infra/monitoring/README.md`;
   check `curl -s localhost:9100/metrics | grep db_cgroup_cpu`.

## On the harness VM (BDB-QA-U22-2)

```bash
.venv/bin/python -m pytest tests/test_cgroup_parse.py tests/test_resource_limit_driver.py \
    tests/test_resource_limit_fault.py tests/test_alert_source_prometheus.py tests/test_catalog_e01.py -q
.venv/bin/python -m catalog.schema --partial
```

Pilot (a dry run: init, baseline, no fault), then one scenario per session:

```bash
.venv/bin/pytest resilience_tests/test_scenarios.py --env e2-u22-3 --common-workload workloads/oltp-common.yaml \
    --scenario NL-N-E01a --stop-before-fault -q -rA
.venv/bin/pytest resilience_tests/test_scenarios.py --env e2-u22-3 --common-workload workloads/oltp-common.yaml \
    --scenario NL-N-E01a -q -rA
```

Expected: about 40 minutes; `summary.txt` shows the level and its derivation, `cpu.max` before /
applied / after, the throttled share, expected vs actual TPS, amplification and efficiency, the
slowest probe, the checkpoints, back to normal, and "alerted: yes, MTTD n s" or the reason it was
not recorded.

## After a crashed run

```bash
.venv/bin/python -m resilience_tests.control.killswitch --env e2-u22-3
```

then on the target `cat /sys/fs/cgroup/system.slice/shaktidb-resilience.service/cpu.max` -> `max 100000`.

## Then

3 runs per level (E01a, E01b, E01c, E01d), results doc like the 5a/5b/1a one.
