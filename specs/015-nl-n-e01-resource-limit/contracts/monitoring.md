# Contract: monitoring (report only)

## The text file on the target

Path `/var/lib/node_exporter/textfile/db_cgroup.prom`, rewritten every second (write to `.tmp`, then
rename), removed when the unit's cgroup is gone:

```text
# HELP db_cgroup_cpu_usage_seconds_total CPU time used by the database unit
# TYPE db_cgroup_cpu_usage_seconds_total counter
db_cgroup_cpu_usage_seconds_total{unit="shaktidb-resilience.service"} 74986.593344
# TYPE db_cgroup_cpu_periods_total counter
db_cgroup_cpu_periods_total{unit="shaktidb-resilience.service"} 0
# TYPE db_cgroup_cpu_throttled_periods_total counter
db_cgroup_cpu_throttled_periods_total{unit="shaktidb-resilience.service"} 0
# TYPE db_cgroup_cpu_throttled_seconds_total counter
db_cgroup_cpu_throttled_seconds_total{unit="shaktidb-resilience.service"} 0
```

node_exporter adds its own `env` / `node` labels through the scrape config.

## The alert rule (harness host Prometheus)

```yaml
groups:
  - name: resilience
    rules:
      - alert: DatabaseCPUThrottled
        expr: increase(db_cgroup_cpu_throttled_periods_total[15s]) > 0
        labels: {severity: warning}
        annotations: {summary: "the database unit is being CPU-throttled"}
```

`scrape_config.py` writes `rule_files: [<repo>/infra/monitoring/prometheus-rules/resilience.yml]`.

## The alert source's answer

`PrometheusAlertSource.fired(alert, since, until)` returns one of:

- `{"fired": True, "first_firing_wall_s": <t>, "note": "..."}`
- `{"fired": False, "note": "no firing sample of <alert> for env/node between ..."}`
- `{"fired": None, "note": "<why it cannot tell: unreachable, no throttling series at all, ...>"}`

`fired: False` is only answered when the throttling series itself has samples in the window (so an
absent collector is "cannot tell", never "not alerted").
