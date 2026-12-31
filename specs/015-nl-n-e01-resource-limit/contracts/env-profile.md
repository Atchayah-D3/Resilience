# Contract: environment profile additions

```yaml
alerting:
  source: prometheus        # asks observability.prometheus_url for ALERTS (report only)

infra:
  - service_limits          # sudo systemctl set-property on the node's unit; cgroup v2 with cpu and io
```

`envs/e2-u22-3.yaml` gains both lines (after the VM checks agreed for after the implementation).
Profiles without `service_limits` skip NL-N-E01a-d with the reason; profiles with `alerting.source:
none` report the alert as not recorded.

The node's existing `service` (`shaktidb-resilience.service`) and `pgdata` are used; no new node
field.
