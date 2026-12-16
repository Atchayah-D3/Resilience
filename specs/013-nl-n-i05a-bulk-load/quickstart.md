# Quickstart: NL-N-I05a on e2-u22-3

Run on the harness VM (BDB-QA-U22-2), in `~/Resilience-A`.

## Once: the operator's loader login

The operator creates `loader_role` (LOGIN, not a superuser), a `pg_hba.conf` line from the harness
host (scram-sha-256), and its password in `~/.pgpass` on the harness host. Then add to
`envs/e2-u22-3.yaml`:

```yaml
    loader: {host: 10.11.21.14, port: 5434, dbname: resilience, user: loader_role}   # under the node
infra:
  - loader_login                 # node.loader: the operator's import login for NL-N-I05a
```

## Once per harness machine: the data file and the pilot (no workload running)

```bash
.venv/bin/python -m resilience_tests.control.load_pilot --env e2-u22-3
```

Expected: the data file written once (about 1 GB, refused below 10 GB free afterwards), then a 60 s
sample load: WAL bytes per row, disk bytes per row, rows/s and WAL MB/s, stored in
`~/resilience-runs/bulk-load-pilot.json`; exit 0 when the WAL rate is at least 5x the baseline's
(`--baseline-wal-mb-s`, default 7).

## Each run: one scenario per session, VACUUM first

```bash
psql "host=10.11.21.14 port=5434 dbname=resilience user=harness" -c "VACUUM (ANALYZE) resilience_tpcc.stock, resilience_tpcc.customer, resilience_tpcc.order_line, resilience_tpcc.orders, resilience_tpcc.new_order;"
.venv/bin/pytest resilience_tests/test_scenarios.py --env e2-u22-3 --common-workload workloads/oltp-common.yaml --scenario NL-N-I05a -q -rA
```

Expected: about 75-90 minutes (warm-up, 10 min baseline, the load, up to 7 min back to normal, end
checks). The run's `summary.txt` shows the WAL rate, each checkpoint with its duration, the per-cycle
table, the WAL directory's peak, the rows sent and found, the customers, and the cleanup.

## Afterwards

Nothing to undo: cleanup drops `resilience_load` and ends `resilience-loader` sessions. After a crash:

```bash
.venv/bin/python -m resilience_tests.control.killswitch --env e2-u22-3
```
