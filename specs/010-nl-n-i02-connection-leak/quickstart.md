# Quickstart: live runs of NL-N-I02 (a, b, c, d) on e2-u22-3

## 0. Before the first run (done 3 Dec 2026 unless stated)

- The operator's `leaky_role`: `CONNECTION LIMIT 20`, USAGE on `resilience_tpcc`, SELECT and UPDATE on
  `resilience_tpcc.district`, role setting `idle_in_transaction_session_timeout = 60s`, a `pg_hba.conf`
  line from 10.11.21.13 (scram-sha-256).
- `~/.pgpass` on the harness VM has the `leaky_role` line (mode 600).
- `envs/e2-u22-3.yaml` names it (`leak:` on the node, `leak_login` under `infra:`).

## 1. Code and unit tests on the harness VM

```
cd ~/resilience
.venv/bin/python -m pytest tests -q
.venv/bin/python -m catalog.schema --partial
```

## 2. The common workload

The scenarios attach to the running common workload. Their `workload.session` must equal the
workload's: `workloads/oltp-common.yaml` now also sets `idle_in_transaction_session_timeout: "0"` on
the clerks, so the workload must have been started from that file (a workload started from the older
file is refused with "session settings ..., the scenario needs ...").

## 3. The order of the runs

| Step | Run | Why first | Expected |
|---|---|---|---|
| 1 | `NL-N-I02d` (control) | 2b compares with its stored rate | no clerk blocked; the five sessions ended by the database after about 60 s; `connection-leak-control.json` written next to the ledger |
| 2 | `NL-N-I02b` | needs 1 | warehouse 4's clerks wait, time out every 10 s, resume after about 60 s; the others keep their rate |
| 3 | `NL-N-I02a` | independent | 20 idle connections, 10 refusals "too many connections for role" |
| 4 | pilot | 2c needs it | `connection-leak-pilot.json` with `max_rate_per_s` |
| 5 | `NL-N-I02c` | needs 4 | three levels; the customers' TPS and p99 per level |

```
# steps 1-3 (and 5), attached to the running common workload
.venv/bin/pytest resilience_tests/test_scenarios.py --env e2-u22-3 --attach-workload \
    --scenario NL-N-I02d --scenario NL-N-I02b --scenario NL-N-I02a -q -rA

# step 4: the storm pilot (about 10 s per in-flight step; the leak's slots are freed at the end)
.venv/bin/python -m resilience_tests.control.leak_pilot --env e2-u22-3

# step 5
.venv/bin/pytest resilience_tests/test_scenarios.py --env e2-u22-3 --attach-workload --scenario NL-N-I02c -q -rA
```

## 4. What to look at in each run's summary.txt

- the `connection leak (...)` block: the slot budget, the leak, the probe, the refusals; 2b/2d the
  leaked transactions (ended by the database, log lines, rolled back) and the clerks per warehouse;
  2c the table per level;
- invalid runs stop before the fault with the reason (too few free slots, no pilot, the layout).

## 5. If a run is interrupted

```
.venv/bin/python -m resilience_tests.control.killswitch --env e2-u22-3
```

It ends every session tagged `resilience-leak` (as the cluster's OS user).
