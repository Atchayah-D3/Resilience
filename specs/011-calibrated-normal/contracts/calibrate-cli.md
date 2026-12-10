# Contract: the calibrate command

```
python -m resilience_tests.control.calibrate --env ENV --config WORKLOAD.yaml [--minutes N]
                                             [--with-settings-of SCENARIO_ID]
python -m resilience_tests.control.calibrate --env ENV --list
python -m resilience_tests.control.calibrate --env ENV --approve RECORD_ID
python -m resilience_tests.control.calibrate --env ENV --withdraw RECORD_ID --reason TEXT
```

| Option | Meaning |
|---|---|
| `--env` | environment profile (required) |
| `--config` | the common workload settings file to calibrate |
| `--minutes` | measured span after warm-up; default 120 (NEEDS SIGN-OFF); the record serves only window lengths with ≥ 10 separate windows in it |
| `--with-settings-of` | apply this scenario's speed-affecting server settings for the span (ledgered, restored after) and store a record for them |
| `--list` | the stored records: id, status, workload, span, 60 s normal values |
| `--approve` | turn a `flagged` record into `approved` after a person reviewed it |
| `--withdraw`, `--reason` | take a record a person found wrong out of use (status `withdrawn`, kept as evidence); the reason is required |

**Behaviour**: attaches to the running common workload when it runs the configured file; otherwise
starts it, waits past its warm-up, and stops it at the end. Refuses before measuring when the node
has an outstanding injection or server-settings entry in the ledger, or a dead-row backlog relative
to the latest accepted record. Prints progress every minute and a summary at the end.

**Exit codes**: 0 accepted or approved · 1 refused · 2 flagged · 3 could not run (usage, target
unreachable, workload failed).

**Writes**: one record file in `<driver_host.run_dir>/calibrations/` (also for refused and flagged
runs, as evidence). Nothing on the target.
