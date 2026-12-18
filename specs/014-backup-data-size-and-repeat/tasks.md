# Tasks: size rule, longer watch, job variants, repeated sessions

- [X] T001 6e/6f variants (1 and 2 jobs), commit `2268fd1`
- [X] T002 Live 6e/6f (16 Dec): 1 job 1,081 s, TPS lost 50.5%, p99 65x; 2 jobs 614 s, 34.4%, 46x -- fewer jobs is worse
- [X] T003 Size rule: schema, calibration helpers, run abort, session reload or skip, tests; commit `5660ec3`
- [X] T004 Recovery watch (`recovery_watch_s`), `data_growth_at_dump_pct`; commit `5660ec3`
- [X] T005 Live 6b x5 on fresh data (15-16 Dec): TPS lost 24.4-29.1%, p99 38-42x; rto_to_slo NOT_MEASURED in all
- [X] T006 Live 6b with the 10-min watch (17 Dec, `...073947Z-16e390`): data +2.9%, not back to normal within 667 s
- [X] T007 `--repeat`, `--allow-data-growth`, tests; commit `f0df20b`
- [X] T008 Live growth study (18 Dec): r1 fresh ran (not back to normal in 666 s); r2 (+26%) and r3 (+29%) aborted before the fault, workload not normal (p99 202 ms and 1,112 ms)
- [ ] T009 Lead sign-off: the 5% limit; 6b's lines (docs/6b-backup-at-peak-findings.md)
