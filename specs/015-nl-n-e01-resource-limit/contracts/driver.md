# Contract: `OsSshResourceLimitDriver` (os_ssh, fault type `resource_limit`)

Registered with `register("os_ssh", ...)`, `driver_name = "os_ssh"`, `fault_types =
{"resource_limit"}`. Every command goes through `privileged(node.ssh, [...])` for sudo and plain
`host.run` for reads; profile fields are quoted with `shlex.quote`.

| Step | Does | Returns / raises |
|---|---|---|
| `preflight(node)` | unit active; `ControlGroup`; guard (postmaster pid -> `/proc/<pid>/cgroup` == unit's cgroup); no limit in `cpu.max`, `io.max`, unit properties, `system.control` drop-ins | detail with `*_before`; `FaultNotLanded` (invalid) on guard failure or a leftover limit |
| `aim_at(target)` | receives `{"limit_pct": n}` for derived levels | -- |
| `inject(node)` | guard again; `systemctl set-property --runtime <unit> <property>` | detail with `property`, `applied_at_wall_s` |
| `confirm(node, detail)` | read back `cpu.max` / `io.max`; guard again | detail with `*_applied`, `device`; on mismatch: revert, then `FaultNotLanded` |
| `revert(node, detail=None)` | `set-property --runtime <unit> CPUQuota= IOWriteIOPSMax=`; read back; `cpu.stat` twice 3 s apart | detail with `*_after`, `throttled_growth_after`; raises when a limit still reads back (ledger `revert_failed`) |

Idempotent: `revert` on a unit without a limit returns success with the read-back. The kill switch
calls `revert` through `resolve_by_name("os_ssh", "os_ssh", profile, "resource_limit")` from the
ledger entry; no kill-switch code change.

Expected `cpu.max` for a CPUQuota of n%: `<n * 1000> 100000` (period 100 ms). Expected `io.max`: a
line containing `wiops=<n>`; its `maj:min` is the recorded device.
