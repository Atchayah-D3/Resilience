"""Reading cgroup v2 and /proc text (spec 015, NL-N-E01): what the resource-limit driver reads back and
what its 1-second sampler records. Pure parsing, no I/O, so the driver, the sampler and the tests
read every file the same way. A missing or malformed field raises ValueError -- it is never read as 0
(constitution III).

Files (cgroup v2, under /sys/fs/cgroup/<ControlGroup>):
  cpu.stat  usage_usec, user_usec, system_usec, nr_periods, nr_throttled, throttled_usec, ...
  cpu.max   "<quota_us|max> <period_us>"           e.g. "max 100000" (no limit), "50000 100000" (50%)
  io.max    "<maj:min> rbps=.. wbps=.. riops=.. wiops=.." per limited device; empty: no limit
  io.stat   "<maj:min> rbytes=.. wbytes=.. rios=.. wios=.. dbytes=.. dios=.." per device used
and /proc/<pid>/cgroup ("0::<path>" on cgroup v2), /proc/stat's first line (host CPU jiffies).
"""

from __future__ import annotations

import posixpath
import re
from typing import Any

CGROUP_ROOT = "/sys/fs/cgroup"
CPU_PERIOD_US = 100_000          # systemd's CPUQuotaPeriodSec default: 100 ms
CPU_STAT_KEYS = ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec")
_CPU_STAT_REQUIRED = ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec")
IO_STAT_KEYS = ("rbytes", "wbytes", "rios", "wios")
IO_MAX_KEYS = ("rbps", "wbps", "riops", "wiops")
PROC_STAT_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
# The sampler reads three files in one command; this line separates them (never in the files).
SAMPLE_MARK = "--resilience-sample--"
_DEVICE_RE = re.compile(r"^\d+:\d+$")


def _int(value: str, what: str) -> int:
    try:
        return int(value)
    except ValueError:
        raise ValueError(f"{what}: {value!r} is not a number") from None


def parse_cpu_stat(text: str) -> dict[str, int]:
    fields: dict[str, str] = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2:
            fields[parts[0]] = parts[1]
    missing = [k for k in _CPU_STAT_REQUIRED if k not in fields]
    if missing:
        raise ValueError(f"cpu.stat has no {', '.join(missing)} (is the cpu controller on for this unit?)")
    return {k: _int(fields[k], f"cpu.stat {k}") for k in CPU_STAT_KEYS if k in fields}


def _device_line(line: str, keys: tuple[str, ...], what: str, *, allow_max: bool) -> tuple[str, dict[str, Any]]:
    parts = line.split()
    if not parts or not _DEVICE_RE.match(parts[0]):
        raise ValueError(f"{what}: no device in {line!r}")
    values: dict[str, Any] = {}
    for item in parts[1:]:
        key, sep, value = item.partition("=")
        if not sep:
            raise ValueError(f"{what}: {item!r} in {line!r} is not key=value")
        if key not in keys:
            continue
        values[key] = None if (allow_max and value == "max") else _int(value, f"{what} {key}")
    return parts[0], values


def parse_io_stat(text: str) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for line in text.splitlines():
        if line.strip():
            device, values = _device_line(line, IO_STAT_KEYS, "io.stat", allow_max=False)
            missing = [k for k in IO_STAT_KEYS if k not in values]
            if missing:
                raise ValueError(f"io.stat: {device} has no {', '.join(missing)}")
            out[device] = values
    return out


def parse_cpu_max(text: str) -> tuple[int | None, int]:
    """(quota in microseconds per period, or None for no limit; the period in microseconds)."""
    parts = text.split()
    if len(parts) != 2:
        raise ValueError(f"cpu.max: expected '<quota|max> <period>', got {text.strip()!r}")
    quota = None if parts[0] == "max" else _int(parts[0], "cpu.max quota")
    return quota, _int(parts[1], "cpu.max period")


def parse_io_max(text: str) -> dict[str, dict[str, int | None]]:
    out: dict[str, dict[str, int | None]] = {}
    for line in text.splitlines():
        if line.strip():
            device, values = _device_line(line, IO_MAX_KEYS, "io.max", allow_max=True)
            out[device] = {k: values.get(k) for k in IO_MAX_KEYS}
    return out


def write_iops_limits(io_max: dict[str, dict[str, int | None]]) -> dict[str, int]:
    """The devices with a write-operations limit in force, and the limit."""
    return {dev: int(v["wiops"]) for dev, v in io_max.items() if v.get("wiops") is not None}


def parse_proc_stat_cpu(text: str) -> dict[str, int]:
    for line in text.splitlines():
        parts = line.split()
        if parts and parts[0] == "cpu":
            if len(parts) < 1 + len(PROC_STAT_FIELDS):
                raise ValueError(f"/proc/stat cpu line too short: {line!r}")
            values = {name: _int(parts[i + 1], f"/proc/stat {name}") for i, name in enumerate(PROC_STAT_FIELDS)}
            values["total"] = sum(values.values())
            return values
    raise ValueError("/proc/stat has no 'cpu' line")


def parse_pid_cgroup(text: str) -> str:
    """The process's cgroup v2 path from /proc/<pid>/cgroup ("0::/system.slice/x.service")."""
    for line in text.splitlines():
        if line.startswith("0::"):
            return line[3:].strip()
    raise ValueError(f"/proc/<pid>/cgroup has no cgroup v2 line (0::...): {text.strip()[:200]!r}")


def expected_cpu_max(level_pct: int) -> str:
    """What cpu.max reads once CPUQuota=<level_pct>% is in force (period 100 ms)."""
    return f"{level_pct * CPU_PERIOD_US // 100} {CPU_PERIOD_US}"


def cgroup_dir(control_group: str) -> str:
    """The unit's directory under /sys/fs/cgroup, from systemd's ControlGroup property."""
    if not control_group.startswith("/") or ".." in control_group.split("/"):
        raise ValueError(f"not a cgroup path: {control_group!r}")
    return posixpath.normpath(CGROUP_ROOT + control_group)


def sample_command(directory: str) -> str:
    """One command, no sudo: the unit's cpu.stat and io.stat and the host's CPU line, separated."""
    from shlex import quote as q
    return (f"cat {q(directory + '/cpu.stat')} && echo {SAMPLE_MARK} && cat {q(directory + '/io.stat')} && "
            f"echo {SAMPLE_MARK} && head -1 /proc/stat")


def parse_sample(text: str) -> dict[str, Any]:
    parts = text.split(SAMPLE_MARK + "\n")
    if len(parts) != 3:
        raise ValueError(f"sample: expected 3 parts, got {len(parts)}")
    return {"cpu": parse_cpu_stat(parts[0]), "io": parse_io_stat(parts[1]), "host_cpu": parse_proc_stat_cpu(parts[2])}
