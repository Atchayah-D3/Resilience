"""Behaviour for a limit on the database's service unit (fault type resource_limit, NL-N-E01a-d,
spec 015; Framework NL-N-02 "cgroup CPU throttling", briefing card A1 + I9).

The operating system limits the unit's CPU (CPUQuota) or its disk writes (IOWriteIOPSMax) for
fault.duration, next to the running common TPC-C workload, then the harness removes the limit and
verifies it is gone (driver: execution/injectors/resource_limit.py).

  init      the unit's cgroup holds our postmaster and carries no limit, else invalid
  baseline  the unit's own CPU over the baseline (cpu.stat usage_usec) -> cores used, CPU per
            transaction; the throttled-period counter must not grow (a limit already in force)
  inject    the level: level_pct, or floor(level_of_measured_use x cores used x 100) %
  hold      every second: the unit's cpu.stat and io.stat (one held SSH connection), a health
            probe (a new connection and SELECT 1), plus the run's database and host samplers
  judged    fault confirmed (the limit read back AND, for CPU, throttled periods within
            confirm_within_s of T0; for disk, the unit's writes/s at the limit and commit-flush waits
            above the baseline); amplification = TPS loss / expected loss <= 1.25, or TPS >= 95% when
            the expected loss is below zero_loss_below (expected TPS by the service-demand rule:
            min(offered, limit / CPU per transaction)); every probe within 5 s; no crash; checkpoints
            started in the hold completed; the WAL directory bounded; the limit restored; back to
            normal within 60 s (as NL-N-I01a); data safety.
  reported  efficiency, throttled share and time, p99, disk writes and device, the alert and MTTD
            (never judged: Framework §2.3, Arch §7.1).

Every number except data safety (Framework §16.3) and Framework NL-N-02's 50% is NEEDS SIGN-OFF.
"""

from __future__ import annotations

import asyncio
import math
import re
import time
from typing import Any

from resilience_tests.analysis import rto_decomposer
from resilience_tests.analysis.predicates import NOT_APPLICABLE, NOT_MEASURED
from resilience_tests.control.faults.base import HeldFault, PhaseAbort, Sampler, register_fault
from resilience_tests.control.faults.bulk_load import SOURCE as WAL_DIR_SOURCE
from resilience_tests.control.faults.bulk_load import WalDirSampler, checkpoint_records
from resilience_tests.control.faults.connection_leak import driver_figures
from resilience_tests.execution import cgroup
from resilience_tests.execution.injectors.resource_limit import guard_problem, limits_in_force, unit_state
from resilience_tests.execution.probes.resource_limit import SOURCE, CgroupSampler, HealthProbe

NORMAL_TPS_FRACTION = 0.95            # back to normal as NL-N-I01a (NEEDS SIGN-OFF)
RECOVERY_LIMIT_S = 60.0               # rto_to_slo_s <= 60 in accept (NEEDS SIGN-OFF)
RECOVERY_WATCH_SLACK_S = 10.0
CHECKPOINT_WAIT_EXTRA_S = 60.0
CHECKPOINT_POLL_S = 2.0
DRIVER_LAG_MAX_S = 0.1                # as 2c (NEEDS SIGN-OFF)
WRITE_GAP_EDGE_S = 5.0
WALSYNC_WAITS = ("IO:WALSync", "IO:WALWrite", "LWLock:WALWrite")   # the commit-flush waits


# --- the arithmetic (pure, tested directly) ------------------------------------------------------------

def cores_used(samples: list[tuple[int, dict[str, int]]], start_ns: int, end_ns: int) -> float | None:
    """The unit's CPU in cores between two times, from its cpu.stat usage_usec samples."""
    inside = sorted((t, s) for t, s in samples if start_ns <= t <= end_ns)
    if len(inside) < 2 or inside[-1][0] <= inside[0][0]:
        return None
    used_s = (inside[-1][1]["usage_usec"] - inside[0][1]["usage_usec"]) / 1e6
    return used_s / ((inside[-1][0] - inside[0][0]) / 1e9)


def counter_growth(samples: list[tuple[int, dict[str, int]]], key: str, start_ns: int, end_ns: int) -> int | None:
    inside = sorted((t, s) for t, s in samples if start_ns <= t <= end_ns)
    if len(inside) < 2:
        return None
    return int(inside[-1][1][key]) - int(inside[0][1][key])


def derived_level_pct(factor: float, cores: float) -> int:
    return int(math.floor(factor * cores * 100.0 + 1e-9))


def expectation(*, level_pct: int, cores: float, baseline_tps: float, offered_tps: float | None) -> dict[str, float]:
    """The service-demand rule: CPU used = TPS x CPU per transaction, so the most TPS under a limit is
    limit / CPU per transaction; the expected TPS is the lesser of that and the offered rate."""
    limit_cores = level_pct / 100.0
    offered = offered_tps if offered_tps else baseline_tps
    ratio = min(offered / baseline_tps, limit_cores / cores)
    return {"limit_cores": limit_cores, "cpu_per_txn_ms": round(cores / baseline_tps * 1000.0, 4),
            "expected_tps_ratio": round(ratio, 4), "expected_loss": round(max(0.0, 1.0 - ratio), 4)}


def proportion(tps_ratio: float, expected_tps_ratio: float, expected_loss: float, zero_loss_below: float,
               amplification_max: float = 1.25, zero_loss_tps_min: float = 0.95) -> dict[str, Any]:
    """amplification (TPS loss / expected loss) or, below the zero-loss floor, the TPS ratio the 95% rule
    judges; the one that does not apply is NOT_APPLICABLE. `proportion_ok` is the gate: whichever rule
    applies, held. Efficiency (actual / expected TPS) is reported either way."""
    loss = 1.0 - tps_ratio
    out: dict[str, Any] = {"limit_tps_loss": round(loss, 4),
                           "efficiency": round(tps_ratio / expected_tps_ratio, 4) if expected_tps_ratio > 0 else None}
    if expected_loss < zero_loss_below:
        out.update(amplification=NOT_APPLICABLE, limit_tps_ratio_zero_loss=round(tps_ratio, 4),
                   proportion_rule="zero_loss", proportion_ok=tps_ratio >= zero_loss_tps_min)
    else:
        amplification = loss / expected_loss
        out.update(amplification=round(amplification, 4), limit_tps_ratio_zero_loss=NOT_APPLICABLE,
                   proportion_rule="amplification", proportion_ok=amplification <= amplification_max)
    return out


def walsync_share(events: list[Any], start_ns: int, end_ns: int) -> float | None:
    """Sessions in a commit-flush wait, on average per 1-second database sample."""
    db = [e for e in events if e.source == "db_activity" and e.kind == "sample" and start_ns <= e.t_mono_ns <= end_ns]
    if not db:
        return None
    n = sum(int(c) for e in db for name, c in (e.data.get("wait_events") or {}).items() if name in WALSYNC_WAITS)
    return round(n / len(db), 4)


def writes_per_s(samples: list[tuple[int, dict[str, Any]]], device: str, start_ns: int, end_ns: int) -> float | None:
    inside = sorted((t, io[device]) for t, io in samples if start_ns <= t <= end_ns and device in io)
    if len(inside) < 2 or inside[-1][0] <= inside[0][0]:
        return None
    return (inside[-1][1]["wios"] - inside[0][1]["wios"]) / ((inside[-1][0] - inside[0][0]) / 1e9)


# --- the behaviour --------------------------------------------------------------------------------

@register_fault
class ResourceLimitFault(HeldFault):
    fault_type = "resource_limit"
    fact_key = "resource_limit"

    def __init__(self, ctx: Any) -> None:
        super().__init__(ctx)
        self.limit = getattr(ctx.scenario.fault, "resource_limit", None)
        self._observed: dict[str, Any] | None = None
        self._baseline_ns: dict[str, int] = {}
        self._watch_end_ns: int | None = None
        self._level: dict[str, Any] | None = None

    # --- init --------------------------------------------------------------------------------------

    async def observe_settings(self) -> dict[str, str]:
        """Read only, at init and in validate: the WAL and checkpoint settings the hold's checkpoints are
        judged by. The first reading also checks the unit (guard, no limit in force)."""
        try:
            o = await self.ctx.adapter.observe_load_settings()
        except NotImplementedError as exc:
            raise PhaseAbort(f"invalid run: this engine's adapter cannot read the WAL and checkpoint settings the "
                             f"hold is judged by: {exc}") from None
        keep = {k: o.get(k) for k in ("max_wal_size", "max_wal_size_bytes", "checkpoint_timeout",
                                       "checkpoint_timeout_s", "log_checkpoints", "server_version")}
        if self._observed is None:
            self._observed = dict(keep)
            await self._check_unit()
        return {k: ("" if v is None else str(v)) for k, v in keep.items()}

    async def _check_unit(self) -> None:
        node = self.ctx.node
        try:
            state = await unit_state(node)
        except Exception as exc:  # noqa: BLE001 -- without the unit's state the guard cannot be shown to hold
            raise PhaseAbort(f"invalid run: the unit {node.service} could not be read over SSH: "
                             f"{type(exc).__name__}: {exc}"[:400]) from None
        self.ctx.facts["unit_at_init"] = {k: state.get(k) for k in
                                          ("unit", "active", "control_group", "postmaster_pid", "pid_cgroup",
                                           "cpu_max", "io_max", "cpu_quota_property", "write_iops_property",
                                           "runtime_dropins")}
        why = guard_problem(state)
        if why:
            raise PhaseAbort(f"invalid run: {why}")
        left = limits_in_force(state)
        if left:
            raise PhaseAbort(f"invalid run: a limit is already in force on {node.service} ({'; '.join(left)}); "
                             "run the kill switch first (python -m resilience_tests.control.killswitch --env <profile>)")
        if self._observed and self._observed.get("log_checkpoints") != "on":
            self.ctx.facts["log_checkpoints_off"] = (
                f"log_checkpoints is {self._observed.get('log_checkpoints')!r}: the server log has no checkpoint "
                "lines, so the hold's checkpoints cannot be judged (checkpoints_incomplete is not measured)")

    def _num(self, key: str) -> float | None:
        try:
            return float((self._observed or {}).get(key) or "")
        except ValueError:
            return None

    # --- the run's shape ---------------------------------------------------------------------------

    def slo_tps_fraction(self) -> float | None:
        return NORMAL_TPS_FRACTION

    def slo_tps_window_s(self) -> float | None:
        return rto_decomposer.SLO_SUSTAIN_S

    def phase_extension_s(self, phase: str) -> float:
        if phase == "recovery":
            needed = RECOVERY_LIMIT_S + rto_decomposer.SLO_SUSTAIN_S + RECOVERY_WATCH_SLACK_S
            return max(0.0, needed - self.ctx.phase_timeout_s("recovery"))
        return super().phase_extension_s(phase)

    def samplers(self) -> list[Sampler]:
        return [CgroupSampler(self.ctx.node, self.ctx.stream), HealthProbe(self.ctx.adapter, self.ctx.stream),
                WalDirSampler(self.ctx.adapter, self.ctx.stream)]

    async def baseline_started(self) -> None:
        self._baseline_ns["start"] = time.monotonic_ns()

    async def baseline_ended(self) -> None:
        self._baseline_ns["end"] = time.monotonic_ns()

    # --- samples -------------------------------------------------------------------------------------

    def _cpu(self, events: list[Any]) -> list[tuple[int, dict[str, int]]]:
        return [(e.t_mono_ns, e.data["cpu"]) for e in events if e.source == SOURCE and e.kind == "cgroup"]

    def _io(self, events: list[Any]) -> list[tuple[int, dict[str, Any]]]:
        return [(e.t_mono_ns, e.data["io"]) for e in events if e.source == SOURCE and e.kind == "cgroup"]

    def _baseline_use(self, events: list[Any]) -> dict[str, Any]:
        b0, b1 = self._baseline_ns.get("start"), self._baseline_ns.get("end")
        if b0 is None or b1 is None:
            return {"why": "the baseline window was not recorded"}
        cpu = self._cpu(events)
        cores = cores_used(cpu, b0, b1)
        growth = counter_growth(cpu, "nr_throttled", b0, b1)
        if cores is None:
            errors = [e.data.get("error") for e in events if e.source == SOURCE and e.kind == "cgroup_unavailable"]
            return {"why": "the unit's cpu.stat was not sampled through the baseline"
                           + (f" ({errors[-1]})" if errors else "")}
        return {"cores": round(cores, 4), "throttled_growth": growth}

    # --- inject --------------------------------------------------------------------------------------

    async def before_inject(self) -> None:
        await super().before_inject()
        assert self.limit is not None
        use = self._baseline_use(self.ctx.events())
        self.ctx.facts["baseline_use"] = use
        if use.get("throttled_growth"):
            raise PhaseAbort(f"invalid run: the unit's throttled-period counter grew by {use['throttled_growth']} in "
                             "the baseline: a limit was already in force before the fault")
        if self.limit.resource != "cpu":
            self._level = {"resource": "disk_write_iops", "write_iops": self.limit.write_iops}
        elif self.limit.level_pct is not None:
            self._level = {"resource": "cpu", "limit_pct": self.limit.level_pct, "derivation": "fixed (Framework NL-N-02)"}
        else:
            if "cores" not in use:
                raise PhaseAbort(f"invalid run: the level is {self.limit.level_of_measured_use:g} x the unit's measured "
                                 f"CPU use, which could not be measured: {use.get('why')}")
            pct = derived_level_pct(float(self.limit.level_of_measured_use or 0), use["cores"])
            if pct < 1:
                raise PhaseAbort(f"invalid run: {self.limit.level_of_measured_use:g} x {use['cores']} cores is "
                                 f"{pct}%: no meaningful CPU limit")
            self._level = {"resource": "cpu", "limit_pct": pct,
                           "derivation": f"floor({self.limit.level_of_measured_use:g} x {use['cores']} cores x 100)"}
            self.ctx.aim_fault_at({"limit_pct": pct})
        self.ctx.facts["limit_level"] = dict(self._level)
        self._disclose()

    def _disclose(self) -> None:
        assert self.limit is not None and self._level is not None
        d = self.ctx.disclosures
        d.append("The contention is a limit the operating system puts on the database's service unit (a systemd "
                 "runtime property, removed by the harness), not a real co-tenant (spec 015, Framework NL-N-02).")
        if self.limit.resource == "cpu":
            d.append(f"CPU limit: CPUQuota={self._level.get('limit_pct')}%, {self._level.get('derivation')}; the expected "
                     "TPS follows the service-demand rule (min(offered rate, limit / CPU per transaction)); "
                     f"amplification <= 1.25, or TPS >= 95% when the expected loss is below "
                     f"{self.limit.zero_loss_below:.0%} (NEEDS SIGN-OFF).")
        else:
            d.append(f"Disk limit: IOWriteIOPSMax {self.limit.write_iops} writes per second on the data directory's "
                     "device (as read back from io.max); confirmed by the unit's writes at "
                     f"{self.limit.disk_at_limit_min:.0%} of the limit and the commit-flush waits rising (no pressure "
                     "information on this kernel) (NEEDS SIGN-OFF).")
        d.append("Failover is not applicable: the target is standalone. Other software on the host shares its CPU and "
                 "disk; it is not limited. The throttling alert and its detection time come from the target's "
                 "node_exporter through the harness host's Prometheus and are reported, never judged.")

    def measure_client_impact(self, m: dict[str, Any]) -> None:
        self._watch_end_ns = time.monotonic_ns()     # validate has begun: the recovery watch is over

    # --- validate ------------------------------------------------------------------------------------

    def _not(self, name: str, why: str) -> dict[str, Any]:
        self.ctx.not_measured[name] = why
        return {name: NOT_MEASURED}

    def _hold_bounds(self) -> tuple[int, int] | None:
        hold = self.ctx.facts.get("hold") or {}
        if hold.get("start_mono_ns") is None or hold.get("end_mono_ns") is None:
            return None
        return int(hold["start_mono_ns"]), int(hold["end_mono_ns"])

    async def measure(self, events: list[Any]) -> dict[str, Any]:
        ctx = self.ctx
        m: dict[str, Any] = dict(await super().measure(events))      # oltp_tps_ratio, oltp_p99_ratio
        bounds, t0 = self._hold_bounds(), ctx.t0_ns
        use = ctx.facts.get("baseline_use") or self._baseline_use(events)
        level = self._level or {}
        if "cores" in use:
            m["baseline_cores_used"] = use["cores"]
        else:
            m.update(self._not("baseline_cores_used", use.get("why") or "not measured"))
        if level.get("limit_pct") is not None:
            m["limit_pct"] = level["limit_pct"]
        if bounds is None or t0 is None:
            why = "the hold window or T0 was not recorded"
            for name in ("fault_confirmed", "proportion_ok", "amplification", "limit_tps_ratio_zero_loss", "probe_max_s",
                         "probe_failures", "limit_restored"):
                m.update(self._not(name, why))
            return m
        m.update(self._confirmed(events, bounds, t0))
        m.update(self._proportion(m, use, level))
        m.update(self._throttling(events, bounds))
        m.update(self._probe(events, bounds))
        m.update(self._crash_restarts(events, t0))
        m.update(self._writer_gap(events, bounds))
        m.update(await self._checkpoints(bounds))
        m.update(self._wal_dir(events, bounds))
        m.update(self._restored())
        m.update(await self._alert(bounds))
        return m

    def _confirmed(self, events: list[Any], bounds: tuple[int, int], t0: int) -> dict[str, Any]:
        """The limit read back in force (the driver) AND its effect seen in the samples."""
        assert self.limit is not None
        applied = (self.ctx.facts.get("resource_limit") or {}).get("applied")
        if applied is not True:
            return {"fault_confirmed": False} if applied is False else self._not(
                "fault_confirmed", "the limit's read-back after applying it was not recorded")
        if self.limit.resource == "cpu":
            growth = counter_growth(self._cpu(events), "nr_throttled", t0,
                                    t0 + int(self.limit.confirm_within_s * 1e9))
            if growth is None:
                return self._not("fault_confirmed", f"the unit's cpu.stat was not sampled in the "
                                                    f"{self.limit.confirm_within_s:g} s after the limit")
            self.ctx.facts["throttled_periods_first_window"] = growth
            return {"fault_confirmed": growth > 0}
        device = (self.ctx.facts.get("resource_limit") or {}).get("device")
        rate = writes_per_s(self._io(events), device, *bounds) if device else None
        b0, b1 = self._baseline_ns.get("start"), self._baseline_ns.get("end")
        base_wait = walsync_share(events, b0, b1) if b0 is not None and b1 is not None else None
        hold_wait = walsync_share(events, *bounds)
        out: dict[str, Any] = {"walsync_wait_share_baseline": base_wait, "walsync_wait_share_hold": hold_wait,
                               "disk_device": device}
        if rate is None:
            return {**out, **self._not("fault_confirmed", f"the unit's writes on {device} were not sampled in the hold")}
        out["disk_writes_per_s_mean"] = round(rate, 2)
        if base_wait is None or hold_wait is None:
            return {**out, **self._not("fault_confirmed", "the commit-flush waits were not sampled in the baseline "
                                                          "and the hold")}
        at_limit = rate >= self.limit.disk_at_limit_min * float(self.limit.write_iops or 0)
        return {**out, "fault_confirmed": bool(at_limit and hold_wait > base_wait)}

    def _proportion(self, m: dict[str, Any], use: dict[str, Any], level: dict[str, Any]) -> dict[str, Any]:
        assert self.limit is not None
        if self.limit.resource != "cpu":
            return {"amplification": NOT_APPLICABLE, "limit_tps_ratio_zero_loss": NOT_APPLICABLE,
                    "proportion_ok": NOT_APPLICABLE}
        names = ("proportion_ok", "amplification", "limit_tps_ratio_zero_loss")
        tps_ratio, baseline = m.get("oltp_tps_ratio"), self.ctx.baseline
        if not isinstance(tps_ratio, (int, float)) or baseline is None or not baseline.tps:
            return {k: v for n in names for k, v in self._not(n, "the hold's TPS over the baseline's was not measured").items()}
        if "cores" not in use or not use["cores"] or level.get("limit_pct") is None:
            return {k: v for n in names for k, v in self._not(n, use.get("why") or "the level was not recorded").items()}
        exp = expectation(level_pct=int(level["limit_pct"]), cores=float(use["cores"]),
                          baseline_tps=float(baseline.tps), offered_tps=self.ctx.attached_rate_tps)
        self.ctx.facts["expected"] = exp
        return {"cpu_per_txn_ms": exp["cpu_per_txn_ms"], "expected_tps_ratio": exp["expected_tps_ratio"],
                "expected_loss": exp["expected_loss"],
                **proportion(float(tps_ratio), exp["expected_tps_ratio"], exp["expected_loss"],
                             self.limit.zero_loss_below, self.limit.amplification_max, self.limit.zero_loss_tps_min)}

    def _throttling(self, events: list[Any], bounds: tuple[int, int]) -> dict[str, Any]:
        cpu = self._cpu(events)
        periods = counter_growth(cpu, "nr_periods", *bounds)
        throttled = counter_growth(cpu, "nr_throttled", *bounds)
        frozen = counter_growth(cpu, "throttled_usec", *bounds)
        out: dict[str, Any] = {}
        if periods and throttled is not None:
            out["throttled_share"] = round(throttled / periods, 4)
        if frozen is not None:
            out["throttled_s"] = round(frozen / 1e6, 3)
        cores = cores_used(cpu, *bounds)
        if cores is not None:
            out["hold_cores_used"] = round(cores, 4)
        return out

    def _probe(self, events: list[Any], bounds: tuple[int, int]) -> dict[str, Any]:
        probes = [e.data for e in events if e.source == SOURCE and e.kind == "probe" and bounds[0] <= e.t_mono_ns <= bounds[1]]
        if not probes:
            return {**self._not("probe_max_s", "no health probe answered or failed in the hold"),
                    **self._not("probe_failures", "no health probe ran in the hold")}
        failed = [p for p in probes if not p.get("ok")]
        if failed:
            self.ctx.facts["probe_failures_first"] = [p.get("error") for p in failed[:5]]
        return {"probe_max_s": round(max(float(p["probe_s"]) for p in probes), 3), "probe_failures": len(failed),
                "probes": len(probes)}

    def _crash_restarts(self, events: list[Any], t0: int) -> dict[str, Any]:
        name = "server_crash_restarts"
        patterns = [re.compile(p) for p in self.ctx.adapter.crash_restart_log_patterns()]
        if not patterns:
            return self._not(name, "this engine names no crash-restart log lines")
        if not any(e.kind == "log_line" for e in events):
            return self._not(name, "no line of the engine's log reached the harness during the run")
        hits = [e.data.get("line", "") for e in events if e.kind == "log_line" and e.t_mono_ns > t0
                and any(p.search(e.data.get("line", "")) for p in patterns)]
        if hits:
            self.ctx.facts["crash_restart_lines"] = hits[:20]
        return {name: len(hits)}

    def _writer_gap(self, events: list[Any], bounds: tuple[int, int]) -> dict[str, Any]:
        name = "writer_max_gap_s"
        since, until = bounds[0] - int(WRITE_GAP_EDGE_S * 1e9), bounds[1] + int(WRITE_GAP_EDGE_S * 1e9)
        ok = sorted(e.t_mono_ns for e in events if e.kind == "write_probe" and e.data.get("ok") and since <= e.t_mono_ns <= until)
        if len(ok) < 2:
            return self._not(name, "the write prober recorded fewer than two successful writes around the hold")
        return {name: round(max(b - a for a, b in zip(ok, ok[1:])) / 1e9, 3)}

    def _checkpoint_entries(self, events: list[Any], since_ns: int) -> list[tuple[int, dict[str, Any]]]:
        out = []
        for e in events:
            if e.kind == "log_line" and e.t_mono_ns >= since_ns:
                parsed = self.ctx.adapter.checkpoint_log_entry(e.data.get("line", ""))
                if parsed:
                    out.append((e.t_mono_ns, parsed))
        return out

    def _started_in_hold(self, bounds: tuple[int, int]) -> list[dict[str, Any]]:
        records = checkpoint_records(self._checkpoint_entries(self.ctx.events(), bounds[0]))
        return [r for r in records if bounds[0] <= r["start_mono_ns"] <= bounds[1]]

    async def _checkpoints(self, bounds: tuple[int, int]) -> dict[str, Any]:
        """Every checkpoint that started in the hold has completed (waited for, bounded)."""
        name = "checkpoints_incomplete"
        if self.ctx.facts.get("log_checkpoints_off"):
            return self._not(name, self.ctx.facts["log_checkpoints_off"])
        try:
            records = self._started_in_hold(bounds)
        except NotImplementedError as exc:
            return self._not(name, f"this engine's adapter cannot read checkpoint log lines: {exc}")
        timeout = self._num("checkpoint_timeout_s") or 300.0
        open_ = [r for r in records if r["complete_mono_ns"] is None]
        if open_:
            deadline = max(r["start_mono_ns"] for r in open_) + int((timeout + CHECKPOINT_WAIT_EXTRA_S) * 1e9)
            while open_ and time.monotonic_ns() < deadline:
                await asyncio.sleep(CHECKPOINT_POLL_S)
                records = self._started_in_hold(bounds)
                open_ = [r for r in records if r["complete_mono_ns"] is None]
        if not any(e.kind == "log_line" for e in self.ctx.events() if e.t_mono_ns >= bounds[0]):
            return self._not(name, "no line of the server log reached the harness during the hold")
        self.ctx.facts["hold_checkpoints"] = [
            {"start_s": round((r["start_mono_ns"] - bounds[0]) / 1e9, 1), "flags": r["flags"],
             "completed": r["complete_mono_ns"] is not None, "total_s": r.get("total_s")} for r in records]
        return {name: len(open_), "hold_checkpoints": len(records)}

    def _wal_dir(self, events: list[Any], bounds: tuple[int, int]) -> dict[str, Any]:
        names = ("wal_dir_peak_bytes", "wal_dir_peak_ratio")
        max_wal = self._num("max_wal_size_bytes")
        if not max_wal:
            return {k: v for n in names for k, v in self._not(n, "max_wal_size was not read").items()}
        end = self._watch_end_ns or time.monotonic_ns()
        inside = [int(e.data["bytes"]) for e in events if e.source == WAL_DIR_SOURCE and e.kind == "wal_dir"
                  and bounds[0] <= e.t_mono_ns <= end]
        if not inside:
            return {k: v for n in names for k, v in self._not(n, "the WAL directory's size was not read in the hold "
                                                                  "and recovery").items()}
        peak = max(inside)
        return {"wal_dir_peak_bytes": peak, "wal_dir_peak_ratio": round(peak / max_wal, 4)}

    def _restored(self) -> dict[str, Any]:
        released = (self._released or {}).get("released") or {}
        if not released:
            return self._not("limit_restored", "the limit's removal was not recorded")
        growth = released.get("throttled_growth_after")
        self.ctx.facts["limit_after"] = {k: released.get(k) for k in ("cpu_max_after", "io_max_after",
                                                                      "throttled_growth_after", "limits_left")}
        return {"limit_restored": not released.get("limits_left") and growth in (0, None)}

    async def _alert(self, bounds: tuple[int, int]) -> dict[str, Any]:
        """Report only: whether the monitoring's throttling alert fired, and how long after the limit."""
        assert self.limit is not None
        if self.limit.resource != "cpu":
            return {}
        applied_wall = (self.ctx.facts.get("resource_limit") or {}).get("applied_at_wall_s")
        hold = self.ctx.facts.get("hold") or {}
        if applied_wall is None or hold.get("end_wall_s") is None:
            return self._not("throttling_alerted", "the limit's wall-clock times were not recorded")
        until = float(hold["end_wall_s"]) + RECOVERY_LIMIT_S
        fired = await self.ctx.alert_measure("throttling_alerted", "DatabaseCPUThrottled", float(applied_wall), until)
        out: dict[str, Any] = {"throttling_alerted": fired}
        first = ((self.ctx.facts.get("alerts") or {}).get("throttling_alerted") or {}).get("first_firing_wall_s")
        if fired is True and first is not None:
            out["throttling_mttd_s"] = round(float(first) - float(applied_wall), 1)
        else:
            out.update(self._not("throttling_mttd_s", "the alert did not fire, or the alert source could not tell"))
        return out

    def run_invalid(self, measured: dict[str, Any]) -> str | None:
        """The harness may have been the limit: the workload driver's loop ran late during the hold."""
        bounds = self._hold_bounds()
        if bounds is None:
            return None
        driver = [e for e in self.ctx.events() if e.source == "workload" and e.kind == "driver_load"]
        if not driver:
            return None
        lag = driver_figures(driver, *bounds)["driver_loop_lag_max_s"]
        self.ctx.facts["hold_driver_lag_max_s"] = lag
        if lag is not None and lag >= DRIVER_LAG_MAX_S:
            return (f"invalid run: the workload driver's event loop ran {lag} s late during the hold (limit "
                    f"{DRIVER_LAG_MAX_S:g} s, NEEDS SIGN-OFF): the harness host may have slowed the customers; this run "
                    "says nothing about the database; its measures are kept as evidence")
        return None

    # --- report --------------------------------------------------------------------------------------

    @classmethod
    def summary_lines(cls, r: dict[str, Any]) -> list[str]:
        facts = r.get("facts") or {}
        level = facts.get("limit_level")
        if not level:
            return []
        m, applied, after = r.get("measured") or {}, facts.get("resource_limit") or {}, facts.get("limit_after") or {}
        sid = (r.get("scenario") or {}).get("id") or "NL-N-E01"
        lines = ["", f"service limit ({sid}):"]
        if level.get("resource") == "cpu":
            lines.append(f"  level: CPUQuota={level.get('limit_pct')}% ({level.get('derivation')}); unit used "
                         f"{m.get('baseline_cores_used')} cores in the baseline, {m.get('hold_cores_used')} in the hold")
        else:
            lines.append(f"  level: IOWriteIOPSMax {level.get('write_iops')} writes/s on device {m.get('disk_device')}; "
                         f"the unit wrote {m.get('disk_writes_per_s_mean')} per second in the hold; commit-flush waits "
                         f"{m.get('walsync_wait_share_baseline')} -> {m.get('walsync_wait_share_hold')} sessions")
        init = facts.get("unit_at_init") or {}
        lines.append(f"  cpu.max: before {str(init.get('cpu_max') or '').strip()!r}, applied "
                     f"{str(applied.get('cpu_max_applied') or '').strip()!r}, after "
                     f"{str(after.get('cpu_max_after') or '').strip()!r}; io.max applied "
                     f"{str(applied.get('io_max_applied') or '').strip()!r}; restored: {m.get('limit_restored')}")
        lines.append(f"  fault confirmed: {m.get('fault_confirmed')}; throttled share {m.get('throttled_share')}, "
                     f"frozen {m.get('throttled_s')} s (summed over cores)")
        if level.get("resource") == "cpu":
            lines.append(f"  proportion: expected TPS ratio {m.get('expected_tps_ratio')} (expected loss "
                         f"{m.get('expected_loss')}), actual {m.get('oltp_tps_ratio')}; held: {m.get('proportion_ok')}; amplification "
                         f"{m.get('amplification')}, zero-loss TPS {m.get('limit_tps_ratio_zero_loss')}, efficiency "
                         f"{m.get('efficiency')} (report only); p99 {m.get('oltp_p99_ratio')}x (report only)")
            lines.append(f"  alerted: {m.get('throttling_alerted')}, MTTD {m.get('throttling_mttd_s')} s (report only)")
        lines.append(f"  health probe: slowest {m.get('probe_max_s')} s of {m.get('probes')}, failed "
                     f"{m.get('probe_failures')}; checkpoints in the hold {m.get('hold_checkpoints')}, incomplete "
                     f"{m.get('checkpoints_incomplete')}; WAL directory peak {m.get('wal_dir_peak_ratio')} x max_wal_size; "
                     f"back to normal {m.get('rto_to_slo_s')} s")
        return lines
