"""The calibration run: measure "normal" for the common workload once, on purpose
(specs/011-calibrated-normal; the maths and the rules in execution/workload/calibration.py).

    python -m resilience_tests.control.calibrate --env e2-u22-3 --config workloads/oltp-common.yaml
    python -m resilience_tests.control.calibrate --env e2-u22-3 --list
    python -m resilience_tests.control.calibrate --env e2-u22-3 --approve <record id>
    python -m resilience_tests.control.calibrate --env e2-u22-3 --withdraw <record id> --reason "..."

It uses the common workload already running with that settings file, or starts it (and stops it at
the end). Before measuring it refuses an injection still outstanding in the ledger, a scenario
running on the workload, and a dead-row backlog. Then, for the measured span (DEFAULT_MINUTES), the
workload runs with no fault while the database's activity (checkpoints, autovacuum) and the machine
(CPU by kind, run queue, swap, available memory, the database service's own CPU and memory, the
other software's CPU) are sampled; the normal values come from the workload's own 1-second samples,
and the machine's figures are kept beside them (record["machine"], raw samples in
<id>-machine.jsonl.gz). A scenario mark inside the span refuses it too. The record is stored on the
harness host -- refused, flagged or accepted -- and nothing is written on the target. Exit 0
accepted or approved, 1 refused, 2 flagged, 3 could not run.

`--with-settings-of <scenario>`: a calibration with that scenario's speed-affecting server settings
applied for the span (journalled in the ledger like a fault, restored after; logging-only settings
need no calibration of their own).
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from catalog.schema import DEFAULT_DRIVER_SECTION, load_catalog
from resilience_tests.adapters import postgresql  # noqa: F401  (registers the adapter)
from resilience_tests.adapters.base import adapter_for
from resilience_tests.control.faults import run_server_settings
from resilience_tests.control.killswitch import ledger_for
from resilience_tests.control.profile import EnvProfile, Node, load_profile
from resilience_tests.execution.injectors.server_settings import SERVER_SETTINGS, OsSshServerSettingsDriver
from resilience_tests.execution.probes.activity import DbActivitySampler, HostStatsSampler
from resilience_tests.execution.probes.service_load import ServiceLoadSampler
from resilience_tests.execution.workload import calibration as cal
from resilience_tests.execution.workload import recovered as rec
from resilience_tests.execution.workload.attached import AttachedWorkload
from resilience_tests.execution.workload.service import client
from resilience_tests.execution.workload.service import state as st

DEFAULT_MINUTES = 120.0        # NEEDS SIGN-OFF: about 10 separate windows of the longest (10-minute) baseline
STATE_EVERY_S = 60.0           # database size and dead rows, for the ranges
PROGRESS_EVERY_S = 60.0
START_WAIT_S = 3 * 3600.0      # a workload start may load the TPC-C data first (common_workload.START_WAIT_S)
SETTLE_AFTER_SETTINGS_S = rec.WINDOW_S   # a whole back-to-normal window after the settings take effect

EXIT = {"accepted": 0, "approved": 0, "refused": 1, "flagged": 2}


class Collector:
    """The event stream the samplers write to, kept in memory for the record."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, float, dict[str, Any]]] = []

    def emit(self, source: str, kind: str, **data: Any) -> None:
        self.events.append((source, kind, time.time(), data))

    def data(self, source: str, kind: str = "sample") -> list[dict[str, Any]]:
        return [{"t_wall": t, **d} for s, k, t, d in self.events if s == source and k == kind]


def baseline_lengths(catalog: Any = None) -> list[float]:
    """Every baseline duration in the catalog: the window lengths a calibration should serve."""
    catalog = catalog or load_catalog()
    return sorted({float(sc.steady_state.duration_s) for sc in catalog.scenarios.values()})


def _record_id(workload_file: str, run_settings: Mapping[str, str], when: float) -> str:
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(when))
    extra = "-with-" + "-".join(sorted(run_settings)) if run_settings else ""
    return f"calibration-{Path(workload_file).stem}{extra}-{stamp}".replace("_", "-")


async def calibrate(profile: EnvProfile, node: Node, folder: Path, workload_file: str, minutes: float, *,
                    lengths: Iterable[float], run_settings: Mapping[str, str] | None = None, adapter: Any = None,
                    store: cal.CalibrationStore | None = None, say: Callable[[str], None] = print,
                    clock: Callable[[], float] = time.time, sleep: Callable[[float], Any] = asyncio.sleep,
                    samplers: bool = True) -> dict[str, Any]:
    """Measure, judge and store one calibration of the running common workload in `folder`.
    Returns the stored record (its status says what it is)."""
    adapter = adapter or adapter_for(profile.database.engine, node)
    store = store or cal.CalibrationStore(profile.driver_host.run_dir)
    run_settings = dict(run_settings or {})
    workload = AttachedWorkload(folder, None)
    created = clock()
    record: dict[str, Any] = {"format": cal.FORMAT, "id": _record_id(workload_file, run_settings, created),
                              "created_wall": created, "env": profile.name, "node": node.name,
                              "workload": {"file": Path(workload_file).name, "folder": str(folder), "used": workload.used},
                              "constants": _constants(), "reasons": [], "status": "refused"}

    def refuse(why: str) -> dict[str, Any]:
        record["reasons"].append(why)
        record["status"] = "refused"
        store.save(record)
        say(f"calibration refused: {why}")
        return record

    running_scenarios = cal.scenario_problems(st.read_marks(folder))
    if running_scenarios:
        return refuse(running_scenarios[0])
    outstanding = [e for e in ledger_for(profile).outstanding() if e.node == node.name]
    if outstanding:
        return refuse(f"the ledger still has {len(outstanding)} outstanding change(s) on {node.name} "
                      f"({', '.join(sorted({e.fault_type for e in outstanding}))}); run the kill switch first")
    current = await cal.current_fingerprint(adapter, node, workload.used, run_settings)
    record["fingerprint"] = cal.stored_fingerprint(current)
    previous = store.latest_for(current)      # drift guard: the same database state only (FR-007)
    backlog = cal.vacuum_backlog(current.get("vacuum"))
    if backlog:
        return refuse(backlog[0] + "; let autovacuum catch up before calibrating (normal is a steady state)")
    collector = Collector()
    running = ([DbActivitySampler(adapter, collector), HostStatsSampler(node, collector), ServiceLoadSampler(node, collector)]
               if samplers else [])
    for s in running:
        s.start()
    states: list[tuple[float, float, float]] = []
    start = clock()
    end_at = start + minutes * 60.0
    say(f"calibrating {Path(workload_file).name} for {minutes:g} min (until {time.strftime('%H:%M', time.localtime(end_at))}); "
        "no fault, no test neighbour")
    try:
        next_state, next_progress = start, start + PROGRESS_EVERY_S
        while clock() < end_at:
            now = clock()
            if now >= next_state:
                state = await adapter.state_fingerprint()
                states.append((now, float(state["database_bytes"]), float(state["dead_share"])))
                next_state = now + STATE_EVERY_S
            status = workload.status() or {}
            if status.get("state") not in (st.RUNNING, None):
                return refuse(f"the common workload is {status.get('state')!r}, not running, during the calibration")
            if now >= next_progress:
                say(f"  {(now - start) / 60:.0f} of {minutes:g} min")
                next_progress += PROGRESS_EVERY_S
                during = cal.scenario_problems(st.read_marks(folder), start, now)
                if during:          # a scenario started on the workload: not normal any more, stop now
                    return refuse(during[0])
            await sleep(min(5.0, max(0.0, end_at - clock())))
    finally:
        for s in running:
            await s.stop()
    end = clock()
    state = await adapter.state_fingerprint()
    states.append((end, float(state["database_bytes"]), float(state["dead_share"])))
    after = await cal.current_fingerprint(adapter, node, workload.used, run_settings)
    if after["static_hash"] != current["static_hash"]:
        changed = [d for p in cal.STATIC_PARTS for d in cal._differences(p, current.get(p), after.get(p))]
        return refuse("the database state changed during the calibration: " + "; ".join(changed))
    during = cal.scenario_problems(st.read_marks(folder), start, end)
    if during:
        return refuse(during[0])
    samples = [x for x in rec.read_samples_until(folder / st.METRICS_1S_FILE, end) if float(x["t_wall"]) > start]
    host, load = collector.data("host_stats"), collector.data("service_load")
    if host or load:
        record["machine_samples_file"] = str(store.save_samples(record["id"], [{"source": "host_stats", **h} for h in host]
                                                                + [{"source": "service_load", **x} for x in load]))
    return judge(record, samples, start, end, lengths, workload.rate_tps, states,
                 collector.data("db_activity"), load, previous, store, say, host=host)


def judge(record: dict[str, Any], samples: list[dict[str, Any]], start: float, end: float, lengths: Iterable[float],
          rate_tps: float | None, states: list[tuple[float, float, float]], activity: list[dict[str, Any]],
          load: list[dict[str, Any]], previous: Mapping[str, Any] | None, store: cal.CalibrationStore,
          say: Callable[[str], None] = print, host: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Normal values, acceptance, drift and status; the machine's figures; store and return the record."""
    record["span_wall"] = [start, end]
    record["machine"] = cal.machine_summary(host or [], load)
    served = cal.served_lengths(lengths, end - start)
    normal = {f"{w:g}": n for w in served if (n := cal.normal_values(samples, w)) is not None}
    record["normal"] = normal
    record["acceptance"] = cal.acceptance(samples, rate_tps)
    record["ranges"] = {"database_bytes": [min(s[1] for s in states), max(s[1] for s in states)] if states else None,
                        "dead_share": [min(s[2] for s in states), max(s[2] for s in states)] if states else None}
    other = [float(x["other_pct"]) for x in load if x.get("other_pct") is not None]
    record["background"] = {"per_window": cal.background_per_window(activity, served),
                            "other_load_p95_pct": round(cal.percentile(other, 95.0), 2) if other else None,
                            "activity_samples": len(activity), "load_samples": len(load)}
    record["reasons"] = list(record["acceptance"]["problems"])
    if f"{rec.WINDOW_S:g}" not in normal:
        record["reasons"].append(f"no {rec.WINDOW_S:g} s normal could be derived (the span is too short or has gaps)")
    if record["reasons"]:
        record["status"] = "refused"
    else:
        record["previous"] = {"id": previous.get("id") if previous else None,
                              "drift": cal.drift(normal, previous.get("normal") or {}) if previous else {}}
        flagged = (record["previous"]["drift"] or {}).get("flagged") or []
        record["status"] = "flagged" if flagged else "accepted"
        record["reasons"] = list(flagged)
    path = store.save(record)
    say(summary(record, path))
    return record


def summary(record: Mapping[str, Any], path: Path | None = None) -> str:
    lines = [f"calibration {record['id']}: {str(record['status']).upper()}" + (f"  ({path})" if path else "")]
    for key, n in sorted((record.get("normal") or {}).items(), key=lambda kv: float(kv[0])):
        lines.append(f"  {float(key):>5g} s windows: high-normal p99 {n['high_normal_p99_ms']:.1f} ms, low-normal "
                     f"{n['low_normal_tps']:.0f} TPS (median {n['median_p99_ms']:.1f} ms / {n['median_tps']:.0f} TPS; "
                     f"{n['separate_windows']} separate windows)")
    m = record.get("machine") or {}

    def med(key: str, scale: float = 1.0, unit: str = "%") -> str:
        v = (m.get(key) or {}).get("median")
        return "not measured" if v is None else f"{v / scale:.1f}{unit}"
    if m:
        lines.append(f"  machine (median): CPU busy {med('cpu_busy_pct')}, iowait {med('iowait_pct')}, steal "
                     f"{med('steal_pct')}, database CPU {med('service_cpu_pct')}, other software {med('other_cpu_pct')}; "
                     f"available memory {med('mem_available_kb', 1024 ** 2, ' GiB')}, database memory "
                     f"{med('service_memory_kb', 1024 ** 2, ' GiB')} = processes {med('service_process_kb', 1024 ** 2, ' GiB')}"
                     f" + shared buffers {med('service_shared_kb', 1024 ** 2, ' GiB')} + file cache "
                     f"{med('service_file_cache_kb', 1024 ** 2, ' GiB')} (the kernel gives file cache back when needed)")
    lines += [f"  - {r}" for r in record.get("reasons") or []]
    if record.get("withdrawn"):
        w = record["withdrawn"]
        lines.append(f"  withdrawn by {w.get('by')} (was {w.get('was')}): {w.get('reason')}; never used again")
    if record.get("status") == "flagged":
        lines.append(f"  a person reviews it; to use it: python -m resilience_tests.control.calibrate --env "
                     f"{record.get('env')} --approve {record['id']}")
    return "\n".join(lines)


def _constants() -> dict[str, Any]:
    return {"high_normal_percentile": cal.HIGH_NORMAL_PERCENTILE, "low_normal_percentile": cal.LOW_NORMAL_PERCENTILE,
            "min_separate_windows": cal.MIN_SEPARATE_WINDOWS, "slide_step_s": cal.SLIDE_STEP_S,
            "keep_up_share": cal.KEEP_UP_SHARE, "max_error_share": cal.MAX_ERROR_SHARE,
            "drift_guard": cal.DRIFT_GUARD, "max_age_s": cal.MAX_AGE_S, "data_lower_slack": cal.DATA_LOWER_SLACK,
            "baseline_p99_factor": cal.BASELINE_P99_FACTOR, "baseline_tps_share": cal.BASELINE_TPS_SHARE,
            "vacuum_behind_factor": cal.VACUUM_BEHIND_FACTOR, "vacuum_behind_s": cal.VACUUM_BEHIND_S}


async def with_settings(profile: EnvProfile, node: Node, run_settings: Mapping[str, str], tag: str,
                        body: Callable[[], Any], say: Callable[[str], None] = print) -> Any:
    """Run `body` with these server settings applied the way a scenario applies them: journalled in
    the ledger before anything changes, restored after (or by the kill switch after a crash)."""
    adapter = adapter_for(profile.database.engine, node)
    driver = OsSshServerSettingsDriver(profile)
    driver.use_adapter(adapter)
    plan = await driver.plan(node, run_settings)
    if not plan["changes"]:
        return await body()
    ledger = ledger_for(profile)
    entry = ledger.intent(run_id=tag, env_profile=profile.name, fault_type=SERVER_SETTINGS, driver=driver.driver_name,
                          node=node.name, detail={"section": DEFAULT_DRIVER_SECTION, **driver.prepare(plan, tag)})
    try:
        detail = await driver.inject(node)
        entry = ledger.transition(entry, "applied", apply=detail)
        say(f"settings applied by a {detail.get('applied_by')}: "
            + ", ".join(f"{k} {c['from']} -> {c['to']}" for k, c in sorted(plan["changes"].items())))
        await asyncio.sleep(SETTLE_AFTER_SETTINGS_S)
        return await body()
    finally:
        out = await driver.revert(node, entry.detail)
        ledger.transition(entry, "reverted", by="calibrate", restore=out)
        say("settings restored")


def _running_folder(profile: EnvProfile, node: Node, config_path: str) -> Path | None:
    from resilience_tests.execution.workload.service.config import load_config
    folder = client.running_folder(profile, node)
    if folder is None:
        return None
    if not Path(folder).name.startswith(f"workload-{load_config(config_path).id}-"):
        raise SystemExit(f"a different common workload is running on {node.name}: {folder}; stop it or calibrate that one")
    return Path(folder)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", required=True)
    ap.add_argument("--config", help="the common workload settings file to calibrate")
    ap.add_argument("--minutes", type=float, default=DEFAULT_MINUTES, help=f"measured span (default {DEFAULT_MINUTES:g})")
    ap.add_argument("--with-settings-of", metavar="SCENARIO", help="apply this scenario's speed-affecting settings")
    ap.add_argument("--list", action="store_true", help="the stored calibrations")
    ap.add_argument("--approve", metavar="RECORD_ID", help="approve a flagged calibration after reviewing it")
    ap.add_argument("--withdraw", metavar="RECORD_ID", help="take a calibration found wrong out of use (kept as evidence)")
    ap.add_argument("--reason", help="why (required with --withdraw)")
    args = ap.parse_args(argv)
    profile = load_profile(args.env)
    node = profile.nodes[0]
    store = cal.CalibrationStore(profile.driver_host.run_dir)
    if args.list:
        for r in store.records():
            n = (r.get("normal") or {}).get(f"{rec.WINDOW_S:g}") or {}
            print(f"{r['id']:<60} {r.get('status'):<9} {(r.get('workload') or {}).get('file')}  "
                  f"60 s: p99 {n.get('high_normal_p99_ms')} ms, {n.get('low_normal_tps')} TPS")
        return 0
    if args.approve:
        r = store.approve(args.approve, by=getpass.getuser())
        print(summary(r))
        return 0
    if args.withdraw:
        if not args.reason:
            ap.error("--reason is required with --withdraw")
        r = store.withdraw(args.withdraw, by=getpass.getuser(), reason=args.reason)
        print(summary(r))
        return 0
    if not args.config:
        ap.error("--config is required to calibrate")
    run_settings: dict[str, str] = {}
    if args.with_settings_of:
        scenario = load_catalog().scenarios[args.with_settings_of]
        # the same settings a run of it applies, those derived from the environment included
        run_settings = cal.run_settings_of(run_server_settings(scenario, adapter_for(profile.database.engine, node)))
        if not run_settings:
            print(f"{args.with_settings_of} sets only logging-only settings: the normal calibration applies")
            return 0
    folder = _running_folder(profile, node, args.config)
    started_here = folder is None
    if started_here:
        folder = client.start(args.env, args.config, node=node.name)
        print(f"common workload started: {folder}; waiting until it runs past its warm-up")
    try:
        client.wait_until_running(folder, START_WAIT_S)

        async def body() -> dict[str, Any]:
            return await calibrate(profile, node, folder, args.config, args.minutes, lengths=baseline_lengths(),
                                   run_settings=run_settings, store=store)
        if run_settings:
            record = asyncio.run(with_settings(profile, node, run_settings, f"calibrate-{int(time.time())}", body))
        else:
            record = asyncio.run(body())
    except (client.ServiceFailed, OSError) as exc:
        print(f"calibration could not run: {exc}", file=sys.stderr)
        return 3
    finally:
        if started_here:
            print("stopping the common workload (its end checks may take minutes)")
            client.stop(folder, by="calibrate")
    return EXIT.get(record["status"], 1)


if __name__ == "__main__":
    sys.exit(main())
