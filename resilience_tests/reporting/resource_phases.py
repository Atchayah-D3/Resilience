"""CPU and memory for each phase of a run: the whole target machine, and (with --proc) each process.

The phases come from the run's own moments (events.jsonl, results.json). For a lock pile-up:

    baseline                    the 2-minute baseline
    <blocker> alone             T0 -> ALTER TABLE issued (the long read / vacuum holds the table)
    ALTER TABLE waiting         ALTER TABLE issued -> ended (the freeze; for a rewrite: the rewrite)
    <blocker> after the ALTER   ALTER TABLE ended -> the blocker ended (3a, 3d)
    recovery                    the end of the fault -> the end of the recovery watch

Any other fault: baseline, fault (T0 -> hold end), recovery.

Machine figures come from the run's own once-a-second vmstat samples of the target (CPU busy =
user + system, iowait, free + buffers + page cache, swap used) and the workload driver's CPU on the
harness host. Process figures come from a proc_sampler file recorded alongside the run: CPU as a
share of one core (from the CPU time used between samples) and memory as RssAnon (the process's
own private memory) and VmRSS (all it has in RAM, including shared buffers it has touched).

    python -m resilience_tests.reporting.resource_phases <run_dir> [--proc ~/resilience-runs/proc-*.jsonl]

Evidence only, never part of a verdict.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys

from resilience_tests.reporting.tps_timeline import BLOCKER_LABEL, load_run

GROUPS = {"resilience-lock-reader": "long read", "resilience-lock-ddl": "ALTER TABLE",
          "resilience-workload": "workload backends (sum)"}
TYPE_GROUPS = {"checkpointer": "checkpointer", "walwriter": "WAL writer", "background writer": "background writer",
               "autovacuum worker": "autovacuum workers (sum)"}
GROUP_ORDER = ["long read", "ALTER TABLE", "workload backends (sum)", "checkpointer", "WAL writer",
               "background writer", "autovacuum workers (sum)"]


def windows(run: dict) -> list[tuple[str, float, float]]:
    """(name, start, end) in seconds after T0, in time order; empty stretches are left out."""
    out = []
    if run["baseline_start"] is not None:
        out.append(("baseline", run["baseline_start"], run["baseline_start"] + run["baseline_s"]))
    lk = run["lock"]
    if lk and lk["ddl_issued"] is not None:
        issued = lk["ddl_issued"]
        ended = lk["ddl_ended"] if lk["ddl_ended"] is not None else run["hold_end"]
        who = BLOCKER_LABEL.get(lk["blocker"])
        if who:
            released = lk["blocker_released"] if lk["blocker_released"] is not None else run["hold_end"]
            out.append((f"{who} alone", 0.0, issued))
            out.append(("ALTER TABLE waiting", issued, ended))
            if released is not None and released > ended:
                out.append((f"{who} after the ALTER", ended, released))
            last = max(ended, released or ended)
        else:
            out.append(("ALTER TABLE running", issued, ended))
            last = ended
    else:
        last = run["hold_end"] if run["hold_end"] is not None else 0.0
        out.append(("fault", 0.0, last))
    if run["recovery_end"] is not None:
        out.append(("recovery", last, run["recovery_end"]))
    return [w for w in out if w[2] > w[1]]


def machine(run_dir: str, t0: float, wins: list[tuple[str, float, float]]) -> list[dict]:
    """The target machine (vmstat samples) and the workload driver's CPU, per window."""
    host, driver = [], []
    for line in open(os.path.join(run_dir, "events.jsonl")):
        e = json.loads(line)
        if e["kind"] == "sample" and e.get("source") == "host_stats":
            host.append((e["t_wall"] - t0, e["data"]))
        elif e["kind"] == "driver_load":
            driver.append((e["t_wall"] - t0, sum((e["data"].get("cpu_share") or [])) * 100))
    rows = []
    for name, a, b in wins:
        hs = [d for t, d in host if a <= t < b]
        dr = [v for t, v in driver if a <= t < b]
        row = {"window": name, "seconds": round(b - a, 1), "samples": len(hs)}
        if hs:
            busy = [d["us"] + d["sy"] for d in hs]
            row.update(cpu_busy_mean=statistics.mean(busy), cpu_busy_max=max(busy),
                       iowait_mean=statistics.mean(d["wa"] for d in hs),
                       free_cache_min_mib=min(d["free"] + d["buff"] + d["cache"] for d in hs) / 1024,
                       swap_used_max_mib=max(d["swpd"] for d in hs) / 1024)
        if dr:
            row["driver_cpu_mean"] = statistics.mean(dr)
        rows.append(row)
    return rows


def group_of(p: dict) -> str | None:
    return GROUPS.get(p.get("app")) or TYPE_GROUPS.get(p.get("type"))


def processes(proc_file: str, t0: float, wins: list[tuple[str, float, float]]) -> list[dict]:
    """Per window and process group: CPU (% of one core, mean and max) and memory (MiB, max)."""
    tick, samples = 100, []
    for line in open(proc_file):
        r = json.loads(line)
        if r.get("kind") == "start":
            tick = r.get("clk_tck") or 100
        elif r.get("kind") == "sample":
            samples.append((r["t"] - t0, r["procs"]))
    # CPU between consecutive samples, per group: the ticks a pid used / elapsed time
    cpu: list[tuple[float, str, float]] = []           # (middle of the interval, group, % of a core)
    for (ta, pa), (tb, pb) in zip(samples, samples[1:]):
        dt = tb - ta
        if dt <= 0:
            continue
        per: dict[str, float] = {}
        for pid, p in pb.items():
            g = group_of(p)
            if g and pid in pa and pa[pid].get("app") == p.get("app"):
                per[g] = per.get(g, 0.0) + max(0, p["ticks"] - pa[pid]["ticks"]) / tick / dt * 100
        for g, v in per.items():
            cpu.append(((ta + tb) / 2, g, v))
    mem: list[tuple[float, str, float, float]] = []    # (time, group, RssAnon MiB, VmRSS MiB) summed per sample
    for t, procs in samples:
        per2: dict[str, list[float]] = {}
        for p in procs.values():
            g = group_of(p)
            if g:
                acc = per2.setdefault(g, [0.0, 0.0])
                acc[0] += p.get("RssAnon", 0) / 1024
                acc[1] += p.get("VmRSS", 0) / 1024
        for g, (anon, rss) in per2.items():
            mem.append((t, g, anon, rss))
    rows = []
    for name, a, b in wins:
        for g in GROUP_ORDER:
            c = [v for t, gg, v in cpu if gg == g and a <= t < b]
            m = [(anon, rss) for t, gg, anon, rss in mem if gg == g and a <= t < b]
            if not c and not m:
                continue
            rows.append({"window": name, "group": g,
                         "cpu_mean": statistics.mean(c) if c else None, "cpu_max": max(c) if c else None,
                         "anon_max_mib": max(x[0] for x in m) if m else None,
                         "rss_max_mib": max(x[1] for x in m) if m else None})
    return rows


def _f(v, fmt):
    return "-" if v is None else format(v, fmt)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("run_dir")
    ap.add_argument("--proc", help="a proc_sampler file recorded while the run went on")
    ap.add_argument("--json", help="also write the figures to this JSON file")
    a = ap.parse_args(argv)
    run = load_run(a.run_dir)
    wins = windows(run)
    m = machine(a.run_dir, run["t0_wall"], wins)
    print(f"{run['scenario']}  {run['run_id']}  {run['status'].upper()}")
    print("\nTarget machine (vmstat, once a second) and the workload driver's CPU (harness host)")
    print(f"{'phase':33s} {'secs':>6s} {'CPU busy % mean/max':>20s} {'iowait %':>9s} "
          f"{'free+cache MiB min':>19s} {'swap MiB':>9s} {'driver CPU %':>13s}")
    for r in m:
        print(f"{r['window']:33s} {r['seconds']:6.1f} "
              f"{_f(r.get('cpu_busy_mean'), '.1f'):>13s} / {_f(r.get('cpu_busy_max'), '.0f'):>4s} "
              f"{_f(r.get('iowait_mean'), '.1f'):>9s} {_f(r.get('free_cache_min_mib'), ',.0f'):>19s} "
              f"{_f(r.get('swap_used_max_mib'), ',.0f'):>9s} {_f(r.get('driver_cpu_mean'), '.0f'):>13s}")
    p = []
    if a.proc:
        p = processes(a.proc, run["t0_wall"], wins)
        print("\nProcesses on the target (proc_sampler): CPU as % of one core; memory in MiB "
              "(own = RssAnon, private; in RAM = VmRSS, includes shared buffers it touched)")
        print(f"{'phase':33s} {'process':26s} {'CPU % mean':>10s} {'CPU % max':>9s} {'own MiB max':>11s} {'in RAM MiB max':>15s}")
        for r in p:
            print(f"{r['window']:33s} {r['group']:26s} {_f(r['cpu_mean'], '.2f'):>10s} {_f(r['cpu_max'], '.1f'):>9s} "
                  f"{_f(r['anon_max_mib'], ',.1f'):>11s} {_f(r['rss_max_mib'], ',.1f'):>15s}")
    else:
        print("\n(no --proc file: per-process CPU and memory need proc_sampler running during the run)")
    if a.json:
        json.dump({"run_id": run["run_id"], "windows": wins, "machine": m, "processes": p}, open(a.json, "w"), indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
