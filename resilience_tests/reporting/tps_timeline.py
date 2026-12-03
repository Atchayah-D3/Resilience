"""A run's workload TPS over time, one line whose style shows what the fault was doing.

Built only from the run's own evidence, and the key moments from ``events.jsonl`` and
``results.json``. The line joins each value at the middle of the time it counts, so a drop
starts sloping up to half a step before its moment; ``--steps`` draws each value flat over
exactly the time it counts instead.

    default    the workload's once-a-second samples in ``events.jsonl`` (every transaction type);
               a second that contains a moment shows that second's average
    --step S   the commit acknowledgements in the marker journals ``acked.*.jrnl`` counted in
               steps of S seconds (e.g. 0.1 for a zoom: a drop lands on its moment). The journals
               hold write transactions only, so the line and its baseline are both write TPS.

For a lock pile-up (Scenario 3) the line is

    solid   no fault
    dotted  the blocker alone holds the table (long transaction, or anti-wraparound vacuum)
    dashed  the schema change is waiting for, or holding, the table's lock

and the moments are marked: blocker starts (T0), schema change issued, schema change ends (T1),
blocker ends (hold end). Any other fault: dashed from T0 to the hold end.

Checkpoints: every checkpoint the server logged (``checkpoint starting`` -> ``checkpoint complete``,
from the server log lines in ``events.jsonl``) is a grey bar along the bottom, and each dip below
90% of the baseline outside the fault's own stretch is labelled "checkpoint" when it happened while
one was running. A dip that is not during a checkpoint is not labelled.

    python -m resilience_tests.reporting.tps_timeline <run_dir> [-o out.png] [--from -60] [--to 120] [--step 0.5] [--steps]

Needs matplotlib (``.venv/bin/pip install matplotlib``); writes ``<run_dir>/tps_timeline.png``
by default. Context only -- never part of a verdict.
"""
from __future__ import annotations

import argparse
import calendar
import glob
import json
import os
import re
import statistics
import sys

SOLID, DOTTED, DASHED = "-", ":", "--"
# marker colours: grey for the run's phases, red for the fault's moments
MARK_COLOUR = {"phase": "#9aa5b8", "blocker": "#c0392b", "ddl": "#c0392b", "fault": "#c0392b"}
DDL_SHADE = "#fbe3cf"                          # the stretch the schema change waits for the lock
CHECKPOINT_BAR = "#b8c2d3"
DIP_BELOW = 0.90                               # a dip: below 90% of the baseline
SERVER_TS = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?)")
BLOCKER_LABEL = {"long_read": "long transaction", "anti_wraparound_autovacuum": "anti-wraparound vacuum"}


def load_run(run_dir: str, journals: bool = False) -> dict:
    """Read the commit times and the key moments of a run; times are seconds after T0."""
    events = [json.loads(line) for line in open(os.path.join(run_dir, "events.jsonl"))]
    offset = statistics.median(e["t_wall"] - e["t_mono_ns"] / 1e9 for e in events if "t_mono_ns" in e)
    wall = lambda mono_ns: None if mono_ns is None else mono_ns / 1e9 + offset
    first = lambda kind: next((e for e in events if e["kind"] == kind), None)
    phase_start = {e["data"]["phase"]: e["t_wall"] for e in events if e["kind"] == "phase_start"}
    t0_ev = first("t0")
    if t0_ev is None:
        raise SystemExit(f"{run_dir}: no t0 event -- the fault was not injected")
    t0 = t0_ev["t_wall"]
    hold_end = (first("hold_end") or {}).get("t_wall")
    results = json.load(open(os.path.join(run_dir, "results.json")))
    facts = results.get("facts") or {}
    st = facts.get("lock_pileup_state") or {}

    # the workload's own samples, one per second, stamped at the end of the second they count:
    # (start, end, TPS) after T0
    series = sorted((e["t_wall"] - t0 - e["data"].get("interval_s", 1.0), e["t_wall"] - t0, e["data"]["tps"])
                    for e in events if e["kind"] == "sample" and e.get("source") == "workload"
                    and isinstance((e.get("data") or {}).get("tps"), (int, float)))
    acks = []
    if journals or not series:
        for path in sorted(glob.glob(os.path.join(run_dir, "acked.*.jrnl"))):
            for line in open(path):
                try:
                    acks.append(json.loads(line)["t_ack"] - t0)
                except (ValueError, KeyError):
                    continue                   # a torn last line of a journal
    rel = lambda w: None if w is None else w - t0
    run_checkpoints = [(rel(a), rel(b)) for a, b in checkpoints(events)]
    run = {
        "run_id": results.get("run_id") or os.path.basename(os.path.normpath(run_dir)),
        "scenario": (results.get("scenario") or {}).get("id", ""),
        "name": (results.get("scenario") or {}).get("name", ""),
        "status": results.get("status", ""),
        "t0_wall": t0,
        "series": series,
        "acks": acks,
        "baseline_start": rel(phase_start.get("baseline")),
        "recovery_end": rel(phase_start.get("validate")),
        "hold_end": rel(hold_end),
        "baseline_tps": (results.get("baseline") or {}).get("tps"),
        "baseline_s": (results.get("baseline") or {}).get("duration_s") or 120.0,
        "slo_reached_s": ((facts.get("hold") or {}).get("slo_reached_s")
                          or next((p["detail"].get("slo_reached_s") for p in results.get("phases", [])
                                   if p["phase"] == "recovery" and p.get("detail")), None)),
        "lock": None,
        "checkpoints": run_checkpoints,
    }
    if st:
        blocker = st.get("blocker") or "none"
        run["lock"] = {
            "blocker": blocker,
            "ddl": st.get("ddl"),
            "ddl_outcome": st.get("ddl_outcome"),
            "blocker_start": 0.0 if blocker != "none" else None,
            "ddl_issued": rel(wall(st.get("ddl_issued_mono_ns"))),
            "ddl_ended": rel(wall(st.get("ddl_ended_mono_ns"))),
            "blocker_released": (rel(wall(st.get("blocker_released_mono_ns"))) if blocker != "none" else None),
        }
    return run


def checkpoints(events: list[dict]) -> list[tuple[float, float]]:
    """Each checkpoint the server logged, as (start, end) wall times.

    The time is the server log line's own timestamp, put on the driver host's clock by the median
    difference between the lines' timestamps and when the harness read them (time zone and the
    reading delay, so a line read late is still placed where the server wrote it)."""
    lines = []
    for e in events:
        if e["kind"] != "log_line":
            continue
        text = (e.get("data") or {}).get("line", "")
        if "checkpoint starting" not in text and "checkpoint complete" not in text:
            continue
        m = SERVER_TS.match(text)
        stamp = calendar.timegm(time_struct(m.group(1))) + frac(m.group(1)) if m else None
        lines.append((e["t_wall"], stamp, "starting" in text))
    stamped = [w - s for w, s, _ in lines if s is not None]
    shift = statistics.median(stamped) if stamped else 0.0
    out, start = [], None
    for w, s, starting in lines:
        t = s + shift if s is not None else w
        if starting:
            start = t
        elif start is not None:
            out.append((start, t))
            start = None
    return out


def time_struct(stamp: str):
    import time
    return time.strptime(stamp.split(".")[0], "%Y-%m-%d %H:%M:%S")


def frac(stamp: str) -> float:
    return float("0." + stamp.split(".")[1]) if "." in stamp else 0.0


def fault_stretch(run: dict) -> tuple[float, float]:
    """The fault's own effect, where a dip is the fault and not background (with 1 s either side)."""
    lk = run["lock"]
    if lk and lk["ddl_issued"] is not None:
        return lk["ddl_issued"] - 1.0, (lk["ddl_ended"] if lk["ddl_ended"] is not None else lk["ddl_issued"]) + 1.0
    return 0.0 - 1.0, (run["hold_end"] if run["hold_end"] is not None else 0.0) + 1.0


def checkpoint_dips(run: dict, bins: list[tuple[float, float, float]], baseline: float) -> list[tuple[float, float]]:
    """The lowest point of each dip below DIP_BELOW x baseline that happened during a checkpoint."""
    lo, hi = fault_stretch(run)
    out, group = [], []
    for a, b, v in bins + [(float("inf"), float("inf"), float("inf"))]:
        mid = (a + b) / 2
        if v < DIP_BELOW * baseline and not (lo <= mid <= hi):
            group.append((a, b, v))
            continue
        if group:                              # one dip: consecutive low values
            a0, b0, v0 = min(group, key=lambda g: g[2])
            if any(s <= b0 and a0 <= e for s, e in run["checkpoints"]):
                out.append(((a0 + b0) / 2, v0))
            group = []
    return out


def binned(acks: list[float], start: float, end: float, step: float) -> list[tuple[float, float, float]]:
    """Commits in each step [k*step, (k+1)*step) from start to end, as (start, end, per second)."""
    lo, hi = int(start // step), int(end // step)
    counts = [0] * (hi - lo)
    for a in acks:
        i = int(a // step) - lo
        if 0 <= i < len(counts):
            counts[i] += 1
    return [((lo + i) * step, (lo + i + 1) * step, n / step) for i, n in enumerate(counts)]


def style_at(run: dict, t: float) -> str:
    """The line style for the second starting at t."""
    lk = run["lock"]
    if lk is None:
        end = run["hold_end"] if run["hold_end"] is not None else 0.0
        return DASHED if 0.0 <= t < end else SOLID
    ddl_on = lk["ddl_issued"] is not None and lk["ddl_issued"] <= t < (lk["ddl_ended"] or float("inf"))
    blocker_end = lk["blocker_released"] if lk["blocker_released"] is not None else run["hold_end"]
    blocker_on = lk["blocker_start"] is not None and 0.0 <= t < (blocker_end or 0.0)
    return DASHED if ddl_on else (DOTTED if blocker_on else SOLID)


def moments(run: dict) -> list[tuple[float, str, str]]:
    """The key moments to mark, in time order: (seconds after T0, label, kind of MARK_COLOUR)."""
    out = []
    if run["baseline_start"] is not None:
        out.append((run["baseline_start"], "baseline starts", "phase"))
    lk = run["lock"]
    if lk is None:
        out.append((0.0, "fault injected (T0)", "fault"))
        if run["hold_end"] is not None:
            out.append((run["hold_end"], "fault ends (T1)", "fault"))
    else:
        who = BLOCKER_LABEL.get(lk["blocker"])
        if who:
            out.append((0.0, f"{who} opens (T0)", "blocker"))
        if lk["ddl_issued"] is not None:
            out.append((lk["ddl_issued"], "ALTER TABLE issued" + ("" if who else " (T0)"), "ddl"))
        if lk["ddl_ended"] is not None:
            how = {"lock_timeout": "gives up: lock timeout", "completed": "completes",
                   "cancelled": "cancelled"}.get(lk["ddl_outcome"], str(lk["ddl_outcome"]))
            out.append((lk["ddl_ended"], f"ALTER TABLE {how} (T1)", "ddl"))
        if who and lk["blocker_released"] is not None:
            out.append((lk["blocker_released"], f"{who} ends (hold end)", "blocker"))
    if run["recovery_end"] is not None:
        out.append((run["recovery_end"], "recovery watch ends", "phase"))
    return sorted(out)


def plot(run: dict, out: str, t_from: float | None = None, t_to: float | None = None,
         step: float | None = None, steps: bool = False) -> str:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D
        from matplotlib.patches import Patch
    except ImportError:
        sys.exit("matplotlib is needed: .venv/bin/pip install matplotlib")

    start = t_from if t_from is not None else (run["baseline_start"] or -120.0)
    end = t_to if t_to is not None else (run["recovery_end"] or ((run["hold_end"] or 0) + 60))
    baseline = run["baseline_tps"]
    if step or not run["series"]:              # the commit journals: write transactions only
        step = step or 1.0
        bins = binned(run["acks"], start, end, step)
        b0 = run["baseline_start"]
        if b0 is not None:                     # the same count over the baseline phase
            baseline = sum(1 for a in run["acks"] if b0 <= a < b0 + run["baseline_s"]) / run["baseline_s"]
        what = (f"write transactions per second (commit journals, every {step:g} s)", "write TPS")
    else:
        bins = [b for b in run["series"] if start <= b[0] and b[1] <= end]
        what = ("workload TPS (per second)", "TPS")
    ys = [b[2] for b in bins]

    fig, ax = plt.subplots(figsize=(13, 7.0), dpi=130)
    colour = "#1f5fbf"
    lk = run["lock"]
    if lk and lk["ddl_issued"] is not None:      # light shade: the schema change in the lock queue
        ax.axvspan(max(lk["ddl_issued"], start), min(lk["ddl_ended"] if lk["ddl_ended"] is not None else end, end),
                   color=DDL_SHADE, alpha=0.8, zorder=0, lw=0)
    styles = [style_at(run, (a + b) / 2) for a, b, _ in bins]   # each step's style: its middle
    i = 0
    while i < len(bins):                       # one line, drawn in runs of the same style
        j = i
        while j + 1 < len(bins) and styles[j + 1] == styles[i]:
            j += 1
        seg_x, seg_y = [], []
        if steps:
            if i > 0:                          # the step down/up into this run, in this run's style
                seg_x.append(bins[i][0]); seg_y.append(bins[i - 1][2])
            for a, b, v in bins[i:j + 1]:      # flat over exactly the time each value counts
                seg_x += [a, b]; seg_y += [v, v]
        else:
            for a, b, v in bins[max(i - 1, 0):j + 1]:   # joined at each value's middle, from the previous one
                seg_x.append((a + b) / 2); seg_y.append(v)
        ax.plot(seg_x, seg_y, linestyle=styles[i], color=colour,
                linewidth=2.0 if styles[i] == SOLID else 2.3, zorder=3)
        i = j + 1

    top = max(ys + [baseline or 0]) * 1.45
    ax.set_ylim(0, top)
    ax.set_xlim(start, end)
    for a, b in run["checkpoints"]:            # each checkpoint, along the bottom
        if b >= start and a <= end:
            ax.axvspan(max(a, start), min(b, end), ymin=0, ymax=0.018, color=CHECKPOINT_BAR, lw=0, zorder=2)
    dips = checkpoint_dips(run, bins, baseline) if baseline else []
    for x, v in dips:
        ax.annotate("checkpoint", xy=(x, v), xytext=(0, -4), textcoords="offset points", ha="center", va="top",
                    fontsize=7.5, color="#5d6b82", style="italic", zorder=4)
    if baseline:
        ax.axhline(baseline, color="#9aa5b8", linewidth=0.8)
        ax.text(end, baseline - top * 0.035, f"baseline {baseline:,.0f} {what[1]} ",
                color="#6b778c", fontsize=9, ha="right", va="top",
                bbox=dict(boxstyle="square,pad=0.1", fc="white", ec="none", alpha=0.85))

    marks = [m for m in moments(run) if start <= m[0] <= end]
    levels = [0.97, 0.90, 0.83, 0.76]          # stagger labels that sit close together
    last_x, lvl = None, 0
    for x, label, kind in marks:
        lvl = (lvl + 1) % len(levels) if last_x is not None and x - last_x < (end - start) * 0.12 else 0
        last_x = x
        ax.axvline(x, color=MARK_COLOUR[kind], linewidth=1.0, alpha=0.8, zorder=1)
        ax.annotate(f"{label}\n{x:+.1f} s", xy=(x, top * levels[lvl]), xytext=(4, 0), textcoords="offset points",
                    fontsize=8.5, va="top", ha="left", color="#2c3e50",
                    bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="#d0d7e2", lw=0.6))

    who = BLOCKER_LABEL.get((lk or {}).get("blocker"), "blocker")
    handles = [Line2D([], [], color=colour, linestyle=SOLID, lw=2, label="no fault")]
    if lk is None:
        handles.append(Line2D([], [], color=colour, linestyle=DASHED, lw=2.3, label="fault active"))
    else:
        if lk["blocker"] != "none":
            handles.append(Line2D([], [], color=colour, linestyle=DOTTED, lw=2.3,
                                  label=f"{who} holds the table (others still work)"))
        handles.append(Line2D([], [], color=colour, linestyle=DASHED, lw=2.3,
                              label="ALTER TABLE waiting for / holding the lock"))
        if lk["ddl_issued"] is not None:
            handles.append(Patch(color=DDL_SHADE, label="ALTER TABLE issued -> ended"))
    if run["checkpoints"]:
        handles.append(Patch(color=CHECKPOINT_BAR, label="checkpoint running (server log); "
                                                         "'checkpoint' = a dip during one"))
    ax.legend(handles=handles, loc="upper center", bbox_to_anchor=(0.5, -0.13), ncol=3, fontsize=9,
              frameon=False)              # below the chart: never over the line

    ax.set_xlabel(f"seconds after T0 (T0 = {_clock(run['t0_wall'])} on the driver host)")
    ax.set_ylabel(what[0])
    note = f"back to normal {run['slo_reached_s']:.1f} s after T1" if run.get("slo_reached_s") is not None else ""
    ax.set_title(f"{run['scenario']} -- {run['name']}\n{run['run_id']} · {run['status'].upper()}"
                 + (f" · {note}" if note else ""), fontsize=11, loc="left")
    ax.grid(axis="y", color="#e6eaf0", linewidth=0.7)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    fig.tight_layout()
    fig.savefig(out)
    plt.close(fig)
    return out


def _clock(wall: float) -> str:
    import time
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(wall))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("run_dir")
    ap.add_argument("-o", "--out", help="output image (.png or .svg); default <run_dir>/tps_timeline.png")
    ap.add_argument("--from", dest="t_from", type=float, help="start, seconds after T0 (default: baseline start)")
    ap.add_argument("--to", dest="t_to", type=float, help="end, seconds after T0 (default: end of recovery watch)")
    ap.add_argument("--step", type=float, help="count the commit journals in steps of this many seconds "
                                               "(e.g. 0.1 for a zoom) instead of the workload's 1 s samples")
    ap.add_argument("--steps", action="store_true", help="draw each value flat over the time it counts")
    a = ap.parse_args(argv)
    out = plot(load_run(a.run_dir, journals=bool(a.step)), a.out or os.path.join(a.run_dir, "tps_timeline.png"),
               a.t_from, a.t_to, a.step, a.steps)
    print(out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
