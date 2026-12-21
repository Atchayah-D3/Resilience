"""Calibrated "normal" for the common workload (specs/011-calibrated-normal).

A calibration runs the common workload at its rate with no fault and keeps, from the workload's own
1-second samples (the ones every check reads), what normal looks like for each window length the
checks use:

  high-normal p99   the HIGH_NORMAL_PERCENTILE of the p99s of sliding windows of that length
  low-normal TPS    the LOW_NORMAL_PERCENTILE of their TPS

so a normal checkpoint inside a window is within normal, and one freak window does not set the
bar. A length is served only when the measured span holds MIN_SEPARATE_WINDOWS separate windows of
it. A calibration is stored with a fingerprint of the database state it describes and is used only
while that state still holds (fit()): a static difference (engine, settings, machine, limits,
workload behaviour) is unexpected; age and data growth are expected; a dead-row backlog is its own
case. The checks compare with it in two ways:

  baseline check   p99 <= high-normal and TPS >= low-normal (BASELINE_P99_FACTOR, BASELINE_TPS_SHARE):
                   the baseline must lie inside the edge of normal itself -- high-normal and low-normal
                   already ARE that edge (the 95th / 5th percentile of normal windows), so a second
                   tolerance on top would count it twice. A healthy baseline is outside about 5% of
                   the time; it is then measured once more, so both fail about 0.25% of the time.
  back to normal   (the wait before a baseline, the health check, the verdict) p99 <= 1.5x and
                   TPS >= 80% -- the Framework §6.2 rule (recovered.py, effective_baseline).

This module is engine-agnostic: the database's own figures come through the adapter
(state_fingerprint) and the machine's through the OS probe (service_load).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import time
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from resilience_tests.analysis.rto_decomposer import MAX_SAMPLE_INTERVAL_S
from resilience_tests.execution.workload.histogram import hist_percentile, merge_histograms
from resilience_tests.execution.workload.recovered import P99_FACTOR, TPS_SHARE, WINDOW_S

FORMAT = 1
# --- NEEDS SIGN-OFF: none of these comes from the Framework (docs/normal-calibration-proposal.md v3) ---
HIGH_NORMAL_PERCENTILE = 95.0      # of the windows' p99: rare-but-normal windows in, freak windows out
LOW_NORMAL_PERCENTILE = 5.0        # of the windows' TPS
MIN_SEPARATE_WINDOWS = 10          # a length is served only when the span holds this many separate windows
SLIDE_STEP_S = 10.0                # a new sliding window every this many seconds
KEEP_UP_SHARE = 0.95               # the calibration's TPS over its span, as a share of the configured rate
MAX_ERROR_SHARE = 0.01             # failed transactions (business rollbacks are not errors), as attached.py
DRIFT_GUARD = 0.20                 # a normal value this far from the previous calibration's (either way): flagged
MAX_AGE_S = 14 * 86_400.0          # catches slow drift nobody named; the fingerprint catches the named changes
                                   # (was 7 days; 14 since 21 Dec 2026, the user's decision: a 2-hour calibration
                                   # every week cost a test day, and the fingerprint and drift guard remain)
DATA_LOWER_SLACK = 0.05            # the database may be this much smaller than the smallest size seen
VACUUM_BEHIND_FACTOR = 1.5         # a table this far past its autovacuum trigger, not being vacuumed and ...
VACUUM_BEHIND_S = 600.0            # ... not vacuumed for this long (10 x the default autovacuum_naptime): a backlog
BACKLOG_WAIT_S = 900.0             # before a scenario, a backlog is waited out this long (autovacuum catching up) ...
BACKLOG_POLL_S = 30.0              # ... looking this often; still behind: only that scenario is not run
OTHER_LOAD_FLAG_POINTS = 10.0      # other load this many points above the calibration's 95th percentile: flagged
BASELINE_P99_FACTOR = 1.0          # baseline p99 <= this x high-normal (the edge of normal; no second tolerance)
BASELINE_TPS_SHARE = 1.0           # baseline TPS >= this x low-normal
# Server settings that only change what the server logs: a scenario setting them reuses the normal
# calibration; any other setting is speed-affecting and needs a calibration taken with it.
LOGGING_ONLY_SETTINGS = frozenset({
    "log_lock_waits", "deadlock_timeout", "log_min_duration_statement", "log_checkpoints",
    "log_autovacuum_min_duration", "log_connections", "log_disconnections",
})
# --- Framework §6.2 (sourced): P99_FACTOR 1.5, TPS_SHARE 0.80, WINDOW_S 60 (recovered.py) ---

CALIBRATIONS_DIR = "calibrations"
USABLE = frozenset({"accepted", "approved"})
STATIC_PARTS = ("engine", "settings", "machine", "limits", "workload", "run_settings")
CITATION = "Framework §6.2 multiples (p99 <= 1.5x, TPS >= 80%) applied to the calibrated normal"
BASELINE_RULE = ("inside the calibrated edge of normal: p99 <= high-normal and TPS >= low-normal for the same "
                 "window length (NEEDS SIGN-OFF; measured once more before an abort)")


class NoCalibration(RuntimeError):
    """No usable calibration for this database state; the message says what to run."""


# --- percentiles and windows -----------------------------------------------------------------------

def percentile(values: Sequence[float], q: float) -> float:
    """The q-th percentile (0-100) by linear interpolation between closest ranks."""
    if not values:
        raise ValueError("no values")
    ordered = sorted(values)
    pos = (len(ordered) - 1) * q / 100.0
    lo, hi = math.floor(pos), math.ceil(pos)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def measured(samples: Iterable[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """The measured 1-second samples (after the warm-up), in time order."""
    return sorted((s for s in samples if s.get("part", "measured") == "measured"), key=lambda s: float(s["t_wall"]))


def span_of(samples: Sequence[Mapping[str, Any]]) -> tuple[float, float]:
    first, last = samples[0], samples[-1]
    return float(first["t_wall"]) - float(first.get("interval_s") or 0.0), float(last["t_wall"])


def _chunks(samples: Sequence[Mapping[str, Any]], start: float, step_s: float) -> list[dict[str, Any]]:
    """The samples summed per step (commits, seconds, merged histogram), so a window of any whole
    number of steps is a merge of its chunks."""
    out: dict[int, dict[str, Any]] = {}
    for s in samples:
        i = int((float(s["t_wall"]) - start - 1e-9) // step_s)
        c = out.setdefault(i, {"commits": 0, "seconds": 0.0, "hists": []})
        c["commits"] += int(s.get("commits", 0))
        c["seconds"] += float(s.get("interval_s") or 0.0)
        c["hists"].append(s.get("latency_hist"))
    n = max(out) + 1 if out else 0
    return [{"commits": out[i]["commits"], "seconds": out[i]["seconds"], "hist": merge_histograms(out[i]["hists"])}
            if i in out else {"commits": 0, "seconds": 0.0, "hist": {}} for i in range(n)]


def normal_values(samples: Sequence[Mapping[str, Any]], window_s: float,
                  step_s: float = SLIDE_STEP_S) -> dict[str, Any] | None:
    """Normal for one window length, or None when the span cannot serve it (fewer than
    MIN_SEPARATE_WINDOWS separate windows, or no complete window)."""
    samples = measured(samples)
    if not samples:
        return None
    start, end = span_of(samples)
    separate = int((end - start + 1e-9) // window_s)
    if separate < MIN_SEPARATE_WINDOWS:
        return None
    per = max(1, round(window_s / step_s))
    chunks = _chunks(samples, start, step_s)
    p99s: list[float] = []
    tpss: list[float] = []
    for i in range(0, len(chunks) - per + 1):
        part = chunks[i:i + per]
        seconds = sum(c["seconds"] for c in part)
        if seconds < window_s - MAX_SAMPLE_INTERVAL_S:
            continue                                    # a gap: not a whole window of samples
        p99 = hist_percentile(merge_histograms(c["hist"] for c in part), 0.99)
        if p99 is None:
            continue
        p99s.append(float(p99))
        tpss.append(sum(c["commits"] for c in part) / seconds)
    if not p99s:
        return None
    return {"window_s": window_s, "separate_windows": separate, "sliding_windows": len(p99s),
            "high_normal_p99_ms": round(percentile(p99s, HIGH_NORMAL_PERCENTILE), 3),
            "low_normal_tps": round(percentile(tpss, LOW_NORMAL_PERCENTILE), 3),
            "median_p99_ms": round(percentile(p99s, 50.0), 3), "median_tps": round(percentile(tpss, 50.0), 3)}


def served_lengths(baseline_lengths: Iterable[float], span_s: float) -> list[float]:
    """The Framework window (60 s) and every baseline length, kept when the span holds enough
    separate windows of it."""
    return sorted(w for w in {WINDOW_S, *(float(x) for x in baseline_lengths)}
                  if w > 0 and span_s // w >= MIN_SEPARATE_WINDOWS)


# --- acceptance and drift -------------------------------------------------------------------------

def acceptance(samples: Sequence[Mapping[str, Any]], rate_tps: float | None) -> dict[str, Any]:
    """Whether the span is a trustworthy normal: the workload kept its rate, failed nothing beyond
    MAX_ERROR_SHARE, committed every second, and left no sample gap."""
    samples = measured(samples)
    problems: list[str] = []
    if not samples:
        return {"problems": ["no measured samples in the span"], "kept_up_share": None}
    seconds = sum(float(s.get("interval_s") or 0.0) for s in samples)
    commits = sum(int(s.get("commits", 0)) for s in samples)
    errors = sum(int(s.get("errors", 0)) for s in samples)
    tps = commits / seconds if seconds else 0.0
    kept = (tps / float(rate_tps)) if rate_tps else None
    if kept is None:
        problems.append("the workload's configured rate is unknown, so keeping up cannot be judged")
    elif kept < KEEP_UP_SHARE:
        problems.append(f"the workload delivered {tps:.0f} TPS, {kept:.1%} of its rate {float(rate_tps):g} "
                        f"(at least {KEEP_UP_SHARE:.0%} needed)")
    error_share = errors / max(1, commits + errors)
    if error_share > MAX_ERROR_SHARE:
        problems.append(f"{errors} failed transactions, {error_share:.2%} (at most {MAX_ERROR_SHARE:.0%})")
    dead = sum(1 for s in samples if int(s.get("commits", 0)) == 0)
    if dead:
        problems.append(f"{dead} seconds without a commit")
    gaps = [float(s.get("interval_s") or 0.0) for s in samples]
    gaps += [float(b["t_wall"]) - float(a["t_wall"]) for a, b in zip(samples, samples[1:])]
    longest = max(gaps) if gaps else 0.0
    if longest > MAX_SAMPLE_INTERVAL_S:
        problems.append(f"a {longest:.1f} s gap in the samples")
    return {"kept_up_share": None if kept is None else round(kept, 4), "tps": round(tps, 3),
            "error_share": round(error_share, 5), "seconds_without_commit": dead,
            "longest_gap_s": round(longest, 3), "seconds": round(seconds, 1), "problems": problems}


def drift(new: Mapping[str, Mapping[str, Any]], previous: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Per window length served by both: new / previous for high-normal p99 and low-normal TPS;
    `flagged` when any moved more than DRIFT_GUARD either way."""
    out: dict[str, Any] = {"per_window": {}, "flagged": []}
    for key in sorted(set(new) & set(previous), key=float):
        n, p = new[key], previous[key]
        ratios = {"p99": n["high_normal_p99_ms"] / p["high_normal_p99_ms"] if p["high_normal_p99_ms"] else None,
                  "tps": n["low_normal_tps"] / p["low_normal_tps"] if p["low_normal_tps"] else None}
        out["per_window"][key] = {k: (None if v is None else round(v, 4)) for k, v in ratios.items()}
        for what, r in ratios.items():
            if r is not None and abs(r - 1.0) > DRIFT_GUARD:
                out["flagged"].append(f"{what} for {float(key):g} s windows moved {r - 1.0:+.0%} from the previous "
                                      f"calibration (guard {DRIFT_GUARD:.0%})")
    return out


# --- background events and other load --------------------------------------------------------------

def background_per_window(activity: Sequence[Mapping[str, Any]], lengths: Iterable[float]) -> dict[str, Any]:
    """From db_activity snapshots ({"t_wall", "checkpoints": {"timed", "requested"}, "autovacuum_workers"}):
    for each length, the most checkpoints that completed inside any window of it and the most
    autovacuum workers seen at once."""
    snaps = sorted((a for a in activity if a.get("checkpoints") is not None), key=lambda a: float(a["t_wall"]))
    workers = max((int(a.get("autovacuum_workers") or 0) for a in activity), default=0)
    out: dict[str, Any] = {}
    for w in lengths:
        most = 0
        j = 0
        for i, a in enumerate(snaps):
            while j < len(snaps) and float(snaps[j]["t_wall"]) - float(a["t_wall"]) <= w:
                j += 1
            most = max(most, _checkpoints(snaps[j - 1]) - _checkpoints(a))
        out[_key(w)] = {"max_checkpoints": most, "max_autovacuum_workers": workers}
    return out


def _checkpoints(snap: Mapping[str, Any]) -> int:
    c = snap.get("checkpoints") or {}
    return int(c.get("timed") or 0) + int(c.get("requested") or 0)


def window_background(activity: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The same figures for one window (a baseline): checkpoints completed in it, most workers."""
    snaps = sorted((a for a in activity if a.get("checkpoints") is not None), key=lambda a: float(a["t_wall"]))
    return {"checkpoints": (_checkpoints(snaps[-1]) - _checkpoints(snaps[0])) if len(snaps) >= 2 else None,
            "autovacuum_workers": max((int(a.get("autovacuum_workers") or 0) for a in activity), default=None)}


def background_flags(record: Mapping[str, Any], window_s: float, seen: Mapping[str, Any],
                     other_load_p95: float | None) -> list[str]:
    """What a window shows that the calibration never saw; flagged, never refused (record and flag
    first: the refusal threshold comes later, from data)."""
    flags: list[str] = []
    cal = (record.get("background") or {}).get("per_window", {}).get(_key(window_s)) or {}
    if seen.get("checkpoints") is not None and cal.get("max_checkpoints") is not None \
            and seen["checkpoints"] > cal["max_checkpoints"]:
        flags.append(f"{seen['checkpoints']} checkpoints in the window, more than the calibration ever saw in one "
                     f"({cal['max_checkpoints']})")
    if seen.get("autovacuum_workers") is not None and cal.get("max_autovacuum_workers") is not None \
            and seen["autovacuum_workers"] > cal["max_autovacuum_workers"]:
        flags.append(f"{seen['autovacuum_workers']} autovacuum workers at once, more than the calibration saw "
                     f"({cal['max_autovacuum_workers']})")
    cal_other = (record.get("background") or {}).get("other_load_p95_pct")
    if other_load_p95 is not None and cal_other is not None and other_load_p95 > cal_other + OTHER_LOAD_FLAG_POINTS:
        flags.append(f"other software used {other_load_p95:.1f}% of the machine's CPU (95th percentile), "
                     f"{OTHER_LOAD_FLAG_POINTS:g}+ points above the calibration's {cal_other:.1f}%")
    return flags


# --- the machine during the span (recorded, never judged) --------------------------------------------

def _summary(values: Sequence[float], low: bool = False) -> dict[str, float] | None:
    """median and 95th percentile (and max); for a figure where low is what matters (available
    memory), the 5th percentile and the minimum as well. None when nothing was read (never 0)."""
    if not values:
        return None
    out = {"median": round(percentile(values, 50.0), 2), "p95": round(percentile(values, 95.0), 2),
           "max": round(max(values), 2)}
    if low:
        out.update(p5=round(percentile(values, 5.0), 2), min=round(min(values), 2))
    return out


def machine_summary(host: Sequence[Mapping[str, Any]], load: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The target machine while normal was measured: from vmstat once a second (host_stats: CPU by
    kind in %, run queue, swap in/out in KiB/s) and from the service-load probe every few seconds
    (the database service's own CPU and memory, the other software's CPU, available memory). What
    "near normal" means for CPU and memory -- recorded for the reports and later checks, never
    a reason to accept or refuse a calibration."""
    def col(rows: Sequence[Mapping[str, Any]], key: str) -> list[float]:
        return [float(r[key]) for r in rows if r.get(key) is not None]
    busy = [float(r["us"]) + float(r["sy"]) for r in host if r.get("us") is not None and r.get("sy") is not None]
    return {"cpu_busy_pct": _summary(busy), "iowait_pct": _summary(col(host, "wa")),
            "steal_pct": _summary(col(host, "st")), "run_queue": _summary(col(host, "r")),
            "swap_in_kb_s": _summary(col(host, "si")), "swap_out_kb_s": _summary(col(host, "so")),
            "service_cpu_pct": _summary(col(load, "service_pct")), "other_cpu_pct": _summary(col(load, "other_pct")),
            "mem_available_kb": _summary(col(load, "mem_available_kb"), low=True),
            "service_memory_kb": _summary(col(load, "service_memory_kb")),
            "service_process_kb": _summary(col(load, "service_process_kb")),
            "service_shared_kb": _summary(col(load, "service_shared_kb")),
            "service_file_cache_kb": _summary(col(load, "service_file_cache_kb")),
            "samples": {"host_stats": len(host), "service_load": len(load)}}


# --- no scenario during a calibration ------------------------------------------------------------------

def scenario_problems(marks: Sequence[Mapping[str, Any]], start: float | None = None,
                      end: float | None = None) -> list[str]:
    """A calibration measures normal with no fault, so it is refused when a scenario is running on
    the workload (a run_start with no run_end after it) or, given a span, when any scenario mark
    (run start, baseline, T0, T1, run end) falls inside it."""
    problems: list[str] = []
    runs: dict[str, dict[str, Any]] = {}
    for m in marks:
        r = runs.setdefault(str(m.get("run_id")), {"scenario": m.get("scenario")})
        r[str(m.get("kind"))] = float(m.get("t_wall") or 0.0)
    for run_id, r in runs.items():
        if "run_start" in r and r.get("run_end", -1.0) < r["run_start"]:
            problems.append(f"scenario {r['scenario']} ({run_id}) is running on this workload (started "
                            f"{time.strftime('%H:%M:%S', time.localtime(r['run_start']))}); normal is measured with no fault")
    if start is not None and end is not None:
        for m in marks:
            t = float(m.get("t_wall") or 0.0)
            if start <= t <= end:
                problems.append(f"scenario {m.get('scenario')} ({m.get('run_id')}) ran on the workload during the "
                                f"calibration (its {m.get('kind')} mark at {time.strftime('%H:%M:%S', time.localtime(t))})")
    return problems


# --- fingerprint and fit --------------------------------------------------------------------------

def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def static_hash(fingerprint: Mapping[str, Any]) -> str:
    return hashlib.sha256(_canonical({p: fingerprint.get(p) for p in STATIC_PARTS}).encode()).hexdigest()


def run_settings_of(server_settings: Mapping[str, str] | None) -> dict[str, str]:
    """A scenario's speed-affecting server settings: every one not on LOGGING_ONLY_SETTINGS."""
    return {k: str(v) for k, v in sorted((server_settings or {}).items()) if k not in LOGGING_ONLY_SETTINGS}


def workload_fingerprint(used: Mapping[str, Any]) -> dict[str, Any]:
    """The workload's behaviour, fingerprinted automatically: its used settings (profile, clerks,
    rate, session settings, TPC-C layout ...) and the clerk constants that change how it behaves
    (give-up limits, cancel wait, sample interval, transaction mix). A change to any of them changes
    normal; a change to a log message does not."""
    from resilience_tests.execution.workload import driver
    from resilience_tests.execution.workload.tpcc.inputs import MIX_MINIMUM
    return {"used": dict(used),
            "constants": {"txn_timeout_s": driver.TXN_TIMEOUT_S, "tpcc_txn_timeout_s": driver.TPCC_TXN_TIMEOUT_S,
                          "cancel_wait_s": driver.CANCEL_WAIT_S, "sample_interval_s": driver.SAMPLE_INTERVAL_S,
                          "tpcc_mix_minimum": {str(k): v for k, v in sorted(MIX_MINIMUM.items())}}}


async def current_fingerprint(adapter: Any, node: Any, used: Mapping[str, Any],
                              run_settings: Mapping[str, str] | None = None) -> dict[str, Any]:
    """The fingerprint of the database state now, plus the figures the ranges are checked with
    (database size, dead-row share). The run settings' own names are left out of the settings
    part: a calibration taken with them applied and a check made before they are applied must
    agree on everything else."""
    from resilience_tests.execution.probes.service_load import machine_fingerprint
    state = await adapter.state_fingerprint()
    machine = await machine_fingerprint(node)
    run = {k: str(v) for k, v in sorted((run_settings or {}).items())}
    fp: dict[str, Any] = {"engine": state["engine"],
                          "settings": {k: v for k, v in sorted(state["settings"].items()) if k not in run},
                          "machine": machine["machine"], "limits": machine["limits"],
                          "workload": workload_fingerprint(used), "run_settings": run}
    fp["static_hash"] = static_hash(fp)
    return {**fp, "database_bytes": state["database_bytes"], "dead_share": state["dead_share"],
            "vacuum": state.get("vacuum")}


def stored_fingerprint(current: Mapping[str, Any]) -> dict[str, Any]:
    """The parts of a current fingerprint a record keeps (the ranges are kept separately)."""
    return {k: current[k] for k in (*STATIC_PARTS, "static_hash")}


def _differences(part: str, old: Any, new: Any) -> list[str]:
    if old == new:
        return []
    if isinstance(old, Mapping) and isinstance(new, Mapping):
        keys = sorted(set(old) | set(new))
        return [f"{part}: {k} {old.get(k)!r} -> {new.get(k)!r}" for k in keys if old.get(k) != new.get(k)]
    return [f"{part}: {old!r} -> {new!r}"]


def vacuum_backlog(tables: Sequence[Mapping[str, Any]] | None) -> list[str]:
    """Tables autovacuum has fallen behind on: dead rows past VACUUM_BEHIND_FACTOR x the table's own
    autovacuum trigger, no vacuum running on it, and none for VACUUM_BEHIND_S. Dead rows rising
    towards the trigger are normal running (autovacuum waits for them), and so are small, busy
    tables that pass it between their once-a-minute vacuums (10 Dec 2026: warehouse and district at
    2-6x their trigger, vacuumed every minute). Not readable: one problem (never assumed fine)."""
    if tables is None:
        return ["the tables' autovacuum state could not be read"]
    out = []
    for t in tables:
        since = t.get("since_vacuum_s")
        trigger = max(float(t["trigger"]), 1.0)          # a trigger set to 0 still means "past it"
        if (float(t["dead"]) > VACUUM_BEHIND_FACTOR * trigger and not t.get("vacuuming")
                and (since is None or float(since) > VACUUM_BEHIND_S)):
            when = "never vacuumed" if since is None else f"last vacuumed {float(since) / 60:.0f} min ago"
            out.append(f"autovacuum is behind on {t['table']}: {int(t['dead']):,} dead rows, {float(t['dead']) / trigger:.1f}x "
                       f"its autovacuum trigger of {float(t['trigger']):,.0f}, no vacuum running, {when}")
    return out


def fit(record: Mapping[str, Any], current: Mapping[str, Any], now: float | None = None) -> dict[str, Any]:
    """Whether a calibration still describes the current database state. Each problem names the
    part and both values. ok only when there is none."""
    now = time.time() if now is None else now
    fp = record.get("fingerprint") or {}
    unexpected = [d for p in STATIC_PARTS for d in _differences(p, fp.get(p), current.get(p))]
    expected: list[str] = []
    kinds: list[str] = []            # what the expected misfits are: "too_old", "grew", "smaller"
    backlog: list[str] = []
    age = now - float((record.get("span_wall") or [0, 0])[1])
    if age > MAX_AGE_S:
        expected.append(f"the calibration is {age / 86_400:.1f} days old (at most {MAX_AGE_S / 86_400:g})")
        kinds.append("too_old")
    ranges = record.get("ranges") or {}
    size, (lo, hi) = current.get("database_bytes"), (ranges.get("database_bytes") or [None, None])
    if size is not None and hi is not None and size > hi:
        expected.append(f"the database grew to {size / 1e9:.2f} GB, past the calibrated range "
                        f"{lo / 1e9:.2f}-{hi / 1e9:.2f} GB")
        kinds.append("grew")
    elif size is not None and lo is not None and size < lo * (1 - DATA_LOWER_SLACK):
        expected.append(f"the database is {size / 1e9:.2f} GB, smaller than the calibrated range "
                        f"{lo / 1e9:.2f}-{hi / 1e9:.2f} GB (reloaded?)")
        kinds.append("smaller")
    backlog += vacuum_backlog(current.get("vacuum"))
    return {"ok": not (unexpected or expected or backlog), "expected": expected, "unexpected": unexpected,
            "backlog": backlog, "expected_kinds": kinds, "calibration_id": record.get("id")}


def only_grew(f: Mapping[str, Any]) -> bool:
    """The calibration does not fit only because the data grew past its size range -- the one
    misfit a reload of the data (back to the loaded size the calibration started from) fixes."""
    return f.get("expected_kinds") == ["grew"] and not f.get("unexpected") and not f.get("backlog")


def loaded_bytes(record: Mapping[str, Any]) -> float | None:
    """The size the calibration's data was loaded at: its smallest size during the calibration, which
    a calibration taken right after a load starts from."""
    lo = ((record.get("ranges") or {}).get("database_bytes") or [None])[0]
    return float(lo) if isinstance(lo, (int, float)) and lo > 0 else None


def data_growth(record: Mapping[str, Any], size: Any, max_pct: float) -> dict[str, Any]:
    """A scenario's starting size (Scenario.max_data_growth_pct): the data now against the size the
    calibration was loaded at. {ok, growth_pct, why}; ok is False also when either size is unknown --
    an unknown size never counts as within the limit."""
    loaded = loaded_bytes(record)
    if loaded is None or not isinstance(size, (int, float)):
        return {"ok": False, "growth_pct": None,
                "why": "the data's size or the calibration's loaded size is not known, so the scenario's "
                       f"starting size (at most {max_pct:g}% above the loaded size) cannot be checked"}
    growth = 100.0 * (float(size) / loaded - 1.0)
    ok = growth <= max_pct
    return {"ok": ok, "growth_pct": round(growth, 2), "size": float(size), "loaded": loaded,
            "why": None if ok else (f"the data is {size / 1e9:.2f} GB, {growth:.1f}% above the {loaded / 1e9:.2f} GB "
                                    f"the calibration was loaded at (at most {max_pct:g}%)")}


# --- the store -------------------------------------------------------------------------------------

class CalibrationStore:
    """One JSON file per calibration in <driver_host.run_dir>/calibrations/ (evidence on the harness
    host, never on the target)."""

    def __init__(self, run_dir: str | Path) -> None:
        self.dir = Path(run_dir).expanduser() / CALIBRATIONS_DIR

    def path(self, record_id: str) -> Path:
        return self.dir / f"{record_id}.json"

    def save(self, record: Mapping[str, Any]) -> Path:
        self.dir.mkdir(parents=True, exist_ok=True)
        path = self.path(str(record["id"]))
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(record, indent=1, sort_keys=True, default=str))
        os.replace(tmp, path)
        return path

    def save_samples(self, record_id: str, rows: Iterable[Mapping[str, Any]]) -> Path:
        """The machine samples behind a record, next to it (gzip JSON lines; not a record itself)."""
        import gzip
        self.dir.mkdir(parents=True, exist_ok=True)
        path = self.dir / f"{record_id}-machine.jsonl.gz"
        with gzip.open(path, "wt") as fh:
            for r in rows:
                fh.write(json.dumps(r, default=str) + "\n")
        return path

    def records(self) -> list[dict[str, Any]]:
        """Every readable record of this format, oldest first."""
        out = []
        for p in sorted(self.dir.glob("*.json")) if self.dir.exists() else []:
            try:
                r = json.loads(p.read_text())
            except (OSError, ValueError):
                continue
            if isinstance(r, dict) and r.get("format") == FORMAT:
                out.append(r)
        return sorted(out, key=lambda r: float(r.get("created_wall") or 0.0))

    def load(self, record_id: str) -> dict[str, Any]:
        return json.loads(self.path(record_id).read_text())

    def usable(self, current: Mapping[str, Any], now: float | None = None) -> dict[str, Any] | None:
        """The newest accepted or approved record for this static state that still fits."""
        wanted = static_hash(current)
        for r in reversed(self.records()):
            if r.get("status") in USABLE and (r.get("fingerprint") or {}).get("static_hash") == wanted \
                    and fit(r, current, now)["ok"]:
                return r
        return None

    def latest_for(self, current: Mapping[str, Any]) -> dict[str, Any] | None:
        """The newest usable record for this static state, fitting or not (to name why it does not fit)."""
        wanted = static_hash(current)
        for r in reversed(self.records()):
            if r.get("status") in USABLE and (r.get("fingerprint") or {}).get("static_hash") == wanted:
                return r
        return None

    def approve(self, record_id: str, by: str) -> dict[str, Any]:
        r = self.load(record_id)
        if r.get("status") != "flagged":
            raise ValueError(f"{record_id} is {r.get('status')!r}; only a flagged calibration can be approved")
        r["status"], r["approved"] = "approved", {"by": by, "wall": time.time()}
        self.save(r)
        return r

    def withdraw(self, record_id: str, by: str, reason: str) -> dict[str, Any]:
        """Take a record out of use after a person found it wrong (e.g. measured on a disturbed
        database): never loaded for a check or compared with again; kept on disk as evidence,
        with who, when, why and the status it had."""
        if not reason.strip():
            raise ValueError("a withdrawal needs a reason")
        r = self.load(record_id)
        if r.get("status") == "withdrawn":
            raise ValueError(f"{record_id} is already withdrawn")
        r["withdrawn"] = {"by": by, "wall": time.time(), "reason": reason.strip(), "was": r.get("status")}
        r["status"] = "withdrawn"
        self.save(r)
        return r


def missing_message(env: str, workload_file: str, why: str) -> str:
    return (f"no usable calibration of the common workload for this database state ({why}); run "
            f"python -m resilience_tests.control.calibrate --env {env} --config {workload_file} "
            "(about 2 hours), or start the session with --calibrate-if-needed")


# --- checks against the calibration ---------------------------------------------------------------

def _key(window_s: float) -> str:
    return f"{float(window_s):g}"


def normal_for(record: Mapping[str, Any], window_s: float) -> dict[str, Any] | None:
    return (record.get("normal") or {}).get(_key(window_s))


def last_window(samples: Sequence[Mapping[str, Any]], now: float, window_s: float) -> dict[str, Any]:
    """The workload's last `window_s` seconds from its 1-second samples: p99 from the merged
    histograms and TPS from commits over the seconds covered. `complete` only when the samples
    cover the whole window (a gap is never read as a quiet stretch)."""
    inside = [s for s in samples if now - window_s < float(s["t_wall"]) <= now]
    seconds = sum(float(s.get("interval_s") or 0.0) for s in inside)
    complete = seconds >= window_s - MAX_SAMPLE_INTERVAL_S and all("latency_hist" in s for s in inside)
    p99 = hist_percentile(merge_histograms(s.get("latency_hist") for s in inside), 0.99) if complete else None
    return {"window_s": window_s, "seconds": round(seconds, 3), "complete": complete,
            "p99_ms": None if p99 is None else round(float(p99), 3),
            "tps": round(sum(int(s.get("commits", 0)) for s in inside) / seconds, 3) if complete and seconds else None}


def check_window(record: Mapping[str, Any], window_s: float, p99_ms: float | None, tps: float | None,
                 what: str) -> dict[str, Any]:
    """The baseline check: one window compared with the calibrated edge of normal for its length
    (BASELINE_RULE); not_measured (which fails) when the record does not serve the length or a
    value is missing."""
    out: dict[str, Any] = {"what": what, "calibration_id": record.get("id"), "window_s": window_s,
                           "p99_ms": p99_ms, "tps": tps, "rule": BASELINE_RULE, "problems": []}
    normal = normal_for(record, window_s)
    if normal is None:
        out.update(outcome="not_measured", problems=[f"the calibration does not serve {window_s:g} s windows"])
        return out
    out["p99_bound_ms"] = round(BASELINE_P99_FACTOR * normal["high_normal_p99_ms"], 3)
    out["tps_min"] = round(BASELINE_TPS_SHARE * normal["low_normal_tps"], 3)
    if p99_ms is None or tps is None:
        out.update(outcome="not_measured", problems=["no p99 or TPS for the window"])
        return out
    if p99_ms > out["p99_bound_ms"]:
        out["problems"].append(f"p99 {p99_ms:.1f} ms above the calibrated high-normal {out['p99_bound_ms']:.1f} ms "
                               f"for {float(window_s):g} s windows (the edge of normal)")
    if tps < out["tps_min"]:
        out["problems"].append(f"{tps:.0f} TPS under the calibrated low-normal {out['tps_min']:.0f} TPS "
                               f"for {float(window_s):g} s windows (the edge of normal)")
    out["outcome"] = "not_normal" if out["problems"] else "normal"
    return out


def effective_baseline(tps: float, p99_ms: float, record: Mapping[str, Any] | None,
                       window_s: float) -> tuple[float, float, dict[str, Any]]:
    """The baseline the "back to normal" verdict is judged against: recovery must hold against both
    the scenario's own baseline and the calibration, so TPS = the higher of the baseline and the
    low-normal, p99 = the lower of the baseline and the high-normal (for the baseline's length)."""
    normal = normal_for(record, window_s) if record else None
    if normal is None:
        return tps, p99_ms, {"source": "own baseline"}
    eff_tps, eff_p99 = max(tps, normal["low_normal_tps"]), min(p99_ms, normal["high_normal_p99_ms"])
    return eff_tps, eff_p99, {"source": "own baseline and calibration", "calibration_id": record.get("id"),
                              "baseline_tps": tps, "baseline_p99_ms": p99_ms, "tps": eff_tps, "p99_ms": eff_p99}
