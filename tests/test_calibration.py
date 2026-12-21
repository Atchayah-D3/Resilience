"""Calibrated "normal" (specs/011-calibrated-normal): the maths, acceptance, drift, the fingerprint
fit, the store and the checks (resilience_tests/execution/workload/calibration.py)."""

from __future__ import annotations

import json

import pytest

from resilience_tests.execution.workload import calibration as cal
from resilience_tests.execution.workload.histogram import latency_histogram

FAST = (2.0, 4.0, 6.0, 8.0, 10.0)            # a second's p99: 10 ms
CHECKPOINT = (2.0, 4.0, 6.0, 30.0, 30.0)     # a second with a checkpoint in it: 30 ms
FREAK = (2.0, 4.0, 900.0, 900.0, 900.0)      # one freak second: 900 ms


def s(t, lat=FAST, commits=1200, interval=1.0, errors=0, part="measured"):
    return {"t_wall": float(t), "interval_s": interval, "part": part, "commits": commits, "errors": errors,
            "latency_hist": latency_histogram(lat)}


def span(seconds, start=1000, every=None, lat=FAST, **kw):
    """`seconds` 1-second samples; every `every`-th second slower (`lat`)."""
    return [s(start + i + 1, lat if every and (i % every) == 0 else FAST, **kw) for i in range(seconds)]


# --- normal values ----------------------------------------------------------------------------------

def test_high_normal_and_low_normal_come_from_sliding_windows():
    samples = span(1200)                     # 20 minutes, all 10 ms, 1200 TPS
    n = cal.normal_values(samples, 60)
    assert n["separate_windows"] == 20 and n["sliding_windows"] == 115
    assert n["high_normal_p99_ms"] == pytest.approx(10.0, rel=0.03)
    assert n["low_normal_tps"] == pytest.approx(1200.0)


def test_a_normal_checkpoint_raises_high_normal_so_it_is_not_refused_later():
    samples = span(1800, every=20, lat=CHECKPOINT)     # a checkpoint second every 20 s
    n = cal.normal_values(samples, 60)
    assert n["high_normal_p99_ms"] == pytest.approx(30.0, rel=0.03)    # the checkpoints are part of normal


def test_one_freak_window_does_not_set_the_bar():
    samples = span(3600)
    samples[1800] = s(samples[1800]["t_wall"], FREAK)  # one freak second in an hour
    n = cal.normal_values(samples, 60)
    assert n["high_normal_p99_ms"] < 50.0               # the 95th percentile, not the worst window


def test_a_length_without_enough_separate_windows_is_not_served():
    samples = span(1800)                                # 30 minutes: only 3 ten-minute windows
    assert cal.normal_values(samples, 600) is None
    assert cal.normal_values(samples, 120) is not None  # 15 two-minute windows
    assert cal.served_lengths([120, 600], 1800) == [60.0, 120.0]
    assert cal.served_lengths([120, 600], 7200) == [60.0, 120.0, 600.0]


def test_warm_up_samples_are_not_part_of_normal():
    samples = [s(1000 + i, FREAK, part="warmup") for i in range(600)] + span(1200, start=1600)
    assert cal.normal_values(samples, 60)["high_normal_p99_ms"] < 50.0


def test_a_window_with_a_sample_gap_is_left_out():
    samples = span(1200)
    del samples[300:330]                                 # 30 s without samples
    n = cal.normal_values(samples, 60)
    assert n["sliding_windows"] < 115


# --- acceptance ----------------------------------------------------------------------------------------

def test_a_calibration_that_kept_up_is_accepted():
    a = cal.acceptance(span(600), rate_tps=1200)
    assert a["problems"] == [] and a["kept_up_share"] == pytest.approx(1.0)


def test_a_calibration_that_did_not_keep_up_is_refused():
    a = cal.acceptance(span(600, commits=1000), rate_tps=1200)       # 83% of the rate
    assert any("83.3% of its rate" in p for p in a["problems"])


def test_errors_a_second_without_commits_or_a_gap_refuse_it():
    samples = span(600, errors=30)                                    # 2.4% failed
    assert any("failed transactions" in p for p in cal.acceptance(samples, 1200)["problems"])
    samples = span(600)
    samples[100] = s(samples[100]["t_wall"], commits=0)
    assert any("without a commit" in p for p in cal.acceptance(samples, 1200)["problems"])
    samples = span(600)
    del samples[200:220]
    assert any("gap in the samples" in p for p in cal.acceptance(samples, 1200)["problems"])
    assert any("rate is unknown" in p for p in cal.acceptance(span(60), None)["problems"])


# --- drift -----------------------------------------------------------------------------------------------

def normal(p99, tps):
    return {"60": {"window_s": 60, "high_normal_p99_ms": p99, "low_normal_tps": tps}}


@pytest.mark.parametrize("p99, tps, flagged", [
    (100.0, 1150.0, False), (110.0, 1150.0, False), (125.0, 1150.0, True),   # slower by 25%
    (70.0, 1150.0, True),                                                    # faster by 30%: flagged too
    (100.0, 850.0, True),
])
def test_drift_either_way_beyond_the_guard_is_flagged(p99, tps, flagged):
    d = cal.drift(normal(p99, tps), normal(100.0, 1150.0))
    assert bool(d["flagged"]) is flagged


# --- fingerprint and fit ---------------------------------------------------------------------------

def fingerprint(**over):
    fp = {"engine": "PostgreSQL 17.11", "settings": {"max_wal_size": "1024", "shared_buffers": "131072"},
          "machine": {"cpus": 8, "mem_kb": 15990000}, "limits": {"CPUQuotaPerSecUSec": "infinity"},
          "workload": {"used": {"rate_tps": 1200}, "constants": {"tpcc_txn_timeout_s": 120.0}},
          "run_settings": {}}
    fp.update(over)
    fp["static_hash"] = cal.static_hash(fp)
    return fp


def record(**over):
    r = {"format": cal.FORMAT, "id": "calibration-w-1", "created_wall": 1000.0, "span_wall": [1000.0, 8200.0],
         "workload": {"file": "oltp-common.yaml"}, "fingerprint": fingerprint(), "status": "accepted",
         "ranges": {"database_bytes": [37e9, 39e9], "dead_share": [0.004, 0.03]},
         "normal": {"60": {"window_s": 60, "high_normal_p99_ms": 95.0, "low_normal_tps": 1150.0},
                    "120": {"window_s": 120, "high_normal_p99_ms": 88.0, "low_normal_tps": 1160.0}},
         "background": {"per_window": {"120": {"max_checkpoints": 15, "max_autovacuum_workers": 3}},
                        "other_load_p95_pct": 4.0}}
    r.update(over)
    return r


def current(**over):
    c = {**fingerprint(), "database_bytes": 38e9, "dead_share": 0.02, "vacuum": []}
    c.update(over)
    return c


def test_a_matching_state_fits():
    assert cal.fit(record(), current(), now=9000.0)["ok"] is True


@pytest.mark.parametrize("change, part", [
    ({"engine": "PostgreSQL 17.12"}, "engine"),
    ({"settings": {"max_wal_size": "4096", "shared_buffers": "131072"}}, "settings: max_wal_size"),
    ({"machine": {"cpus": 4, "mem_kb": 15990000}}, "machine: cpus"),
    ({"limits": {"CPUQuotaPerSecUSec": "4s"}}, "limits"),
    ({"workload": {"used": {"rate_tps": 1200}, "constants": {"tpcc_txn_timeout_s": 10.0}}}, "workload: constants"),
    ({"run_settings": {"work_mem": "64MB"}}, "run_settings: work_mem"),
])
def test_every_static_difference_is_unexpected_and_named(change, part):
    f = cal.fit(record(), current(**change), now=9000.0)
    assert f["ok"] is False and f["expected"] == [] and any(part in u for u in f["unexpected"])


def test_age_and_growth_are_expected_misfits():
    assert "days old" in cal.fit(record(), current(), now=8200.0 + 15 * 86400)["expected"][0]
    assert not cal.fit(record(), current(), now=8200.0 + 13 * 86400)["expected"]       # 13 days: still usable
    assert "grew to" in cal.fit(record(), current(database_bytes=40e9), now=9000.0)["expected"][0]
    assert "smaller than" in cal.fit(record(), current(database_bytes=30e9), now=9000.0)["expected"][0]
    assert cal.fit(record(), current(database_bytes=36e9), now=9000.0)["ok"] is True     # within the 5% slack


# what .14 showed at 15:15 on 10 Dec 2026 under the common workload: normal running
NORMAL_RUNNING = [
    {"table": "resilience_tpcc.warehouse", "dead": 616, "trigger": 107, "vacuuming": False, "since_vacuum_s": 51},
    {"table": "resilience_tpcc.district", "dead": 1320, "trigger": 616, "vacuuming": False, "since_vacuum_s": 52},
    {"table": "resilience_tpcc.stock", "dead": 4_598_445, "trigger": 5_638_061, "vacuuming": False, "since_vacuum_s": 5_100},
    {"table": "resilience_tpcc.order_line", "dead": 8_637_550, "trigger": 18_805_776, "vacuuming": False,
     "since_vacuum_s": 5_070}]


def test_dead_rows_in_normal_running_are_not_a_backlog():
    """Big tables below their autovacuum trigger, and small busy tables past it between their
    once-a-minute vacuums: what autovacuum does when it keeps up. The old rule (7.95% of all rows,
    from what the calibration saw in its first 2 hours) refused this database."""
    assert cal.vacuum_backlog(NORMAL_RUNNING) == []
    assert cal.fit(record(), current(dead_share=0.0797, vacuum=NORMAL_RUNNING), now=9000.0)["ok"] is True


def test_a_table_autovacuum_has_fallen_behind_on_is_a_backlog():
    behind = {"table": "resilience_tpcc.order_line", "dead": 30_000_000, "trigger": 18_805_776, "vacuuming": False,
              "since_vacuum_s": 7_200}
    f = cal.fit(record(), current(vacuum=NORMAL_RUNNING + [behind]), now=9000.0)
    assert f["backlog"] and f["unexpected"] == [] and f["expected"] == []
    assert "autovacuum is behind on resilience_tpcc.order_line" in f["backlog"][0] and "1.6x" in f["backlog"][0]
    assert cal.vacuum_backlog([{**behind, "vacuuming": True}]) == []                 # being cleaned now
    assert cal.vacuum_backlog([{**behind, "since_vacuum_s": 120}]) == []             # vacuumed 2 min ago
    assert cal.vacuum_backlog([{**behind, "dead": 25_000_000}]) == []                # 1.33x: autovacuum's turn soon
    assert "never vacuumed" in cal.vacuum_backlog([{**behind, "since_vacuum_s": None}])[0]


def test_an_unreadable_autovacuum_state_is_never_assumed_fine():
    assert cal.vacuum_backlog(None) == ["the tables' autovacuum state could not be read"]
    assert cal.fit(record(), current(vacuum=None), now=9000.0)["backlog"]


def test_logging_only_settings_reuse_the_normal_calibration():
    assert cal.run_settings_of({"log_lock_waits": "on", "deadlock_timeout": "1s"}) == {}
    assert cal.run_settings_of({"log_lock_waits": "on", "work_mem": "64MB"}) == {"work_mem": "64MB"}


# --- the store -----------------------------------------------------------------------------------

def test_the_store_returns_the_newest_usable_fitting_record(tmp_path):
    store = cal.CalibrationStore(tmp_path)
    store.save(record(id="calibration-w-1", created_wall=1000.0))
    store.save(record(id="calibration-w-2", created_wall=2000.0))
    store.save(record(id="calibration-w-3", created_wall=3000.0, status="refused"))
    store.save(record(id="calibration-w-4", created_wall=4000.0, status="flagged"))
    assert store.usable(current(), now=9000.0)["id"] == "calibration-w-2"   # refused and flagged never
    assert store.usable(current(engine="PostgreSQL 18"), now=9000.0) is None
    assert store.usable(current(database_bytes=45e9), now=9000.0) is None
    assert store.latest_for(current(database_bytes=45e9))["id"] == "calibration-w-2"
    other_rate = current()
    other_rate["workload"] = {**other_rate["workload"], "used": {**other_rate["workload"]["used"], "rate_tps": 1.0}}
    assert store.latest_for(other_rate) is None             # another rate: another state, nothing to compare with


def test_a_withdrawn_record_is_never_used_or_compared_with_again(tmp_path):
    """10 Dec 2026: a calibration measured on a disturbed database was accepted (nothing earlier to
    compare with) and would have been used for a database in its size range. Withdrawn, it is kept
    as evidence but never loaded or used as the drift guard's previous record."""
    store = cal.CalibrationStore(tmp_path)
    store.save(record(id="calibration-w-1", created_wall=1000.0))
    assert store.usable(current(), now=9000.0)["id"] == "calibration-w-1"
    with pytest.raises(ValueError, match="needs a reason"):
        store.withdraw("calibration-w-1", by="gowri", reason=" ")
    w = store.withdraw("calibration-w-1", by="gowri", reason="disturbed for the whole span")
    assert w["status"] == "withdrawn" and w["withdrawn"]["was"] == "accepted"
    assert store.usable(current(), now=9000.0) is None and store.latest_for(current()) is None
    assert store.load("calibration-w-1")["withdrawn"]["reason"] == "disturbed for the whole span"
    with pytest.raises(ValueError, match="already withdrawn"):
        store.withdraw("calibration-w-1", by="gowri", reason="again")
    with pytest.raises(ValueError, match="only a flagged"):
        store.approve("calibration-w-1", by="gowri")


def test_a_flagged_record_is_usable_only_once_approved(tmp_path):
    store = cal.CalibrationStore(tmp_path)
    store.save(record(id="calibration-w-5", status="flagged"))
    assert store.usable(current(), now=9000.0) is None
    store.approve("calibration-w-5", by="gowri")
    assert store.usable(current(), now=9000.0)["status"] == "approved"
    with pytest.raises(ValueError, match="only a flagged"):
        store.approve("calibration-w-5", by="gowri")


def test_an_unknown_format_or_a_broken_file_is_ignored(tmp_path):
    store = cal.CalibrationStore(tmp_path)
    store.save(record(id="calibration-w-6", format=99))
    (store.dir / "broken.json").write_text("{not json")
    assert store.records() == [] and store.usable(current(), now=9000.0) is None


# --- checks --------------------------------------------------------------------------------------

def test_a_normal_window_passes_and_a_slow_one_fails_against_the_calibrated_normal():
    r = record()
    ok = cal.check_window(r, 120, p99_ms=70.0, tps=1180.0, what="baseline")
    assert ok["outcome"] == "normal" and ok["p99_bound_ms"] == 88.0 and ok["tps_min"] == 1160.0
    slow = cal.check_window(r, 120, p99_ms=264.0, tps=1180.0, what="baseline")      # 3x high-normal
    assert slow["outcome"] == "not_normal" and "above the calibrated high-normal 88.0 ms" in slow["problems"][0]
    weak = cal.check_window(r, 120, p99_ms=70.0, tps=1100.0, what="baseline")
    assert weak["outcome"] == "not_normal" and "under the calibrated low-normal 1160 TPS" in weak["problems"][0]


def test_the_baseline_must_lie_inside_the_edge_of_normal_with_no_second_tolerance():
    """high-normal and low-normal already are the edge of normal (95th / 5th percentile of normal
    windows): a baseline between it and 1.5x it was let through before and is not normal now."""
    r = record()
    assert cal.check_window(r, 120, p99_ms=88.0, tps=1160.0, what="baseline")["outcome"] == "normal"   # on the edge
    assert cal.check_window(r, 120, p99_ms=100.0, tps=1180.0, what="baseline")["outcome"] == "not_normal"
    assert cal.check_window(r, 120, p99_ms=70.0, tps=1150.0, what="baseline")["outcome"] == "not_normal"
    assert cal.BASELINE_P99_FACTOR == 1.0 and cal.BASELINE_TPS_SHARE == 1.0


def test_a_length_the_calibration_does_not_serve_or_a_missing_value_is_not_measured():
    r = record()
    assert cal.check_window(r, 600, 70.0, 1180.0, "baseline")["outcome"] == "not_measured"
    assert cal.check_window(r, 120, None, 1180.0, "baseline")["outcome"] == "not_measured"


def test_the_verdict_holds_against_both_the_baseline_and_the_calibration():
    """Row 3 of the proposal's table: a baseline already slow (130 ms) let through; recovery at 180 ms
    is within 1.5x of it but almost 2x the real high-normal: not back to normal."""
    r = record()
    tps, p99, how = cal.effective_baseline(1180.0, 130.0, r, 120)
    assert p99 == 88.0 and tps == 1180.0 and how["source"] == "own baseline and calibration"
    assert 180.0 > 1.5 * p99                       # recovery above the bound
    tps, p99, how = cal.effective_baseline(1180.0, 60.0, r, 120)
    assert p99 == 60.0                             # a fast baseline stays the stricter bound
    assert cal.effective_baseline(1180.0, 60.0, None, 120)[:2] == (1180.0, 60.0)


def test_background_flags_name_what_the_calibration_never_saw():
    r = record()
    assert cal.background_flags(r, 120, {"checkpoints": 12, "autovacuum_workers": 2}, 3.0) == []
    flags = cal.background_flags(r, 120, {"checkpoints": 20, "autovacuum_workers": 5}, 20.0)
    assert len(flags) == 3 and "20 checkpoints" in flags[0] and "5 autovacuum" in flags[1] and "other software" in flags[2]


def test_background_per_window_counts_checkpoints_inside_any_window():
    snaps = [{"t_wall": 1000.0 + 10 * i, "checkpoints": {"timed": 0, "requested": i}, "autovacuum_workers": i % 3}
             for i in range(100)]
    out = cal.background_per_window(snaps, [60, 120])
    assert out["60"]["max_checkpoints"] == 6 and out["120"]["max_checkpoints"] == 12
    assert out["60"]["max_autovacuum_workers"] == 2
    assert cal.window_background(snaps[:13]) == {"checkpoints": 12, "autovacuum_workers": 2}


def test_records_are_plain_json(tmp_path):
    store = cal.CalibrationStore(tmp_path)
    path = store.save(record())
    assert json.loads(path.read_text())["id"] == "calibration-w-1"


# --- the current fingerprint ---------------------------------------------------------------------------

class StateAdapter:
    def __init__(self, settings):
        self.settings = settings

    async def state_fingerprint(self):
        return {"engine": "PostgreSQL 17.11", "settings": dict(self.settings), "database_bytes": 38e9, "dead_share": 0.01, "vacuum": []}


def test_the_current_fingerprint_joins_database_machine_and_workload(monkeypatch):
    import asyncio
    from resilience_tests.execution.probes import service_load

    async def machine(node):
        return {"machine": {"cpus": 8, "mem_kb": 15990000}, "limits": {"MemoryMax": "infinity"}}
    monkeypatch.setattr(service_load, "machine_fingerprint", machine)
    used = {"profile": "tpcc", "concurrency": 64, "rate_tps": 1200}
    base = asyncio.run(cal.current_fingerprint(StateAdapter({"max_wal_size": "1024"}), None, used))
    assert base["machine"]["cpus"] == 8 and base["workload"]["used"] == used and base["run_settings"] == {}
    assert base["workload"]["constants"]["tpcc_txn_timeout_s"] == 120.0 and base["database_bytes"] == 38e9
    assert base["static_hash"] == cal.static_hash(base)
    # a calibration taken with a scenario's work_mem applied and a check before it is applied agree
    taken = asyncio.run(cal.current_fingerprint(StateAdapter({"max_wal_size": "1024", "work_mem": "65536"}),
                                                None, used, {"work_mem": "64MB"}))
    before = asyncio.run(cal.current_fingerprint(StateAdapter({"max_wal_size": "1024"}), None, used, {"work_mem": "64MB"}))
    assert taken["static_hash"] == before["static_hash"] != base["static_hash"]
    assert set(cal.stored_fingerprint(base)) == {*cal.STATIC_PARTS, "static_hash"}


# --- the machine and scenarios during a calibration -------------------------------------------------

def test_the_machine_summary_has_cpu_by_kind_memory_and_the_databases_own_share():
    host = [{"us": 15, "sy": 5, "wa": 10, "st": 0, "r": 2, "si": 0, "so": 0} for _ in range(95)] + \
           [{"us": 40, "sy": 10, "wa": 30, "st": 1, "r": 9, "si": 0, "so": 4} for _ in range(5)]
    load = [{"service_pct": 18.0, "other_pct": 2.0, "mem_available_kb": 14_800_000 - i, "service_memory_kb": 1_300_000}
            for i in range(20)]
    m = cal.machine_summary(host, load)
    assert m["cpu_busy_pct"]["median"] == 20.0 and m["cpu_busy_pct"]["max"] == 50.0
    assert m["iowait_pct"]["median"] == 10.0 and m["run_queue"]["max"] == 9.0
    assert m["service_cpu_pct"]["median"] == 18.0 and m["other_cpu_pct"]["median"] == 2.0
    assert m["mem_available_kb"]["min"] == 14_799_981.0 and "p5" in m["mem_available_kb"]
    assert m["service_process_kb"] is None                    # not in these samples: None, never 0
    assert m["samples"] == {"host_stats": 100, "service_load": 20}


def test_a_figure_nothing_was_read_for_is_none_never_zero():
    m = cal.machine_summary([], [])
    assert m["cpu_busy_pct"] is None and m["mem_available_kb"] is None and m["samples"] == {"host_stats": 0, "service_load": 0}


def test_a_scenario_running_or_marked_during_the_span_refuses_a_calibration():
    marks = [{"kind": "run_start", "run_id": "r1", "scenario": "NL-N-I02c", "t_wall": 1000.0}]
    assert "is running on this workload" in cal.scenario_problems(marks)[0]
    done = marks + [{"kind": "run_end", "run_id": "r1", "scenario": "NL-N-I02c", "t_wall": 2000.0}]
    assert cal.scenario_problems(done) == []                                     # finished before
    assert cal.scenario_problems(done, start=3000.0, end=9000.0) == []           # and outside the span
    assert "during the calibration (its run_end mark" in cal.scenario_problems(done, start=1500.0, end=9000.0)[0]


def test_machine_samples_are_stored_beside_a_record_and_never_read_as_one(tmp_path):
    store = cal.CalibrationStore(tmp_path)
    store.save(record())
    path = store.save_samples("calibration-w-1", [{"source": "host_stats", "us": 1}])
    assert path.name == "calibration-w-1-machine.jsonl.gz" and [r["id"] for r in store.records()] == ["calibration-w-1"]


def test_a_trigger_of_zero_is_still_judged_never_a_crash():
    t = {"table": "t", "dead": 10, "trigger": 0.0, "vacuuming": False, "since_vacuum_s": 3600}
    assert "autovacuum is behind on t" in cal.vacuum_backlog([t])[0]



def test_fit_names_its_expected_misfits_and_only_grown_data_is_fixed_by_a_reload():
    grew = cal.fit(record(), current(database_bytes=45e9), now=9000.0)
    assert grew["expected_kinds"] == ["grew"] and cal.only_grew(grew)
    assert not cal.only_grew(cal.fit(record(), current(database_bytes=20e9), now=9000.0))        # smaller
    old_and_grown = cal.fit(record(span_wall=[0.0, 1.0]), current(database_bytes=45e9), now=30 * 86_400.0)
    assert old_and_grown["expected_kinds"] == ["too_old", "grew"] and not cal.only_grew(old_and_grown)
    changed = cal.fit(record(), current(database_bytes=45e9, engine="PostgreSQL 18"), now=9000.0)
    assert not cal.only_grew(changed)                                                            # a reload cannot fix that
