"""The calibration run (resilience_tests/control/calibrate.py) with a fake workload folder, adapter
and clock: what it refuses before measuring, and how a span becomes an accepted, refused or flagged
record."""

from __future__ import annotations

import asyncio
import json

import pytest

from resilience_tests.control import calibrate as cb
from resilience_tests.control.ledger import InjectionLedger
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.probes import service_load
from resilience_tests.execution.workload import calibration as cal
from resilience_tests.execution.workload.histogram import latency_histogram
from resilience_tests.execution.workload.service import state as st
from tests.test_attached_workload import folder_with as _folder_with

T0 = 1_800_000_000.0
USED = {"profile": "tpcc", "concurrency": 64, "rate_tps": 1200.0}


def samples(seconds, commits=1200, lat=(2.0, 4.0, 6.0, 8.0, 10.0), start=T0):
    return [{"t_wall": start + i + 1, "interval_s": 1.0, "part": "measured", "commits": commits, "errors": 0,
             "latency_hist": latency_histogram(lat)} for i in range(seconds)]


def folder_with(path, **kw):
    path.mkdir(parents=True, exist_ok=True)
    return _folder_with(path, **kw)


class FakeAdapter:
    def __init__(self, change_after=None, dead=0.01, vacuum=()):
        self.calls, self.change_after, self.dead, self.vacuum = 0, change_after, dead, list(vacuum)

    async def state_fingerprint(self):
        self.calls += 1
        settings = {"max_wal_size": "1024"}
        if self.change_after is not None and self.calls > self.change_after:
            settings["work_mem"] = "65536"                  # someone changed it during the calibration
        return {"engine": "PostgreSQL 17.11", "settings": settings, "database_bytes": 38e9 + self.calls * 1e6,
                "dead_share": self.dead, "vacuum": self.vacuum}


@pytest.fixture
def setup(tmp_path, monkeypatch):
    async def machine(node):
        return {"machine": {"cpus": 8, "mem_kb": 15990000}, "limits": {"MemoryMax": "infinity"}}
    monkeypatch.setattr(service_load, "machine_fingerprint", machine)
    profile = load_profile("e2-u22-3")
    profile = profile.model_copy(update={"driver_host": profile.driver_host.model_copy(update={"run_dir": str(tmp_path)})})
    return profile, tmp_path


def run(profile, folder, minutes=30.0, adapter=None, lengths=(120, 600), store=None):
    now = {"t": T0}

    def clock():
        return now["t"]

    async def sleep(seconds):
        now["t"] += max(seconds, 1.0)

    store = store or cal.CalibrationStore(profile.driver_host.run_dir)
    lines = []
    record = asyncio.run(cb.calibrate(profile, profile.nodes[0], folder, "workloads/oltp-common.yaml", minutes,
                                      lengths=lengths, adapter=adapter or FakeAdapter(), store=store, say=lines.append,
                                      clock=clock, sleep=sleep, samplers=False))
    return record, store, lines


def test_a_kept_up_span_is_accepted_and_stored(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    record, store, lines = run(profile, folder)
    assert record["status"] == "accepted" and record["reasons"] == []
    assert set(record["normal"]) == {"60", "120"}          # 30 min: 600 s windows not served
    assert record["normal"]["120"]["low_normal_tps"] == pytest.approx(1200.0)
    assert record["ranges"]["database_bytes"][0] < record["ranges"]["database_bytes"][1]
    assert record["fingerprint"]["static_hash"] and record["workload"]["file"] == "oltp-common.yaml"
    saved = json.loads(store.path(record["id"]).read_text())
    assert saved["status"] == "accepted" and "ACCEPTED" in lines[-1]
    assert cb.EXIT[record["status"]] == 0


def test_a_span_that_did_not_keep_up_is_refused(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800, commits=1000), used=USED)
    record, store, _ = run(profile, folder)
    assert record["status"] == "refused" and "of its rate" in record["reasons"][0]
    assert store.path(record["id"]).exists()               # kept as evidence, never used
    assert cb.EXIT["refused"] == 1


def test_a_drifted_calibration_is_flagged_and_used_only_once_approved(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    first, store, _ = run(profile, folder)
    slower = folder_with(tmp / "w2", samples=samples(1800, lat=(2.0, 4.0, 6.0, 8.0, 14.0)), used=USED)
    second, _, lines = run(profile, slower, store=store)
    assert second["status"] == "flagged" and "moved +" in second["reasons"][0]
    assert second["previous"]["id"] == first["id"] and "--approve" in lines[-1]
    assert store.approve(second["id"], by="tester")["status"] == "approved"


def test_a_calibration_at_another_rate_is_not_compared_with_the_previous_one(setup):
    """9 Dec 2026: the capacity record changed, so the rate went from 1,997 to 896 TPS. A different
    rate is a different database state (static fingerprint); comparing the two flagged a clean
    calibration as 'drifted -53%'. The drift guard compares only with the same state (FR-007)."""
    profile, tmp = setup
    run(profile, folder_with(tmp / "w", samples=samples(1800), used=USED))
    half = {**USED, "rate_tps": 600.0}
    second, _, _ = run(profile, folder_with(tmp / "w2", samples=samples(1800, commits=600), used=half))
    assert second["status"] == "accepted", second["reasons"]
    assert second["previous"]["id"] is None and second["previous"]["drift"] == {}


def test_an_outstanding_ledger_entry_refuses_before_measuring(setup):
    profile, tmp = setup
    ledger = InjectionLedger(tmp / "injection-ledger.jsonl")
    ledger.intent(run_id="r1", env_profile=profile.name, fault_type="server_settings", driver="os_ssh",
                  node=profile.nodes[0].name, detail={})
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    adapter = FakeAdapter()
    record, _, _ = run(profile, folder, adapter=adapter)
    assert record["status"] == "refused" and "outstanding" in record["reasons"][0] and adapter.calls == 0


def test_a_dead_row_backlog_refuses_before_measuring(setup):
    """Even with no earlier calibration to compare with: autovacuum behind on a table now."""
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    behind = {"table": "resilience_tpcc.stock", "dead": 9_000_000, "trigger": 5_638_061, "vacuuming": False,
              "since_vacuum_s": 9_000}
    record, _, _ = run(profile, folder, adapter=FakeAdapter(vacuum=[behind]))
    assert record["status"] == "refused" and "autovacuum is behind on resilience_tpcc.stock" in record["reasons"][0]


def test_a_state_change_during_the_calibration_refuses_it(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    record, _, _ = run(profile, folder, adapter=FakeAdapter(change_after=5))
    assert record["status"] == "refused" and "changed during the calibration" in record["reasons"][0]
    assert "work_mem" in record["reasons"][0]


def test_a_workload_that_stops_during_the_calibration_refuses_it(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", state=st.STOPPED, samples=samples(1800), used=USED)
    record, _, _ = run(profile, folder)
    assert record["status"] == "refused" and "not running" in record["reasons"][0]


def test_the_lengths_served_come_from_the_catalog_baselines():
    lengths = cb.baseline_lengths()
    assert 120.0 in lengths and all(x > 0 for x in lengths)


def test_a_scenario_running_on_the_workload_refuses_before_measuring(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    st.write_mark(folder, "run_start", run_id="r1", scenario="NL-N-I02c", t_wall=T0 - 60)
    adapter = FakeAdapter()
    record, _, _ = run(profile, folder, adapter=adapter)
    assert record["status"] == "refused" and "NL-N-I02c" in record["reasons"][0] and adapter.calls == 0


def test_a_scenario_that_ran_during_the_span_refuses_it(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    st.write_mark(folder, "run_start", run_id="r2", scenario="NL-N-I03a", t_wall=T0 + 600)
    st.write_mark(folder, "run_end", run_id="r2", scenario="NL-N-I03a", t_wall=T0 + 900)
    record, _, _ = run(profile, folder)
    assert record["status"] == "refused" and "during the calibration" in record["reasons"][0]


def test_the_record_carries_the_machines_figures(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(1800), used=USED)
    record, _, lines = run(profile, folder)
    assert "machine" in record and record["machine"]["samples"] == {"host_stats": 0, "service_load": 0}
    assert "machine (median): CPU busy not measured" in lines[-1]            # nothing sampled: said so, never 0


def test_the_withdraw_command_needs_a_reason_and_takes_the_record_out_of_use(setup, monkeypatch, capsys):
    profile, tmp = setup
    first, store, _ = run(profile, folder_with(tmp / "w", samples=samples(1800), used=USED))
    monkeypatch.setattr(cb, "load_profile", lambda name: profile)
    with pytest.raises(SystemExit):
        cb.main(["--env", "e2-u22-3", "--withdraw", first["id"]])          # no reason: refused
    assert store.load(first["id"])["status"] == "accepted"
    assert cb.main(["--env", "e2-u22-3", "--withdraw", first["id"], "--reason", "disturbed span"]) == 0
    assert store.load(first["id"])["status"] == "withdrawn"
    assert "withdrawn by" in capsys.readouterr().out


def test_a_scenario_starting_during_the_calibration_stops_it_at_once_not_after_two_hours(setup):
    profile, tmp = setup
    folder = folder_with(tmp / "w", samples=samples(7200), used=USED)
    now = {"t": T0}

    async def sleep(seconds):
        now["t"] += max(seconds, 1.0)
        if now["t"] >= T0 + 300 and not st.read_marks(folder):          # 5 min in, a scenario starts
            st.write_mark(folder, "run_start", run_id="r3", scenario="NL-N-I02c", t_wall=now["t"])
    lines: list = []
    record = asyncio.run(cb.calibrate(profile, profile.nodes[0], folder, "workloads/oltp-common.yaml", 120.0,
                                      lengths=(120, 600), adapter=FakeAdapter(), store=cal.CalibrationStore(tmp),
                                      say=lines.append, clock=lambda: now["t"], sleep=sleep, samplers=False))
    assert record["status"] == "refused" and "NL-N-I02c" in record["reasons"][0]
    assert now["t"] - T0 < 7 * 60                                          # stopped within minutes, not after 2 h


def test_a_record_names_every_constant_it_was_judged_by(setup):
    profile, tmp = setup
    record, _, _ = run(profile, folder_with(tmp / "w", samples=samples(1800), used=USED))
    assert {"baseline_p99_factor", "baseline_tps_share", "vacuum_behind_factor", "vacuum_behind_s"} <= set(record["constants"])
