"""The standard way to run scenarios against the common workload: one pytest session, the workload
started once, every scenario attached to it in the order given, a cooldown and a health check
between them, the workload stopped once at the end (control/common_workload.py and the session
fixture in resilience_tests/test_scenarios.py), and the whole session on index.html."""

from __future__ import annotations

from pathlib import Path

import pytest

from resilience_tests.control import common_workload as cw
from resilience_tests.control.common_workload import CommonWorkload
from resilience_tests.control.profile import load_profile

REPO = Path(__file__).resolve().parents[1]
ENV = load_profile("e2-u22-3")
# the real calibration steps, for the calibration tests below (the `calls` fixture stands in for them)
REAL_ENSURE, REAL_CHECK = CommonWorkload.ensure_calibration, CommonWorkload.check_calibration
STAND_IN = {"id": "calibration-stand-in", "status": "accepted"}


@pytest.fixture
def calls(monkeypatch, tmp_path):
    log: list = []
    folder = tmp_path / "workload-1"

    def start(env, config, node=None, fresh_load=False):
        log.append(("start", config) + (("fresh load",) if fresh_load else ()))
        return folder

    def wait_until_running(f, timeout_s):
        log.append(("wait_until_running",))

    def stop(f, by="runner"):
        log.append(("stop", by))
        return {"state": "stopped", "baseline_valid": False,
                "end_checks": {"rpo_txn": 0, "phantom": 0, "partial_commits": 0, "tpcc_consistency_violations": 0}}

    monkeypatch.setattr(cw.client, "start", start)
    monkeypatch.setattr(cw.client, "wait_until_running", wait_until_running)
    monkeypatch.setattr(cw.client, "stop", stop)
    monkeypatch.setattr(cw.client, "info", lambda f: {"settings": {"workload_used": {
        "profile": "tpcc", "concurrency": 64, "rate_tps": 60.0, "tpcc": {"warehouses": 283}}}})
    monkeypatch.setattr(cw, "wait_for_health", lambda w, t: log.append(("health",)) or [])
    monkeypatch.setattr(cw.time, "sleep", lambda s: log.append(("cooldown", s)))
    # a calibration that fits (the calibration's own steps are tested below)
    monkeypatch.setattr(CommonWorkload, "ensure_calibration", lambda self: setattr(self, "calibration", STAND_IN))
    monkeypatch.setattr(CommonWorkload, "check_calibration", lambda self, sid: [])
    return log


def workload(**kw):
    return CommonWorkload(ENV, ENV.nodes[0], config_path="workloads/oltp-common.yaml", say=lambda *a: None, **kw)


def test_started_once_checked_before_each_scenario_and_stopped_once(calls):
    w = workload(cooldown_s=60)
    w.start()
    assert w.before_scenario("NL-N-I03a") == [] and w.before_scenario("NL-N-I03b") == []
    w.stop()
    assert calls == [("start", "workloads/oltp-common.yaml"), ("wait_until_running",),
                     ("health",), ("cooldown", 60), ("health",), ("stop", "pytest session")]
    s = w.summary()
    assert s["profile"] == "tpcc" and s["clerks"] == 64 and s["state"] == "stopped" and s["end_checks"]["rpo_txn"] == 0
    assert s["grafana_link"].startswith("http://10.11.21.13:3000/d/resilience-run?") and "var-env=e2-u22-3" in s["grafana_link"]


def test_a_workload_that_does_not_recover_is_named(calls, monkeypatch):
    monkeypatch.setattr(cw, "wait_for_health", lambda w, t: ["no sample for 40 s"])
    w = workload()
    w.start()
    assert w.before_scenario("NL-N-I03a") == ["no sample for 40 s"]
    assert "not healthy before NL-N-I03a: no sample for 40 s" in w.unhealthy


def test_a_workload_the_session_did_not_start_is_never_stopped(calls, monkeypatch, tmp_path):
    monkeypatch.setattr(cw, "find_folder", lambda p, n: tmp_path / "running")
    w = CommonWorkload(ENV, ENV.nodes[0], config_path=None, say=lambda *a: None)
    w.start()
    w.stop()
    assert not w.started_here and not any(c[0] in ("start", "stop") for c in calls)


# --- the whole pytest session --------------------------------------------------------------------


def test_one_pytest_session_runs_the_scenarios_in_order_on_one_workload_and_writes_index_html(
        calls, monkeypatch, pytester, tmp_path):
    """pytest test_scenarios.py --common-workload ... --scenario NL-N-I03b --scenario NL-N-I03a: the
    workload started once, the scenarios attached in the order given, stopped once, and the
    session's index.html with the common workload on it."""
    import resilience_tests.test_scenarios as ts
    ran = []

    async def run_item(item, profile, options):
        ran.append((item.scenario.id, options.attach_workload))
        run = tmp_path / f"{item.scenario.id}-run"
        run.mkdir(exist_ok=True)
        (run / "results.json").write_text('{"status": "passed", "scenario": {"id": "%s"}}' % item.scenario.id)
        return {"run_id": run.name, "status": "passed", "error": None, "evidence_dir": str(run),
                "measured": {}}
    monkeypatch.setattr(ts, "run_item", run_item)
    monkeypatch.setattr(ts, "render_run", lambda d: Path(d) / "report.html")
    pytester.chdir()
    result = pytester.runpytest_inprocess(
        str(REPO / "resilience_tests" / "test_scenarios.py"), "--rootdir", str(REPO), "-p", "no:cacheprovider",
        "--env", "e2-u22-3", "--common-workload", "workloads/oltp-common.yaml", "--cooldown", "5",
        "--scenario", "NL-N-I03b", "--scenario", "NL-N-I03a", "-q")
    result.assert_outcomes(passed=2)
    assert ran == [("NL-N-I03b", True), ("NL-N-I03a", True)]                 # in the order given, attached
    assert [c[0] for c in calls].count("start") == 1 and [c[0] for c in calls].count("stop") == 1
    assert calls[-1] == ("stop", "pytest session") and ("cooldown", 5.0) in calls
    index = next(Path(pytester.path).glob("reports/*/index.html")).read_text()
    assert "Common workload (one for the whole session)" in index and "283 warehouses" in index
    assert "the whole session in Grafana" in index and "NL-N-I03a" in index and "NL-N-I03b" in index


# --- calibrated normal in the session (specs/011-calibrated-normal) ----------------------------------------

from resilience_tests.execution.workload import calibration as cal   # noqa: E402

NORMAL = {"60": {"window_s": 60, "high_normal_p99_ms": 95.0, "low_normal_tps": 1150.0}}


def fp(**over):
    f = {"engine": "PostgreSQL 17.11", "settings": {"max_wal_size": "1024"}, "machine": {"cpus": 8, "mem_kb": 1},
         "limits": {}, "workload": {"used": {"rate_tps": 1200}}, "run_settings": {}}
    f.update(over)
    f["static_hash"] = cal.static_hash(f)
    return {**f, "database_bytes": 38e9, "dead_share": 0.01, "vacuum": []}


def record(rid="calibration-a-1", status="accepted", database_bytes=(37e9, 39e9)):
    import time as _t
    return {"format": cal.FORMAT, "id": rid, "created_wall": _t.time(), "status": status, "reasons": [],
            "span_wall": [_t.time() - 7200, _t.time() - 60], "workload": {"file": "oltp-common.yaml"},
            "fingerprint": cal.stored_fingerprint(fp()), "normal": NORMAL,
            "ranges": {"database_bytes": list(database_bytes), "dead_share": [0.005, 0.03]}}


@pytest.fixture
def session(calls, monkeypatch, tmp_path):
    monkeypatch.setattr(CommonWorkload, "ensure_calibration", REAL_ENSURE)
    monkeypatch.setattr(CommonWorkload, "check_calibration", REAL_CHECK)
    env = ENV.model_copy(update={"driver_host": ENV.driver_host.model_copy(update={"run_dir": str(tmp_path / "runs")})})
    state = {"current": fp(), "made": [], "outstanding": []}

    def make(**kw):
        def calibrate(why):
            r = record(rid=f"calibration-made-{len(state['made']) + 1}", database_bytes=(37e9, 45e9))
            state["made"].append(why)
            cal.CalibrationStore(env.driver_host.run_dir).save(r)
            return r
        return CommonWorkload(env, env.nodes[0], config_path="workloads/oltp-common.yaml", say=lambda *a: None,
                              fingerprint_fn=lambda: state["current"], calibrate_fn=calibrate,
                              outstanding_fn=lambda: state["outstanding"], **kw)
    return env, state, make


def test_a_stored_fitting_calibration_is_used_and_listed(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make()
    w.start()
    assert w.calibration["id"] == "calibration-a-1" and w.refusal is None and state["made"] == []
    assert w.before_scenario("NL-N-I03a") == []
    assert w.summary()["calibrations"][0]["id"] == "calibration-a-1"


def test_no_calibration_and_no_option_fails_the_first_scenario_with_the_command(session):
    env, state, make = session
    w = make()
    w.start()
    problems = w.before_scenario("NL-N-I03a")
    assert problems and "no usable calibration" in problems[0] and "calibrate --env e2-u22-3" in problems[0]
    assert w.unhealthy.startswith("not run before NL-N-I03a: no usable calibration") and state["made"] == []


def test_no_calibration_with_the_option_calibrates_first_then_runs(session):
    env, state, make = session
    w = make(calibrate_if_needed=True)
    w.start()
    assert state["made"] == ["at session start: none was taken for this database state"]
    assert w.calibration["id"] == "calibration-made-1" and w.before_scenario("NL-N-I03a") == []


def test_grown_data_is_re_calibrated_only_under_the_guards(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make(calibrate_if_needed=True)
    w.start()
    state["current"] = {**fp(), "database_bytes": 41e9}             # grew past 39 GB during the session
    state["outstanding"] = ["an injection"]
    assert "outstanding change" in w.before_scenario("NL-N-I03b")[0]  # a dirty target: never measured
    assert state["made"] == []
    state["outstanding"] = []                                        # the target is clean again
    assert w.before_scenario("NL-N-I03c") == []
    assert state["made"] == ["before NL-N-I03c: the database grew to 41.00 GB, past the calibrated range 37.00-39.00 GB"]
    assert w.calibration["id"] == "calibration-made-1"
    assert [c["id"] for c in w.summary()["calibrations"]] == ["calibration-a-1", "calibration-made-1"]


def test_grown_data_without_the_option_stops_with_the_command(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make()
    w.start()
    state["current"] = {**fp(), "database_bytes": 41e9}
    assert "no usable calibration" in w.before_scenario("NL-N-I03b")[0] and state["made"] == []


def test_an_unexpected_change_stops_the_session_naming_it_and_is_never_re_calibrated(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make(calibrate_if_needed=True)
    w.start()
    state["current"] = fp(settings={"max_wal_size": "4096"})          # someone changed the server's settings
    problems = w.before_scenario("NL-N-I03b")
    assert "changed during the session" in problems[0] and "max_wal_size '1024' -> '4096'" in problems[0]
    assert state["made"] == [] and "not healthy before NL-N-I03b" in w.unhealthy


def test_a_calibration_made_at_start_that_is_refused_is_never_used(session, monkeypatch):
    env, state, make = session
    w = make(calibrate_if_needed=True)
    w.calibrate_fn = lambda why: {"id": "calibration-bad", "status": "refused", "reasons": ["did not keep up"]}
    w.start()
    assert w.calibration is None and "is refused and cannot be used: did not keep up" in w.refusal


# --- a dead-row backlog before a scenario: waited out, never a reason to skip the rest ----------------

BEHIND = {"table": "resilience_tpcc.stock", "dead": 9_000_000, "trigger": 5_638_061, "vacuuming": False,
          "since_vacuum_s": 9_000}


def with_vacuum(tables):
    return {**fp(), "vacuum": tables}


def test_without_a_backlog_a_scenario_does_not_wait(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make()
    w.start()
    assert w.before_scenario("NL-N-I03a") == [] and w.backlog_waits == []


def test_a_backlog_that_clears_is_waited_out_and_the_scenario_runs(session, monkeypatch):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make(backlog_wait_s=900, backlog_poll_s=30)
    w.start()
    looks = iter([with_vacuum([BEHIND]), with_vacuum([BEHIND]), with_vacuum([BEHIND]), with_vacuum([])])
    w.fingerprint_fn = lambda: next(looks)
    assert w.before_scenario("NL-N-I03c") == [] and w.unhealthy is None
    assert w.backlog_waits == [{"scenario": "NL-N-I03c", "waited_s": 90.0, "cleared": True,
                                "backlog": w.backlog_waits[0]["backlog"], "still": []}]
    assert "autovacuum is behind on resilience_tpcc.stock" in w.backlog_waits[0]["backlog"][0]


def test_a_backlog_that_stays_skips_only_that_scenario_and_the_next_one_is_checked_again(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make(backlog_wait_s=120, backlog_poll_s=30)
    w.start()
    state["current"] = with_vacuum([BEHIND])
    problems = w.before_scenario("NL-N-I03c")
    assert "autovacuum did not catch up within 2 min before NL-N-I03c" in problems[0]
    assert "session goes on" in problems[0] and w.unhealthy is None          # the rest are not skipped
    assert w.not_run == [{"scenario": "NL-N-I03c", "reason": problems[0]}]
    assert w.backlog_waits[0]["waited_s"] == 120 and w.backlog_waits[0]["cleared"] is False
    state["current"] = with_vacuum([])                                        # autovacuum caught up meanwhile
    assert w.before_scenario("NL-N-I03d") == [] and w.summary()["not_run"][0]["scenario"] == "NL-N-I03c"


def test_an_unexpected_change_during_a_backlog_still_stops_the_session(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    w = make(backlog_wait_s=60, backlog_poll_s=30)
    w.start()
    state["current"] = {**fp(settings={"max_wal_size": "4096"}), "vacuum": [BEHIND]}
    problems = w.before_scenario("NL-N-I03c")
    assert "changed during the session" in problems[0] and "not healthy before NL-N-I03c" in w.unhealthy
    assert w.backlog_waits == []                                              # no point waiting: it does not fix itself


def test_a_backlog_at_session_start_is_waited_out_before_the_first_scenario(session):
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    state["current"] = with_vacuum([BEHIND])
    w = make(backlog_wait_s=60, backlog_poll_s=30)
    w.start()
    assert w.refusal is None and w.calibration["id"] == "calibration-a-1"     # not refused at the start
    looks = iter([with_vacuum([BEHIND]), with_vacuum([])])                    # still behind, then caught up
    w.fingerprint_fn = lambda: next(looks)
    assert w.before_scenario("NL-N-I03a") == [] and w.backlog_waits[0]["cleared"] is True


# --- reloading the data inside a session (--fresh-load, --reload-if-grown, --reload-before-each-scenario) ---

def reloading(session, monkeypatch, ended=None, after=None):
    """A session whose workload start resets the data to the loaded size (fits the calibration)."""
    env, state, make = session
    cal.CalibrationStore(env.driver_host.run_dir).save(record())
    starts, stops = [], []

    def start(env_name, config, node=None, fresh_load=False):
        starts.append(fresh_load)
        state["current"] = after or fp()                       # 38 GB: inside the calibrated 37-39 GB
        return Path(f"/runs/workload-oltp-common-{len(starts)}")

    def stop(folder, by="runner"):
        stops.append((str(folder), by))
        return ended if ended is not None else {"state": "stopped", "baseline_valid": True,
                                                "end_checks": {"rpo_txn": 0, "phantom": 0, "partial_commits": 0,
                                                               "tpcc_consistency_violations": 0}}
    monkeypatch.setattr(cw.client, "start", start)
    monkeypatch.setattr(cw.client, "stop", stop)
    return env, state, make, starts, stops


def test_fresh_load_reloads_when_the_session_starts_the_workload(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    make(fresh_load=True).start()
    assert starts == [True]
    make().start()
    assert starts == [True, False]


def test_grown_data_is_reloaded_instead_of_re_calibrated_and_the_same_calibration_fits(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make(reload_if_grown=True, calibrate_if_needed=True)
    w.start()
    state["current"] = {**fp(), "database_bytes": 45e9}         # grew past 37-39 GB during the scenarios
    assert w.before_scenario("NL-N-I03c") == [] and w.unhealthy is None
    assert starts == [False, True] and stops == [("/runs/workload-oltp-common-1", "pytest session (reload)")]
    assert state["made"] == []                                  # no 2-hour re-calibration
    assert w.calibration["id"] == "calibration-a-1" and w.folder.name == "workload-oltp-common-2"
    r = w.summary()["reloads"][0]
    assert r["fits"] is True and "grew to 45.00 GB" in r["why"] and r["ended"]["end_checks"]["rpo_txn"] == 0


def test_a_reload_never_hides_a_failed_end_check_of_the_workload_it_ended(session, monkeypatch):
    bad = {"state": "stopped", "baseline_valid": True,
           "end_checks": {"rpo_txn": 3, "phantom": 0, "partial_commits": 0, "tpcc_consistency_violations": 0}}
    env, state, make, starts, stops = reloading(session, monkeypatch, ended=bad)
    w = make(reload_if_grown=True)
    w.start()
    state["current"] = {**fp(), "database_bytes": 45e9}
    w.before_scenario("NL-N-I03c")
    assert any("failed end checks" in p and "'rpo_txn': 3" in p for p in w.summary()["problems"])


def test_only_grown_data_is_reloaded_not_an_old_calibration_or_a_changed_setting(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make(reload_if_grown=True)
    w.start()
    state["current"] = {**fp(settings={"max_wal_size": "4096"}), "database_bytes": 45e9}
    problems = w.before_scenario("NL-N-I03c")
    assert "changed during the session" in problems[0] and stops == []    # a reload cannot fix that


def test_a_reload_is_refused_with_an_outstanding_change_and_for_a_workload_it_did_not_start(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make(reload_if_grown=True)
    w.start()
    state["outstanding"] = ["an un-reverted fault"]
    state["current"] = {**fp(), "database_bytes": 45e9}
    assert "outstanding change" in w.before_scenario("NL-N-I03c")[0] and stops == []
    w2 = make(reload_if_grown=True)
    w2.folder, w2.started_here, w2.calibration = Path("/runs/theirs"), False, record()
    state["outstanding"] = []
    assert "did not start the common workload" in w2._reload("test")[0] and stops == []


def test_after_a_reload_the_calibration_must_fit_again_or_the_session_stops(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch, after={**fp(), "database_bytes": 30e9})
    w = make(reload_if_grown=True)
    w.start()                                       # 30 GB at the start too: the stored record does not fit
    assert w.refusal is not None
    env2, state2, make2, starts2, stops2 = reloading(session, monkeypatch)
    w = make2(reload_if_grown=True)
    w.start()
    state2["current"] = {**fp(), "database_bytes": 45e9}
    monkeypatch.setattr(cw.client, "start", lambda *a, **k: (state2.update(current={**fp(), "database_bytes": 30e9})
                                                           or Path("/runs/workload-oltp-common-9")))
    problems = w.before_scenario("NL-N-I03c")
    assert "still does not fit" in problems[0] and "smaller than the calibrated range" in problems[0]
    assert "not healthy before NL-N-I03c" in w.unhealthy


def test_reload_before_each_scenario_gives_every_scenario_after_the_first_fresh_data(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make(fresh_load=True, reload_before_each=True)
    w.start()
    for sid in ("NL-N-I03a", "NL-N-I03b", "NL-N-I03c", "NL-N-I03d"):
        assert w.before_scenario(sid) == []
    assert starts == [True, True, True, True] and len(stops) == 3          # no reload before the first
    assert [r["why"] for r in w.summary()["reloads"]] == ["before NL-N-I03b", "before NL-N-I03c", "before NL-N-I03d"]


# --- a scenario's starting size (Scenario.max_data_growth_pct, NL-N-I06a/b/e/f) ---------------------

def test_a_scenario_with_a_starting_size_runs_without_a_reload_while_the_data_is_near_the_loaded_size(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make()
    w.start()                                                    # 38 GB: 2.7% above the loaded 37 GB
    assert w.before_scenario("NL-N-I06b", max_data_growth_pct=5) == [] and stops == []
    assert w.summary()["size_checks"] == [{"scenario": "NL-N-I06b", "max_pct": 5, "growth_pct": 2.7, "reloaded": False}]


def test_data_grown_past_a_scenarios_starting_size_is_reloaded_before_it_though_the_calibration_still_fits(
        session, monkeypatch):
    """15-16 Dec 2026: the 6b lines were set on freshly loaded data; after other scenarios the data
    is larger, the dump runs longer and costs more -- the same scenario would fail on size alone."""
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make()
    w.start()
    state["current"] = {**fp(), "database_bytes": 39e9}         # 5.4% above 37 GB, inside the calibrated range
    assert w.before_scenario("NL-N-I03a") == [] and stops == []  # a scenario without the rule: no reload
    assert w.before_scenario("NL-N-I06b", max_data_growth_pct=5) == [] and w.unhealthy is None
    assert starts == [False, True] and len(stops) == 1           # reloaded with a fresh load
    r = w.summary()["reloads"][0]
    assert "before NL-N-I06b" in r["why"] and "5.4% above the 37.00 GB" in r["why"]
    assert w.summary()["size_checks"][-1]["reloaded"] is True


def test_a_session_that_cannot_reload_does_not_run_only_that_scenario(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make()
    w.start()
    w.started_here = False                                       # attached to someone else's workload
    state["current"] = {**fp(), "database_bytes": 39e9}
    problems = w.before_scenario("NL-N-I06b", max_data_growth_pct=5)
    assert "NL-N-I06b is not run" in problems[0] and "cannot reload" in problems[0] and stops == []
    assert w.unhealthy is None and w.not_run[0]["scenario"] == "NL-N-I06b"   # the session goes on
    assert w.before_scenario("NL-N-I03a") == []


def test_an_unknown_size_never_counts_as_within_the_starting_size(session, monkeypatch):
    env, state, make, starts, stops = reloading(session, monkeypatch)
    w = make()
    w.start()
    state["current"] = {**fp(), "database_bytes": None}
    problems = w.before_scenario("NL-N-I06b", max_data_growth_pct=5)
    assert problems and "cannot be checked" in problems[0] and stops == []


def test_the_growth_check_is_against_the_calibrations_loaded_size():
    r = record(database_bytes=(30e9, 39.5e9))
    assert cal.loaded_bytes(r) == 30e9
    assert cal.data_growth(r, 30.9e9, 5) == {"ok": True, "growth_pct": 3.0, "size": 30.9e9, "loaded": 30e9, "why": None}
    over = cal.data_growth(r, 36.2e9, 5)
    assert over["ok"] is False and over["growth_pct"] == 20.67 and "36.20 GB, 20.7% above the 30.00 GB" in over["why"]
    assert cal.data_growth(r, None, 5)["ok"] is False
    assert cal.data_growth({"ranges": {}}, 30e9, 5)["ok"] is False


def run_session(calls, monkeypatch, pytester, tmp_path, *args):
    import resilience_tests.test_scenarios as ts
    ran = []

    async def run_item(item, profile, options):
        ran.append((item.scenario.id, options.allow_data_growth))
        run = tmp_path / f"{item.scenario.id}-run-{len(ran)}"
        run.mkdir(exist_ok=True)
        (run / "results.json").write_text('{"status": "passed", "scenario": {"id": "%s"}}' % item.scenario.id)
        return {"run_id": run.name, "status": "passed", "error": None, "evidence_dir": str(run), "measured": {}}
    monkeypatch.setattr(ts, "run_item", run_item)
    monkeypatch.setattr(ts, "render_run", lambda d: Path(d) / "report.html")
    pytester.chdir()
    result = pytester.runpytest_inprocess(
        str(REPO / "resilience_tests" / "test_scenarios.py"), "--rootdir", str(REPO), "-p", "no:cacheprovider",
        "--env", "e2-u22-3", "--common-workload", "workloads/oltp-common.yaml", "--cooldown", "5", *args, "-q")
    return result, ran


def test_repeat_runs_the_scenarios_in_rounds_on_one_workload(calls, monkeypatch, pytester, tmp_path):
    result, ran = run_session(calls, monkeypatch, pytester, tmp_path,
                              "--repeat", "3", "--scenario", "NL-N-I03b", "--scenario", "NL-N-I03a")
    result.assert_outcomes(passed=6)
    assert [sid for sid, _ in ran] == ["NL-N-I03b", "NL-N-I03a"] * 3
    assert [c[0] for c in calls].count("start") == 1 and [c[0] for c in calls].count("stop") == 1   # one workload


def test_allow_data_growth_runs_a_scenario_with_a_starting_size_without_a_reload(calls, monkeypatch, pytester, tmp_path):
    """Without the option the stand-in calibration (no loaded size) means 6b is not run; with it, 6b
    runs on whatever data there is, twice, never reloaded, and the run is told so."""
    result, ran = run_session(calls, monkeypatch, pytester, tmp_path, "--scenario", "NL-N-I06b")
    result.assert_outcomes(failed=1)
    assert ran == [] and not any(c[0] == "start" and "fresh load" in c for c in calls[1:])
    calls.clear()
    result, ran = run_session(calls, monkeypatch, pytester, tmp_path,
                              "--allow-data-growth", "--repeat", "2", "--scenario", "NL-N-I06b")
    result.assert_outcomes(passed=2)
    assert ran == [("NL-N-I06b", True), ("NL-N-I06b", True)]
    assert [c[0] for c in calls].count("start") == 1 and [c[0] for c in calls].count("stop") == 1   # no reload
