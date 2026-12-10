"""Reports (Arch §10.4; spec specs/002-test-reports-html-junit): JUnit XML, the P0 gate and the
HTML pages. Every rule about honest reporting has a test that fails for the reason under test
(Constitution III): a run without `passed` is never a pass, NOT_MEASURED is never a value."""

from __future__ import annotations

import datetime as dt
import json
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from resilience_tests.reporting import gate
from resilience_tests.reporting.cases import ReportCase, case_from_run, case_from_skip
from resilience_tests.reporting.evidence import load_run
from resilience_tests.reporting.html import render_index, render_run, render_unit_summary
from resilience_tests.reporting.junit import build_junit, write_junit
from resilience_tests.reporting.view import MAX_POINTS, build_run_view, classify

NOW = dt.datetime(2026, 10, 7, 9, 0, tzinfo=dt.UTC)
S = 1_000_000_000            # ns per second
BASE = 50 * S


def write_run(tmp: Path, *, status="passed", priority="P0", rules=None, measured=None, error=None,
              not_measured=None, events=None, phases=None, disclosures=None, cycles=None, sid="NL-C-01",
              name="run") -> Path:
    d = tmp / name
    d.mkdir()
    results = {
        "run_id": f"{sid}-20261007T090000Z-abcdef", "status": status, "error": error,
        "scenario": {"id": sid, "name": "Immediate process termination", "priority": priority,
                     "category": sid[:4], "accept": []},
        "environment": {"profile": "e2-dedicated-vm", "class": "E2"},
        "target": {"node": "shaktidb-standalone", "role": "standalone"},
        "phases": phases if phases is not None else [{"phase": "init", "outcome": "ok", "duration_s": 1.5, "error": None}],
        "verdict": None if rules is None else {"passed": status == "passed", "results": rules},
        "measured": measured or {}, "facts": {"not_measured": not_measured or {}, "cycles": cycles or []},
        "disclosures": disclosures or ["Baseline reset is not configured here."],
        "timing": {"t0_mono_ns": BASE + 10 * S},
    }
    if status != "no_result":
        (d / "results.json").write_text(json.dumps(results))
    if events is not None:
        (d / "events.jsonl").write_text("\n".join(json.dumps(e) for e in events) + "\n")
    return d


def ev(kind, t_s, source="orchestrator", **data):
    return {"kind": kind, "source": source, "t_mono_ns": int(BASE + t_s * S), "data": data}


PASS_RULE = {"predicate": "rpo_txn == 0", "outcome": "pass", "values": {"rpo_txn": 0}, "margin": 0.0, "reason": None}
FAIL_RULE = {"predicate": "rto_first_write_s <= 60", "outcome": "fail", "values": {"rto_first_write_s": 75.2},
             "margin": -15.2, "reason": None}
NM_RULE = {"predicate": "relations_left_unvacuumed == 0", "outcome": "not_measured",
           "values": {"relations_left_unvacuumed": "NOT_MEASURED"}, "margin": None,
           "reason": "relations_left_unvacuumed was not measured: no relation became eligible"}


# ------------------------------------------------------------------ JUnit mapping (T005)

def junit_of(tmp, **kw) -> ET.Element:
    d = write_run(tmp, **kw)
    return build_junit([case_from_run("NL-C-01[E2:standalone:node]", d)])


def child_kinds(root):
    tc = next(root.iter("testcase"))
    return [c.tag for c in tc if c.tag != "properties"], {p.get("name"): p.get("value") for p in tc.iter("property")}


def test_passed_run_is_a_pass_with_properties(tmp_path):
    kinds, props = child_kinds(junit_of(tmp_path, rules=[PASS_RULE]))
    assert kinds == []
    assert props["scenario_id"] == "NL-C-01" and props["priority"] == "P0" and props["status"] == "passed"
    assert props["run_id"] and props["evidence_dir"]


def test_failed_run_lists_every_non_pass_rule(tmp_path):
    root = junit_of(tmp_path, status="failed", rules=[PASS_RULE, FAIL_RULE, NM_RULE])
    tc = next(root.iter("testcase"))
    f = tc.find("failure")
    assert f is not None and f.get("type") == "verdict" and "2 of 3" in f.get("message")
    assert "rto_first_write_s <= 60 -> fail" in f.text and "75.2" in f.text
    assert "relations_left_unvacuumed == 0 -> not_measured" in f.text and "no relation became eligible" in f.text
    assert "rpo_txn == 0" not in f.text                        # passes are not listed


@pytest.mark.parametrize("status", ["aborted", "error"])
def test_run_without_verdict_is_an_error_never_a_pass(tmp_path, status):
    root = junit_of(tmp_path, status=status, error="steady state did not hold",
                    phases=[{"phase": "pre_fault", "outcome": "aborted", "duration_s": 2.0, "error": "x"}])
    kinds, props = child_kinds(root)
    assert kinds == ["error"] and props["status"] == status
    err = next(root.iter("error"))
    assert "pre_fault" in err.get("message") and "steady state did not hold" in err.get("message")


def test_missing_results_is_no_result_error(tmp_path):
    kinds, props = child_kinds(junit_of(tmp_path, status="no_result"))
    assert kinds == ["error"] and props["status"] == "no_result"


def test_dry_run_and_plan_skip_are_skipped(tmp_path):
    d = write_run(tmp_path, status="stopped_before_fault")
    skip = case_from_skip("NL-C-04", "blocked by infrastructure: ... dedicated_wal_volume",
                          {"NL-C-04": {"priority": "P0", "name": "Recovery time versus WAL volume"}})
    root = build_junit([case_from_run("NL-C-01[x]", d), skip])
    assert [tc.find("skipped") is not None for tc in root.iter("testcase")] == [True, True]
    assert skip.priority == "P0"


def test_suite_counts_match_children(tmp_path):
    cases = [case_from_run(f"c{i}", write_run(tmp_path, status=s, name=f"r{i}", rules=[]))
             for i, s in enumerate(["passed", "failed", "aborted", "stopped_before_fault"])]
    root = build_junit(cases)
    assert (root.get("tests"), root.get("failures"), root.get("errors"), root.get("skipped")) == ("4", "1", "1", "1")
    p = write_junit(cases, tmp_path / "out" / "j.xml")
    assert ET.parse(p).getroot().get("tests") == "4"


# ------------------------------------------------------------------ P0 gate (T006)

def gate_exit(tmp_path, cases) -> int:
    p = write_junit(cases, tmp_path / "gate.xml")
    return gate.main([str(p)])


def case(status, priority, sid="NL-C-01"):
    return ReportCase(case_id=f"{sid}[x]", scenario_id=sid, priority=priority, status=status, message=status)


def test_gate_fails_on_p0_failure(tmp_path):
    assert gate_exit(tmp_path, [case("passed", "P0"), case("failed", "P0")]) == 1


def test_gate_fails_on_aborted_p0(tmp_path):
    """An aborted P0 run certified nothing."""
    assert gate_exit(tmp_path, [case("aborted", "P0")]) == 1


def test_gate_passes_with_only_p1_failures_but_lists_them(tmp_path, capsys):
    assert gate_exit(tmp_path, [case("passed", "P0"), case("failed", "P1", "NL-M-03")]) == 0
    assert "NL-M-03" in capsys.readouterr().out


def test_gate_does_not_count_a_skipped_p0(tmp_path, capsys):
    assert gate_exit(tmp_path, [case("skipped", "P0", "NL-C-04")]) == 0
    assert "NL-C-04" in capsys.readouterr().out


def test_gate_unreadable_report_is_exit_2(tmp_path):
    bad = tmp_path / "bad.xml"
    bad.write_text("<not-closed")
    assert gate.main([str(bad)]) == 2
    assert gate.main([str(tmp_path / "missing.xml")]) == 2


# ------------------------------------------------------------------ run page (T012, T013)

def test_not_measured_is_a_label_never_a_value():
    assert classify("NOT_MEASURED") == {"kind": "not_measured", "display": "not measured"}
    assert classify("NOT_APPLICABLE")["kind"] == "not_applicable"
    assert classify(None)["kind"] == "missing" and classify(0)["display"] == "0"
    assert classify(False)["display"] == "false" and classify(2.5)["display"] == "2.5"


def test_aborted_page_states_no_verdict_and_never_passed(tmp_path):
    d = write_run(tmp_path, status="aborted", error="steady state did not hold (tps=60.4)",
                  phases=[{"phase": "pre_fault", "outcome": "aborted", "duration_s": 3.0, "error": "x"}])
    html = render_run(d, now=NOW).read_text()
    assert "No verdict." in html and "steady state did not hold (tps=60.4)" in html and "pre_fault" in html
    assert 'class="badge status s-aborted"' in html
    assert ">PASSED<" not in html and "status s-passed" not in html


def test_page_shows_every_rule_and_nm_reason(tmp_path):
    d = write_run(tmp_path, status="failed", rules=[PASS_RULE, FAIL_RULE, NM_RULE],
                  measured={"relations_left_unvacuumed": "NOT_MEASURED", "rpo_txn": 0},
                  not_measured={"relations_left_unvacuumed": "no relation became eligible"},
                  disclosures=["Disclosure one.", "Each kill is a crash-restart <b>of the instance</b>."])
    html = render_run(d, now=NOW).read_text()
    for pred in ("rpo_txn == 0", "rto_first_write_s &lt;= 60", "relations_left_unvacuumed == 0"):
        assert pred in html
    assert "not measured" in html and "no relation became eligible" in html
    assert "2 of 3 acceptance rules did not pass" in html
    # disclosures are not on the page (they stay in results.json and summary.txt)
    assert "Disclosure one." not in html and "Disclosures" not in html
    assert load_run(d).results["disclosures"][0] == "Disclosure one."
    view = build_run_view(load_run(d), now=NOW)
    nm = next(m for m in view["measures"] if m["name"] == "relations_left_unvacuumed")
    assert nm["kind"] == "not_measured" and nm["display"] == "not measured"


def test_timeline_uses_the_runs_own_outage_and_recovery(tmp_path):
    """Was: the report applied its own 'first successful probe' rule (145.4 s on NL-M-03 run
    065019Z) while the harness had measured recovery at 146.3 s, and drew the recovery line
    when the harness NOTICED it (147.2 s). Now: one recovery line, at T0 + the run's number."""
    events = [ev("run_start", 0), ev("phase_start", 1, phase="fault_inject"),
              ev("write_probe", 9.8, "write_prober", ok=True, t_start_mono_ns=BASE + int(9.8 * S)),
              ev("t0", 10, "injector", t0_mono_ns=BASE + 10 * S, action="kill", cycle=None),
              ev("write_probe", 11.0, "write_prober", ok=False, t_start_mono_ns=BASE + int(10.2 * S)),
              ev("write_probe", 11.5, "write_prober", ok=True, t_start_mono_ns=BASE + int(11.3 * S)),
              ev("sample", 11, "workload", tps=200, p99_ms=5, journal_p99_ms=3),
              ev("run_end", 40)]
    d = write_run(tmp_path, events=events, measured={"rto_to_slo_s": 20.0, "rto_first_write_s": 2.4})
    tl = build_run_view(load_run(d), now=NOW)["timeline"]
    kinds = {m["kind"]: m["t_s"] for m in tl}
    assert kinds["fault"] == 10.0
    assert kinds["outage_start"] == 11.0          # when the failing probe failed (harness rule)
    assert kinds["recovered"] == 12.4             # T0 + rto_first_write_s, not the report's own 11.3
    assert "first_write" not in kinds and kinds["slo_recovered"] == 30.0
    assert sum(1 for m in tl if m["kind"] == "recovered") == 1
    assert "FAULT: kill" in render_run(d, now=NOW).read_text()


def test_repeated_faults_get_one_recovery_line_each_at_t0_plus_cycle_recovery(tmp_path):
    events = [ev("run_start", 0)]
    for c, t in ((1, 10), (2, 40)):
        events += [ev("t0", t, "injector", t0_mono_ns=BASE + t * S, action="kill", cycle=c),
                   ev("write_probe", t + 0.5, "write_prober", ok=False, t_start_mono_ns=BASE + int((t + 0.2) * S)),
                   ev("cycle_recovered", t + 4, cycle=c, recovery_s=2.5)]        # noticed 1.5 s later
    events += [ev("sample", 50, "workload", tps=200, p99_ms=3, journal_p99_ms=2)]
    view = build_run_view(load_run(write_run(tmp_path, events=events)), now=NOW)
    rec = [m for m in view["timeline"] if m["kind"] == "recovered"]
    assert [m["t_s"] for m in rec] == [12.5, 42.5] and [m["cycle"] for m in rec] == [1, 2]


def test_the_page_has_no_charts_and_lists_the_key_moments(tmp_path):
    """The charts are Grafana's now: the page lists the key moments, not every phase."""
    events = [ev("run_start", 0), ev("phase_start", 1, phase="baseline"),
              ev("t0", 2, "injector", t0_mono_ns=BASE + 2 * S, action="lock_pileup"),
              ev("fault_milestone", 3, text="schema change issued"),
              ev("t1", 8, t1_mono_ns=BASE + 8 * S, action="lock queue cleared"), ev("run_end", 9)]
    html = render_run(write_run(tmp_path, events=events), now=NOW).read_text()
    assert "<svg" not in html and "Annotated timeline" not in html and "Key moments" in html
    assert "schema change issued" in html and "T1: lock queue cleared" in html
    assert "phase: baseline" not in html.split("Key moments")[1].split("</table>")[0]


def test_fault_without_failed_probe_is_noted_not_invented(tmp_path):
    events = [ev("run_start", 0), ev("t0", 5, "injector", t0_mono_ns=BASE + 5 * S, action="reload"),
              ev("write_probe", 6, "write_prober", ok=True, t_start_mono_ns=BASE + 6 * S)]
    tl = build_run_view(load_run(write_run(tmp_path, events=events)), now=NOW)["timeline"]
    assert not any(m["kind"] in ("outage_start", "first_write", "recovered") for m in tl)
    assert not any("outage" in m["label"] for m in tl)          # no outage: nothing about one is shown


def test_missing_results_page_says_no_result(tmp_path):
    d = write_run(tmp_path, status="no_result", events=[ev("run_start", 0)])
    html = render_run(d, now=NOW).read_text()
    assert "No result was recorded" in html and ">PASSED<" not in html


def test_regeneration_is_identical(tmp_path):
    d = write_run(tmp_path, status="failed", rules=[FAIL_RULE],
                  events=[ev("run_start", 0), ev("sample", 1, "workload", tps=10, p99_ms=1, journal_p99_ms=1)])
    first = render_run(d, now=NOW).read_text()
    assert render_run(d, now=NOW).read_text() == first


def test_index_links_each_run(tmp_path):
    d = write_run(tmp_path, rules=[PASS_RULE])
    page = render_run(d, now=NOW)
    out = render_index([case_from_run("NL-C-01[x]", d, report_path=str(page))], tmp_path / "rep" / "index.html", now=NOW)
    html = out.read_text()
    assert "../run/report.html" in html and "NL-C-01" in html


# ------------------------------------------------------------------ unit summary (T020)

def test_unit_summary_counts_and_failures(tmp_path):
    rows = [{"nodeid": "tests/a.py::t1", "outcome": "passed", "duration_s": 0.1, "message": ""},
            {"nodeid": "tests/a.py::t2", "outcome": "failed", "duration_s": 0.2, "message": "assert 1 == 2"},
            {"nodeid": "tests/a.py::t3", "outcome": "skipped", "duration_s": 0.0, "message": "no jar"}]
    html = render_unit_summary(rows, tmp_path / "u.html", now=NOW).read_text()
    assert "passed: 1" in html and "failed: 1" in html and "skipped: 1" in html
    assert "assert 1 == 2" in html and "tests/a.py::t2" in html


# --- automatic report folder for scenario sessions (reporting/plugin.py) ---

class _Config:
    def __init__(self, **opts):
        self.opts = opts

    def getoption(self, name, default=None):
        return self.opts.get(name.lstrip("-").replace("-", "_"), default)


def test_a_scenario_session_gets_its_own_report_folder_without_being_asked():
    from resilience_tests.reporting import plugin
    assert plugin.default_report_dir(NOW) == Path("reports/20261007T090000Z")
    auto = plugin.report_dir_for(_Config(env="e2-dedicated-vm-u22-2"))
    assert auto is not None and auto.parent == Path("reports")
    # an explicit --report-dir wins; the unit tests (no --env) write nothing unless asked
    assert plugin.report_dir_for(_Config(env="e2", report_dir="out/x")) == Path("out/x")
    assert plugin.report_dir_for(_Config()) is None


def test_the_report_folder_holds_a_copy_of_each_runs_page_and_the_index_links_it(tmp_path):
    from resilience_tests.reporting.plugin import ReportCollector
    run = write_run(tmp_path, rules=[PASS_RULE], name="NL-C-01-20261007T090000Z-abcdef")
    page = render_run(run, now=NOW)
    out = tmp_path / "reports" / "20261007T090000Z"
    collector = ReportCollector(_Config(), out)
    collector.records = {"n": {"nodeid": "resilience_tests/test_scenarios.py::test_scenario[NL-C-01[E2]]",
                               "outcome": "passed", "duration_s": 1.0, "message": "",
                               "props": {"results": str(run), "report": str(page)}}}
    collector.pytest_sessionfinish(None, 0)
    copy = out / "runs" / f"{run.name}.html"
    assert copy.read_text(encoding="utf-8") == page.read_text(encoding="utf-8")
    index = (out / "index.html").read_text(encoding="utf-8")
    assert f'runs/{run.name}.html' in index and (out / "scenarios-junit.xml").exists()
    assert any(line.startswith("report folder:") for line in collector.lines)


def test_a_run_page_that_cannot_be_copied_is_still_linked_at_its_original_place(tmp_path):
    from resilience_tests.reporting.plugin import ReportCollector
    collector = ReportCollector(_Config(), tmp_path / "out")
    missing = tmp_path / "gone" / "report.html"
    assert collector._copy_run_report({"results": str(tmp_path / "run"), "report": str(missing)}) == str(missing)
    assert collector.lines and "not copied" in collector.lines[0]


def test_the_page_leaves_out_what_does_not_apply_and_empty_columns(tmp_path):
    """Failover steps on a standalone node are not shown; a not-measured value no rule uses is a
    one-line note; empty Reason and Error columns are not drawn. A rule's own not-measured value
    stays in the table, and fails that rule."""
    d = write_run(tmp_path, status="passed", rules=[PASS_RULE],
                  measured={"rpo_txn": 0, "t_elect_s": "NOT_APPLICABLE", "mttd_s": "NOT_MEASURED"},
                  not_measured={"mttd_s": "no detection line in the log"})
    html = render_run(d, now=NOW).read_text()
    assert "t_elect_s" not in html
    assert "mttd_s" not in html                                   # not measured, no rule uses it: results.json only
    assert load_run(d).results["measured"]["mttd_s"] == "NOT_MEASURED"
    assert "<th>Reason</th>" not in html and "<th>Error</th>" not in html and "Why not measured" not in html


def test_the_cycle_column_is_drawn_only_for_a_repeated_fault(tmp_path):
    """Key moments: a fault injected once has no cycle, so the column is not drawn."""
    d = write_run(tmp_path, status="passed", rules=[PASS_RULE], measured={"rpo_txn": 0})
    html = render_run(d, now=NOW).read_text()
    assert "<th style=\"width:70px\">cycle</th>" not in html


def test_the_index_shows_waits_for_autovacuum_and_a_scenario_not_run(tmp_path):
    d = write_run(tmp_path, rules=[PASS_RULE])
    workload = {"profile": "tpcc", "clerks": 64, "rate_tps": 1494.7, "folder": "/w", "started_here": True,
                "warehouses": 283, "state": None, "baseline_valid": None, "window_wall": [None, None], "grafana_link": None,
                "calibrations": [], "problems": [], "unhealthy": None, "end_checks": {},
                "backlog_waits": [{"scenario": "NL-N-I03c", "waited_s": 90.0, "cleared": True,
                                   "backlog": ["autovacuum is behind on resilience_tpcc.stock: ..."], "still": []},
                                  {"scenario": "NL-N-I03d", "waited_s": 900.0, "cleared": False,
                                   "backlog": ["autovacuum is behind on resilience_tpcc.order_line: ..."], "still": ["x"]}],
                "not_run": [{"scenario": "NL-N-I03d", "reason": "autovacuum did not catch up within 15 min"}],
                "reloads": [{"why": "before NL-N-I03c: the database grew to 45.00 GB", "took_s": 1980.0, "fits": True,
                             "old_folder": "/w1", "new_folder": "/w2",
                             "ended": {"state": "stopped", "end_checks": {"rpo_txn": 0, "phantom": 0, "partial_commits": 0,
                                                                          "tpcc_consistency_violations": 0}}},
                            {"why": "before NL-N-I03d", "old_folder": "/w2",
                             "ended": {"state": None, "end_checks": {"rpo_txn": None, "phantom": None,
                                                                     "partial_commits": None,
                                                                     "tpcc_consistency_violations": None}}}]}
    out = render_index([case_from_run("NL-C-01[x]", d)], tmp_path / "rep" / "index.html", now=NOW, workload=workload)
    html = out.read_text()
    assert "Waits for autovacuum before a scenario" in html and "caught up" in html and "still behind: not run" in html
    assert "NL-N-I03d not run: autovacuum did not catch up within 15 min" in html
    assert "Data reloads during the session" in html and "33 min" in html and "/w2" in html
    assert "not checked" in html                                   # a reload that failed partway still renders
