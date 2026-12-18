"""NL-N-I06g, backup at peak with cleanup ("option B", docs/6b-backup-at-peak-findings.md): NL-N-I06b's
dump, then the run VACUUMs the named tables itself; and the p99 during a backup judged against the
calibration's high-normal p99 instead of the run's own baseline (which varies 7-12 ms between runs).
Each new line fails for its own reason, none passes by absence of data."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
import yaml
from pydantic import ValidationError

import resilience_tests.control.faults  # noqa: F401  (registers behaviours)
from catalog.schema import CATALOG_ROOT, Scenario, load_catalog
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults import backup as fb
from resilience_tests.control.faults.base import PhaseAbort
from resilience_tests.control.profile import load_profile

CATALOG = load_catalog().scenarios
I06G, I06B = CATALOG["NL-N-I06g"], CATALOG["NL-N-I06b"]
NODE = load_profile("e2-u22-3").nodes[0]
CALIBRATION = {"id": "calibration-test", "normal": {"60": {"high_normal_p99_ms": 97.297},
                                                   "600": {"high_normal_p99_ms": 66.788}}}


def state(**dead):
    return [{"table": f"resilience_tpcc.{n}", "dead": d, "trigger": 1000, "vacuuming": False,
             "since_vacuum_s": 1, "autovacuum_count": 1, "vacuum_count": 0} for n, d in dead.items()]


class Ctx:
    def __init__(self, scenario=I06G, facts=None, vacuum=None, states=()):
        self.scenario, self.node = scenario, NODE
        self.facts, self.not_measured, self.disclosures = dict(facts or {}), {}, []
        self.emitted, self.milestones, self.vacuumed = [], [], []
        self._states = list(states)
        self._vacuum = vacuum
        self.adapter = SimpleNamespace(table_vacuum_state=self._state, vacuum_tables=self._vacuum_tables)

    async def _state(self):
        return self._states.pop(0) if len(self._states) > 1 else self._states[0]

    async def _vacuum_tables(self, tables, timeout_s):
        self.vacuumed.append(list(tables))
        if self._vacuum is not None:
            return self._vacuum(tables)
        return [{"table": t, "ok": True, "seconds": 2.0, "error": None} for t in tables]

    def emit(self, kind, **data):
        self.emitted.append((kind, data))

    def milestone(self, text, at_mono_ns=None):
        self.milestones.append(text)


# --- the scenario ---------------------------------------------------------------------------------

def test_6g_is_6b_plus_the_vacuum_with_lines_from_the_runs_and_6b_stays_the_backup_alone():
    assert I06G.fault.logical_backup.vacuum_after == ["stock", "customer", "new_order"]
    assert I06B.fault.logical_backup.vacuum_after == []
    for line in ("customer_tps_lost_pct <= 32", "oltp_p99_calibrated_ratio <= 5.5", "rto_to_slo_s <= 600",
                 "vacuum_after_done == true", "dump_valid == true", "structural_integrity_errors == 0"):
        assert line in I06G.accept
    assert not any(a.startswith(("oltp_p99_ratio", "customer_type_p99_ratio_max")) for a in I06G.accept)
    assert I06G.fault.logical_backup.jobs == I06B.fault.logical_backup.jobs == 4
    assert I06G.max_data_growth_pct == 5


@pytest.mark.parametrize("names, match", [(["resilience_tpcc.stock"], "plain table names"),
                                          (["Stock"], "plain table names"),
                                          (["stock", "stock"], "names a table twice")])
def test_vacuum_after_takes_plain_unique_table_names(names, match):
    r = yaml.safe_load((CATALOG_ROOT / "NL" / "NL-N-I06g.yaml").read_text())
    r["fault"]["logical_backup"]["vacuum_after"] = names
    with pytest.raises(ValidationError, match=match):
        Scenario.model_validate(r)


def test_a_table_the_workload_does_not_have_is_refused_before_anything_runs():
    plan = I06G.fault.logical_backup.model_copy(update={"vacuum_after": ["stock", "nope"]})
    scenario = I06G.model_copy(update={"fault": I06G.fault.model_copy(update={"logical_backup": plan})})
    with pytest.raises(PhaseAbort, match="nope"):
        asyncio.run(fb.LogicalBackupFault(Ctx(scenario=scenario)).check_ready())


# --- the VACUUM after the dump --------------------------------------------------------------------

def test_right_after_the_dump_the_named_tables_are_vacuumed_in_order_and_the_dead_rows_recorded():
    ctx = Ctx(states=[state(stock=2_270_000, customer=470_000, new_order=330_000),
                      state(stock=15_000, customer=400, new_order=9_000)])
    b = fb.LogicalBackupFault(ctx)
    asyncio.run(b._after_job_end())
    assert ctx.vacuumed == [["resilience_tpcc.stock", "resilience_tpcc.customer", "resilience_tpcc.new_order"]]
    result = ctx.facts["vacuum_after_dump"]
    assert result["done"] is True
    assert [(t["dead_before"], t["dead_after"]) for t in result["tables"]] == [(2_270_000, 15_000), (470_000, 400),
                                                                             (330_000, 9_000)]
    assert b._at_dump_end[0]["dead"] == 2_270_000          # the cleanup check still starts from the dump's end
    assert ctx.milestones and "stock, customer, new_order" in ctx.milestones[0]
    m = b._vacuum_after_measures()
    assert m["vacuum_after_done"] is True and isinstance(m["vacuum_after_s"], float)
    assert any("VACUUM after the dump" in line for line in fb.LogicalBackupFault.summary_lines(
        {"facts": {"backup_job": {"exit_status": 0}, "vacuum_after_dump": result}, "measured": m}))


def test_a_table_that_failed_to_vacuum_fails_the_run():
    def one_fails(tables):
        return [{"table": t, "ok": t.endswith("customer") is False, "seconds": 1.0,
                 "error": None if not t.endswith("customer") else "canceling statement due to statement timeout"}
                for t in tables]
    ctx = Ctx(vacuum=one_fails, states=[state(stock=1, customer=1, new_order=1)])
    b = fb.LogicalBackupFault(ctx)
    asyncio.run(b._after_job_end())
    assert b._vacuum_after_measures()["vacuum_after_done"] is False
    assert "NOT all done" in ctx.milestones[0]


def test_an_adapter_error_fails_the_run_and_a_step_that_never_ran_is_not_a_pass_by_absence():
    def boom(tables):
        raise RuntimeError("connection refused")
    ctx = Ctx(vacuum=boom, states=[state(stock=1)])
    b = fb.LogicalBackupFault(ctx)
    asyncio.run(b._after_job_end())
    assert b._vacuum_after_measures()["vacuum_after_done"] is False and "connection refused" in ctx.facts["vacuum_after_dump"]["error"]
    never = fb.LogicalBackupFault(Ctx(states=[state(stock=1)]))
    assert never._vacuum_after_measures() == {"vacuum_after_done": NOT_MEASURED}


def test_6b_vacuums_nothing():
    ctx = Ctx(scenario=I06B, states=[state(stock=2_000_000)])
    asyncio.run(fb.LogicalBackupFault(ctx)._after_job_end())
    assert ctx.vacuumed == [] and "vacuum_after_dump" not in ctx.facts


# --- p99 against the calibration ------------------------------------------------------------------

def held(p99):
    return SimpleNamespace(p99_ms=p99, tps=1000.0)


def test_the_p99_during_the_dump_is_judged_against_the_calibrations_high_normal_for_600_s_windows():
    b = fb.LogicalBackupFault(Ctx(facts={"calibration": CALIBRATION}))
    b._held = held(306.8)                       # 15-18 Dec runs: 306.8 ms against 66.788 ms
    m = b._calibrated_p99()
    assert m == {"oltp_p99_ms": 306.8, "oltp_p99_calibrated_ratio": round(306.8 / 66.788, 3)}
    assert m["oltp_p99_calibrated_ratio"] <= 5.5
    b._held = held(374.0)                       # the 2-job run (6f): over the line
    assert b._calibrated_p99()["oltp_p99_calibrated_ratio"] > 5.5


def test_without_a_calibration_or_a_measured_p99_the_ratio_is_not_measured():
    b = fb.LogicalBackupFault(Ctx(facts={}))
    b._held = held(306.8)
    assert b._calibrated_p99()["oltp_p99_calibrated_ratio"] == NOT_MEASURED
    b = fb.LogicalBackupFault(Ctx(facts={"calibration": {"id": "c", "normal": {"60": {"high_normal_p99_ms": 97.3}}}}))
    b._held = held(306.8)
    assert b._calibrated_p99()["oltp_p99_calibrated_ratio"] == NOT_MEASURED          # no 600 s value
    b = fb.LogicalBackupFault(Ctx(facts={"calibration": CALIBRATION}))
    b._held = None
    assert b._calibrated_p99() == {"oltp_p99_calibrated_ratio": NOT_MEASURED}


# --- the adapter ----------------------------------------------------------------------------------

class FakeConn:
    def __init__(self, fail=()):
        self.ran, self.fail, self.closed = [], set(fail), False

    async def execute(self, sql, timeout=None):
        self.ran.append((sql, timeout))
        if any(f in sql for f in self.fail):
            raise RuntimeError("lock timeout")

    def is_closed(self):
        return False

    async def close(self):
        self.closed = True


def test_the_adapter_vacuums_each_table_on_its_own_and_carries_on_after_a_failure(monkeypatch):
    from resilience_tests.adapters.postgresql.adapter import PostgreSQLAdapter
    a = PostgreSQLAdapter(NODE)
    conn = FakeConn(fail={'"customer"'})

    async def connect(timeout_s=10.0):
        return conn
    monkeypatch.setattr(a, "_connect", connect)
    out = asyncio.run(a.vacuum_tables(["resilience_tpcc.stock", "resilience_tpcc.customer",
                                       "resilience_tpcc.new_order", "stock; drop table x"], 600.0))
    assert [s for s, _ in conn.ran] == ['VACUUM "resilience_tpcc"."stock"', 'VACUUM "resilience_tpcc"."customer"',
                                        'VACUUM "resilience_tpcc"."new_order"']
    assert all(t == 600.0 for _, t in conn.ran)
    assert [o["ok"] for o in out] == [True, False, True, False]
    assert "lock timeout" in out[1]["error"] and out[3]["error"] == "not a schema-qualified name"
    assert conn.closed
