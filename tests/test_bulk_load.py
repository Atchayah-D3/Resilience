"""NL-N-I05a, a big data import (spec 013): the catalog rules, the data file, the engine's log and
filesystem readings, the loader's data feed, the run's row cap and disk guard, the fault's
confirmation, and every judged measure and validity rule with a case that fails for the reason under
test. (Through the orchestrator: tests/test_bulk_load_run.py.)"""

from __future__ import annotations

import asyncio
import json
import socket
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from catalog.schema import BulkLoad, Scenario, load_scenario
from resilience_tests.adapters.postgresql.bulk_load import (checkpoint_log_entry, parse_df_bytes, parse_du_bytes,
                                                            table_ddl)
from resilience_tests.adapters.postgresql.load_process import Feed, LoadAborted, cut_rows
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.analysis.threshold_eval import evaluate
from resilience_tests.control.faults import bulk_load as mod
from resilience_tests.control.faults.base import PhaseAbort
from resilience_tests.control.faults.bulk_load import (BulkLoadFault, checkpoint_cycles, checkpoint_records,
                                                       disk_guard, wal_rate, window_p99_ms, worst_p90_ms)
from resilience_tests.control.profile import DbEndpoint, load_profile
from resilience_tests.execution.injectors.bulk_load import PILOT_FILE, confirm_load, run_row_cap, wal_target_bytes
from resilience_tests.execution.workload import contract
from resilience_tests.execution.workload import load_file as lf
from resilience_tests.execution.workload.histogram import latency_histogram

CATALOG = Path(__file__).resolve().parents[1] / "catalog" / "NL"
S = int(1e9)
GB = 1024 ** 3
MB8 = 8192 * 1024 * 1024
SETTINGS: dict[str, Any] = {
    "loader_login": "loader_role", "max_wal_size": "8GB", "min_wal_size": "80MB", "checkpoint_timeout": "5min",
    "checkpoint_completion_target": "0.9", "full_page_writes": "on", "wal_compression": "off", "wal_level": "replica",
    "log_checkpoints": "on", "synchronous_commit": "on", "wal_buffers": "16MB", "server_version": "17.11.1.0",
    "max_wal_size_bytes": str(MB8), "checkpoint_timeout_s": "300", "role_exists": "true", "role_can_login": "true",
    "role_superuser": "false", "role_config": None}


def scenario() -> Scenario:
    return load_scenario(CATALOG / "NL-N-I05a.yaml")


def scenario_with(**changes: Any) -> dict[str, Any]:
    raw = scenario().model_dump(by_alias=True)
    for key, value in changes.items():
        if key.startswith("fault."):
            raw["fault"][key[len("fault."):]] = value
        else:
            raw[key] = value
    return raw


# --- the catalog -------------------------------------------------------------------------------------

def test_the_scenario_states_the_load_and_gates_data_safety():
    sc = scenario()
    plan = sc.fault.bulk_load
    assert sc.fault.type == "bulk_load" and sc.fault.duration == 1800
    assert plan.wal_target_x_max_wal_size == 3.0 and plan.row_cap == 100_000_000 and plan.file_rows == 8_500_000
    assert plan.forced_checkpoints_min == 3 and plan.wal_rate_ratio_min == 5.0
    for rule in ("structural_integrity_errors == 0", "rto_to_slo_s <= back_to_normal_limit_s", "wal_dir_peak_ratio <= 1.5",
                 "load_rows_difference == 0", "load_table_left == false", "checkpoints_incomplete == 0"):
        assert rule in sc.accept
    assert "bulk_load" in sc.requires and sc.needs_infra == ["loader_login"]


@pytest.mark.parametrize("change, error", [
    ({"requires": ["transactional_markers", "structural_integrity_check", "tpcc_workload"]}, "requires: \\[bulk_load\\]"),
    ({"needs_infra": []}, "loader_login"),
    ({"fault.duration": "permanent"}, "fault.duration must be seconds"),
    ({"fault.bulk_load": None}, "fault.bulk_load is required"),
])
def test_the_catalog_refuses_a_load_without_what_it_needs(change, error):
    with pytest.raises(ValidationError, match=error):
        Scenario.model_validate(scenario_with(**change))


def test_a_bulk_load_plan_belongs_to_the_bulk_load_fault_only():
    raw = load_scenario(CATALOG / "NL-N-I02c.yaml").model_dump(by_alias=True)
    raw["fault"]["bulk_load"] = BulkLoad().model_dump()
    with pytest.raises(ValidationError, match="only defined for, bulk_load"):
        Scenario.model_validate(raw)


def test_the_loader_login_feature_needs_the_nodes_endpoint():
    profile = load_profile("e2-u22-3")
    without = [n.model_copy(update={"loader": None}).model_dump() for n in profile.nodes]
    with pytest.raises(ValidationError, match="loader_login needs every node's `loader`"):
        type(profile).model_validate({**profile.model_dump(), "nodes": without,
                                      "infra": sorted({*profile.infra, "loader_login"})})
    node = profile.nodes[0].model_copy(update={"loader": DbEndpoint(host="h", port=1, dbname="d", user="loader_role")})
    ok = type(profile).model_validate({**profile.model_dump(), "infra": sorted({*profile.infra, "loader_login"}),
                                       "nodes": [node.model_dump()]})
    assert ok.nodes[0].loader.user == "loader_role"


# --- the data file -----------------------------------------------------------------------------------

def test_the_data_file_is_the_same_every_time_and_is_reused(tmp_path):
    a = lf.generate(tmp_path / "a", 2000, free_min_bytes=0)
    b = lf.generate(tmp_path / "b", 2000, free_min_bytes=0)
    assert a["sha256"] == b["sha256"] and a["rows"] == 2000
    text = lf.data_paths(tmp_path / "a")[0].read_text()
    assert text.count("\n") == 2000 and all(len(line.split(",")) == len(lf.COLUMNS) for line in text.splitlines())
    meta, written = lf.ensure_file(tmp_path / "a", 2000, free_min_bytes=0)
    assert not written and meta["sha256"] == a["sha256"]


def test_writing_the_file_is_refused_when_the_harness_disk_would_get_too_full(tmp_path):
    small = lambda _: SimpleNamespace(free=int(10.5 * GB))      # noqa: E731  (1.06 GB file: 9.4 GB left)
    with pytest.raises(lf.LoadFileRefused, match="less than the 10 GB"):
        lf.generate(tmp_path, 8_500_000, disk_usage=small)
    assert not lf.data_paths(tmp_path)[0].exists()


def test_a_file_that_is_not_the_one_the_scenario_names_is_not_used(tmp_path):
    assert "no data file record" in lf.file_problem(tmp_path, 2000)
    lf.generate(tmp_path, 2000, free_min_bytes=0)
    assert lf.file_problem(tmp_path, 2000) is None
    assert "has 2000 rows, the scenario's file_rows is 3000" in lf.file_problem(tmp_path, 3000)
    with lf.data_paths(tmp_path)[0].open("a") as fh:
        fh.write("1,2\n")
    assert "its record says" in lf.file_problem(tmp_path, 2000)


# --- the engine's readings ---------------------------------------------------------------------------

def test_checkpoint_lines_are_read_from_the_server_log():
    p = "2026-12-16 11:25:14.133 IST [423144] LOG:  "
    assert checkpoint_log_entry(p + "checkpoint starting: wal") == {"event": "start", "flags": ["wal"]}
    assert checkpoint_log_entry(p + "checkpoint starting: immediate force wait")["flags"] == ["immediate", "force", "wait"]
    assert checkpoint_log_entry(p + "checkpoint starting: xlog")["flags"] == ["wal"]          # before PostgreSQL 15
    done = checkpoint_log_entry(p + "checkpoint complete: wrote 942 buffers (5.7%); 0 WAL file(s) added, 0 removed, 0 "
                                    "recycled; write=21.444 s, sync=0.059 s, total=21.523 s; sync files=345, longest=0.004 "
                                    "s, average=0.001 s; distance=4294 kB, estimate=4294 kB; lsn=0/3BF6870, redo lsn=0/19")
    assert done == {"event": "complete", "buffers": 942, "write_s": 21.444, "sync_s": 0.059, "total_s": 21.523,
                    "distance_kb": 4294}
    assert checkpoint_log_entry(p + "checkpoints are occurring too frequently (22 seconds apart)") == {
        "event": "too_often", "apart_s": 22}
    assert checkpoint_log_entry(p + "restartpoint starting: time") is None
    assert checkpoint_log_entry(p + "database system is ready to accept connections") is None


def test_the_wal_directory_and_the_data_filesystem_are_read_from_du_and_df():
    assert parse_du_bytes("6543210\t/var/lib/resilience/pgdata/pg_wal\n") == 6543210
    assert parse_du_bytes("du: cannot read directory\n") is None
    same = ("Filesystem 1-blocks Used Available Capacity Mounted on\n"
            "/dev/mapper/rl-root 104000000000 56000000000 48000000000 55% /\n"
            "/dev/mapper/rl-root 104000000000 56000000000 48000000000 55% /\n")
    assert parse_df_bytes(same) == {"size_bytes": 104000000000, "used_bytes": 56000000000, "avail_bytes": 48000000000,
                                    "filesystem": "/dev/mapper/rl-root", "wal_filesystem": "/dev/mapper/rl-root",
                                    "wal_same_filesystem": True}
    other = same.splitlines()
    other[2] = "/dev/vdb1 20000000000 1000000000 19000000000 5% /wal"
    assert parse_df_bytes("\n".join(other))["wal_same_filesystem"] is False
    assert parse_df_bytes("df: no such file\n") is None


def test_the_loader_login_may_only_use_the_schema_and_insert_into_the_table():
    ddl = table_ddl('odd"name')
    grants = [s for s in ddl if s.startswith("GRANT")]
    assert grants == ['GRANT USAGE ON SCHEMA resilience_load TO "odd""name"',
                      'GRANT INSERT ON resilience_load.order_import TO "odd""name"']
    create = next(s for s in ddl if s.startswith("CREATE TABLE"))
    assert "GENERATED ALWAYS AS IDENTITY PRIMARY KEY" in create and "autovacuum_enabled = false" in create
    assert any("CREATE INDEX order_import_item_id ON resilience_load.order_import (item_id)" == s for s in ddl)


# --- the loader's data feed --------------------------------------------------------------------------

@pytest.fixture
def small_file(tmp_path):
    lf.generate(tmp_path, 1000, free_min_bytes=0)
    return str(lf.data_paths(tmp_path)[0])


def drain(feed: Feed) -> bytes:
    async def go() -> bytes:
        return b"".join([b async for b in feed.blocks()])
    return asyncio.run(go())


def test_cut_rows_keeps_whole_lines():
    assert cut_rows(b"a\nb\nc\n", 2) == b"a\nb\n"


def test_the_feed_stops_at_exactly_the_row_cap_across_passes(small_file):
    feed = Feed(small_file, 1000, row_cap=2500, passes_max=None, block_bytes=4096)
    data = drain(feed)
    assert data.count(b"\n") == 2500 and data.endswith(b"\n")
    assert feed.rows_sent == 2500 and feed.passes == 3 and feed.ended_by == "row_cap"


def test_the_feed_stops_after_its_passes(small_file):
    feed = Feed(small_file, 1000, row_cap=10 ** 9, passes_max=2, block_bytes=4096)
    assert drain(feed).count(b"\n") == 2000 and feed.ended_by == "passes"


def test_a_finish_ends_the_feed_at_a_line_end_and_an_abort_fails_it(small_file):
    feed = Feed(small_file, 1000, row_cap=10 ** 9, passes_max=None, block_bytes=4096)

    async def finish_after_two() -> bytes:
        out = []
        async for b in feed.blocks():
            out.append(b)
            if len(out) == 2:
                feed.finish_reason = "wal_target"
        return b"".join(out)
    data = asyncio.run(finish_after_two())
    assert data.endswith(b"\n") and data.count(b"\n") == feed.rows_sent and feed.ended_by == "wal_target"

    feed = Feed(small_file, 1000, row_cap=10 ** 9, passes_max=None, block_bytes=4096)

    async def abort() -> None:
        async for _ in feed.blocks():
            feed.abort_reason = "reverted"
    with pytest.raises(LoadAborted, match="reverted"):
        asyncio.run(abort())


# --- the run's row cap and the fault's confirmation --------------------------------------------------

def test_the_run_cap_is_what_the_wal_target_needs_with_its_margin():
    plan = BulkLoad()
    assert wal_target_bytes(plan, MB8) == 3 * MB8
    assert run_row_cap(plan, MB8, 400.0) == 80_530_637       # 1.25 x 24 GiB / 400 B, under the 100 M cap
    assert run_row_cap(plan, MB8, 100.0) == 100_000_000      # the catalog's cap
    assert run_row_cap(plan, MB8, None) == 100_000_000       # no pilot figure: the catalog's cap


def load_state(**changes: Any) -> dict[str, Any]:
    return {"started": True, "phase": "committed", "rows_copied": 1000, "checkpoints_start": {"requested": 10},
            "checkpoints_end": {"requested": 15}, **changes}


@pytest.mark.parametrize("state, ok, note", [
    (load_state(), True, None),
    (load_state(phase="failed", error="disk full"), False, "did not commit"),
    (load_state(rows_copied=0), False, "committed no row"),
    (load_state(checkpoints_end={"requested": 12}), False, "2 requested checkpoint(s) during the load, fewer than 3"),
    (load_state(checkpoints_end=None), False, "were not read"),
])
def test_the_fault_is_confirmed_only_by_a_committed_copy_that_forced_checkpoints(state, ok, note):
    c = confirm_load(state, BulkLoad())
    assert c["fault_confirmed"] is ok
    assert (c["note"] is None) if note is None else note in c["note"]


def test_a_load_that_never_started_is_not_confirmed_either_way():
    assert confirm_load({"started": False}, BulkLoad())["fault_confirmed"] is None


# --- pure helpers of the behaviour -------------------------------------------------------------------

def test_the_wal_rate_is_taken_between_the_first_and_last_sample_in_the_window():
    samples = [(0, 0), (1 * S, 7_000_000), (2 * S, 14_000_000), (3 * S, 100_000_000)]
    assert wal_rate(samples, 0, 2 * S) == 7_000_000
    assert wal_rate(samples, 2 * S, 3 * S) == 86_000_000
    assert wal_rate(samples, 0, 0) is None


def test_checkpoints_are_paired_in_order_and_an_open_one_stays_open():
    start, done = {"event": "start", "flags": ["wal"]}, {"event": "complete", "total_s": 4.0}
    records = checkpoint_records([(1, done), (2, start), (3, done), (4, {"event": "start", "flags": ["time"]}),
                                  (5, done), (6, start)])
    assert [(r["start_mono_ns"], r["complete_mono_ns"], r["forced_by_wal"]) for r in records] == [
        (2, 3, True), (4, 5, False), (6, None, True)]


def test_each_cycle_shows_its_wal_directory_peak_checkpoint_and_p99():
    records = [{"start_mono_ns": 10 * S, "flags": ["wal"], "forced_by_wal": True, "complete_mono_ns": 15 * S,
                "total_s": 5.0},
               {"start_mono_ns": 20 * S, "flags": ["wal"], "forced_by_wal": True, "complete_mono_ns": None}]
    wal_dir = [(12 * S, 5 * GB), (18 * S, 7 * GB), (25 * S, 9 * GB)]
    workload = [(t * S, {"latency_hist": latency_histogram([5.0] * 99 + [80.0])}) for t in range(11, 31)]
    rows = checkpoint_cycles(records, 0, 30 * S, wal_dir, workload)
    assert [(r["cycle"], r["wal_dir_peak_bytes"], r["checkpoint_total_s"], r["completed"]) for r in rows] == [
        (1, 7 * GB, 5.0, True), (2, 9 * GB, None, False)]
    assert rows[0]["customers_p99_ms"] is not None and rows[0]["length_s"] == 10.0


def test_the_p90_and_p99_are_read_from_the_samples():
    samples = [{contract.BY_TYPE: {contract.NEW_ORDER: {"p90_ms": 30.0}, contract.PAYMENT: {"p90_ms": None}}},
               {contract.BY_TYPE: {contract.NEW_ORDER: {"p90_ms": 4000.0}, contract.PAYMENT: {"p90_ms": 9.0}}}]
    assert worst_p90_ms(samples) == {contract.NEW_ORDER: 4000.0, contract.PAYMENT: 9.0}
    assert window_p99_ms([{"p99_ms": 3.0}, {"p99_ms": 9.0}]) == 9.0         # no histograms: the worst second
    assert window_p99_ms([]) is None


SPACE = {"size_bytes": 97 * GB, "used_bytes": 53 * GB, "avail_bytes": 44 * GB, "wal_same_filesystem": True}


def test_the_disk_guard_lets_a_load_that_fits_run():
    g = disk_guard(SPACE, int(6.1 * GB), MB8, 80_000_000, 200.0, 10 * GB, 90.0)
    assert g["ok"], g["why"]
    assert g["wal_growth_bytes"] == int(1.5 * MB8) - int(6.1 * GB)


def test_the_disk_guard_refuses_a_load_that_would_eat_the_reserve():
    g = disk_guard(SPACE, int(6.1 * GB), MB8, 100_000_000, 320.0, 10 * GB, None)    # 29.8 + 5.9 GB of 44
    assert not g["ok"] and "less than the 10 GB reserve" in g["why"]


def test_the_disk_guard_refuses_a_load_that_would_cross_the_standing_abort():
    g = disk_guard(SPACE, int(6.1 * GB), MB8, 80_000_000, 200.0, 10 * GB, 80.0)
    assert not g["ok"] and "standing abort at 80%" in g["why"]


def test_a_wal_directory_on_its_own_filesystem_is_not_counted_against_the_data():
    g = disk_guard({**SPACE, "wal_same_filesystem": False}, int(6.1 * GB), MB8, 80_000_000, 200.0, 10 * GB, 90.0)
    assert g["wal_growth_bytes"] == 0


# --- the behaviour's rules ---------------------------------------------------------------------------

class Ev:
    def __init__(self, source: str, kind: str, t: int, **data: Any) -> None:
        self.source, self.kind, self.t_mono_ns, self.data = source, kind, t, data


class Adapter:
    """Only what the rules below read."""

    def __init__(self, **kw: Any) -> None:
        self.settings = dict(SETTINGS)
        self.rows, self.relations = 1000, {"table": "resilience_load.order_import",
                                           "indexes": ["resilience_load.order_import_item_id",
                                                       "resilience_load.order_import_pkey"], "bytes": 1}
        self.space, self.wal_dir = dict(SPACE), int(6.1 * GB)
        self.login = {"ok": True, "login": "loader_role", "user": "loader_role", "seconds": 0.02}
        self.__dict__.update(kw)

    async def loader_login_check(self) -> dict[str, Any]:
        return dict(self.login)

    async def observe_load_settings(self) -> dict[str, Any]:
        return dict(self.settings)

    def checkpoint_log_entry(self, line: str) -> dict[str, Any] | None:
        return checkpoint_log_entry(line)

    async def load_table_rows(self, kind: str = "import") -> int:
        return self.rows

    async def data_filesystem_space(self) -> dict[str, Any]:
        return dict(self.space)

    async def wal_directory_bytes(self) -> int:
        return self.wal_dir


class Ctx:
    def __init__(self, tmp_path: Path, events: list[Ev] | None = None, **kw: Any) -> None:
        self.scenario = scenario()
        self.adapter = kw.pop("adapter", Adapter())
        self.facts: dict[str, Any] = {}
        self.not_measured: dict[str, str] = {}
        self.disclosures: list[str] = []
        self._events = events or []
        self.run_dir = tmp_path / "run-1"
        self.node = SimpleNamespace(name="shaktidb-standalone", db=SimpleNamespace(dbname="resilience"))
        self.t0_ns = 100 * S
        self.baseline = SimpleNamespace(tps=1500.0)
        self.attached_rate_tps = 1494.7
        self.max_data_fs_used_pct = 90.0
        self.__dict__.update(kw)

    def events(self) -> list[Ev]:
        return list(self._events)

    def phase_timeout_s(self, phase: str) -> float:
        return 120.0


def behaviour(ctx: Ctx, *, observed: bool = True, load: tuple[int, int] | None = (100 * S, 400 * S)) -> BulkLoadFault:
    b = BulkLoadFault(ctx)
    if observed:
        b._observed = dict(ctx.adapter.settings)
    if load is not None:
        ctx.facts["hold"] = {"start_mono_ns": load[0], "end_mono_ns": load[1]}
    b._watch_end_ns = 500 * S
    return b


LINE = "2026-12-16 11:25:14.133 IST [1] LOG:  "
START_WAL, START_TIME = LINE + "checkpoint starting: wal", LINE + "checkpoint starting: time"


def done(total: float) -> str:
    return (LINE + f"checkpoint complete: wrote 9 buffers (0.1%); 0 WAL file(s) added, 0 removed, 0 recycled; "
                   f"write={total - 0.1:.3f} s, sync=0.050 s, total={total:.3f} s; sync files=3, longest=0.004 s, "
                   "average=0.001 s; distance=4294 kB, estimate=4294 kB; lsn=0/3, redo lsn=0/1")


def log(*lines: tuple[int, str]) -> list[Ev]:
    return [Ev("log_tailer", "log_line", t * S, line=text) for t, text in lines]


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_three_forced_checkpoints_that_completed_in_time_pass(tmp_path):
    ctx = Ctx(tmp_path, log((110, START_WAL), (150, done(40)), (200, START_WAL), (260, done(60)), (300, START_WAL),
                            (380, done(80)), (420, START_TIME), (450, done(20))))
    m = run(behaviour(ctx)._checkpoints())
    assert m == {"forced_checkpoints_logged": 3, "forced_checkpoints_ok": True, "checkpoints_incomplete": 0,
                 "checkpoint_over_timeout": 0, "checkpoint_max_s": 80.0}
    assert [c["flags"] for c in ctx.facts["load_checkpoints"]] == [["wal"], ["wal"], ["wal"], ["time"]]


def test_two_forced_checkpoints_are_too_few(tmp_path):
    ctx = Ctx(tmp_path, log((110, START_WAL), (150, done(40)), (200, START_WAL), (260, done(60))))
    m = run(behaviour(ctx)._checkpoints())
    assert m["forced_checkpoints_logged"] == 2 and m["forced_checkpoints_ok"] is False


def test_a_checkpoint_that_never_completes_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "CHECKPOINT_WAIT_EXTRA_S", -1e9)          # no waiting in a unit test
    ctx = Ctx(tmp_path, log((110, START_WAL), (150, done(40)), (300, START_WAL)))
    m = run(behaviour(ctx)._checkpoints())
    assert m["checkpoints_incomplete"] == 1 and m["checkpoint_over_timeout"] == 0


def test_a_checkpoint_longer_than_checkpoint_timeout_fails(tmp_path):
    ctx = Ctx(tmp_path, log((110, START_WAL), (150, done(40)), (200, START_WAL), (260, done(301.5))))
    m = run(behaviour(ctx)._checkpoints())
    assert m["checkpoint_over_timeout"] == 1 and m["checkpoint_max_s"] == 301.5


def test_a_checkpoint_started_after_the_recovery_watch_is_not_judged(tmp_path):
    ctx = Ctx(tmp_path, log((110, START_WAL), (150, done(40)), (600, START_WAL)))
    m = run(behaviour(ctx)._checkpoints())
    assert m["checkpoints_incomplete"] == 0


def test_without_checkpoint_lines_the_checkpoints_are_not_measured(tmp_path):
    ctx = Ctx(tmp_path, [])
    m = run(behaviour(ctx)._checkpoints())
    assert all(v is NOT_MEASURED for v in m.values()) and "no line of the server log" in ctx.not_measured[
        "checkpoints_incomplete"]
    ctx = Ctx(tmp_path, log((110, START_WAL)))
    ctx.facts["log_checkpoints_off"] = "log_checkpoints is 'off'"
    m = run(behaviour(ctx)._checkpoints())
    assert m["checkpoints_incomplete"] is NOT_MEASURED and ctx.not_measured["checkpoints_incomplete"].startswith(
        "log_checkpoints is")


def wal_samples(base_mb_s: float, load_mb_s: float) -> list[Ev]:
    """WAL position every second: the baseline (0-90 s) at one rate, the load (100-400 s) at another."""
    out, lsn = [], 0
    for t in range(0, 401):
        out.append(Ev("db_activity", "sample", t * S, wal_lsn_bytes=int(lsn), dead_tuples=1000 + max(0, t - 100) * 10))
        lsn += (load_mb_s if t >= 100 else base_mb_s) * 1e6
    return out


def test_the_wal_rate_must_reach_five_times_the_baseline(tmp_path):
    for load_mb_s, ok in ((40.0, True), (30.0, False)):
        ctx = Ctx(tmp_path, wal_samples(7.0, load_mb_s))
        b = behaviour(ctx)
        b._baseline_ns = {"start": 0, "end": 90 * S}
        m = b._wal_rate(ctx.events())
        assert m["baseline_wal_mb_s"] == 7.0 and m["load_wal_rate_ok"] is ok, m
    ctx = Ctx(tmp_path, [])
    b = behaviour(ctx)
    b._baseline_ns = {"start": 0, "end": 90 * S}
    assert b._wal_rate([])["load_wal_rate_ok"] is NOT_MEASURED


def test_the_wal_directory_peak_is_judged_against_max_wal_size(tmp_path):
    ctx = Ctx(tmp_path, [Ev("bulk_load", "wal_dir", t * S, bytes=b) for t, b in
                         ((50, 13 * GB), (150, 9 * GB), (300, 13 * GB), (600, 20 * GB))])
    m = behaviour(ctx)._wal_dir(ctx.events())
    assert m == {"wal_dir_peak_bytes": 13 * GB, "wal_dir_peak_ratio": 1.625}          # 13 of 8 GB: fails <= 1.5
    ctx = Ctx(tmp_path, [Ev("bulk_load", "wal_dir_unavailable", 150 * S, error="RuntimeError: du failed")])
    m = behaviour(ctx)._wal_dir(ctx.events())
    assert m["wal_dir_peak_ratio"] is NOT_MEASURED and "du failed" in ctx.not_measured["wal_dir_peak_ratio"]


def by_type(**p90: float) -> dict[str, Any]:
    return {contract.BY_TYPE: {t: {"p90_ms": v} for t, v in p90.items()}}


ALL_OK = {contract.NEW_ORDER: 40.0, contract.PAYMENT: 30.0, contract.ORDER_STATUS: 10.0, contract.DELIVERY: 90.0,
          contract.STOCK_LEVEL: 15000.0}


def test_tpc_c_response_times_hold_on_the_worst_second_of_each_type(tmp_path):
    ctx = Ctx(tmp_path, [Ev("workload", "sample", 200 * S, **by_type(**ALL_OK))])
    assert behaviour(ctx)._response_time(ctx.events()) == {"load_response_time_ok": True}
    slow = {**ALL_OK, contract.DELIVERY: 5200.0}                     # Delivery runs interactively here: 5 s
    ctx = Ctx(tmp_path, [Ev("workload", "sample", 200 * S, **by_type(**ALL_OK)),
                         Ev("workload", "sample", 201 * S, **by_type(**slow))])
    assert behaviour(ctx)._response_time(ctx.events()) == {"load_response_time_ok": False}
    assert ctx.facts["load_p90_over_limit"] == {contract.DELIVERY: 5200.0}
    ctx = Ctx(tmp_path, [Ev("workload", "sample", 200 * S, **by_type(**{contract.NEW_ORDER: 1.0}))])
    assert behaviour(ctx)._response_time(ctx.events())["load_response_time_ok"] is NOT_MEASURED


def test_a_row_missing_from_the_table_fails(tmp_path):
    ctx = Ctx(tmp_path, adapter=Adapter(rows=999))
    m = run(behaviour(ctx)._rows({"rows_sent": 1000, "rows_copied": 1000, "passes": 1}))
    assert m["load_rows_difference"] == 1 and m["load_rows_in_table"] == 999
    ctx = Ctx(tmp_path, adapter=Adapter(rows=1000))
    m = run(behaviour(ctx)._rows({"rows_sent": 1000, "rows_copied": 998, "passes": 1}))
    assert m["load_rows_difference"] == 2                             # the COPY's own count disagrees


def test_the_integrity_check_must_have_covered_the_load_table_and_both_indexes(tmp_path):
    ctx = Ctx(tmp_path)
    b = behaviour(ctx)
    ctx.facts.update(load_table_at_check=ctx.adapter.relations,
                     integrity_check={"databases": ["resilience"], "excluded_relations": []})
    assert b._table_checked() == {"load_table_checked": True}
    ctx.facts["integrity_check"] = {"databases": ["resilience"], "excluded_relations": ["order_import_item_id"]}
    assert b._table_checked() == {"load_table_checked": False}
    ctx.facts["load_table_at_check"] = {"table": None, "indexes": []}
    assert b._table_checked()["load_table_checked"] is NOT_MEASURED


def test_the_back_to_normal_limit_follows_the_servers_checkpoint_timeout(tmp_path):
    m = behaviour(Ctx(tmp_path))._server_limits()
    assert m == {"checkpoint_timeout_s": 300.0, "max_wal_size_bytes": MB8, "back_to_normal_limit_s": 360.0}
    rule = ["rto_to_slo_s <= back_to_normal_limit_s"]
    assert evaluate(rule, {**m, "rto_to_slo_s": 359.0}, {}).passed
    assert not evaluate(rule, {**m, "rto_to_slo_s": 361.0}, {}).passed
    assert not evaluate(rule, {**m, "rto_to_slo_s": NOT_MEASURED}, {"rto_to_slo_s": "not back"}).passed


# --- validity ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("change, error", [
    ({"role_superuser": "true"}, "is a superuser"),
    ({"role_exists": "false"}, "does not exist"),
    ({"max_wal_size_bytes": None}, "could not be read"),
])
def test_a_target_the_load_could_not_be_valid_on_is_refused_at_init(tmp_path, change, error):
    ctx = Ctx(tmp_path, adapter=Adapter(settings={**SETTINGS, **change}))
    with pytest.raises(PhaseAbort, match=error):
        run(behaviour(ctx, observed=False).observe_settings())


def test_log_checkpoints_off_is_a_finding_not_a_refusal(tmp_path):
    ctx = Ctx(tmp_path, adapter=Adapter(settings={**SETTINGS, "log_checkpoints": "off"}))
    run(behaviour(ctx, observed=False).observe_settings())
    assert "log_checkpoints is 'off'" in ctx.facts["log_checkpoints_off"]


def ready(tmp_path: Path, **pilot: Any) -> Ctx:
    """A run folder with the data file and a pilot record that match (file_rows as the scenario's)."""
    ctx = Ctx(tmp_path)
    root = ctx.run_dir.parent
    meta = {"version": lf.GENERATOR_VERSION, "seed": lf.SEED, "rows": 8_500_000, "bytes": 3, "sha256": "x"}
    path, meta_path = lf.data_paths(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"1\n2")
    meta_path.write_text(json.dumps(meta))
    record = {"wal_bytes_per_row": 400.0, "disk_bytes_per_row": 200.0, "pilot_version": mod.PILOT_VERSION,
              "harness_host": socket.gethostname(), "server_version": "17.11.1.0", "file_rows": 8_500_000,
              "file_seed": lf.SEED, **pilot}
    (root / PILOT_FILE).write_text(json.dumps({ctx.node.name: record}))
    return ctx


def test_a_run_with_its_file_pilot_and_room_goes_ahead(tmp_path):
    ctx = ready(tmp_path)
    b = behaviour(ctx, load=None)
    run(b.before_inject())
    assert b._run_cap == 80_530_637 and ctx.facts["load_guard"]["ok"]


def test_a_pilot_that_changed_since_init_is_invalid(tmp_path):
    ctx = ready(tmp_path)
    ctx.facts["injector_preflight"] = {"row_cap": 1_000}             # the loader's cap, from the pilot read at init
    with pytest.raises(PhaseAbort, match="the pilot changed during the run"):
        run(behaviour(ctx, load=None).before_inject())


def test_a_run_without_a_pilot_is_invalid(tmp_path):
    ctx = ready(tmp_path)
    (ctx.run_dir.parent / PILOT_FILE).unlink()
    with pytest.raises(PhaseAbort, match="no bulk-load pilot"):
        run(behaviour(ctx, load=None).before_inject())


def test_a_pilot_measured_on_another_server_version_is_invalid(tmp_path):
    ctx = ready(tmp_path, server_version="17.10")
    with pytest.raises(PhaseAbort, match="server_version '17.10' then, '17.11.1.0' now"):
        run(behaviour(ctx, load=None).before_inject())


def test_a_run_that_would_not_fit_on_the_disk_is_invalid_before_anything_is_applied(tmp_path):
    ctx = ready(tmp_path)
    ctx.adapter.space = {**SPACE, "avail_bytes": 20 * GB}
    with pytest.raises(PhaseAbort, match="disk guard"):
        run(behaviour(ctx, load=None).before_inject())


def test_a_run_whose_baseline_missed_the_planned_rate_is_invalid(tmp_path):
    ctx = ready(tmp_path)
    ctx.baseline = SimpleNamespace(tps=1300.0)
    with pytest.raises(PhaseAbort, match="below 95% of the planned"):
        run(behaviour(ctx, load=None).before_inject())


def test_a_missing_data_file_is_invalid(tmp_path):
    ctx = ready(tmp_path)
    lf.data_paths(ctx.run_dir.parent)[0].unlink()
    with pytest.raises(PhaseAbort, match="is missing"):
        run(behaviour(ctx, load=None).before_inject())


def test_a_short_storm_with_a_busy_loader_is_invalid_and_with_an_idle_one_it_fails(tmp_path):
    ctx = Ctx(tmp_path)
    b = behaviour(ctx)
    short = {"load_wal_rate_ok": False, "load_wal_rate_ratio": 3.1, "fault_confirmed": True}
    assert "invalid run: the storm fell short" in b.run_invalid({**short, "loader_cpu_pct_mean": 85.0})
    assert "invalid run" in b.run_invalid(short)                       # the loader's CPU not measured
    assert b.run_invalid({**short, "loader_cpu_pct_mean": 12.0}) is None   # the database's shortfall: judged
    assert b.run_invalid({"load_wal_rate_ok": True, "fault_confirmed": True, "loader_cpu_pct_mean": 95.0}) is None


def test_a_failed_copy_is_the_databases_result_not_the_harnesses(tmp_path):
    ctx = Ctx(tmp_path)
    ctx.facts["fault_confirmation"] = {"committed": False}
    assert behaviour(ctx).run_invalid({"fault_confirmed": False, "load_wal_rate_ok": True,
                                       "loader_cpu_pct_mean": 95.0}) is None


def test_a_workload_driver_running_late_during_the_load_makes_the_run_invalid(tmp_path):
    ctx = Ctx(tmp_path, [Ev("workload", "driver_load", 200 * S, loop_lag_s=[0.02, 0.15], cpu_share=[0.5])])
    assert "driver's event loop ran 0.15 s late" in behaviour(ctx).run_invalid({})
    ctx = Ctx(tmp_path, [Ev("workload", "driver_load", 200 * S, loop_lag_s=[0.02], cpu_share=[0.5])])
    assert behaviour(ctx).run_invalid({}) is None


# --- report ------------------------------------------------------------------------------------------

def test_the_summary_shows_the_load_its_checkpoints_and_cycles_and_nothing_for_other_runs():
    assert BulkLoadFault.summary_lines({"facts": {}}) == []
    r = {"scenario": {"id": "NL-N-I05a"},
         "measured": {"load_rows_sent": 60_000_000, "load_passes": 8, "load_duration_s": 900.0, "fault_confirmed": True,
                      "load_wal_bytes": 25 * GB, "forced_checkpoints_logged": 6, "checkpoint_max_s": 240.5,
                      "wal_dir_peak_bytes": 11 * GB, "wal_dir_peak_ratio": 1.375, "load_rows_difference": 0},
         "facts": {"bulk_load_state": {"row_cap": 80_530_637}, "hold": {"ended_by": "wal_target", "committed": True,
                                                                         "wal_target_bytes": 24 * GB},
                   "load_cycles": [{"cycle": 1, "start_s": 70.0, "length_s": 150.0, "wal_dir_peak_bytes": 9 * GB,
                                    "checkpoint_total_s": 140.0, "completed": True, "customers_p99_ms": 31.5}],
                   "load_rows": {"sent": 60_000_000, "copied": 60_000_000, "in_table": 60_000_000}}}
    text = "\n".join(BulkLoadFault.summary_lines(r))
    assert "60000000 rows sent in 8 pass(es)" in text and "ended by wal_target" in text
    assert "cycle 1 (from 70.0 s, 150.0 s)" in text and "customers p99 31.5 ms" in text
    assert "difference 0" in text and "1.375 x max_wal_size" in text


# --- the control run: the same import committed in batches (NL-N-I05c) ------------------------------

from resilience_tests.adapters.postgresql.load_process import Loader  # noqa: E402


def test_the_control_run_is_5a_with_only_the_batch_size_added():
    a, c = scenario(), load_scenario(CATALOG / "NL-N-I05c.yaml")
    assert c.fault.bulk_load.batch_rows == 100_000 and a.fault.bulk_load.batch_rows is None
    assert c.fault.bulk_load.model_copy(update={"batch_rows": None}) == a.fault.bulk_load
    assert c.accept == a.accept and c.measure == a.measure and c.workload == a.workload
    assert c.fault.duration == a.fault.duration and c.steady_state == a.steady_state


def batches(feed: Feed) -> list[bytes]:
    """Every COPY's data, as the loader sends them: one COPY after another until the feed is done."""
    async def go() -> list[bytes]:
        out = []
        while not feed.done:
            out.append(b"".join([b async for b in feed.blocks()]))
        return out
    return asyncio.run(go())


def test_batches_send_exactly_the_rows_of_one_copy_in_pieces(small_file):
    one = drain(Feed(small_file, 1000, row_cap=2500, passes_max=None, block_bytes=4096))
    feed = Feed(small_file, 1000, row_cap=2500, passes_max=None, block_bytes=4096, batch_rows=300)
    parts = batches(feed)
    assert [p.count(b"\n") for p in parts] == [300] * 8 + [100]
    assert b"".join(parts) == one and feed.ended_by == "row_cap" and feed.passes == 3


class FakeCopy:
    """asyncpg's copy_to_table as the loader uses it: reads the COPY's data to its end; an exception
    raised by the data fails this COPY (nothing of it counts). `after(n)` runs after the n-th COPY."""

    def __init__(self, after: Any = None) -> None:
        self.copies: list[int] = []
        self.after = after

    async def copy_to_table(self, table, *, schema_name, columns, source, format, timeout):
        rows = b"".join([b async for b in source]).count(b"\n")
        self.copies.append(rows)
        if self.after:
            self.after(len(self.copies))
        return f"COPY {rows}"


def loader(small_file: str, conn: FakeCopy, batch_rows: int | None) -> Loader:
    feed = Feed(small_file, 1000, row_cap=2500, passes_max=None, block_bytes=4096, batch_rows=batch_rows)
    return Loader(conn, "order_import", "resilience_load", list(lf.COLUMNS), feed)


def test_each_batch_is_committed_on_its_own_and_one_copy_stays_one(small_file):
    conn = FakeCopy()
    batched = loader(small_file, conn, 300)
    asyncio.run(batched._copy())
    assert conn.copies == [300] * 8 + [100] and batched.commits == 9
    assert batched.rows_copied == 2500 and batched.phase == "committed"
    assert batched.state()["commits"] == 9 and batched.state()["batch_rows"] == 300
    conn = FakeCopy()
    single = loader(small_file, conn, None)
    asyncio.run(single._copy())
    assert conn.copies == [2500] and single.commits == 1 and single.rows_copied == 2500


def test_a_finish_at_a_batch_end_starts_no_empty_copy(small_file):
    conn = FakeCopy()
    lo = loader(small_file, conn, 300)
    conn.after = lambda n: setattr(lo.feed, "finish_reason", "wal_target") if n == 2 else None
    asyncio.run(lo._copy())
    assert conn.copies == [300, 300] and lo.phase == "committed" and lo.feed.ended_by == "wal_target"


def test_an_abort_between_batches_keeps_what_was_committed(small_file):
    conn = FakeCopy()
    lo = loader(small_file, conn, 300)
    conn.after = lambda n: setattr(lo.feed, "abort_reason", "reverted") if n == 2 else None
    asyncio.run(lo._copy())
    assert lo.phase == "aborted" and lo.commits == 2 and lo.rows_copied == 600


# --- checked at init, before the warm-up and the baseline ------------------------------------------

def test_at_init_the_login_file_pilot_and_disk_are_checked_and_recorded(tmp_path):
    ctx = ready(tmp_path)
    run(behaviour(ctx, load=None).check_ready())
    assert ctx.facts["loader_login_check"]["ok"] and ctx.facts["load_guard_init"]["ok"]
    assert ctx.facts["load_guard_init"]["when"] == "at init" and "load_guard" not in ctx.facts


def test_a_loader_login_that_cannot_log_in_is_refused_at_init(tmp_path):
    ctx = ready(tmp_path)
    ctx.adapter.login = {"ok": False, "login": "loader_role",
                         "error": 'InvalidPasswordError: password authentication failed for user "loader_role"'}
    with pytest.raises(PhaseAbort, match="could not log in .*password authentication failed.*~/.pgpass"):
        run(behaviour(ctx, load=None).check_ready())


def test_a_run_that_would_not_fit_is_refused_at_init(tmp_path):
    ctx = ready(tmp_path)
    ctx.adapter.space = {**SPACE, "avail_bytes": 20 * GB}
    with pytest.raises(PhaseAbort, match="disk guard at init"):
        run(behaviour(ctx, load=None).check_ready())


def test_the_disk_is_checked_again_right_before_the_load(tmp_path):
    ctx = ready(tmp_path)
    b = behaviour(ctx, load=None)
    run(b.check_ready())                                   # fits at init
    ctx.adapter.space = {**SPACE, "avail_bytes": 20 * GB}  # the disk filled during the baseline
    with pytest.raises(PhaseAbort, match="disk guard before the load"):
        run(b.before_inject())


# --- 5b: the staging table emptied and reloaded (NL-N-I05b) ----------------------------------------

from resilience_tests.control.load_pilot import merge_pilot  # noqa: E402
from resilience_tests.execution.injectors.bulk_load import confirm_rounds, pilot_figures  # noqa: E402


def test_5b_is_a_reload_judged_by_its_rounds_and_a_sustained_wal_rate():
    sc = load_scenario(CATALOG / "NL-N-I05b.yaml")
    plan = sc.fault.bulk_load
    assert plan.mode == "reload" and sc.fault.duration == 600 and plan.round_finish_cap_s == 120 and plan.min_rounds == 2
    for rule in ("load_wal_rate_ok == true", "load_wal_rate_sustained_ok == true", "load_rounds_failed == 0",
                 "load_rounds_short == 0", "load_rows_difference == 0", "fault_confirmed == true"):
        assert rule in sc.accept
    assert "forced_checkpoints_ok == true" not in sc.accept          # reported, not judged
    assert "forced_checkpoints_logged" in sc.measure


def test_a_reload_cannot_also_be_batched():
    raw = scenario_with()
    raw["fault"]["bulk_load"] = {**raw["fault"]["bulk_load"], "mode": "reload", "batch_rows": 100_000}
    with pytest.raises(ValidationError, match="batch_rows is only defined for mode import"):
        Scenario.model_validate(raw)


class FakeTx:
    """The loader's connection in reload mode: a transaction (rolled back when its block raises), TRUNCATE,
    and a COPY that reads its data to the end. `during(n, feed)` runs while round n's data is read;
    `fail_round` makes that round's COPY fail on the server."""

    def __init__(self, during: Any = None, fail_round: int | None = None) -> None:
        self.copies, self.rolled_back, self.truncates, self.round = [], [], 0, 0
        self.during, self.fail_round = during, fail_round

    def transaction(self) -> Any:
        tx = self

        class Tx:
            async def __aenter__(self) -> None:
                tx.round += 1

            async def __aexit__(self, kind: Any, exc: Any, tb: Any) -> bool:
                if exc is not None:
                    tx.rolled_back.append(tx.round)
                return False
        return Tx()

    async def execute(self, sql: str) -> None:
        assert sql.startswith("TRUNCATE resilience_load.")
        self.truncates += 1

    async def copy_to_table(self, table, *, schema_name, columns, source, format, timeout):
        rows = 0
        async for block in source:
            rows += block.count(b"\n")
            if self.during:
                self.during(self.round, rows)
        if self.round == self.fail_round:
            raise RuntimeError("could not extend file: No space left on device")
        self.copies.append(rows)
        return f"COPY {rows}"


def reloader(small_file: str, conn: FakeTx) -> Loader:
    feed = Feed(small_file, 1000, row_cap=1000, passes_max=None, block_bytes=4096)
    return Loader(conn, "order_staging", "resilience_load", list(lf.COLUMNS), feed, mode="reload")


def test_each_round_empties_the_table_and_loads_the_whole_file_in_one_transaction(small_file):
    conn = FakeTx()
    lo = reloader(small_file, conn)
    conn.during = lambda n, rows: setattr(lo.feed, "finish_reason", "time_cap") if n == 3 else None
    asyncio.run(lo._reload())
    assert conn.copies == [1000, 1000, 1000] and conn.truncates == 3 and not conn.rolled_back
    assert [r["outcome"] for r in lo.rounds] == ["committed"] * 3 and lo.phase == "committed"
    assert all(r["rows_copied"] == r["rows_sent"] == 1000 and r["truncate_s"] is not None for r in lo.rounds)
    assert lo.rows_copied == 3000 and lo.commits == 3 and lo.feed.ended_by == "time_cap"


def test_a_round_still_running_at_the_finish_cap_is_cancelled_and_rolled_back(small_file):
    conn = FakeTx()
    lo = reloader(small_file, conn)

    def at_cap(n: int, rows: int) -> None:
        if n == 2 and rows >= 100:                     # the time is up, and the cap too
            lo.feed.finish_reason, lo.feed.abort_reason = "time_cap", "cancelled at the round finish cap"
    conn.during = at_cap
    asyncio.run(lo._reload())
    assert [r["outcome"] for r in lo.rounds] == ["committed", "cancelled"] and conn.rolled_back == [2]
    assert lo.phase == "committed" and lo.commits == 1 and lo.rows_copied == 1000


def test_a_failed_round_is_rolled_back_and_ends_the_load(small_file):
    conn = FakeTx(fail_round=2)
    lo = reloader(small_file, conn)
    asyncio.run(lo._reload())
    assert [r["outcome"] for r in lo.rounds] == ["committed", "failed"] and conn.rolled_back == [2]
    assert lo.phase == "failed" and "No space left" in lo.error and lo.commits == 1


def test_a_revert_during_a_round_aborts_it(small_file):
    conn = FakeTx()
    lo = reloader(small_file, conn)
    conn.during = lambda n, rows: setattr(lo.feed, "abort_reason", "reverted by the harness") if n == 2 else None
    asyncio.run(lo._reload())
    assert [r["outcome"] for r in lo.rounds] == ["committed", "aborted"] and lo.phase == "aborted"


RELOAD = BulkLoad(mode="reload", file_rows=8_500_000)


def rounds_state(*outcomes: str) -> dict[str, Any]:
    return {"started": True, "rows_copied": 8_500_000 * outcomes.count("committed"),
            "rounds": [{"round": i + 1, "outcome": o} for i, o in enumerate(outcomes)]}


@pytest.mark.parametrize("outcomes, ok, note", [
    (("committed", "committed"), True, None),
    (("committed", "committed", "cancelled"), True, None),
    (("committed",), False, "1 round(s) committed, fewer than 2"),
    (("committed", "committed", "failed"), False, "round 3 failed"),
])
def test_a_reload_is_confirmed_by_its_committed_rounds(outcomes, ok, note):
    c = confirm_rounds(rounds_state(*outcomes), RELOAD)
    assert c["fault_confirmed"] is ok
    assert (c["note"] is None) if note is None else note in c["note"]


def reload_ctx(tmp_path: Path, **kw: Any) -> Ctx:
    ctx = Ctx(tmp_path, **kw)
    ctx.scenario = load_scenario(CATALOG / "NL-N-I05b.yaml")
    return ctx


def committed(*rows: int) -> dict[str, Any]:
    return {"rows_sent": sum(rows), "rounds": [{"round": i + 1, "outcome": "committed", "rows_sent": r,
                                                 "rows_copied": r} for i, r in enumerate(rows)]}


def test_every_round_must_load_the_whole_file_and_the_table_must_end_complete(tmp_path):
    ctx = reload_ctx(tmp_path, adapter=Adapter(rows=8_500_000))
    m = run(behaviour(ctx)._rows(committed(8_500_000, 8_500_000)))
    assert (m["load_rounds"], m["load_rounds_short"], m["load_rows_difference"]) == (2, 0, 0)
    m = run(behaviour(ctx)._rows(committed(8_500_000, 8_499_999)))
    assert m["load_rounds_short"] == 1                                # one row short in a round
    ctx = reload_ctx(tmp_path, adapter=Adapter(rows=0))
    m = run(behaviour(ctx)._rows(committed(8_500_000, 8_500_000)))
    assert m["load_rows_difference"] == 8_500_000                     # the table ended empty


def test_the_storm_must_last_the_whole_reload_not_only_its_first_minute(tmp_path):
    def samples(first_mb_s: float, then_mb_s: float) -> list[Ev]:
        out, lsn = [], 0
        for t in range(0, 401):
            out.append(Ev("db_activity", "sample", t * S, wal_lsn_bytes=int(lsn)))
            lsn += (7.0 if t < 100 else first_mb_s if t < 160 else then_mb_s) * 1e6
        return out
    for then, ok in ((40.0, True), (20.0, False)):
        ctx = reload_ctx(tmp_path, events=samples(45.0, then))
        b = behaviour(ctx)
        b._baseline_ns = {"start": 0, "end": 90 * S}
        m = b._wal_rate(ctx.events())
        assert m["load_wal_rate_ok"] is True and m["load_wal_rate_sustained_ok"] is ok, m


def test_the_staging_table_has_no_index_and_is_still_checked(tmp_path):
    ctx = reload_ctx(tmp_path)
    ctx.facts.update(load_table_at_check={"table": "resilience_load.order_staging", "indexes": [], "bytes": 1},
                     integrity_check={"databases": ["resilience"], "excluded_relations": []})
    assert behaviour(ctx)._table_checked() == {"load_table_checked": True}


def test_each_round_has_its_evidence_row(tmp_path):
    lsn = [Ev("db_activity", "sample", t * S, wal_lsn_bytes=t * 40_000_000, dead_tuples=3_000_000) for t in range(0, 400)]
    hist = latency_histogram([5.0] * 99 + [300.0])
    work = [Ev("workload", "sample", t * S, latency_hist=hist) for t in range(100, 400)]
    ctx = reload_ctx(tmp_path, events=lsn + work)
    state = {"rounds": [{"round": 1, "outcome": "committed", "started_mono_ns": 100 * S, "committed_mono_ns": 140 * S,
                         "truncate_s": 0.01, "rows_sent": 8_500_000, "rows_copied": 8_500_000}]}
    [row] = behaviour(ctx)._round_evidence(state, ctx.events())
    assert row["length_s"] == 40.0 and row["rows_per_s"] == 212_500 and row["wal_mb"] == 1600.0
    assert row["start_s"] == 0.0 and row["truncate_s"] == 0.01 and row["customers_p99_ms_at_commit"] is not None


def ready_reload(tmp_path: Path) -> Ctx:
    ctx = ready(tmp_path)
    ctx.scenario = load_scenario(CATALOG / "NL-N-I05b.yaml")
    path = ctx.run_dir.parent / PILOT_FILE
    record = json.loads(path.read_text())
    node = record[ctx.node.name]
    node["staging"] = {**{k: v for k, v in node.items() if k != "staging"}, "wal_bytes_per_row": 170.0,
                       "disk_bytes_per_row": 150.0}
    path.write_text(json.dumps(record))
    return ctx


def test_the_reload_disk_guard_counts_two_staging_tables(tmp_path):
    ctx = ready_reload(tmp_path)
    run(behaviour(ctx, load=None).check_ready())
    assert ctx.facts["load_guard_init"]["load_bytes_worst"] == 2 * 8_500_000 * 150


def test_a_reload_without_a_plain_table_pilot_is_invalid(tmp_path):
    ctx = ready(tmp_path)                             # only the indexed table's pilot figures
    ctx.scenario = load_scenario(CATALOG / "NL-N-I05b.yaml")
    with pytest.raises(PhaseAbort, match="no bulk-load pilot of the plain staging table's figures"):
        run(behaviour(ctx, load=None).check_ready())


def test_the_pilot_keeps_both_tables_figures():
    data = merge_pilot({}, "n", "import", {"wal_bytes_per_row": 271})
    data = merge_pilot(data, "n", "staging", {"wal_bytes_per_row": 170})
    assert data["n"]["wal_bytes_per_row"] == 271 and data["n"]["staging"]["wal_bytes_per_row"] == 170
    data = merge_pilot(data, "n", "import", {"wal_bytes_per_row": 280})       # a new import pilot keeps staging
    assert data["n"]["wal_bytes_per_row"] == 280 and data["n"]["staging"]["wal_bytes_per_row"] == 170
    assert pilot_figures(data["n"], RELOAD)["wal_bytes_per_row"] == 170
    assert pilot_figures(data["n"], BulkLoad())["wal_bytes_per_row"] == 280


def test_the_reload_summary_shows_its_rounds():
    r = {"scenario": {"id": "NL-N-I05b"},
         "measured": {"load_rounds": 12, "load_rounds_cancelled": 1, "load_rounds_failed": 0, "load_rounds_short": 0,
                      "load_wal_rate_ratio_whole": 6.1, "load_wal_rate_sustained_ok": True, "load_rows_difference": 0},
         "facts": {"bulk_load_state": {"mode": "reload"}, "hold": {"ended_by": "time_cap"},
                   "load_rows": {"in_table": 8_500_000, "file_rows": 8_500_000},
                   "load_rounds": [{"round": 1, "outcome": "committed", "start_s": 0.0, "length_s": 41.2, "truncate_s": 0.02,
                                    "rows": 8_500_000, "rows_per_s": 206_311, "wal_mb": 1450.0,
                                    "dead_rows_at_commit": 2_900_000, "customers_p99_ms_at_commit": 88.0}]}}
    text = "\n".join(BulkLoadFault.summary_lines(r))
    assert "reload: 12 round(s) committed, 1 cancelled, 0 failed, 0 short" in text
    assert "round 1 (committed, from 0.0 s, 41.2 s): TRUNCATE 0.02 s" in text
    assert "whole load / baseline 6.1 (ok True)" in text and "holds 8500000 of the file's 8500000" in text
