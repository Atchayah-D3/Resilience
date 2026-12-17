"""NL-N-I06b, a full logical backup at peak (specs/012-nl-n-i06b-backup-at-peak): the catalog entry,
the profile's dump directory, the os_ssh driver (disk guard, landing, revert path safety), the
adapter's commands, and the behaviour's measures -- each pass line failing for its own reason, and
none passing by absence of data."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

import resilience_tests.control.faults  # noqa: F401  (registers behaviours)
import resilience_tests.execution.injectors  # noqa: F401  (registers drivers)
from catalog.schema import CATALOG_ROOT, Scenario, load_catalog
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults import backup as fb
from resilience_tests.control.faults.base import has_fault_behaviour
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.injectors import backup as drv
from resilience_tests.execution.injectors.base import FaultNotLanded, resolve
from resilience_tests.execution.injectors.base import DriverNotAvailable
from resilience_tests.execution.workload import contract

PROFILE = load_profile("e2-u22-3")
NODE = PROFILE.nodes[0]
BACKUP_DIR = NODE.backup_dir
SCENARIO = load_catalog().scenarios["NL-N-I06b"]


# --- the catalog and the profile ----------------------------------------------------------------

def raw() -> dict[str, Any]:
    return yaml.safe_load((CATALOG_ROOT / "NL" / "NL-N-I06b.yaml").read_text())


def test_the_scenario_is_data_and_resolves_to_its_behaviour_and_driver():
    assert SCENARIO.fault.type == "logical_backup" and SCENARIO.fault.logical_backup.jobs == 4
    assert has_fault_behaviour("logical_backup")
    assert isinstance(resolve(SCENARIO.fault, PROFILE), drv.OsSshLogicalBackupDriver)
    assert "logical_backup" in SCENARIO.requires and "backup_scratch_dir" in SCENARIO.needs_infra
    for line in ("fault_confirmed == true", "dump_valid == true", "dead_rows_cleaned == true",
                 "customer_type_p99_ratio_max <= 1.5", "structural_integrity_errors == 0"):
        assert line in SCENARIO.accept


def test_the_backup_needs_its_config_and_a_cap():
    r = raw()
    r["fault"].pop("logical_backup")
    with pytest.raises(ValidationError, match="logical_backup is required"):
        Scenario.model_validate(r)
    r = raw()
    r["fault"]["duration"] = "permanent"
    with pytest.raises(ValidationError, match="capped by fault.duration"):
        Scenario.model_validate(r)


def test_the_profile_must_name_the_dump_directory():
    data = PROFILE.model_dump(by_alias=True)
    data["nodes"][0]["backup_dir"] = None
    with pytest.raises(ValidationError, match="backup_scratch_dir needs"):
        type(PROFILE).model_validate(data)


# --- the adapter's commands -----------------------------------------------------------------------

def adapter():
    from resilience_tests.adapters.postgresql.adapter import PostgreSQLAdapter
    return PostgreSQLAdapter(NODE)


def test_the_dump_is_tagged_parallel_and_run_as_the_clusters_os_user():
    a = adapter()
    with pytest.raises(RuntimeError, match="not known yet"):        # never a guessed program name
        a.backup_dump_command("/d", 4)
    a._backup_tools = ("sdb_dump", "sdb_restore")
    cmd = a.backup_dump_command(f"{BACKUP_DIR}/resilience-backup-x", 4)
    assert "sudo -u postgres -- /usr/pgsql-17.11.1.0/bin/sdb_dump" in cmd
    assert "application_name=resilience-backup" in cmd and "--jobs=4" in cmd and "--format=directory" in cmd


def test_the_listing_names_only_tables_whose_data_is_in_the_dump():
    listing = ("214; 0 16523 TABLE DATA resilience_tpcc stock postgres\n"
               "12; 1259 16500 TABLE resilience_tpcc customer postgres\n")   # a definition only, no data
    from resilience_tests.adapters.postgresql.backup import tables_in_listing
    assert tables_in_listing(listing) == {"resilience_tpcc.stock"}


def tool_host(listing: str):
    class Host:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return None

        async def run(self, command, timeout_s, check=True):
            return SimpleNamespace(exit_status=0, stdout=listing, stderr="")
    return Host


@pytest.mark.parametrize("names, expected", [
    ("pg_amcheck pg_dump pg_restore psql", ("pg_dump", "pg_restore")),
    ("pg_amcheck sdb_dump sdb_dumpall sdb_restore psql", ("sdb_dump", "sdb_restore")),   # ShaktiDB on .14
])
def test_the_dump_programs_are_found_in_pg_bin(monkeypatch, names, expected):
    from resilience_tests.adapters.postgresql import backup as ab
    monkeypatch.setattr(ab, "RemoteHost", tool_host(names.replace(" ", "\n")))
    assert asyncio.run(adapter().resolve_backup_tools()) == expected


def test_without_dump_programs_the_scenario_is_refused(monkeypatch):
    from resilience_tests.adapters.postgresql import backup as ab
    monkeypatch.setattr(ab, "RemoteHost", tool_host("pg_amcheck\npsql\n"))
    with pytest.raises(RuntimeError, match="no dump and restore programs"):
        asyncio.run(adapter().resolve_backup_tools())


def test_the_read_back_reads_the_whole_dump_as_the_os_user(monkeypatch):
    from resilience_tests.adapters.postgresql import backup as ab
    ran = []

    class Host:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return None

        async def run(self, command, timeout_s, check=True):
            ran.append(command)
            out = "99\t/d\n" if "du" in command else "1; 0 1 TABLE DATA resilience_tpcc stock postgres\n"
            return SimpleNamespace(exit_status=0, stdout=out, stderr="")
    monkeypatch.setattr(ab, "RemoteHost", Host)
    a = adapter()
    a._backup_tools = ("pg_dump", "pg_restore")
    out = asyncio.run(a.backup_read_back("/d", 60))
    assert out["bytes"] == 99 and out["tables_with_data"] == ["resilience_tpcc.stock"] and out["read_back_exit"] == 0
    assert any("pg_restore --list /d" in c for c in ran) and any("pg_restore --file=/dev/null /d" in c for c in ran)
    assert all("sudo -u postgres" in c for c in ran)


# --- the driver -----------------------------------------------------------------------------------

def test_only_the_runs_own_dump_directory_may_ever_be_removed():
    ok = f"{BACKUP_DIR}/resilience-backup-20261214T100000-1"
    assert drv.removable(ok, BACKUP_DIR) is None
    for bad in (None, BACKUP_DIR, f"{BACKUP_DIR}/other", f"{BACKUP_DIR}/../resilience-backup-x",
                f"{BACKUP_DIR}/a/resilience-backup-x", "/resilience-backup-x", "relative/resilience-backup-x"):
        assert drv.removable(bad, BACKUP_DIR) is not None, bad
    assert drv.removable(ok, "/") is not None


def test_free_bytes_is_read_from_df_or_none():
    out = "Filesystem 1-blocks Used Available Capacity Mounted on\n/dev/vda1 100 40 60000000000 40% /\n"
    assert drv.free_bytes(out) == 60_000_000_000 and drv.free_bytes("garbage") is None


class FakeAdapter:
    def __init__(self, sessions_after: int = 0, db_bytes: int = 30_000_000_000) -> None:
        self.calls, self.sessions_after, self.db_bytes, self.ended = 0, sessions_after, db_bytes, 0

    async def backup_sessions(self):
        self.calls += 1
        return [{"pid": 1}] * 5 if self.sessions_after and self.calls > self.sessions_after else []

    async def end_backup_sessions(self):
        self.ended += 1
        return 5

    async def database_bytes(self):
        return self.db_bytes

    async def resolve_backup_tools(self):
        return ("sdb_dump", "sdb_restore")

    def backup_dump_command(self, dump_dir, jobs):
        return f"pg_dump {dump_dir} {jobs}"


def driver(fake_adapter: FakeAdapter, outputs: dict[str, tuple[int, str]]):
    d = drv.OsSshLogicalBackupDriver(PROFILE, "logical_backup")
    d.configure(SCENARIO.fault, None, fake_adapter)
    ran: list[list[str]] = []

    async def run(node, argv, user=None, timeout_s=30.0):
        ran.append(argv)
        code, out = outputs.get(argv[0], (0, ""))
        return SimpleNamespace(exit_status=code, stdout=out, stderr="")
    d._run = run
    return d, ran


class FakeHost:
    def __init__(self, *a, **k) -> None:
        self.release = asyncio.Event()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    async def connect(self):
        return None

    async def close(self):
        self.release.set()

    async def run(self, command, timeout_s, check=True):
        if command.startswith("systemctl"):
            return SimpleNamespace(exit_status=0, stdout="active\n", stderr="")
        await asyncio.wait_for(self.release.wait(), timeout=timeout_s)
        return SimpleNamespace(exit_status=0, stdout="", stderr="")


def df(avail: int) -> tuple[int, str]:
    return 0, f"Filesystem 1-blocks Used Available Capacity Mounted on\n/dev/vda1 1 1 {avail} 1% /\n"


def test_the_disk_guard_refuses_before_the_fault(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    d, _ = driver(FakeAdapter(db_bytes=30_000_000_000), {"/usr/bin/df": df(20_000_000_000)})
    with pytest.raises(DriverNotAvailable, match="disk guard: 20.0 GB free .* needs 22.5 GB"):
        asyncio.run(d.preflight(NODE))
    d, _ = driver(FakeAdapter(db_bytes=30_000_000_000), {"/usr/bin/df": df(23_000_000_000)})
    detail = asyncio.run(d.preflight(NODE))
    assert detail["dump_dir"].startswith(f"{BACKUP_DIR}/resilience-backup-") and detail["needed_bytes"] == 22_500_000_000


def test_an_earlier_runs_leftovers_or_an_unwritable_directory_refuse(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    d, _ = driver(FakeAdapter(), {"/usr/bin/ls": (0, "resilience-backup-old\n"), "/usr/bin/df": df(10**12)})
    with pytest.raises(DriverNotAvailable, match="earlier run"):
        asyncio.run(d.preflight(NODE))
    d, _ = driver(FakeAdapter(), {"/usr/bin/test": (1, ""), "/usr/bin/df": df(10**12)})
    with pytest.raises(DriverNotAvailable, match="not a directory postgres can write"):
        asyncio.run(d.preflight(NODE))


def test_the_fault_lands_when_the_dumps_sessions_are_seen_and_reverts_cleanly(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    monkeypatch.setattr(drv, "SESSIONS_POLL_S", 0.01)
    monkeypatch.setattr(drv, "END_WAIT_S", 0.05)      # the fake dump ends when its connection closes
    fake = FakeAdapter(sessions_after=2)
    d, ran = driver(fake, {"/usr/bin/df": df(10**12)})

    async def go():
        pre = await d.preflight(NODE)
        detail = await d.inject(NODE)
        assert detail["sessions_seen"] == 5 and (await d.progress(NODE))["running"] is True
        out = await d.revert(NODE, {"preflight": pre, "inject": detail})
        return pre, out
    pre, out = asyncio.run(go())
    assert out["sessions_ended"] == 5 and out["dump_dir_removed"] is True
    assert ["/usr/bin/rm", "-rf", "--", pre["dump_dir"]] in ran


def test_a_dump_whose_sessions_never_appear_did_not_land(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    monkeypatch.setattr(drv, "SESSIONS_WAIT_S", 0.05)
    monkeypatch.setattr(drv, "SESSIONS_POLL_S", 0.01)
    monkeypatch.setattr(drv, "END_WAIT_S", 0.05)
    d, _ = driver(FakeAdapter(sessions_after=0), {"/usr/bin/df": df(10**12)})

    async def go():
        await d.preflight(NODE)
        await d.inject(NODE)
    with pytest.raises(FaultNotLanded, match="never seen"):
        asyncio.run(go())


def test_the_kill_switch_revert_works_from_the_ledger_alone_and_never_removes_a_foreign_path():
    d, ran = driver(FakeAdapter(), {})
    out = asyncio.run(d.revert(NODE, {"preflight": {"dump_dir": "/etc"}}))
    assert out["dump_dir_removed"] is False and "not directly inside" in out["not_removed"]
    assert not any(a[0] == "/usr/bin/rm" for a in ran)
    out = asyncio.run(d.revert(NODE, {"preflight": {"dump_dir": f"{BACKUP_DIR}/resilience-backup-1"}}))
    assert out["dump_dir_removed"] is True


# --- the behaviour's measures ---------------------------------------------------------------------

def ev(source, kind, t, **data):
    return SimpleNamespace(source=source, kind=kind, t_mono_ns=int(t * 1e9), data=data)


def vac(t, **dead):
    tables = [{"table": f"resilience_tpcc.{n}", "dead": d, "trigger": {"stock": 5_000_000, "district": 600,
                                                                      "customer": 1_700_000, "warehouse": 100}[n],
               "vacuuming": False, "since_vacuum_s": 10, "autovacuum_count": 1, "vacuum_count": 0}
              for n, d in dead.items()]
    return ev("backup", "vacuum_state", t, tables=tables)


class Ctx:
    def __init__(self, events=(), t0=100.0, t1=400.0, facts=None):
        self._events = list(events)
        self.t0_ns, self.t1_ns = int(t0 * 1e9), int(t1 * 1e9)
        self.facts, self.not_measured, self.disclosures, self.emitted = dict(facts or {}), {}, [], []
        self.scenario, self.node = SCENARIO, NODE
        self.adapter = SimpleNamespace(table_vacuum_state=self._state)
        self.states: list[list[dict]] = []

    def events(self):
        return self._events

    def emit(self, kind, **data):
        self.emitted.append((kind, data))

    async def _state(self):
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]


def behaviour(ctx: Ctx, baseline=(0.0, 60.0)) -> fb.LogicalBackupFault:
    b = fb.LogicalBackupFault(ctx)
    b._baseline_ns = [int(baseline[0] * 1e9), int(baseline[1] * 1e9)]
    return b


def test_a_table_past_its_trigger_during_the_dump_is_found_and_the_baseline_peak_kept():
    ctx = Ctx([vac(30, district=1300, stock=100), vac(150, district=40_000, stock=2_000_000)])
    b = behaviour(ctx)
    assert set(b._crossed(ctx.events())) == {"district"}           # stock 2 M < its 5 M trigger
    assert b._baseline_peaks(ctx.events())["district"] == 1300


def row(name, dead, av, trigger):
    return {"table": f"resilience_tpcc.{name}", "dead": dead, "trigger": trigger, "vacuuming": False,
            "since_vacuum_s": 1, "autovacuum_count": av, "vacuum_count": 0}


def test_cleanup_after_the_dump_counts_only_when_vacuumed_and_back_to_its_normal_level(monkeypatch):
    monkeypatch.setattr(fb, "VACUUM_POLL_S", 0.0)
    ctx = Ctx([vac(30, district=1300), vac(150, district=40_000)])
    b = behaviour(ctx)
    b._at_dump_end = [row("district", 40_000, 5, 600)]
    # district normally sits at about 2x its trigger between vacuums: 1,250 is back to normal (peak 1,300)
    ctx.states = [[row("district", 40_000, 5, 600)], [row("district", 1_250, 6, 600)]]
    asyncio.run(b.before_validate())
    assert ctx.facts["cleanup_after_dump"]["cleaned"] is True and b._cleanup() == {"dead_rows_cleaned": True}


def test_cleanup_not_done_in_time_fails(monkeypatch):
    monkeypatch.setattr(fb, "VACUUM_POLL_S", 0.0)
    ctx = Ctx([vac(30, district=1300), vac(150, district=40_000)])
    b = behaviour(ctx)
    b.ctx.scenario = SCENARIO.model_copy(update={"fault": SCENARIO.fault.model_copy(update={
        "logical_backup": SCENARIO.fault.logical_backup.model_copy(update={"cleanup_wait_s": 0.01})})})
    b._at_dump_end = [row("district", 40_000, 5, 600)]
    ctx.states = [[row("district", 30_000, 5, 600)]]           # never vacuumed since the dump
    asyncio.run(b.before_validate())
    assert b._cleanup() == {"dead_rows_cleaned": False}


def test_no_table_past_its_trigger_is_never_a_pass_by_absence():
    ctx = Ctx([vac(150, district=100)])
    b = behaviour(ctx)
    asyncio.run(b.before_validate())
    assert b._cleanup() == {"dead_rows_cleaned": NOT_MEASURED} and "no customer-updated table" in ctx.not_measured["dead_rows_cleaned"]


def test_fault_confirmed_needs_sessions_disk_reads_and_a_table_past_its_trigger():
    ctx = Ctx(facts={"fault_confirmation": {"sessions_seen": 5}})
    b = behaviour(ctx)
    assert b._confirmed(3.0, {"district": {}}) == {"fault_confirmed": True}
    assert b._confirmed(1.5, {"district": {}}) == {"fault_confirmed": False}          # disk reads not up enough
    assert b._confirmed(3.0, {}) == {"fault_confirmed": False}                        # nothing held back
    assert b._confirmed(NOT_MEASURED, {"district": {}}) == {"fault_confirmed": NOT_MEASURED}


def host(t, bi):
    return ev("host_stats", "sample", t, bi=bi)


def test_disk_reads_in_the_dumps_first_minute_against_the_baseline():
    ctx = Ctx([host(10, 1000), host(20, 3000), host(110, 9000), host(150, 11000), host(170, 99999)])
    assert behaviour(ctx)._disk_read_ratio(ctx.events()) == {"disk_read_ratio": 5.0}
    ctx = Ctx([host(110, 9000)])
    assert behaviour(ctx)._disk_read_ratio(ctx.events()) == {"disk_read_ratio": NOT_MEASURED}


def sample(t, **p99):
    return ev(contract.SAMPLE_SOURCE, contract.SAMPLE_KIND, t, **{contract.BY_TYPE: {k: {"p99_ms": v} for k, v in p99.items()}})


def test_each_transaction_type_is_judged_so_a_rare_one_cannot_hide():
    base = {t: 10.0 for t in contract.TPCC_TYPES}
    during = dict(base, **{contract.DELIVERY: 40.0})       # Delivery 4x slower, the others unchanged
    events = [sample(1 + i, **base) for i in range(40)] + [sample(101 + i, **during) for i in range(40)]
    ctx = Ctx(events, t0=100, t1=200)
    assert behaviour(ctx)._type_p99(events) == {"customer_type_p99_ratio_max": 4.0}
    short = [sample(1 + i, **base) for i in range(5)] + [sample(101 + i, **during) for i in range(40)]
    ctx = Ctx(short, t0=100, t1=200)
    assert behaviour(ctx)._type_p99(short) == {"customer_type_p99_ratio_max": NOT_MEASURED}


ALL_TABLES = sorted(contract.TPCC_TABLES.values())


def checks_ctx(**read):
    ctx = Ctx()
    result = {"bytes": 12345, "listing_exit": 0, "tables_with_data": ALL_TABLES, "read_back_exit": 0,
              "read_back_errors": "", "read_back_s": 1.0, **read}

    async def read_back(dump_dir, timeout_s):
        ctx.read_back_called = True
        return result
    ctx.read_back_called = False
    ctx.adapter = SimpleNamespace(backup_read_back=read_back)
    return ctx


def test_a_dump_reads_back_whole_with_every_tpcc_tables_data():
    m = asyncio.run(behaviour(checks_ctx())._dump_checks("/d", True))
    assert m == {"dump_bytes": 12345, "dump_valid": True}


def test_a_dump_with_a_missing_tables_data_or_a_read_error_is_not_valid():
    ctx = checks_ctx(tables_with_data=["resilience_tpcc.stock"])
    assert asyncio.run(behaviour(ctx)._dump_checks("/d", True))["dump_valid"] is False
    assert "resilience_tpcc.order_line" in ctx.facts["dump_read_back"]["tpcc_tables_missing"]
    assert asyncio.run(behaviour(checks_ctx(read_back_exit=1))._dump_checks("/d", True))["dump_valid"] is False
    assert asyncio.run(behaviour(checks_ctx(listing_exit=1))._dump_checks("/d", True))["dump_valid"] is False


def test_a_dump_that_did_not_finish_is_never_valid():
    ctx = checks_ctx()
    assert asyncio.run(behaviour(ctx)._dump_checks("/d", False))["dump_valid"] is False and not ctx.read_back_called
    assert asyncio.run(behaviour(Ctx())._dump_checks(None, False)) == {"dump_valid": NOT_MEASURED}


class HoldCtx(Ctx):
    def __init__(self, progress, cap_s):
        super().__init__()
        self.progress, self.t1 = list(progress), None
        self.ended = 0
        self.scenario = SCENARIO.model_copy(update={"fault": SCENARIO.fault.model_copy(update={"duration": cap_s})})
        self.adapter = SimpleNamespace(end_backup_sessions=self._end, table_vacuum_state=self._state)
        self.states = [[]]

    async def _end(self):
        self.ended += 1
        return 5

    async def fault_progress(self):
        return self.progress.pop(0) if len(self.progress) > 1 else self.progress[0]

    def open_load_window(self):
        pass

    def close_load_window(self):
        from resilience_tests.execution.workload.driver import MeasuredWindow
        return MeasuredWindow(duration_s=1.0, commits=10, tps=10.0, p99_ms=5.0, journal_p99_ms=1.0, errors=0, indeterminate=0)

    def set_t1(self, t1):
        self.t1 = t1

    def milestone(self, text, at_mono_ns=None):
        pass


def test_the_hold_ends_with_the_dump_and_t1_is_when_it_ended(monkeypatch):
    monkeypatch.setattr(fb, "HOLD_POLL_S", 0.0)
    ctx = HoldCtx([{"running": True}, {"running": False, "exit_status": 0, "ended_mono_ns": 123, "duration_s": 9.0}], 60)
    out = asyncio.run(fb.LogicalBackupFault(ctx).hold_and_release())
    assert ctx.t1 == 123 and out["dump_exit_status"] == 0 and out["capped"] is False and ctx.ended == 0
    assert ctx.facts["backup_job"]["duration_s"] == 9.0


def test_at_the_cap_the_dump_is_ended_and_counts_as_capped(monkeypatch):
    monkeypatch.setattr(fb, "HOLD_POLL_S", 0.0)
    ctx = HoldCtx([{"running": True}], 0.01)

    async def progress():          # like a real dump: it runs until its sessions are ended
        return {"running": False, "exit_status": 1, "ended_mono_ns": 7} if ctx.ended else {"running": True}
    ctx.fault_progress = progress
    out = asyncio.run(fb.LogicalBackupFault(ctx).hold_and_release())
    assert out["capped"] is True and ctx.ended == 1 and ctx.facts["backup_job"]["capped"] is True



def test_back_to_normal_is_judged_over_a_whole_60_s_window_as_in_scenario_3():
    """15 Dec 2026: judged second by second, the quiet baseline never held its own bound for 60 s, so
    rto_to_slo_s was not measured. The window is the Framework's 60 s (the sustain period)."""
    from resilience_tests.analysis import rto_decomposer
    from resilience_tests.control.faults.lock_pileup import LockPileupFault
    b = behaviour(Ctx())
    assert b.slo_tps_window_s() == rto_decomposer.SLO_SUSTAIN_S == 60
    assert b.slo_tps_window_s() == LockPileupFault.slo_tps_window_s(b)


def test_the_recovery_watch_is_the_plans_so_a_slow_return_is_timed_not_left_unmeasured():
    """15-16 Dec 2026: every 6b run stopped watching ~127 s after the dump, so rto_to_slo_s was never
    measured. The watch is now the plan's recovery_watch_s (10 min) plus one 60 s window; the phase
    still ends as soon as the service is back to normal. The pass line stays 60 s."""
    ctx = Ctx()
    ctx.phase_timeout_s = lambda phase: 120.0
    b = behaviour(ctx)
    assert SCENARIO.fault.logical_backup.recovery_watch_s == 600
    assert b.phase_extension_s("recovery") == 600 + 60 + fb.RECOVERY_WATCH_SLACK_S - 120
    assert "rto_to_slo_s <= 60" in SCENARIO.accept


def test_the_data_at_the_dumps_start_is_reported_against_the_loaded_size():
    ctx = Ctx(facts={"calibration": {"loaded_bytes": 30.0e9}, "injector_preflight": {"database_bytes": 30.88e9}})
    assert behaviour(ctx)._data_growth() == {"data_growth_at_dump_pct": 2.93}
    ctx = Ctx(facts={"injector_preflight": {"database_bytes": 30.88e9}})
    assert behaviour(ctx)._data_growth() == {"data_growth_at_dump_pct": NOT_MEASURED}
    assert "data_growth_at_dump_pct" in ctx.not_measured


def test_every_backup_scenario_runs_only_near_the_loaded_size():
    catalog = load_catalog().scenarios
    for sid in ("NL-N-I06a", "NL-N-I06b", "NL-N-I06e", "NL-N-I06f"):
        assert catalog[sid].max_data_growth_pct == 5 and "data_growth_at_dump_pct" in catalog[sid].measure, sid
