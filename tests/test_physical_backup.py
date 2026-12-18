"""NL-N-I06a, a full physical backup at peak with WAL archiving (specs/013-nl-n-i06a-physical-backup):
the catalog entry, the profile's physical_backup setup, the archiving settings derived from it (never
from the catalog), the os_ssh driver (disk guards, landing, revert path safety), the adapter's
commands, and the behaviour's measures -- each pass line failing for its own reason, and none passing
by absence of data."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

import resilience_tests.control.faults  # noqa: F401  (registers behaviours)
import resilience_tests.execution.injectors  # noqa: F401  (registers drivers)
from catalog.schema import CATALOG_ROOT, Scenario, load_catalog
from resilience_tests.adapters.postgresql import physical_backup as apb
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults import backup as fb
from resilience_tests.control.faults import physical_backup as fpb
from resilience_tests.control.faults.base import has_fault_behaviour, run_server_settings
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.injectors import physical_backup as drv
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultNotLanded, resolve
from resilience_tests.execution.workload import contract

SCENARIO = load_catalog().scenarios["NL-N-I06a"]
SETUP = {"tool": "/usr/bin/pgbackrest", "stanza": "resilience", "repo_dir": "/data/pgbackrest",
         "restore_dir": "/data/restore", "restore_port": 5436}


def profile_with_setup(**overrides: Any):
    base = load_profile("e2-u22-3")
    data = base.model_dump(by_alias=True)
    data["infra"] = sorted(set(data["infra"]) | {"physical_backup_repo"})
    data["nodes"][0]["physical_backup"] = {**SETUP, **overrides}
    return type(base).model_validate(data)


PROFILE = profile_with_setup()
NODE = PROFILE.nodes[0]
RESTORE_DIR = SETUP["restore_dir"]


# --- the catalog and the profile ----------------------------------------------------------------

def raw() -> dict[str, Any]:
    return yaml.safe_load((CATALOG_ROOT / "NL" / "NL-N-I06a.yaml").read_text())


def test_the_scenario_is_data_and_resolves_to_its_behaviour_and_driver():
    assert SCENARIO.fault.type == "physical_backup" and SCENARIO.fault.physical_backup.process_max == 1
    assert has_fault_behaviour("physical_backup")
    assert isinstance(resolve(SCENARIO.fault, PROFILE), drv.OsSshPhysicalBackupDriver)
    assert "physical_backup" in SCENARIO.requires and "physical_backup_repo" in SCENARIO.needs_infra
    for line in ("fault_confirmed == true", "backup_finished == true", "backup_listed == true",
                 "backup_verified == true", "backup_restorable == true", "oltp_p99_ratio <= 1.2",
                 "archive_failures_new == 0", "pg_wal_ratio_max <= 1.5", "server_restarts == 0",
                 "structural_integrity_errors == 0", "rpo_txn == 0"):
        assert line in SCENARIO.accept


def test_the_catalog_names_no_tool_and_sets_no_archiving_itself():
    """The archiving command names the environment's tool: it must come from the node."""
    text = (CATALOG_ROOT / "NL" / "NL-N-I06a.yaml").read_text().lower()
    assert "pgbackrest" not in text
    assert SCENARIO.server_settings == {}


def test_the_lab_profile_does_not_claim_the_infrastructure_yet():
    """No data disk and no backup tool on the lab yet: the scenario is skipped with a reason."""
    assert "physical_backup_repo" not in load_profile("e2-u22-3").infra


def test_the_backup_needs_its_config_and_a_cap():
    r = raw()
    r["fault"].pop("physical_backup")
    with pytest.raises(ValidationError, match="physical_backup is required"):
        Scenario.model_validate(r)
    r = raw()
    r["fault"]["duration"] = "permanent"
    with pytest.raises(ValidationError, match="capped by fault.duration"):
        Scenario.model_validate(r)
    r = raw()
    r["fault"]["physical_backup"]["process_max"] = 0
    with pytest.raises(ValidationError):
        Scenario.model_validate(r)


def test_the_profile_must_name_the_setup_with_absolute_paths_and_its_own_port():
    base = load_profile("e2-u22-3").model_dump(by_alias=True)
    base["infra"] = sorted(set(base["infra"]) | {"physical_backup_repo"})
    with pytest.raises(ValidationError, match="physical_backup_repo needs"):
        type(PROFILE).model_validate(base)
    with pytest.raises(ValidationError, match="absolute path"):
        profile_with_setup(restore_dir="restore")
    with pytest.raises(ValidationError, match="absolute path"):
        profile_with_setup(repo_dir="/")
    with pytest.raises(ValidationError, match="restore_port must differ"):
        profile_with_setup(restore_port=NODE.db.port)
    with pytest.raises(ValidationError):
        profile_with_setup(stanza="a b; rm")


# --- the archiving settings: from the node, applied like server_settings -----------------------------

def adapter(node=NODE):
    from resilience_tests.adapters.postgresql.adapter import PostgreSQLAdapter
    return PostgreSQLAdapter(node)


def test_the_run_archives_wal_through_the_nodes_tool_and_stanza():
    settings = run_server_settings(SCENARIO, adapter())
    assert settings == {"archive_mode": "on",
                        "archive_command": "/usr/bin/pgbackrest --stanza=resilience archive-push %p"}
    with_config = adapter(profile_with_setup(config="/etc/pgbackrest/r.conf").nodes[0])
    assert "--config=/etc/pgbackrest/r.conf --stanza=resilience" in run_server_settings(SCENARIO, with_config)["archive_command"]


def test_other_scenarios_keep_only_their_catalog_settings():
    i03 = load_catalog().scenarios["NL-N-I03a"]
    assert run_server_settings(i03, SimpleNamespace()) == i03.server_settings


def test_a_setting_in_both_the_catalog_and_the_environment_is_refused():
    clash = SCENARIO.model_copy(update={"server_settings": {"archive_mode": "off"}})
    with pytest.raises(ValueError, match="archive_mode are set both"):
        run_server_settings(clash, adapter())


def test_without_a_setup_the_adapter_refuses_rather_than_guess():
    with pytest.raises(RuntimeError, match="no physical_backup setup"):
        adapter(load_profile("e2-u22-3").nodes[0]).physical_backup_archive_settings()


# --- the adapter's commands -----------------------------------------------------------------------

def test_the_backup_is_full_labelled_and_run_as_the_clusters_os_user():
    cmd = adapter().physical_backup_command("20261216T101010-42", 1)
    for part in ("/usr/bin/pgbackrest", "--stanza=resilience", "--type=full", "--start-fast",
                 "--process-max=1", "--annotation=resilience-run=20261216T101010-42", "backup"):
        assert part in cmd
    assert NODE.os_user in cmd


def listing(*backups, stanza="resilience"):
    return [{"name": stanza, "status": {"message": "ok"}, "backup": list(backups)}]


def bk(label, annotation=None, start=1000, type_="full", error=False, size=10, delta=4):
    out = {"label": label, "type": type_, "error": error, "timestamp": {"start": start, "stop": start + 9},
           "info": {"size": size, "repository": {"delta": delta}}}
    if annotation:
        out["annotation"] = {"resilience-run": annotation}
    return out


def test_the_runs_backup_is_found_by_its_label_never_as_the_newest():
    info = listing(bk("A", "older"), bk("B", "mine"), bk("C", "later"))
    got = apb.find_backup(info, "resilience", "mine", None)
    assert got["found"] and got["label"] == "B" and got["repo_bytes"] == 4 and got["error"] is False
    assert apb.find_backup(info, "resilience", "absent", 0)["found"] is False      # labels kept: no time fallback
    assert apb.find_backup(info, "other", "mine", None)["found"] is False


def test_a_listing_without_labels_matches_only_a_full_backup_started_in_the_run():
    info = listing(bk("A", start=500), bk("B", start=1000, type_="incr"), bk("C", start=1001))
    got = apb.find_backup(info, "resilience", "x", 1000.0)
    assert got["label"] == "C" and "start time" in got["matched_by"]
    assert apb.find_backup(listing(bk("A", start=500)), "resilience", "x", 1000.0)["found"] is False


def test_the_listing_is_read_from_the_tools_json(monkeypatch):
    a = adapter()

    async def remote(command, timeout_s):
        assert "--output=json" in command and command.rstrip().endswith("info")
        return SimpleNamespace(exit_status=0, stdout=json.dumps(listing(bk("B", "mine", error=True))), stderr="")
    monkeypatch.setattr(a, "_remote", remote)
    got = asyncio.run(a.physical_backup_info("mine", None))
    assert got["found"] and got["error"] is True and got["info_exit"] == 0


def test_the_restored_server_is_local_never_archives_and_uses_its_own_port_and_socket(monkeypatch):
    a = adapter()
    ran: list[str] = []

    async def remote(command, timeout_s):
        ran.append(command)
        if "pg_is_in_recovery" in command:
            return SimpleNamespace(exit_status=0, stdout="f\n", stderr="")
        if "to_regclass" in command:
            return SimpleNamespace(exit_status=0, stdout="", stderr="")
        if "count(*)" in command:
            return SimpleNamespace(exit_status=0, stdout="8\n", stderr="")
        return SimpleNamespace(exit_status=0, stdout="", stderr="")
    monkeypatch.setattr(a, "_remote", remote)
    path = f"{RESTORE_DIR}/resilience-restore-1"
    out = asyncio.run(a.physical_restore_check("B", path, ["resilience_tpcc.stock"], ["resilience_tpcc.warehouse"], 600))
    assert out["started"] and out["in_recovery"] is False and out["tables_missing"] == []
    assert out["counts"] == {"resilience_tpcc.warehouse": 8}
    restore = next(c for c in ran if c.rstrip().endswith("restore"))
    for part in ("--set=B", f"--pg1-path={path}", "--type=immediate", "--target-action=promote", "--archive-mode=off"):
        assert part in restore
    start = next(c for c in ran if "pg_ctl" in c and "start" in c)
    for part in ("-p 5436", f"unix_socket_directories={path}", "listen_addresses=localhost", "archive_mode=off",
                 "hot_standby=off"):
        assert part in start
    assert all(str(NODE.db.port) not in c.split("-p ")[-1][:6] for c in ran if "-p " in c and "pg_ctl" in c)


def test_a_failed_restore_never_starts_a_server(monkeypatch):
    a = adapter()
    ran: list[str] = []

    async def remote(command, timeout_s):
        ran.append(command)
        failed = command.rstrip().endswith("restore")
        return SimpleNamespace(exit_status=1 if failed else 0, stdout="", stderr="ERROR: backup set invalid" if failed else "")
    monkeypatch.setattr(a, "_remote", remote)
    out = asyncio.run(a.physical_restore_check("B", f"{RESTORE_DIR}/resilience-restore-1", [], [], 60))
    assert out["restore_exit"] == 1 and out["started"] is False and "invalid" in out["restore_errors"]
    assert not any("pg_ctl" in c for c in ran)


# --- the driver -------------------------------------------------------------------------------------

def test_only_the_runs_own_restore_directory_may_ever_be_removed():
    assert drv.removable(f"{RESTORE_DIR}/resilience-restore-1", RESTORE_DIR) is None
    for bad in ("/etc", f"{RESTORE_DIR}", f"{RESTORE_DIR}/other", f"{RESTORE_DIR}/x/resilience-restore-1",
                f"{RESTORE_DIR}/../resilience-restore-1", "", None):
        assert drv.removable(bad, RESTORE_DIR) is not None, bad
    assert drv.removable(f"{RESTORE_DIR}/resilience-restore-1", None) is not None


class FakeAdapter:
    def __init__(self, sessions_after: int = 0, db_bytes: int = 30_000_000_000) -> None:
        self.calls, self.sessions_after, self.db_bytes, self.ended, self.stopped = 0, sessions_after, db_bytes, 0, []

    async def physical_backup_sessions(self):
        self.calls += 1
        return [{"pid": 1}] * 3 if self.sessions_after and self.calls > self.sessions_after else []

    async def end_physical_backup_sessions(self):
        self.ended += 1
        return 3

    async def database_bytes(self):
        return self.db_bytes

    def physical_backup_command(self, token, process_max, prefix=()):
        return " ".join([*prefix, f"pgbackrest backup {token} {process_max}"])

    async def stop_restore_server(self, path):
        self.stopped.append(path)
        return {"was_running": False, "stopped": True}


def driver(fake_adapter: FakeAdapter, outputs: dict[str, tuple[int, str]]):
    d = drv.OsSshPhysicalBackupDriver(PROFILE, "physical_backup")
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
    return 0, f"Filesystem 1-blocks Used Available Capacity Mounted on\n/dev/vdb1 1 1 {avail} 1% /data\n"


def test_the_disk_guards_refuse_before_the_fault(monkeypatch):
    """30 GB database: the repository needs 1.5 x (0.8 + 1.5) x 30 = 103.5 GB, the restore 45 GB; on
    one filesystem both together, 148.5 GB."""
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    two_fs = {"/usr/bin/stat": (0, "1\n2\n")}
    d, _ = driver(FakeAdapter(), {**two_fs, "/usr/bin/df": df(100_000_000_000)})
    with pytest.raises(DriverNotAvailable, match="100.0 GB free under /data/pgbackrest.*need 103.5 GB"):
        asyncio.run(d.preflight(NODE))
    d, _ = driver(FakeAdapter(), {"/usr/bin/stat": (0, "1\n1\n"), "/usr/bin/df": df(140_000_000_000)})
    with pytest.raises(DriverNotAvailable, match="one filesystem.*need 148.5 GB"):
        asyncio.run(d.preflight(NODE))
    d, _ = driver(FakeAdapter(), {"/usr/bin/stat": (0, "1\n1\n"), "/usr/bin/df": df(150_000_000_000)})
    detail = asyncio.run(d.preflight(NODE))
    assert detail["restore_path"].startswith(f"{RESTORE_DIR}/resilience-restore-")
    assert detail["repo_needed_bytes"] == 103_500_000_000 and detail["restore_needed_bytes"] == 45_000_000_000


def test_an_unreadable_free_space_is_never_taken_as_enough(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    d, _ = driver(FakeAdapter(), {"/usr/bin/df": (1, "")})
    with pytest.raises(DriverNotAvailable, match="could not be read"):
        asyncio.run(d.preflight(NODE))


def test_an_earlier_runs_leftovers_or_an_unwritable_restore_directory_refuse(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    d, _ = driver(FakeAdapter(), {"/usr/bin/ls": (0, "resilience-restore-old\n"), "/usr/bin/df": df(10**13)})
    with pytest.raises(DriverNotAvailable, match="earlier run"):
        asyncio.run(d.preflight(NODE))
    d, _ = driver(FakeAdapter(), {"/usr/bin/test": (1, ""), "/usr/bin/df": df(10**13)})
    with pytest.raises(DriverNotAvailable, match="not a directory postgres can write"):
        asyncio.run(d.preflight(NODE))
    fake = FakeAdapter(sessions_after=-1)
    fake.sessions_after = 0

    async def left():
        return [{"pid": 9}]
    fake.physical_backup_sessions = left
    d, _ = driver(fake, {"/usr/bin/df": df(10**13)})
    with pytest.raises(DriverNotAvailable, match="earlier backup"):
        asyncio.run(d.preflight(NODE))


def test_the_fault_lands_when_the_backups_sessions_are_seen_and_reverts_cleanly(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    monkeypatch.setattr(drv, "SESSIONS_POLL_S", 0.01)
    monkeypatch.setattr(drv, "END_WAIT_S", 0.05)
    fake = FakeAdapter(sessions_after=2)
    d, ran = driver(fake, {"/usr/bin/df": df(10**13)})

    async def go():
        pre = await d.preflight(NODE)
        detail = await d.inject(NODE)
        assert detail["sessions_seen"] == 3 and (await d.progress(NODE))["running"] is True
        assert detail["command"] == f"pgbackrest backup {pre['token']} 1"
        out = await d.revert(NODE, {"preflight": pre, "inject": detail})
        return pre, out
    pre, out = asyncio.run(go())
    assert out["sessions_ended"] == 3 and out["restore_removed"] is True
    assert fake.stopped == [pre["restore_path"]]
    assert ["/usr/bin/rm", "-rf", "--", pre["restore_path"]] in ran


def test_a_backup_whose_sessions_never_appear_did_not_land(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", FakeHost)
    monkeypatch.setattr(drv, "SESSIONS_WAIT_S", 0.05)
    monkeypatch.setattr(drv, "SESSIONS_POLL_S", 0.01)
    monkeypatch.setattr(drv, "END_WAIT_S", 0.05)
    d, _ = driver(FakeAdapter(sessions_after=0), {"/usr/bin/df": df(10**13)})

    async def go():
        await d.preflight(NODE)
        await d.inject(NODE)
    with pytest.raises(FaultNotLanded, match="never seen"):
        asyncio.run(go())


def test_the_kill_switch_revert_works_from_the_ledger_alone_and_never_removes_a_foreign_path():
    fake = FakeAdapter()
    d, ran = driver(fake, {})
    out = asyncio.run(d.revert(NODE, {"preflight": {"restore_path": "/etc"}}))
    assert out["restore_removed"] is False and "not directly inside" in out["not_removed"]
    assert not any(a[0] == "/usr/bin/rm" for a in ran) and fake.stopped == []
    out = asyncio.run(d.revert(NODE, {"preflight": {"restore_path": f"{RESTORE_DIR}/resilience-restore-1"}}))
    assert out["restore_removed"] is True and fake.stopped == [f"{RESTORE_DIR}/resilience-restore-1"]


def test_a_directory_still_listed_after_removal_is_not_removed_and_an_unreadable_one_is_unknown():
    d, _ = driver(FakeAdapter(), {"/usr/bin/ls": (0, "resilience-restore-1\n")})
    out = asyncio.run(d.revert(NODE, {"preflight": {"restore_path": f"{RESTORE_DIR}/resilience-restore-1"}}))
    assert out["restore_removed"] is False
    d, _ = driver(FakeAdapter(), {"/usr/bin/ls": (2, "")})
    out = asyncio.run(d.revert(NODE, {"preflight": {"restore_path": f"{RESTORE_DIR}/resilience-restore-1"}}))
    assert out["restore_removed"] is None


# --- the behaviour's measures ---------------------------------------------------------------------

def ev(source, kind, t, **data):
    return SimpleNamespace(source=source, kind=kind, t_mono_ns=int(t * 1e9), data=data)


def wal(t, archived, wal_bytes=1_000, max_wal=1_000, failed=0):
    return ev("wal_archiving", "wal_state", t, archived_count=archived, failed_count=failed, last_failed_wal=None,
              wal_bytes=wal_bytes, max_wal_bytes=max_wal)


LIVE = {t: 8 for t in fpb.COUNT_TABLES}


class FakeDb:
    """The adapter as the behaviour sees it; every reading can be changed per test."""

    def __init__(self) -> None:
        self.archiver = {"archived_count": 50, "failed_count": 0, "last_failed_wal": None}
        self.started_at = 1000.0
        self.info: dict[str, Any] = {"info_exit": 0, "found": True, "label": "B", "type": "full", "error": False,
                                     "repo_bytes": 4_000}
        self.verify = {"verify_exit": 0, "verify_errors": ""}
        self.restore: dict[str, Any] = {"restore_exit": 0, "started": True, "in_recovery": False,
                                        "tables_missing": [], "counts": dict(LIVE)}
        self.sessions: list[dict] = []
        self.restore_calls: list[tuple] = []

    async def archiver_state(self):
        return dict(self.archiver)

    async def server_started_at(self):
        return self.started_at

    async def physical_backup_info(self, annotation, started):
        return dict(self.info)

    async def physical_backup_verify(self, timeout_s):
        return dict(self.verify)

    async def table_row_counts(self, tables):
        return dict(LIVE)

    async def physical_restore_check(self, label, path, tables, counts, timeout_s):
        self.restore_calls.append((label, path, tuple(tables), tuple(counts)))
        return dict(self.restore)

    async def physical_backup_sessions(self):
        return list(self.sessions)


class Ctx:
    def __init__(self, events=(), t0=100.0, t1=400.0, facts=None):
        self._events = list(events)
        self.t0_ns, self.t1_ns = int(t0 * 1e9), int(t1 * 1e9)
        self.facts, self.not_measured, self.disclosures = dict(facts or {}), {}, []
        self.scenario, self.node = SCENARIO, NODE
        self.adapter = FakeDb()
        self.revert = {"restore_removed": True, "restore_server": {"stopped": True}}

    def events(self):
        return self._events

    async def revert_fault(self):
        return None, dict(self.revert)


def behaviour(ctx: Ctx) -> fpb.PhysicalBackupFault:
    b = fpb.PhysicalBackupFault(ctx)
    b._baseline_ns = [0, int(60 * 1e9)]
    b._archiver_at_start = {"archived_count": 10, "failed_count": 0, "last_failed_wal": None}
    b._server_started_at = 1000.0
    return b


JOB = {"exit_status": 0, "capped": False, "token": "tok", "restore_path": f"{RESTORE_DIR}/resilience-restore-tok",
       "started_wall_s": 5.0, "duration_s": 300.0}


def test_archiving_kept_up_reads_failures_wal_size_and_files_archived_during_the_backup():
    ctx = Ctx([wal(50, 5), wal(110, 12, wal_bytes=900), wal(300, 40, wal_bytes=1_400), wal(500, 45, wal_bytes=2_000)])
    got = asyncio.run(behaviour(ctx)._archiving(ctx.events()))
    assert got == {"archive_failures_new": 0, "archived_during_backup": 28, "pg_wal_ratio_max": 2.0}
    ctx.adapter.archiver["failed_count"] = 3
    assert asyncio.run(behaviour(ctx)._archiving(ctx.events()))["archive_failures_new"] == 3


def test_archiving_not_sampled_is_never_a_pass():
    ctx = Ctx([wal(50, 5)])
    b = behaviour(ctx)
    b._archiver_at_start = None
    got = asyncio.run(b._archiving(ctx.events()))
    assert got == {"archive_failures_new": NOT_MEASURED, "archived_during_backup": NOT_MEASURED,
                   "pg_wal_ratio_max": NOT_MEASURED}
    assert set(ctx.not_measured) == set(got)


def test_fault_confirmed_needs_sessions_disk_reads_and_archiving():
    ctx = Ctx(facts={"fault_confirmation": {"sessions_seen": 3}})
    b = behaviour(ctx)
    assert b._confirmed(2.5, 10) == {"fault_confirmed": True}
    assert b._confirmed(1.5, 10) == {"fault_confirmed": False}
    assert b._confirmed(2.5, 0) == {"fault_confirmed": False}
    assert b._confirmed(2.5, NOT_MEASURED) == {"fault_confirmed": NOT_MEASURED}
    assert behaviour(Ctx())._confirmed(2.5, 10) == {"fault_confirmed": NOT_MEASURED}


def test_the_backup_is_listed_only_when_found_full_and_not_marked_bad():
    ctx = Ctx()
    assert asyncio.run(behaviour(ctx)._listed(JOB)) == {"backup_listed": True, "backup_repo_bytes": 4_000}
    for change in ({"found": False}, {"type": "incr"}, {"error": True}):
        ctx = Ctx()
        ctx.adapter.info.update(change)
        assert asyncio.run(behaviour(ctx)._listed(JOB))["backup_listed"] is False, change
    ctx = Ctx()
    ctx.adapter.info = {"info_exit": 1, "info_error": "stanza missing"}
    assert asyncio.run(behaviour(ctx)._listed(JOB)) == {"backup_listed": NOT_MEASURED}
    assert asyncio.run(behaviour(Ctx())._listed({**JOB, "token": None})) == {"backup_listed": NOT_MEASURED}


def test_verify_runs_only_on_a_finished_backup_and_fails_on_its_exit():
    assert asyncio.run(behaviour(Ctx())._verified(True)) == {"backup_verified": True}
    assert asyncio.run(behaviour(Ctx())._verified(False)) == {"backup_verified": False}
    ctx = Ctx()
    ctx.adapter.verify = {"verify_exit": 1, "verify_errors": "checksum mismatch"}
    assert asyncio.run(behaviour(ctx)._verified(True)) == {"backup_verified": False}


def test_the_restore_must_start_end_recovery_hold_every_table_and_the_live_counts():
    ctx = Ctx(facts={"backup_info": {"label": "B"}})
    assert asyncio.run(behaviour(ctx)._restorable(True, JOB)) == {"backup_restorable": True}
    label, path, tables, counts = ctx.adapter.restore_calls[0]
    assert label == "B" and path == JOB["restore_path"] and set(tables) == set(contract.TPCC_TABLES.values())
    assert set(counts) == set(fpb.COUNT_TABLES)
    for change in ({"restore_exit": 1}, {"started": False}, {"in_recovery": True}, {"in_recovery": None},
                   {"tables_missing": ["resilience_tpcc.stock"]}, {"tables_missing": None},
                   {"counts": {**LIVE, contract.TPCC_DISTRICT: 79}}, {"counts": {**LIVE, contract.TPCC_ITEM: None}}):
        ctx = Ctx(facts={"backup_info": {"label": "B"}})
        ctx.adapter.restore.update(change)
        assert asyncio.run(behaviour(ctx)._restorable(True, JOB)) == {"backup_restorable": False}, change


def test_a_backup_not_listed_is_never_restored_and_never_restorable():
    ctx = Ctx(facts={"backup_info": {"label": "B"}})
    assert asyncio.run(behaviour(ctx)._restorable(False, JOB)) == {"backup_restorable": False}
    assert ctx.adapter.restore_calls == []


def test_a_restart_of_the_server_is_counted_and_an_unread_start_time_is_not_measured():
    ctx = Ctx()
    assert asyncio.run(behaviour(ctx)._restarts()) == {"server_restarts": 0}
    ctx.adapter.started_at = 1500.0
    assert asyncio.run(behaviour(ctx)._restarts()) == {"server_restarts": 1}
    b = behaviour(Ctx())
    b._server_started_at = None
    assert asyncio.run(b._restarts()) == {"server_restarts": NOT_MEASURED}


def test_leftovers_are_read_after_the_revert():
    ctx = Ctx()
    assert asyncio.run(behaviour(ctx)._leftovers()) == {"backup_sessions_left": 0, "restore_removed": True}
    ctx = Ctx()
    ctx.adapter.sessions = [{"pid": 1}]
    ctx.revert = {"restore_removed": False, "restore_server": {"stopped": True}}
    assert asyncio.run(behaviour(ctx)._leftovers()) == {"backup_sessions_left": 1, "restore_removed": False}
    ctx = Ctx()
    ctx.revert = {"restore_removed": True, "restore_server": {"stopped": False}}
    assert asyncio.run(behaviour(ctx)._leftovers())["restore_removed"] == NOT_MEASURED
    ctx = Ctx()
    ctx.revert = {"restore_removed": None, "not_removed": "not directly inside"}
    assert asyncio.run(behaviour(ctx)._leftovers())["restore_removed"] == NOT_MEASURED


def test_the_framework_p99_line_is_the_catalogs_and_disclosed():
    assert "oltp_p99_ratio <= 1.2" in SCENARIO.accept and fpb.FRAMEWORK_P99_IMPACT == 0.20
    ctx = Ctx()
    asyncio.run(behaviour(ctx).after_inject({"process_max": 1}))
    assert any("NL-N-06" in d and "1.2x" in d for d in ctx.disclosures)


class HoldCtx(Ctx):
    def __init__(self, progress, cap_s):
        super().__init__()
        self.progress, self.t1, self.ended = list(progress), None, 0
        self.scenario = SCENARIO.model_copy(update={"fault": SCENARIO.fault.model_copy(update={"duration": cap_s})})
        self.adapter = SimpleNamespace(end_physical_backup_sessions=self._end)

    async def _end(self):
        self.ended += 1
        return 3

    async def fault_progress(self):
        return self.progress.pop(0) if len(self.progress) > 1 else self.progress[0]

    def emit(self, kind, **data):
        pass

    def open_load_window(self):
        pass

    def close_load_window(self):
        from resilience_tests.execution.workload.driver import MeasuredWindow
        return MeasuredWindow(duration_s=1.0, commits=10, tps=10.0, p99_ms=5.0, journal_p99_ms=1.0, errors=0, indeterminate=0)

    def set_t1(self, t1):
        self.t1 = t1

    def milestone(self, text, at_mono_ns=None):
        pass


def test_the_hold_ends_with_the_backup_and_t1_is_when_it_ended(monkeypatch):
    monkeypatch.setattr(fb, "HOLD_POLL_S", 0.0)
    ctx = HoldCtx([{"running": True}, {"running": False, "exit_status": 0, "ended_mono_ns": 123, "duration_s": 9.0}], 60)
    out = asyncio.run(fpb.PhysicalBackupFault(ctx).hold_and_release())
    assert ctx.t1 == 123 and out["backup_exit_status"] == 0 and out["capped"] is False and ctx.ended == 0


def test_at_the_cap_the_backup_is_ended_counts_as_capped_and_never_finished(monkeypatch):
    monkeypatch.setattr(fb, "HOLD_POLL_S", 0.0)
    ctx = HoldCtx([{"running": True}], 0.01)

    async def progress():
        return {"running": False, "exit_status": 0, "ended_mono_ns": 7} if ctx.ended else {"running": True}
    ctx.fault_progress = progress
    b = fpb.PhysicalBackupFault(ctx)
    out = asyncio.run(b.hold_and_release())
    assert out["capped"] is True and ctx.ended == 1
    assert b._job_finished()[0] is False          # even an exit 0 after the cap is not "finished"


def test_the_phases_have_room_for_verify_and_restore_and_back_to_normal_is_a_60_s_window():
    from resilience_tests.analysis import rto_decomposer
    ctx = Ctx()
    ctx.phase_timeout_s = lambda phase: 120.0
    b = behaviour(ctx)
    assert b.phase_extension_s("validate") == fpb.VERIFY_TIMEOUT_S + SCENARIO.fault.physical_backup.restore_timeout_s
    assert b.phase_extension_s("recovery") > 0
    assert b.slo_tps_window_s() == rto_decomposer.SLO_SUSTAIN_S == 60


def test_the_summary_section_appears_only_for_this_fault():
    assert fpb.PhysicalBackupFault.summary_lines({"facts": {"backup_job": {}}}) == []
    lines = fpb.PhysicalBackupFault.summary_lines({"facts": {"backup_job": {"exit_status": 0}, "physical_backup_check": {}},
                                                   "measured": {"backup_repo_bytes": 4_000_000_000},
                                                   "scenario": {"id": "NL-N-I06a"}})
    assert any("NL-N-I06a" in line for line in lines) and any("4.0 GB" in line for line in lines)
