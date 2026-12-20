"""NL-N-I05a through the real orchestrator: all nine phases, the real bulk-load driver and behaviour,
the real workload, probes and activity sampler, against a fake engine whose WAL, checkpoints, log lines
and load table are scripted.

Shortened: max_wal_size 1 MB (so the 3 MB WAL target is reached in about 2 s at 1.5 MB/s, with a
checkpoint forced every 1 MB / 1.9 of WAL), checkpoint_timeout 2 s, a 6 s baseline, samples every
0.1-0.2 s. The scenario is catalogued on the TPC-C workload; the fake engine has none, so here it runs on
the marker workload with the catalog's own rules -- less those only TPC-C produces (its gates, and the
per-type response times, covered in tests/test_bulk_load.py).
"""

from __future__ import annotations

import asyncio
import json
import socket
import time
from pathlib import Path
from typing import Any

import pytest

from resilience_tests.adapters.base import Capability, IntegrityResult, register_adapter
from resilience_tests.adapters.postgresql.bulk_load import checkpoint_log_entry
from resilience_tests.control import killswitch
from resilience_tests.control import orchestrator as orch
from resilience_tests.control.faults import bulk_load as behaviour_mod
from resilience_tests.control.killswitch import ledger_for
from resilience_tests.control.matrix import RunPlanItem
from resilience_tests.control.orchestrator import RunOptions, TestOrchestrator
from resilience_tests.control.profile import DbEndpoint
from resilience_tests.execution.injectors import bulk_load as driver_mod
from resilience_tests.execution.injectors.bulk_load import PILOT_FILE, OsSshBulkLoadDriver
from resilience_tests.execution.workload import load_file as lf
from tests.test_lock_pileup_run import ActiveService
from tests.test_orchestrator import OutageAdapter, outcomes, scenario, why
from tests.test_orchestrator import env  # noqa: F401  (env is a fixture)

BASELINE_S = 6
MAX_WAL = 1_000_000
FILE_ROWS = 1000
GB = 1024 ** 3
TPCC_ONLY = {"partial_commits == 0", "tpcc_consistency_violations == 0", "aborted_markers_present == 0",
             "load_response_time_ok == true"}
LINE = "2026-12-16 11:25:14.133 IST [1] LOG:  "
ROUND_S = 2.0                     # 5b: a reload round of the fake target


class Load:
    """The scripted target: its WAL position over time, the load, the checkpoints and the table."""

    @classmethod
    def reset(cls) -> None:
        cls.settings = {"loader_login": "loader_role", "max_wal_size": "1MB", "checkpoint_timeout": "2s",
                        "checkpoint_completion_target": "0.9", "log_checkpoints": "on", "server_version": "17.11.1.0",
                        "max_wal_size_bytes": str(MAX_WAL), "checkpoint_timeout_s": "2", "role_exists": "true",
                        "role_can_login": "true", "role_superuser": "false", "role_config": None}
        cls.t_ref = time.monotonic_ns()
        cls.base_rate, cls.load_rate = 50_000.0, 1_500_000.0      # WAL bytes/s: 30x in the load
        cls.rows_per_s, cls.missing, cls.cpu = 20_000.0, 0, 6.0
        cls.started_ns = cls.ended_ns = None
        cls.lsn_start = 0
        cls.running, cls.table, cls.phase = False, False, None
        cls.requested = 0                                           # the checkpointer's counter
        cls.checkpoint_total_s, cls.completes = 0.3, True
        cls.wal_dir_base, cls.wal_dir_extra = 300_000, 0
        cls.calls: list[str] = []
        cls.login_ok, cls.avail = True, 44 * GB
        cls.mode, cls.kind, cls.short_rows = "import", None, 0      # 5b: reload rounds, the table kind
        cls.round_s, cls.fail_round = ROUND_S, None

    @classmethod
    def lsn(cls) -> int:
        now = time.monotonic_ns()
        base = cls.base_rate * (now - cls.t_ref) / 1e9
        if cls.started_ns is None:
            return int(base)
        end = cls.ended_ns or now
        return int(base + cls.load_rate * max(0, end - cls.started_ns) / 1e9)

    @classmethod
    def rounds(cls) -> list[dict[str, Any]]:
        """5b: a round committed every ROUND_S seconds of the load (the first `short_rows` short); the one in
        progress at the end cancelled."""
        if cls.started_ns is None or cls.mode != "reload":
            return []
        end = cls.ended_ns or time.monotonic_ns()
        done = int((end - cls.started_ns) / 1e9 / cls.round_s)
        out = []
        for i in range(done):
            rows = FILE_ROWS - (cls.short_rows if i == 0 else 0)
            out.append({"round": i + 1, "outcome": "committed", "truncate_s": 0.01, "rows_sent": rows, "rows_copied": rows,
                        "started_mono_ns": cls.started_ns + int(i * cls.round_s * 1e9),
                        "committed_mono_ns": cls.started_ns + int((i + 1) * cls.round_s * 1e9)})
            if cls.fail_round == i + 1:
                out[-1].update(outcome="failed", rows_copied=None, committed_mono_ns=None,
                               error="could not extend file: No space left on device")
                return out
        if cls.ended_ns:
            out.append({"round": done + 1, "outcome": "cancelled", "truncate_s": 0.01, "rows_sent": 10,
                        "rows_copied": None, "started_mono_ns": cls.started_ns + int(done * cls.round_s * 1e9),
                        "committed_mono_ns": None})
        return out

    @classmethod
    def rows_sent(cls) -> int:
        if cls.mode == "reload":
            return sum(int(r["rows_sent"]) for r in cls.rounds())
        if cls.started_ns is None:
            return 0
        return int(cls.rows_per_s * ((cls.ended_ns or time.monotonic_ns()) - cls.started_ns) / 1e9)


class LoadEngine(OutageAdapter):
    engine = "orch-load-fake"
    capabilities = OutageAdapter.capabilities | {Capability.BULK_LOAD}

    def crash_restart_log_patterns(self) -> tuple[str, ...]:
        return (r"server process \(PID \d+\) was terminated by signal", r"all server processes terminated")

    def checkpoint_log_entry(self, line: str) -> dict[str, Any] | None:
        return checkpoint_log_entry(line)

    async def activity_snapshot(self) -> dict[str, Any]:
        return {"wal_lsn_bytes": Load.lsn(), "checkpoints": {"requested": Load.requested, "timed": 0},
                "dead_tuples": 100, "longest_transaction_s": 0.0}

    async def integrity_check(self, timeout_s: float) -> IntegrityResult:
        return IntegrityResult(structural_errors=0, checksum_failures=0,
                               detail={"databases": [self.node.db.dbname], "excluded_relations": []})

    async def observe_load_settings(self) -> dict[str, Any]:
        return dict(Load.settings)

    async def prepare_load_table(self, kind: str = "import") -> dict[str, Any]:
        Load.calls.append("prepare")
        Load.table, Load.kind = True, kind
        return {"table": "resilience_load.order_import"}

    async def start_load(self, *, file_path, file_rows, row_cap, passes_max, batch_rows=None, mode="import",
                         table=None) -> dict[str, Any]:
        Load.calls.append("start")
        Load.batch_rows, Load.mode = batch_rows, mode
        Load.lsn_start = Load.lsn()
        Load.started_ns, Load.running, Load.phase = time.monotonic_ns(), True, "streaming"
        Load.checkpoints_start = {"requested": Load.requested}
        return {"supported": True, "t0_mono_ns": Load.started_ns, "login": "loader_role",
                "application_name": "resilience-loader", "row_cap": row_cap, "loader_pid": 1, "backend_pid": 2}

    async def load_progress(self) -> dict[str, Any]:
        return {"t_mono_ns": time.monotonic_ns(), "wal_bytes": Load.lsn() - Load.lsn_start, "rows_sent": Load.rows_sent(),
                "passes": 1, "phase": Load.phase, "ended_by": None, "tuples_processed": Load.rows_sent()}

    async def finish_load(self, *, ended_by: str, timeout_s: float) -> dict[str, Any]:
        Load.calls.append(f"finish:{ended_by}")
        if Load.running:
            Load.ended_ns, Load.running, Load.phase = time.monotonic_ns(), False, "committed"
        commits = [r["committed_mono_ns"] for r in Load.rounds() if r["outcome"] == "committed"]
        return {"committed": True, "rows_copied": Load.rows_sent(), "rows_sent": Load.rows_sent(),
                "committed_mono_ns": commits[-1] if commits else Load.ended_ns, "ended_by": ended_by, "error": None}

    async def load_state(self) -> dict[str, Any]:
        if Load.started_ns is None:
            return {"started": False}
        return {"started": True, "phase": Load.phase, "rows_sent": Load.rows_sent(), "rows_copied": Load.rows_sent(),
                "passes": 1, "row_cap": 10 ** 6, "wal_lsn_start": Load.lsn_start,
                "wal_lsn_end": Load.lsn() if Load.ended_ns else None, "checkpoints_start": Load.checkpoints_start,
                "checkpoints_end": {"requested": Load.requested} if Load.ended_ns else None,
                "cpu_pct_mean": Load.cpu, "cpu_pct_max": Load.cpu, "load": [{"cpu_pct": Load.cpu}],
                "mode": Load.mode, "rounds": Load.rounds()}

    async def wal_directory_bytes(self) -> int:
        return Load.wal_dir_base + (Load.wal_dir_extra if Load.started_ns else 0)

    async def data_filesystem_space(self) -> dict[str, Any]:
        return {"size_bytes": 97 * GB, "used_bytes": 53 * GB, "avail_bytes": Load.avail, "wal_same_filesystem": True}

    async def loader_login_check(self) -> dict[str, Any]:
        Load.calls.append("login_check")
        if Load.login_ok:
            return {"ok": True, "login": "loader_role", "user": "loader_role", "seconds": 0.01}
        return {"ok": False, "login": "loader_role", "error": "no pg_hba.conf entry for host, user loader_role"}

    async def load_table_rows(self, kind: str = "import") -> int:
        if kind == "staging":
            last = [r for r in Load.rounds() if r["outcome"] == "committed"][-1:]
            return (int(last[0]["rows_copied"]) if last else 0) - Load.missing
        return Load.rows_sent() - Load.missing

    async def load_table_relations(self, kind: str = "import") -> dict[str, Any]:
        return {"table": "resilience_load.order_import" if Load.table else None,
                "indexes": ["resilience_load.order_import_item_id", "resilience_load.order_import_pkey"], "bytes": 1}

    async def revert_load(self) -> dict[str, Any]:
        Load.calls.append("revert")
        Load.running, Load.table = False, False
        return {"schema_dropped": True, "sessions_remaining": 0}

    async def load_leftovers(self) -> dict[str, Any]:
        return {"sessions": 0, "table": Load.table}


class CheckpointTail:
    """The engine's log: a checkpoint forced by WAL each time the load wrote MAX_WAL / 1.9 more, completed
    Load.checkpoint_total_s later (or never)."""

    def __init__(self, node, stream) -> None:
        self.stream = stream
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self.stream.emit("log_tailer", "log_line", line=LINE + "database system is ready to accept connections")
        self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        forced = 0
        while True:
            if Load.started_ns is not None:
                due = int((Load.lsn() - Load.lsn_start) / (MAX_WAL / 1.9))
                if forced < due and (Load.running or Load.ended_ns):
                    forced += 1
                    Load.requested += 1
                    self.stream.emit("log_tailer", "log_line", line=LINE + "checkpoint starting: wal")
                    if Load.completes:
                        asyncio.get_running_loop().call_later(min(Load.checkpoint_total_s, 0.3), self._done)
            await asyncio.sleep(0.05)

    def _done(self) -> None:
        t = Load.checkpoint_total_s
        self.stream.emit("log_tailer", "log_line",
                         line=LINE + f"checkpoint complete: wrote 9 buffers (0.1%); 0 WAL file(s) added, 0 removed, 0 "
                                     f"recycled; write={t:.3f} s, sync=0.001 s, total={t:.3f} s; sync files=3")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


@pytest.fixture
def load_env(env, monkeypatch, tmp_path):
    Load.reset()
    register_adapter(LoadEngine)
    node = env.nodes[0].model_copy(update={"loader": DbEndpoint(host="127.0.0.1", port=5432, dbname="x", user="loader_role")})
    profile = env.model_copy(update={"database": env.database.model_copy(update={"engine": "orch-load-fake"}),
                                     "infra": ["loader_login"], "nodes": [node]})
    root = tmp_path
    meta = lf.generate(root, FILE_ROWS, free_min_bytes=0)
    identity = {"pilot_version": behaviour_mod.PILOT_VERSION, "harness_host": socket.gethostname(),
                "server_version": "17.11.1.0", "file_rows": FILE_ROWS, "file_seed": meta["seed"]}
    (root / PILOT_FILE).write_text(json.dumps({node.name: {
        "wal_bytes_per_row": 100.0, "disk_bytes_per_row": 200.0, **identity,
        "staging": {"wal_bytes_per_row": 80.0, "disk_bytes_per_row": 150.0, **identity}}}))
    monkeypatch.setattr(driver_mod, "RemoteHost", ActiveService)
    monkeypatch.setattr(orch, "LogTailer", CheckpointTail)
    for name, value in (("PROGRESS_INTERVAL_S", 0.1), ("WAL_DIR_INTERVAL_S", 0.2), ("CHECKPOINT_WAIT_EXTRA_S", 1.0),
                        ("CHECKPOINT_POLL_S", 0.2), ("FINISH_TIMEOUT_S", 10.0), ("RELOAD_RECOVERY_WATCH_S", 5.0)):
        monkeypatch.setattr(behaviour_mod, name, value)
    monkeypatch.setattr(orch, "resolve", lambda fault, prof: OsSshBulkLoadDriver(prof, fault.type))
    monkeypatch.setattr(killswitch, "resolve_by_name",
                        lambda section, driver, prof, fault_type="": OsSshBulkLoadDriver(prof, fault_type))
    return profile


def short(sid: str = "NL-N-I05a", **plan: Any) -> Any:
    sc = scenario(sid)
    marker = scenario("NL-C-01").workload.model_copy(update={"latency_from": "intended_start"})
    load = sc.fault.bulk_load.model_copy(update={"file_rows": FILE_ROWS, "disk_reserve_gb": 0.0, **plan})
    return sc.model_copy(update={
        "workload": marker, "accept": [a for a in sc.accept if a not in TPCC_ONLY],
        "requires": [r for r in sc.requires if r != "tpcc_workload"],
        "fault": sc.fault.model_copy(update={"duration": 10.0, "bulk_load": load}),
        "steady_state": sc.steady_state.model_copy(update={"duration_s": BASELINE_S, "warmup_s": 0.0})})


def run(profile, sc) -> dict[str, Any]:
    item = RunPlanItem(scenario=sc, env_class=profile.env_class, role="standalone", node=profile.nodes[0])
    return asyncio.run(TestOrchestrator(item, profile, RunOptions()).run())


def failed(results) -> set[str]:
    return {p for p, o in outcomes(results).items() if o != "pass"}


def test_a_load_that_forces_checkpoints_and_leaves_nothing_passes(load_env):
    results = run(load_env, short())
    assert results["status"] == "passed", why(results)
    m, facts = results["measured"], results["facts"]
    assert m["fault_confirmed"] is True and m["forced_checkpoints_logged"] >= 3 and m["forced_checkpoints_counter"] >= 3
    assert m["load_wal_rate_ratio"] >= 5.0 and m["load_rows_difference"] == 0 and m["load_table_checked"] is True
    assert facts["hold"]["ended_by"] == "wal_target" and Load.calls[:4] == ["login_check", "prepare", "start", "finish:wal_target"]
    assert "revert" in Load.calls and m["load_table_left"] is False
    assert len(facts["load_cycles"]) == m["forced_checkpoints_logged"]
    assert any("ONE COPY" in d for d in results["disclosures"])
    assert not [e for e in ledger_for(load_env).outstanding() if e.run_id == results["run_id"]]
    assert "bulk load (NL-N-I05a)" in (Path(load_env.driver_host.run_dir) / results["run_id"] / "summary.txt").read_text()


def test_a_load_whose_wal_rate_stays_low_fails_its_rule(load_env):
    Load.load_rate = 150_000.0          # 3x the baseline: the WAL target is not reached in the 10 s cap
    results = run(load_env, short())
    assert results["status"] == "failed", why(results)
    assert "load_wal_rate_ok == true" in failed(results)
    assert results["facts"]["hold"]["ended_by"] == "time_cap"


def test_a_short_storm_with_a_busy_loader_is_invalid_with_its_measures_kept(load_env):
    Load.load_rate, Load.cpu = 150_000.0, 92.0
    results = run(load_env, short())
    assert results["status"] == "aborted" and "the storm fell short" in (results.get("error") or ""), why(results)
    assert results["measured"]["load_wal_rate_ratio"] < 5.0
    assert "revert" in Load.calls


def test_a_checkpoint_that_never_completes_fails_the_run(load_env):
    Load.completes = False
    results = run(load_env, short())
    assert "checkpoints_incomplete == 0" in failed(results), why(results)


def test_a_checkpoint_longer_than_checkpoint_timeout_fails_the_run(load_env):
    Load.checkpoint_total_s = 2.5       # checkpoint_timeout is 2 s here
    results = run(load_env, short())
    assert failed(results) == {"checkpoint_over_timeout == 0"}, why(results)


def test_a_wal_directory_past_one_and_a_half_times_max_wal_size_fails_the_run(load_env):
    Load.wal_dir_extra = 1_400_000      # 1.7 MB of 1 MB
    results = run(load_env, short())
    assert failed(results) == {"wal_dir_peak_ratio <= 1.5"}, why(results)


def test_a_row_missing_from_the_table_fails_the_run(load_env):
    Load.missing = 1
    results = run(load_env, short())
    assert failed(results) == {"load_rows_difference == 0"}, why(results)


def test_too_few_forced_checkpoints_fail_the_fault(load_env):
    results = run(load_env, short(forced_checkpoints_min=50))
    assert {"fault_confirmed == true", "forced_checkpoints_ok == true"} <= failed(results), why(results)


def test_a_superuser_loader_login_is_invalid_at_init_and_nothing_is_applied(load_env):
    Load.settings["role_superuser"] = "true"
    results = run(load_env, short())
    assert results["status"] == "aborted" and "is a superuser" in (results.get("error") or ""), why(results)
    assert "start" not in Load.calls


def test_a_run_without_a_pilot_is_invalid_before_the_load(load_env):
    (Path(load_env.driver_host.run_dir) / PILOT_FILE).unlink()
    results = run(load_env, short())
    assert results["status"] == "aborted" and "no bulk-load pilot" in (results.get("error") or ""), why(results)
    assert "start" not in Load.calls


def test_the_kill_switch_ends_a_load_left_by_a_crashed_run(load_env):
    ledger = ledger_for(load_env)
    entry = ledger.intent(run_id="crashed-1", env_profile=load_env.name, fault_type="bulk_load", driver="os_ssh",
                          node=load_env.nodes[0].name, detail={"section": "os_ssh"})
    ledger.transition(entry, "applied", inject={"action": "bulk_load"})
    Load.table = True
    results = asyncio.run(killswitch.revert_outstanding(load_env, ledger, run_id="crashed-1"))
    assert [o for _, o in results] == ["reverted"] and "revert" in Load.calls and Load.table is False


def test_the_control_run_loads_in_batches_and_is_judged_by_5as_rules(load_env):
    results = run(load_env, short("NL-N-I05c"))
    assert results["status"] == "passed", why(results)
    assert Load.batch_rows == 100_000
    assert any("in COPYs of 100,000 rows, each committed" in d for d in results["disclosures"])
    assert not any("within ONE COPY" in d for d in results["disclosures"])


def init_aborted(results) -> bool:
    return any(p["phase"] == "init" and p["outcome"] not in ("ok", "running") for p in results["phases"])


def test_a_loader_login_that_cannot_log_in_is_refused_in_init_before_the_baseline(load_env):
    Load.login_ok = False
    results = run(load_env, short())
    assert results["status"] == "aborted" and "could not log in" in (results.get("error") or ""), why(results)
    assert init_aborted(results) and "start" not in Load.calls


def test_a_load_that_would_not_fit_is_refused_in_init_before_the_baseline(load_env):
    Load.avail = 1_000_000              # 1 MB free: the short run's 9 MB worst case cannot fit
    results = run(load_env, short())
    assert results["status"] == "aborted" and "disk guard at init" in (results.get("error") or ""), why(results)
    assert init_aborted(results) and "start" not in Load.calls


def test_a_reload_of_the_staging_table_round_after_round_passes(load_env):
    results = run(load_env, short("NL-N-I05b", round_finish_cap_s=1.0))
    assert results["status"] == "passed", why(results)
    m, facts = results["measured"], results["facts"]
    assert Load.mode == "reload" and Load.kind == "staging" and facts["hold"]["ended_by"] == "time_cap"
    assert m["load_rounds"] >= 2 and m["load_rounds_failed"] == 0 and m["load_rounds_short"] == 0
    assert m["load_rounds_cancelled"] == 1 and m["load_rows_difference"] == 0
    assert m["load_wal_rate_sustained_ok"] is True and m["load_table_checked"] is True
    assert len(facts["load_rounds"]) == m["load_rounds"] + 1
    assert any("round after round" in d for d in results["disclosures"])
    assert not any("within ONE COPY" in d for d in results["disclosures"])
    summary = (Path(load_env.driver_host.run_dir) / results["run_id"] / "summary.txt").read_text()
    assert "bulk load (NL-N-I05b)" in summary and "reload:" in summary
    assert "revert" in Load.calls and m["load_table_left"] is False


def test_a_reload_round_one_row_short_fails_the_run(load_env):
    Load.short_rows = 1
    results = run(load_env, short("NL-N-I05b", round_finish_cap_s=1.0))
    m = results["measured"]
    assert results["status"] == "failed" and m["load_rounds_short"] == 1 and m["load_rows_difference"] == 0
    assert "load_rounds_short == 0" in failed(results), why(results)
    assert not failed(results) & {"fault_confirmed == true", "load_rounds_failed == 0", "load_rows_difference == 0"}


def test_a_failed_reload_round_fails_the_fault_and_the_run(load_env):
    Load.fail_round = 2
    results = run(load_env, short("NL-N-I05b", round_finish_cap_s=1.0))
    m = results["measured"]
    assert results["status"] != "passed" and m["load_rounds_failed"] == 1 and m["fault_confirmed"] is False
    assert {"fault_confirmed == true", "load_rounds_failed == 0"} <= failed(results), why(results)


def test_a_reload_with_one_round_only_is_not_confirmed(load_env):
    Load.round_s = 6.0                       # one round in the 10 s of the short run
    results = run(load_env, short("NL-N-I05b", round_finish_cap_s=1.0))
    m = results["measured"]
    assert m["load_rounds"] == 1 and m["fault_confirmed"] is False
    assert "fault_confirmed == true" in failed(results) or results["status"] == "invalid", why(results)
