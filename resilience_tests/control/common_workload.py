"""The common workload's lifecycle for a pytest scenario session (specs/007, attach story): ONE
workload for the whole session, the scenarios one after another against it.

    pytest resilience_tests/test_scenarios.py --env e2-u22-3 --common-workload workloads/oltp-common.yaml \\
        --scenario NL-N-I03a --scenario NL-N-I03b -q -rA

    session start     start the workload once (or, with --attach-workload, use the one running)
                      and wait until it runs past its warm-up
    before a scenario cooldown (not before the first), then wait until the workload is healthy again
                      (alive, running, doing its work) and, once a fault has run on it, back to
                      normal: p99 <= 1.5x and TPS >= 80% of its own reference over the last 60 s
                      (Framework §6.2, execution/workload/recovered.py); every scenario attaches to it
    session end       stop the workload once -- also after a failure or Ctrl-C -- only if this
                      session started it; its end summary goes into the session's index.html

A scenario never starts or stops the workload. A workload that does not recover between scenarios
fails that scenario and skips the rest with the reason -- never a pass.

Calibrated normal (specs/011-calibrated-normal): after the warm-up the session takes the stored
calibration that fits the database state (or, with calibrate_if_needed, makes one); "back to normal"
above is then judged against it -- for the first scenario too, which makes it the session-start
check. Before every scenario the state is compared with the calibration's fingerprint: an expected
misfit (too old, the data grown past its range) is re-calibrated under guards when asked (no
outstanding change in the ledger, the workload healthy), an unexpected one (a setting, the engine,
the machine, the workload's behaviour changed) stops the session with what changed. A dead-row
backlog (a table autovacuum has fallen behind on) can clear by itself: it is waited out for up to
BACKLOG_WAIT_S, looking every BACKLOG_POLL_S; still there, only that scenario is not run and the
next one is checked again after its cooldown. No usable calibration fails the first scenario with
the command to make one.

Reloading the data inside a session (a session this runner started, never one it attached to):
`fresh_load` reloads at the start; `reload_if_grown` reloads instead of re-calibrating when the only
misfit is the data grown past the calibration's size range (a reload brings it back to the loaded
size the calibration started from); `reload_before_each` reloads before every scenario after the
first, so each starts on freshly loaded data like a session of its own. A reload stops the
workload (its end checks run and are kept), starts it again with a fresh load, waits past the
warm-up and checks the calibration fits again; refused with an outstanding change in the ledger.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from resilience_tests.control.profile import EnvProfile, Node
from resilience_tests.execution.workload import calibration as cal
from resilience_tests.execution.workload.attached import AttachedWorkload, find_folder, wait_for_health
from resilience_tests.execution.workload.service import client

# where the session's CommonWorkload is kept for the report plugin (config.stash)
try:
    import pytest
    COMMON_WORKLOAD_KEY: Any = pytest.StashKey()
except ImportError:  # pragma: no cover -- pytest is how scenarios run
    COMMON_WORKLOAD_KEY = None

COOLDOWN_S = 60.0              # between scenarios: the previous fault's after-effects settle
HEALTH_WAIT_S = 600.0          # then at most this long for the workload to be healthy again
START_WAIT_S = 3 * 3600.0      # the workload's start may load the TPC-C data before its warm-up


@dataclass
class CommonWorkload:
    profile: EnvProfile
    node: Node
    config_path: str | None = None          # start a workload with these settings; None: use the running one
    cooldown_s: float = COOLDOWN_S
    health_wait_s: float = HEALTH_WAIT_S
    start_wait_s: float = START_WAIT_S
    say: Any = print
    folder: Path | None = None
    started_here: bool = False
    scenarios_run: int = 0
    unhealthy: str | None = None             # set once the workload did not recover: the rest are skipped
    stopped: dict[str, Any] | None = None
    started_wall: float | None = None
    ended_wall: float | None = None
    problems: list[str] = field(default_factory=list)
    calibrate_if_needed: bool = False
    calibration_minutes: float = 120.0       # NEEDS SIGN-OFF (calibrate.DEFAULT_MINUTES)
    calibration: dict[str, Any] | None = None
    calibrations: list[dict[str, Any]] = field(default_factory=list)   # every one used or made, for index.html
    refusal: str | None = None               # no usable calibration: the first scenario fails with this
    backlog_wait_s: float = cal.BACKLOG_WAIT_S
    backlog_poll_s: float = cal.BACKLOG_POLL_S
    backlog_waits: list[dict[str, Any]] = field(default_factory=list)   # every wait for autovacuum, for index.html
    not_run: list[dict[str, str]] = field(default_factory=list)        # scenarios not run while the session went on
    fresh_load: bool = False                 # reload the data when the session starts the workload
    reload_if_grown: bool = False            # reload instead of re-calibrating when the data grew past the range
    reload_before_each: bool = False         # reload before every scenario after the first
    reloads: list[dict[str, Any]] = field(default_factory=list)        # every reload, with the ended workload's checks
    size_checks: list[dict[str, Any]] = field(default_factory=list)    # scenarios with a starting size (max_data_growth_pct)
    _only_this_scenario: bool = False
    # seams for the unit tests: the current fingerprint, a calibration run, the ledger's outstanding entries
    fingerprint_fn: Any = None
    calibrate_fn: Any = None
    outstanding_fn: Any = None

    def start(self) -> Path:
        """Start the workload (or find the running one) and wait until it runs past its warm-up."""
        self.started_wall = time.time()
        if self.config_path is None:
            self.folder = find_folder(self.profile, self.node)
            self.say(f"using the running common workload {self.folder}")
        else:
            self.folder = client.start(self.profile.name, self.config_path, node=self.node.name,
                                       fresh_load=self.fresh_load)
            self.started_here = True
            self.say(f"common workload started{' with a fresh data load' if self.fresh_load else ''}: {self.folder}; "
                     "waiting until it runs past its warm-up")
        client.wait_until_running(self.folder, self.start_wait_s)
        self.ensure_calibration()
        return self.folder

    # --- calibrated normal ------------------------------------------------------------------------

    def _workload_file(self) -> str:
        if self.config_path:
            return str(self.config_path)
        info = (client.info(self.folder) or {}) if self.folder else {}
        return f"workloads/{info.get('id', 'unknown')}.yaml"

    def _current(self) -> dict[str, Any]:
        if self.fingerprint_fn is not None:
            return self.fingerprint_fn()
        import asyncio

        from resilience_tests.adapters import postgresql  # noqa: F401  (registers the adapter)
        from resilience_tests.adapters.base import adapter_for
        adapter = adapter_for(self.profile.database.engine, self.node)
        used = AttachedWorkload(self.folder, None).used if self.folder else {}
        return asyncio.run(cal.current_fingerprint(adapter, self.node, used, {}))

    def _calibrate(self, why: str) -> dict[str, Any]:
        self.say(f"calibrating the common workload ({why}); about {self.calibration_minutes:g} min")
        if self.calibrate_fn is not None:
            record = self.calibrate_fn(why)
        else:
            import asyncio

            from resilience_tests.control.calibrate import baseline_lengths, calibrate
            record = asyncio.run(calibrate(self.profile, self.node, self.folder, self._workload_file(),
                                           self.calibration_minutes, lengths=baseline_lengths(), say=self.say))
        self._log(record, why)
        return record

    def _log(self, record: dict[str, Any], why: str) -> None:
        normal = record.get("normal") or {}
        self.calibrations.append({
            "id": record.get("id"), "when": time.time(), "why": why, "status": record.get("status"),
            "reasons": list(record.get("reasons") or []),
            "normal": {k: {"high_normal_p99_ms": v.get("high_normal_p99_ms"), "low_normal_tps": v.get("low_normal_tps")}
                       for k, v in sorted(normal.items(), key=lambda kv: float(kv[0]))},
            "previous": (record.get("previous") or {}).get("id"),
            "drift": ((record.get("previous") or {}).get("drift") or {}).get("per_window")})

    def _use(self, record: dict[str, Any], why: str) -> None:
        self.calibration = record
        if not self.calibrations or self.calibrations[-1].get("id") != record.get("id"):
            self._log(record, why)
        self.say(f"judged against the calibration {record['id']} ({why})")

    def _outstanding(self) -> list[Any]:
        if self.outstanding_fn is not None:
            return self.outstanding_fn()
        from resilience_tests.control.killswitch import ledger_for
        return [e for e in ledger_for(self.profile).outstanding() if e.node == self.node.name]

    def ensure_calibration(self) -> None:
        """The usable calibration for this database state, or a new one when asked; otherwise the
        first scenario fails with the command (never a session judged without one)."""
        current = self._current()
        store = cal.CalibrationStore(self.profile.driver_host.run_dir)
        record = store.usable(current)
        if record is not None:
            self._use(record, "stored, fits this database state")
            return
        latest = store.latest_for(current)
        if latest is None:
            why = "none was taken for this database state"
        else:
            f = cal.fit(latest, current)
            if f["backlog"] and not (f["unexpected"] or f["expected"]):
                # it fits apart from a backlog: that is waited out before the first scenario
                self._use(latest, "stored, fits this database state (an autovacuum backlog is waited out first)")
                return
            why = f"{latest['id']} no longer fits: " + "; ".join(f["unexpected"] + f["expected"] + f["backlog"])
        if not self.calibrate_if_needed:
            self.refusal = cal.missing_message(self.profile.name, self._workload_file(), why)
            return
        made = self._calibrate(f"at session start: {why}")
        if made.get("status") in cal.USABLE:
            self._use(made, "made at session start")
        else:
            self.refusal = (f"the calibration made at session start is {made.get('status')} and cannot be used: "
                            + "; ".join(made.get("reasons") or []))

    def _reload(self, why: str) -> list[str]:
        """Stop the workload, start it again with a fresh data load, wait past its warm-up, and check
        the calibration fits again. Only a workload this session started, never with an outstanding
        change in the ledger. The ended workload's end checks are kept (and any problem in them shown):
        the session's evidence never loses a workload. Empty list: reloaded and fitting."""
        if not self.started_here or self.config_path is None or self.folder is None:
            return [f"cannot reload the data ({why}): this session did not start the common workload"]
        outstanding = self._outstanding()
        if outstanding:
            return [f"cannot reload the data ({why}): {len(outstanding)} outstanding change(s) in the ledger"]
        t, old = time.time(), self.folder
        self.say(f"reloading the data ({why}): stopping the common workload {old} (its end checks may take minutes)")
        ended = client.stop(old, by="pytest session (reload)")
        entry: dict[str, Any] = {"why": why, "wall": t, "old_folder": str(old), "ended": _ended(ended)}
        self.reloads.append(entry)
        if ended is None:
            return [f"cannot reload the data ({why}): the workload {old} did not stop within the stop wait"]
        bad = {k: v for k, v in entry["ended"]["end_checks"].items() if v not in (0, None)}
        if bad:
            self.problems.append(f"the common workload {old.name}, ended for a reload, failed end checks: {bad}")
        try:
            self.folder = client.start(self.profile.name, self.config_path, node=self.node.name, fresh_load=True)
            client.wait_until_running(self.folder, self.start_wait_s)
        except Exception as exc:  # noqa: BLE001 -- named; the session stops
            return [f"the reload ({why}) failed to start the workload again: {type(exc).__name__}: {exc}"]
        entry.update(new_folder=str(self.folder), took_s=round(time.time() - t, 1))
        if self.calibration is not None:
            f = cal.fit(self.calibration, self._current())
            entry["fits"] = f["ok"]
            if not f["ok"]:
                return [f"after the reload ({why}) the calibration {self.calibration['id']} still does not fit: "
                        + "; ".join(f["unexpected"] + f["expected"] + f["backlog"])]
        self.say(f"reloaded in {entry['took_s'] / 60:.0f} min; common workload {self.folder}")
        return []

    def _wait_for_autovacuum(self, scenario_id: str, f: dict[str, Any]) -> dict[str, Any]:
        """A backlog before a scenario: look again every backlog_poll_s, up to backlog_wait_s, until
        autovacuum has caught up (or something unexpected shows). Recorded either way."""
        self.say(f"before {scenario_id}: {f['backlog'][0]}; waiting up to {self.backlog_wait_s / 60:g} min "
                 "for autovacuum to catch up")
        first, waited = list(f["backlog"]), 0.0
        for _ in range(max(1, int(self.backlog_wait_s // self.backlog_poll_s))):
            time.sleep(self.backlog_poll_s)
            waited += self.backlog_poll_s
            f = cal.fit(self.calibration or {}, self._current())
            if not f["backlog"] or f["unexpected"]:
                break
        cleared = not f["backlog"]
        self.backlog_waits.append({"scenario": scenario_id, "waited_s": waited, "cleared": cleared,
                                   "backlog": first, "still": list(f["backlog"])})
        self.say(f"autovacuum caught up after about {waited:.0f} s" if cleared
                 else f"autovacuum did not catch up within {waited:.0f} s")
        return f

    def check_calibration(self, scenario_id: str) -> list[str]:
        """Before a scenario: the session's calibration still describes the database state. A
        backlog is waited out (only this scenario is not run if it stays); expected misfits are
        re-calibrated under guards when asked; an unexpected change stops the session."""
        if self.calibration is None:
            return []
        f = cal.fit(self.calibration, self._current())
        if f["ok"]:
            return []
        if f["backlog"] and not f["unexpected"]:
            f = self._wait_for_autovacuum(scenario_id, f)
            if f["ok"]:
                return []
            if f["backlog"] and not f["unexpected"]:
                self._only_this_scenario = True
                return [f"autovacuum did not catch up within {self.backlog_wait_s / 60:g} min before {scenario_id}, "
                        "so it is not run (the session goes on with the next scenario): " + "; ".join(f["backlog"])]
        if f["unexpected"]:
            return ["the database state changed during the session, so the calibration "
                    f"{self.calibration['id']} no longer describes it (not re-calibrated over an unexpected change): "
                    + "; ".join(f["unexpected"] + f["backlog"])]
        why = "; ".join(f["expected"])
        if self.reload_if_grown and cal.only_grew(f):
            # the data grew past the calibration's range: a reload brings it back, the same calibration fits
            return self._reload(f"before {scenario_id}: {why}")
        if not self.calibrate_if_needed:
            return [cal.missing_message(self.profile.name, self._workload_file(), f"before {scenario_id}: {why}")]
        # guards: a clean target and a healthy workload before measuring normal again
        outstanding = self._outstanding()
        if outstanding:
            return [f"cannot re-calibrate before {scenario_id}: {len(outstanding)} outstanding change(s) in the ledger"]
        unhealthy = wait_for_health(AttachedWorkload(self.folder, None, calibration=self.calibration), self.health_wait_s)
        if unhealthy:
            return [f"cannot re-calibrate before {scenario_id}, the workload is not healthy: " + "; ".join(unhealthy)]
        made = self._calibrate(f"before {scenario_id}: {why}")
        if made.get("status") not in cal.USABLE:
            return [f"the re-calibration before {scenario_id} is {made.get('status')} and cannot be used: "
                    + "; ".join(made.get("reasons") or [])]
        self._use(made, f"re-calibrated before {scenario_id}")
        return []

    def _size_rule(self, scenario_id: str, max_pct: float) -> list[str]:
        """A scenario whose lines hold only on data near the loaded size (Scenario.max_data_growth_pct):
        when the data has grown past it, reload it -- only a workload this session started; otherwise
        only this scenario is not run, with the reason. Empty list: go."""
        f = cal.data_growth(self.calibration or {}, self._current().get("database_bytes"), max_pct)
        entry = {"scenario": scenario_id, "max_pct": max_pct, "growth_pct": f["growth_pct"], "reloaded": False}
        self.size_checks.append(entry)
        if f["ok"]:
            return []
        if f["growth_pct"] is None:
            self._only_this_scenario = True
            return [f"{scenario_id} is not run: {f['why']}"]
        if not self.started_here:
            self._only_this_scenario = True
            return [f"{scenario_id} is not run: {f['why']}; this session did not start the workload, so it cannot "
                    "reload the data"]
        entry["reloaded"] = True
        return self._reload(f"before {scenario_id}: {f['why']}")

    def before_scenario(self, scenario_id: str, max_data_growth_pct: float | None = None) -> list[str]:
        """Cooldown (not before the first scenario), then the health check. Empty list: go. With
        `max_data_growth_pct` (the scenario's), the data is reloaded first when it has grown past it."""
        assert self.folder is not None, "start() first"
        if self.scenarios_run and self.cooldown_s:
            self.say(f"cooldown {self.cooldown_s:g} s before {scenario_id}")
            time.sleep(self.cooldown_s)
        self.scenarios_run += 1
        self._only_this_scenario = False
        if self.refusal is not None:
            problems = [self.refusal]
        elif self.reload_before_each and self.scenarios_run > 1 and (reloaded := self._reload(f"before {scenario_id}")):
            problems = reloaded
        else:
            problems = self.check_calibration(scenario_id)
            if not problems and max_data_growth_pct is not None:
                problems = self._size_rule(scenario_id, max_data_growth_pct)
            problems = problems or wait_for_health(
                AttachedWorkload(self.folder, None, calibration=self.calibration), self.health_wait_s)
        if problems and self.refusal is not None:
            self.unhealthy = f"not run before {scenario_id}: {self.refusal}"
        elif problems and self._only_this_scenario:
            self.not_run.append({"scenario": scenario_id, "reason": "; ".join(problems)})
        elif problems:
            self.unhealthy = f"the common workload is not healthy before {scenario_id}: " + "; ".join(problems)
        return problems

    def stop(self) -> None:
        """Stop the workload once, if this session started it, and keep its end summary."""
        self.ended_wall = time.time()
        if self.folder is None or not self.started_here:
            return                                  # a workload this session did not start is left running
        self.say("stopping the common workload (its end checks may take minutes)")
        try:
            self.stopped = client.stop(self.folder, by="pytest session") or {"note": "still stopping"}
        except Exception as exc:  # noqa: BLE001 -- reported; the kill switch can stop it (--stop-workload)
            self.stopped = {"error": f"{type(exc).__name__}: {exc}"}
            self.problems.append(self.stopped["error"])

    def summary(self) -> dict[str, Any]:
        """For the session's index.html: the workload, what it ran, and its own end verdict."""
        info = (client.info(self.folder) or {}) if self.folder else {}
        used = (info.get("settings") or {}).get("workload_used") or {}
        end = self.stopped or {}
        return {
            "folder": str(self.folder) if self.folder else None, "started_here": self.started_here,
            "profile": used.get("profile"), "clerks": used.get("concurrency"), "rate_tps": used.get("rate_tps"),
            "warehouses": (used.get("tpcc") or {}).get("warehouses"),
            "state": end.get("state"), "baseline_valid": end.get("baseline_valid"),
            "end_checks": {k: (end.get("end_checks") or {}).get(k)
                           for k in ("rpo_txn", "phantom", "partial_commits", "tpcc_consistency_violations")},
            "unhealthy": self.unhealthy, "problems": list(self.problems),
            "window_wall": [self.started_wall, self.ended_wall],
            "grafana_link": self._grafana_link(),
            "calibrations": list(self.calibrations),
            "backlog_waits": list(self.backlog_waits), "not_run": list(self.not_run),
            "reloads": list(self.reloads), "size_checks": list(self.size_checks),
        }

    def _grafana_link(self) -> str | None:
        """The whole session on the dashboard: from the workload's start to its stop."""
        obs = self.profile.observability
        if obs is None or self.started_wall is None:
            return None
        from resilience_tests.observability.grafana import GrafanaClient
        return GrafanaClient(obs.grafana_url, token="").dashboard_link(
            obs.grafana_dashboard_uid, self.started_wall - 30, (self.ended_wall or time.time()) + 30,
            {"env": self.profile.name, "node": self.node.name, "db": self.node.db.dbname})


def _ended(summary: dict[str, Any] | None) -> dict[str, Any]:
    """What a workload ended for a reload left as its own verdict (summary.json)."""
    end = summary or {}
    return {"state": end.get("state"), "baseline_valid": end.get("baseline_valid"),
            "end_checks": {k: (end.get("end_checks") or {}).get(k)
                           for k in ("rpo_txn", "phantom", "partial_commits", "tpcc_consistency_violations")}}
