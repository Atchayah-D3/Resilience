"""Pilot for NL-N-I02c (the connection storm): the highest rate of logins the harness host can make
against the leak login at its full limit with the run's own storm processes (adapters/postgresql/
leak_storm.py) -- one per harness CPU but one, each with its own CPU below 80% of a core -- so in
the real run the harness is never the limit. The storm's levels are shares of this rate.

    python -m resilience_tests.control.leak_pilot --env e2-u22-3

Run it once per harness machine, with NO workload running: it measures the harness (how fast its storm
processes can log in), not the database on that day. Measured during a slow day's workload it would set a
weaker storm exactly when the database is weaker. 2c reuses it while everything its rate depends on stays
the same (pilot_identity: harness host, CPUs, CPU model, Python, driver, TLS library, server version,
password method) and checks in every run that its storm logins do not cost the harness clearly less CPU
than the pilot's; the run's processes keep a spare attempt in flight each, so a database that answers
slower under the customers' load is still sent the rate.

Fills the leak login's limit, then measures for --step-s each: 1, 2, ... storm processes with one
attempt in flight each, then all of them with 2, 3, ... each while the cap allows (the free slots
left once the leak is full and the probe is counted, minus 2). Each step records the rate the
processes reached together and each one's own CPU (100% = one core: an event loop cannot use more,
and a host-wide figure hides one full core among several idle ones -- on 9 December the host showed
41% while the one thread doing the work was near full). It closes everything and stores the answer
per node in <driver_host.run_dir>/connection-leak-pilot.json, with the harness host and its CPU
count (2c refuses a pilot from another host or CPU count, and uses the step with as many processes
as it runs itself). It stops early once PILOT_STOP_AFTER steps in a row could not set the storm's
rate (on 10 December all 72 steps of one process ran, 12 minutes, and only the first counted).
Nothing is changed on the target; if this command is interrupted, its sessions (tagged
resilience-leak) are ended by the next run's preflight check or by a fresh start of this command.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

from resilience_tests.adapters.base import adapter_for
from resilience_tests.control.faults.connection_leak import (PILOT_CPU_MAX_PCT, PILOT_CPU_MEASURE, PILOT_FILE,
                                                             PILOT_STOP_AFTER, pilot_identity, pilot_rate,
                                                             pilot_should_stop, pilot_steps, read_json)
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.injectors.connection_leak import (as_int, free_after_leak, harness_cpus, storm_cap,
                                                                 storm_processes)

STEP_S = 10.0
FREE_SLOTS_MIN = 5


async def run_pilot(env: str, step_s: float = STEP_S) -> dict[str, Any]:
    profile = load_profile(env)
    out: dict[str, Any] = {}
    for node in profile.nodes:
        if node.leak is None:
            raise SystemExit(f"{node.name}: the environment names no leak login (node.leak)")
        adapter = adapter_for(profile.database.engine, node)
        left = (await adapter.leak_leftovers()).get("sessions")
        if left:
            await adapter.revert_leak()
        settings = await adapter.observe_leak_settings()
        limit = as_int(settings.get("role_connection_limit"))
        if limit is None or limit < 1:
            raise SystemExit(f"{node.name}: the leak login has no connection limit")
        free = free_after_leak(await adapter.leak_slots(), limit)
        if settings.get("max_connections") and free < 0.5 * int(settings["max_connections"]):
            print(f"{node.name}: only {free} slots free: is a workload running? The pilot should measure a quiet database")
        if free < FREE_SLOTS_MIN:
            raise SystemExit(f"{node.name}: only {free} slots would be free with the leak full (at least "
                             f"{FREE_SLOTS_MIN} needed)")
        cap = storm_cap(free)
        processes = storm_processes(harness_cpus(), cap)
        plan = pilot_steps(processes, cap)
        try:
            steps = await adapter.storm_pilot(limit=limit, steps=plan, step_s=step_s, stop=pilot_should_stop)
        finally:
            await adapter.revert_leak()
        best = pilot_rate(steps)
        out[node.name] = {"steps": steps, "cap": cap, "limit": limit, "storm_processes": processes,
                          "planned_steps": len(plan), "measured_wall": time.time(), "cpu_max_pct": PILOT_CPU_MAX_PCT,
                          "cpu_measure": PILOT_CPU_MEASURE, "stopped_early": len(steps) < len(plan),
                          **pilot_identity(settings, adapter.leak_client_versions()),
                          **({"max_rate_per_s": best["rate_per_s"], "in_flight": best["in_flight"],
                              "processes": best["processes"], "per_process": best["per_process"],
                              "cpu_busy_pct": best["cpu_busy_pct"]} if best else {"max_rate_per_s": None})}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", required=True, help="environment profile name or path")
    ap.add_argument("--step-s", type=float, default=STEP_S, help="seconds per step")
    args = ap.parse_args(argv)
    profile = load_profile(args.env)
    result = asyncio.run(run_pilot(args.env, args.step_s))
    path = Path(profile.driver_host.run_dir) / PILOT_FILE
    data = read_json(path)
    data.update(result)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    for name, r in result.items():
        print(f"{name}: {r['storm_processes']} storm process(es) at most ({r['harness_cpus']} CPUs on "
              f"{r['harness_host']}, {r['cap']} attempts allowed in flight)")
        for s in r["steps"]:
            print(f"{name}: {s['processes']} process(es) x {s['per_process']} in flight -> {s['rate_per_s']} logins/s, "
                  f"busiest process CPU {s['cpu_busy_pct']}% of a core (each: {s['cpu_each_pct']}), wrong refusals "
                  f"{s['wrong']}, slowest {s['max_s']} s")
        if r.get("stopped_early"):
            print(f"{name}: stopped after {len(r['steps'])} of {r['planned_steps']} steps: the last {PILOT_STOP_AFTER} "
                  f"were at or over {PILOT_CPU_MAX_PCT:g}% of a core (or had a wrong refusal), and more in flight only "
                  "costs more")
        print(f"{name}: storm maximum {r.get('max_rate_per_s')} logins/s with {r.get('processes')} process(es) x "
              f"{r.get('per_process')} in flight (stored in {path})")
    return 0 if all(r.get("max_rate_per_s") for r in result.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
