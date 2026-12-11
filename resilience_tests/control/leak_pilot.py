"""Pilot for NL-N-I02c (the connection storm): the highest rate of logins one harness process can make
against the leak login at its full limit, with that process's own CPU below 80% of a core -- so in
the real run, where the storm has a process of its own (adapters/postgresql/leak_storm.py), the
harness is never the limit. The storm's levels are shares of this rate.

    python -m resilience_tests.control.leak_pilot --env e2-u22-3

Fills the leak login's limit, then raises the attempts in flight from 1 up to the cap (the free
slots left once the leak is full and the probe is counted, minus 2) for --step-s each, records the
rate reached and this process's own CPU (100% = one core: an event loop cannot use more, and a
host-wide figure hides one full core among several idle ones -- on 9 December the host showed 41%
while the one thread doing the work was near full), closes everything, and stores the answer per
node in
<driver_host.run_dir>/connection-leak-pilot.json, with the harness host and its CPU count (2c
refuses a pilot from another host or CPU count). It stops early once PILOT_STOP_AFTER steps in a row
could not set the storm's rate (on 10 December all 72 steps ran, 12 minutes, and only the first
counted). Nothing is changed on the target; if this command is interrupted, its sessions (tagged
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
                                                             PILOT_STOP_AFTER, harness_identity, pilot_rate,
                                                             pilot_should_stop, read_json)
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.injectors.connection_leak import as_int, free_after_leak, storm_cap

STEP_S = 10.0
FREE_SLOTS_MIN = 5


class ProcessCpu:
    """This process's CPU between two calls, in % of one core (all its threads)."""

    def __init__(self) -> None:
        self._last = (time.process_time(), time.monotonic())

    def __call__(self) -> float:
        cpu, wall = time.process_time(), time.monotonic()
        d_cpu, d_wall = cpu - self._last[0], wall - self._last[1]
        self._last = (cpu, wall)
        return 100.0 * d_cpu / d_wall if d_wall > 0 else 0.0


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
        if free < FREE_SLOTS_MIN:
            raise SystemExit(f"{node.name}: only {free} slots would be free with the leak full (at least "
                             f"{FREE_SLOTS_MIN} needed)")
        cap = storm_cap(free)
        try:
            steps = await adapter.storm_pilot(limit=limit, in_flight=list(range(1, cap + 1)), step_s=step_s,
                                              cpu_busy=ProcessCpu(), stop=pilot_should_stop)
        finally:
            await adapter.revert_leak()
        best = pilot_rate(steps)
        out[node.name] = {"steps": steps, "cap": cap, "limit": limit, "measured_wall": time.time(),
                          "cpu_max_pct": PILOT_CPU_MAX_PCT, "cpu_measure": PILOT_CPU_MEASURE,
                          "stopped_early": len(steps) < cap, **harness_identity(),
                          **({"max_rate_per_s": best["rate_per_s"], "in_flight": best["in_flight"],
                              "cpu_busy_pct": best["cpu_busy_pct"]} if best else {"max_rate_per_s": None})}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", required=True, help="environment profile name or path")
    ap.add_argument("--step-s", type=float, default=STEP_S, help="seconds per in-flight step")
    args = ap.parse_args(argv)
    profile = load_profile(args.env)
    result = asyncio.run(run_pilot(args.env, args.step_s))
    path = Path(profile.driver_host.run_dir) / PILOT_FILE
    data = read_json(path)
    data.update(result)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    for name, r in result.items():
        for s in r["steps"]:
            print(f"{name}: {s['in_flight']} in flight -> {s['rate_per_s']} logins/s, pilot process CPU {s['cpu_busy_pct']}% of a core, "
                  f"wrong refusals {s['wrong']}, slowest {s['max_s']} s")
        if r.get("stopped_early"):
            print(f"{name}: stopped after {len(r['steps'])} of {r['cap']} steps: the last {PILOT_STOP_AFTER} were at or "
                  f"over {PILOT_CPU_MAX_PCT:g}% of a core (or had a wrong refusal), and more in flight only costs more")
        print(f"{name}: storm maximum {r.get('max_rate_per_s')} logins/s on {r['harness_host']} ({r['harness_cpus']} "
              f"CPUs) (stored in {path})")
    return 0 if all(r.get("max_rate_per_s") for r in result.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
