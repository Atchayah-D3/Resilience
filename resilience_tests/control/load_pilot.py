"""Pilot for NL-N-I05a (the bulk load): writes the data file when it is missing, then measures what one
row of the load costs on this target -- WAL bytes and disk bytes (the table and both its indexes) -- and
the WAL rate the loader reaches, with the run's own loader process (adapters/postgresql/load_process.py).

    python -m resilience_tests.control.load_pilot --env e2-u22-3

Run it once per harness machine, with NO workload running: it measures the load itself, not the
database on a busy day. NL-N-I05a uses the WAL per row to size the load (its row cap), the disk per
row for its disk guard, and refuses a pilot measured with anything they depend on different (pilot
version, harness host, server version, the data file's rows and seed).

The data file (about 1 GB, fixed seed) goes to <driver_host.run_dir>/bulk-load/; writing it is refused
when it would leave less than 10 GB free there. The sample load is `--seconds` (60) into a fresh load
table, committed, then the table is dropped. The answer is stored per node in
<driver_host.run_dir>/bulk-load-pilot.json. Exit 1 when the WAL rate is below 5x the baseline's
(`--baseline-wal-mb-s`, recent runs' figure): the harness could not create the storm. Nothing is
changed on the target but the harness's own load schema, which is dropped again; if this command is
interrupted, its sessions (tagged resilience-loader) and the table are removed by the next run's
preflight, this command's next start, or the kill switch.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any

from catalog.schema import load_scenario
from resilience_tests.adapters.base import adapter_for
from resilience_tests.control.faults.bulk_load import PILOT_SECONDS, PILOT_VERSION
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.injectors.bulk_load import PILOT_FILE
from resilience_tests.execution.workload.load_file import data_paths, ensure_file, read_json

SCENARIO = Path(__file__).resolve().parents[2] / "catalog" / "NL" / "NL-N-I05a.yaml"
BASELINE_WAL_MB_S = 7.0          # the customers' WAL rate in recent runs on e2-u22-3 (15 Dec 2026)


async def run_pilot(env: str, seconds: float = PILOT_SECONDS) -> dict[str, Any]:
    profile = load_profile(env)
    plan = load_scenario(SCENARIO).fault.bulk_load
    assert plan is not None
    root = Path(profile.driver_host.run_dir)
    meta, written = ensure_file(root, plan.file_rows)
    if written:
        print(f"data file written: {data_paths(root)[0]} ({meta['rows']:,} rows, {meta['bytes'] / 1024 ** 3:.2f} GB)")
    out: dict[str, Any] = {}
    for node in profile.nodes:
        if getattr(node, "loader", None) is None:
            raise SystemExit(f"{node.name}: the environment names no loader login (node.loader)")
        adapter = adapter_for(profile.database.engine, node)
        figures = await adapter.load_pilot(file_path=str(data_paths(root)[0]), file_rows=plan.file_rows,
                                           seconds=seconds)
        out[node.name] = {**figures, "pilot_version": PILOT_VERSION, "harness_host": socket.gethostname(),
                          "harness_cpus": os.cpu_count(), "file_rows": meta["rows"], "file_seed": meta["seed"],
                          "file_sha256": meta.get("sha256"), "measured_wall": time.time()}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", required=True, help="environment profile name or path")
    ap.add_argument("--seconds", type=float, default=PILOT_SECONDS, help="seconds of sample load")
    ap.add_argument("--baseline-wal-mb-s", type=float, default=BASELINE_WAL_MB_S,
                    help="the customers' WAL rate in MB/s, for the 5x check")
    args = ap.parse_args(argv)
    profile = load_profile(args.env)
    plan = load_scenario(SCENARIO).fault.bulk_load
    assert plan is not None
    result = asyncio.run(run_pilot(args.env, args.seconds))
    path = Path(profile.driver_host.run_dir) / PILOT_FILE
    data = read_json(path)
    data.update(result)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    ok = True
    for name, r in result.items():
        need = plan.wal_rate_ratio_min * args.baseline_wal_mb_s
        print(f"{name}: {r['rows']:,} rows in {r['seconds']} s ({r['rows_per_s']} rows/s), WAL {r['wal_mb_s']} MB/s, "
              f"{r['wal_bytes_per_row']} bytes of WAL and {r['disk_bytes_per_row']} bytes of disk per row, loader CPU "
              f"mean {r['loader_cpu_pct_mean']}% max {r['loader_cpu_pct_max']}% of a core, {r['checkpoints_requested']} "
              f"checkpoint(s) requested (stored in {path})")
        if not r.get("wal_mb_s") or r["wal_mb_s"] < need:
            ok = False
            print(f"{name}: the loader reached {r.get('wal_mb_s')} MB/s of WAL, below {plan.wal_rate_ratio_min:g} x "
                  f"{args.baseline_wal_mb_s:g} MB/s = {need:g} MB/s: the harness cannot create the storm here")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
