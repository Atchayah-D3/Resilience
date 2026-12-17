"""pytest options for scenario execution (Arch §12: pytest parametrization + JUnit XML)."""

from __future__ import annotations

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    g = parser.getgroup("resilience")
    g.addoption("--env", action="store", help="environment profile name (envs/<name>.yaml)")
    g.addoption("--scenario", action="append", default=[], help="scenario id to run (repeatable); default: all")
    g.addoption("--target-is-disposable", action="store_true",
                help="confirm the target is a scratch instance (required for NL-D, Arch §15)")
    g.addoption("--stop-before-fault", action="store_true",
                help="dry run: execute reset..pre_fault only, never inject, never produce a verdict")
    g.addoption("--reference-class", action="store", default="E2",
                help="reference environment class for env-insensitive scenarios (Arch §14: E2)")
    g.addoption("--tpcc-warehouses", action="store", type=int, default=None,
                help="run the scenarios with the TPC-C workload (this many warehouses; the run loads them "
                     "if needed) in place of their own; disclosed in every report (TPC-C build steps 7, 10)")
    g.addoption("--common-workload", action="store", default=None, metavar="SETTINGS",
                help="start ONE common workload with this settings file (e.g. workloads/oltp-common.yaml) for the "
                     "whole session, attach every scenario to it, stop it once at the end (specs/007)")
    g.addoption("--attach-workload", action="store_true",
                help="attach every scenario to the common workload already running on the target, and leave it "
                     "running at the end; refused when none runs or it is not the one a scenario needs")
    g.addoption("--cooldown", action="store", type=float, default=60.0,
                help="with a common workload: seconds between two scenarios (default 60)")
    g.addoption("--workload-health-wait", action="store", type=float, default=600.0,
                help="with a common workload: seconds to wait for it to be healthy before each scenario (default 600)")
    g.addoption("--calibrate-if-needed", action="store_true",
                help="with a common workload: calibrate normal at the session's start when no stored calibration "
                     "fits, and again (under guards) when it stops fitting for an expected reason -- too old, the "
                     "data grown past its range; without it such a session refuses with the command "
                     "(specs/011-calibrated-normal)")
    g.addoption("--fresh-load", action="store_true",
                help="with --common-workload: reload the TPC-C data when the session starts the workload, so the "
                     "session starts like the calibration did (default: only when the data must be reloaded)")
    g.addoption("--reload-if-grown", action="store_true",
                help="with --common-workload: when the data has grown past the calibration's size range, reload it "
                     "(about 30 min) instead of re-calibrating; the same calibration then fits again")
    g.addoption("--repeat", action="store", type=int, default=1,
                help="run the selected scenarios this many times in a row, in the order given (rounds: A, B, A, B, "
                     "...); with a common workload all on the same one -- e.g. to see whether a result repeats, or "
                     "how it changes as the data grows (default 1)")
    g.addoption("--allow-data-growth", action="store_true",
                help="run scenarios with a starting size (max_data_growth_pct) on grown data on purpose: no reload "
                     "for it and no refusal; each run records the growth and says in its report that its lines were "
                     "set on data near the loaded size (for a study of how results change as the data grows)")
    g.addoption("--reload-before-each-scenario", action="store_true",
                help="with --common-workload: reload the data before every scenario after the first, so each "
                     "starts on freshly loaded data (about 30 min each); one session, one report")
    g.addoption("--calibration-minutes", action="store", type=float, default=120.0,
                help="with --calibrate-if-needed: the measured span of a calibration (default 120; NEEDS SIGN-OFF)")
    g.addoption("--tpcc-fresh-load", action="store_true",
                help="TPC-C runs load the data again before the baseline even when it is fine (default: only "
                     "when missing, of another size, grown or changed); disclosed in the report")
