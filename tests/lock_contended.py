"""A lock pile-up on the harness's own contended table, run by the marker workload: the form run
3c (NL-N-I03c) had until 26 Nov 2026, when it moved to TPC-C's stock table and the common
workload (Scenario 3 document v2). The fake engines of the unit tests have no TPC-C, so the tests
that need a pile-up on the contended table -- the marker workload's contended share, a rewrite
on a table the fake can freeze -- build it from here."""

from __future__ import annotations

from typing import Any

import yaml

from catalog.schema import Scenario

CONTENDED_YAML = """\
id: NL-N-I03c
name: Lock pile-up behind a schema change -- rewriting schema change
tier: node_local
category: NL-N
applies_to: [standalone]

environment:
  classes: [E1, E2, E3, E4]
  env_sensitive: false

steady_state:
  tps_min: 150
  p99_latency_ms_max: 300
  duration_s: 120

workload:
  profile: oltp_write_heavy
  concurrency: 64
  transaction_markers: true
  rate_tps: 200
  contended_share: 0.5           # half the transactions also read and update a contended-table row

fault:
  type: lock_pileup
  driver: os_ssh
  target: primary
  duration: 60.0                 # upper bound; the hold ends when the rewrite does
  lock_pileup:
    blocker: none
    ddl: add_column_rewrite
    ddl_lock_timeout_s: 5.0

blast_radius:
  max_nodes_affected: 1
  environments: [lab, staging]

abort_if:
  - replication_lag_s > 300
  - secondary_node_unhealthy

requires:
  - transactional_markers
  - structural_integrity_check
  - contended_table

measure:
  - rpo_txn
  - indeterminate_txn
  - rto_first_write_s
  - rto_to_slo_s
  - corruption_count
  - structural_integrity_errors
  - starts_unattended
  - fault_confirmed
  - oltp_tps_ratio
  - oltp_p99_ratio
  - ddl_lock_timeout_fired
  - ddl_completed
  - queue_freeze_s
  - queue_max_sessions
  - blocker_visible
  - longest_table_wait_s
  - other_tables_tps_lost_pct
  - writer_max_stall_s
  - server_crash_restarts

accept:
  - fault_confirmed == true
  - rpo_txn == 0
  - corruption_count == 0
  - structural_integrity_errors == 0

priority: P2

description: >
  A schema change that rewrites the contended table holds its exclusive lock for the whole rewrite,
  so its lock timeout never fires and the table users wait for the rewrite to finish. Reported as a
  finding: the freeze and its spread to the other work. Internal scenario of category NL-N
  (Framework §10.6).
"""


def contended_raw() -> dict[str, Any]:
    return yaml.safe_load(CONTENDED_YAML)


def contended_scenario() -> Scenario:
    return Scenario.model_validate(contended_raw())
