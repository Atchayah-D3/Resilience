"""Scenario catalog schema (Pydantic v2) and the six mechanical catalog checks.

Arch §4.1: the catalog is the source of truth; the same file drives documents, the CSV
tracker, pytest parametrization and validation, so scenario and test cannot drift.
Framework §7.1: the scenario record. Framework §13.7: the six checks, run in CI on every
catalog change.

A scenario is environment-agnostic: it names a fault TYPE and what to measure. Hosts,
ports, paths and injection drivers live only in envs/ (Arch §3.1, §5).
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from resilience_tests.analysis import predicates
from resilience_tests.execution.workload import contract as workload_contract

CATALOG_ROOT = Path(__file__).resolve().parent

# --- vocabularies taken from the documents -----------------------------------------------

Tier = Literal["node_local", "cluster", "distributed"]
TIER_OF_PREFIX: dict[str, Tier] = {"NL": "node_local", "CL": "cluster", "DX": "distributed"}

# What an engine must be able to do for a scenario to be meaningful against it. A scenario
# lists what it needs; an engine whose adapter lacks it is skipped with a reason, never
# measured with a fabricated zero (Arch §8).
Capability = Literal[
    "transactional_markers",        # durable, acknowledged writes -- the RPO evidence (Arch §6.2)
    "workload_churn",               # update/delete traffic on a bounded table, so dead rows
                                    # accumulate and cumulative bloat can actually be measured
    "structural_integrity_check",   # a checker for table/index structure (e.g. pg_amcheck)
    "page_checksums",               # corruption detected on read
    "durability_settings",          # flush/commit settings are inspectable
    "list_append_history",          # list-append reads and appends in the marker transaction,
                                    # so Elle can check the recorded history (Arch §10.3)
    "tpcc_workload",                # the TPC-C-like workload: tables, loader, functions, checks
                                    # (docs/tpcc-workload-proposal.md)
    "contended_table",              # a share of marker transactions also reads and updates one
                                    # row of a shared harness table, so a lock held on that table
                                    # has users to block (workload.contended_share)
    "analytics_sessions",           # report sessions of a separate, limited login run big reads
                                    # on the TPC-C tables next to the workload (fault.analytics_load)
    "connection_leak",              # sessions of a separate login with a connection limit leak
                                    # connections or open transactions (fault.connection_leak)
    "logical_backup",               # a full logical backup of the database runs on the target, tagged,
                                    # read back afterwards (fault.logical_backup, NL-N-I06b)
    "physical_backup",              # a full physical backup with WAL archiving runs on the target, then is
                                    # listed, verified and restored to a scratch area (fault.physical_backup,
                                    # NL-N-I06a)
]

# Infrastructure a scenario cannot be run to specification without (docs/infra-requirements.md).
# An environment profile lists what it provides; a scenario needing anything else is skipped
# with the reason, never run against a weaker substitute.
InfraFeature = Literal[
    "dedicated_wal_volume",         # pg_wal on its own volume, large enough for 16 GB of WAL
    "analytics_login",              # a login for report sessions, created by the operator with its
                                    # own limits (connection limit, helpers, work_mem,
                                    # temp_file_limit, statement_timeout); the node names it
    "leak_login",                   # a login playing a leaking application module, created by the
                                    # operator with CONNECTION LIMIT (NL-N-I02); the node names it
    "backup_scratch_dir",           # a directory on the target, owned by the cluster's OS user, where a
                                    # logical backup may be written and removed (NL-N-I06b); the node
                                    # names it (node.backup_dir)
    "physical_backup_repo",         # a physical-backup tool installed on the target with a stanza for the
                                    # cluster, a repository with room for a full backup and its WAL archive,
                                    # and a scratch directory for the restore check, owned by the cluster's
                                    # OS user (NL-N-I06a); the node names them (node.physical_backup)
]

# Framework §9 -- the 21 categories.
Category = Literal[
    "NL-D", "NL-E", "NL-C", "NL-W", "NL-I", "NL-R", "NL-N", "NL-M",
    "CL-F", "CL-S", "CL-R", "CL-N", "CL-C", "CL-B", "CL-X",
    "DX-T", "DX-M", "DX-S", "DX-Q", "DX-P", "DX-D",
]
COMPOUND_CATEGORY = "CL-X"

# Framework §4.1-4.2 / Arch Fig. 7 -- node roles a scenario applies to.
Role = Literal["standalone", "distdb.pc", "distdb.qc", "distdb.worker"]
EnvClass = Literal["E1", "E2", "E3", "E4"]
Priority = Literal["P0", "P1", "P2"]
# `tpcc`: the TPC-C-like workload (docs/tpcc-workload-proposal.md). Accepted by the catalog so scenarios can
# be written against it; refused as "not built yet" by the run plan and init until the profile exists.
WorkloadProfile = Literal["idle", "oltp_read", "oltp_write_heavy", "bulk_load", "long_analytic", "mixed", "tpcc"]
Environment = Literal["lab", "staging"]  # Framework §7.1: never production

# Arch §5 -- fault types (one FaultInjector interface; the env profile picks the driver).
FaultType = Literal[
    "process_kill", "service_restart", "config_reload", "connection_exhaustion", "idle_in_transaction", "resource_limit", "resource_stress", "network_delay", "network_loss",
    "network_rate", "network_partition", "proxy_fault", "storage_write_loss", "storage_latency",
    "filesystem_full", "host_power_loss", "clock_skew", "data_corruption", "counter_preseed",
    "lock_pileup", "analytics_load", "connection_leak", "logical_backup", "physical_backup",
]
# Env-profile section that resolves each fault type to a driver (Arch §3.1: power_control,
# noisy_neighbour, storage_fault; the OS/SSH driver serves the rest, Arch §5).
FAULT_DRIVER_SECTION: dict[str, str] = {
    "host_power_loss": "power_control",
    "storage_write_loss": "storage_fault",
    "storage_latency": "storage_fault",
}
DEFAULT_DRIVER_SECTION = "os_ssh"

FaultTarget = Literal["primary", "sync_standby"]

# A Framework row is `NL-C-01`. An internal scenario -- ours, not a row of the Framework --
# carries an `I` before its number (`NL-N-I03`): it belongs to a category but is not one of
# the scenarios the Framework declares, so the reconciliation checks leave it out. An internal
# scenario run in several variants names each with a letter (`NL-N-I03a`, `NL-N-I03b`).
SCENARIO_ID_RE = re.compile(
    r"^(?P<category>(?P<tier>NL|CL|DX)-[A-Z])-(?P<internal>I)?(?P<num>\d{2})(?P<variant>[a-z])?$")
SCENARIO_REF_RE = re.compile(r"\b(?:NL|CL|DX)-[A-Z]-(?:\d{2}|I\d{2}[a-z]?)\b")
# "Framework §7.3" / "Arch §4.2" / a bare "§13.1". The document matters: the two documents
# have different section trees, so a citation without one cannot be checked (Arch §4.1: a
# documentation defect must be a build failure, not a finding at the next review).
SECTION_REF_RE = re.compile(r"(?:(Arch|Architecture|Framework)\s*)?§\s?(\d+(?:\.\d+)*[a-z]?)")  # §10.1a
IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")

# User hard rule + Arch §3.1: a scenario never names a host or a driver.
_IPV4_RE = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
FORBIDDEN_ENV_TOKENS = frozenset({
    "virsh", "libvirt", "ipmi", "ipmitool", "redfish", "aws", "azure", "gcp", "sysrq",
    "lvm_snapshot", "zfs", "dmsetup", "chaosd", "toxiproxy", "qemu",
})

ScenarioId = Annotated[str, Field(pattern=SCENARIO_ID_RE.pattern)]


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class EnvironmentAxis(_Model):
    classes: list[EnvClass] = Field(min_length=1)
    env_sensitive: bool

    @field_validator("classes")
    @classmethod
    def _unique(cls, v: list[str]) -> list[str]:
        if len(set(v)) != len(v):
            raise ValueError("duplicate environment class")
        return v


class SteadyState(_Model):
    tps_min: float = Field(gt=0)
    p99_latency_ms_max: float = Field(gt=0)
    replication_lag_s_max: float | None = Field(default=None, ge=0)
    duration_s: int = Field(gt=0)
    # Load runs this long, unmeasured, before the baseline window opens (caches fill, the
    # workload settles). 0: the window opens once every worker is connected, as before.
    warmup_s: float = Field(default=0.0, ge=0)


# A PostgreSQL duration or plain number, as a session setting takes it: 5s, 500ms, 2min, 30000.
# A server setting's name (catalog server_settings): the engine's own lower-case identifiers.
SETTING_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
SESSION_VALUE_RE = re.compile(r"^\d+(us|ms|s|min|h|d)?$")


class WorkloadGroup(_Model):
    """A named group of clerks (docs/tpcc-contract.md §1). Every sample reports it separately."""

    name: str = Field(pattern=workload_contract.GROUP_NAME_PATTERN)
    clerks: int = Field(gt=0)


# A TPC-C size the harness calculates from the target at every run (the memory cache), instead of
# a number written in the scenario file (tpcc/sizing.py).
BY_CACHE = "by_cache"


class TpccOptions(_Model):
    """Options of the `tpcc` profile (docs/tpcc-contract.md §1)."""

    # A number, or `by_cache`: enough warehouses that order_line is at least
    # `order_line_cache_multiple` times the target's memory cache (shared_buffers).
    warehouses: Annotated[int, Field(gt=0)] | Literal["by_cache"]
    # group name -> the warehouse every clerk of that group works on
    home_warehouse: dict[str, int] = Field(default_factory=dict)
    # The warehouses the clerks use (TPC-C Clause 4.2.2 allows loading more than are used): every
    # clerk's home warehouse and its remote choices stay within warehouses 1 .. active_warehouses;
    # the rest are only read by others (NL-N-I01's reports). A number, or `by_cache`: as many as
    # fit in `active_cache_share` of the memory cache, at least 1. Absent: every warehouse is used.
    active_warehouses: Annotated[int, Field(gt=0)] | Literal["by_cache"] | None = None
    order_line_cache_multiple: Annotated[float, Field(gt=0)] | None = None
    active_cache_share: Annotated[float, Field(gt=0, le=1)] | None = None
    # At least this many worker processes for the clerks, each a program of its own, apart from the
    # harness's main program -- even when the rate alone would fit in one. For a scenario whose fault
    # sends its own load from the harness (NL-N-I01's reports): the clerks' sending and timing then
    # never share a program, a CPU core or a pause with it. Absent: chosen by the rate.
    worker_processes: Annotated[int, Field(ge=2)] | None = None

    @model_validator(mode="after")
    def _sizing(self) -> TpccOptions:
        if (self.warehouses == BY_CACHE) != (self.order_line_cache_multiple is not None):
            raise ValueError("workload.tpcc.order_line_cache_multiple is required for, and only defined for, "
                             "warehouses: by_cache")
        if (self.active_warehouses == BY_CACHE) != (self.active_cache_share is not None):
            raise ValueError("workload.tpcc.active_cache_share is required for, and only defined for, "
                             "active_warehouses: by_cache")
        if (isinstance(self.warehouses, int) and isinstance(self.active_warehouses, int)
                and self.active_warehouses > self.warehouses):
            raise ValueError(f"workload.tpcc.active_warehouses ({self.active_warehouses}) is more than "
                             f"warehouses ({self.warehouses})")
        if self.active_warehouses is not None and self.home_warehouse:
            raise ValueError("workload.tpcc.home_warehouse and active_warehouses are not combined")
        return self

    @property
    def resolved(self) -> bool:
        """Every size is a number (the TPC-C profile resolves `by_cache` at init)."""
        return self.warehouses != BY_CACHE and self.active_warehouses != BY_CACHE


class Workload(_Model):
    profile: WorkloadProfile
    concurrency: int = Field(gt=0)
    transaction_markers: bool
    rate_tps: float | None = Field(default=None, gt=0)  # Framework §10.1 "at 1000 TPS"
    # Instead of rate_tps (exactly one of them): this share of the maximum the capacity test
    # stored for the same layout on the target (TPC-C profile only, tpcc/capacity.py). The run is
    # refused when no maximum was measured for the layout. NEEDS SIGN-OFF (Framework §7.5).
    rate_fraction_of_capacity: Annotated[float, Field(gt=0, le=1)] | None = None
    # `list_append`: every marker transaction also appends to and reads back Elle's lists, and
    # the operation history records what was actually read (Arch §10.3). `none`: no history.
    history: Literal["none", "list_append"] = "none"
    # Optional (docs/tpcc-contract.md §1). `session`: settings each clerk sets on its own
    # connection -- never ALTER ROLE, never a server setting. `groups`: named groups of clerks.
    # `tpcc`: options of the tpcc profile. Absent, a scenario behaves exactly as before.
    session: dict[str, str] = Field(default_factory=dict)
    groups: tuple[WorkloadGroup, ...] = ()
    tpcc: TpccOptions | None = None
    # The share of marker transactions that also read and update one row of the shared
    # contended table (the "table users"); the rest touch nothing else (the "others"). Absent:
    # every transaction is the plain marker transaction. Results are also kept per group.
    # (NL-N-I03: the custom marker workload only; under the tpcc profile the table is TPC-C's own.)
    contended_share: Annotated[float, Field(gt=0, lt=1)] | None = None
    # Where a transaction's latency is timed from. `send`: when it is sent (as before).
    # `intended_start`: when the fixed-rate schedule said it should start -- a stall that keeps
    # transactions from starting is then counted in their latency instead of hidden, and the
    # schedule is kept, so transactions missed during a stall start as soon as clerks are free.
    latency_from: Literal["send", "intended_start"] = "send"

    @model_validator(mode="after")
    def _declared_rate(self) -> Workload:
        # Framework §7.5: the workload is a declared parameter of every scenario, never chosen at
        # execution time. Without a rate the load would be "as fast as this machine can go".
        if self.rate_tps is not None and self.rate_fraction_of_capacity is not None:
            raise ValueError("workload.rate_tps and workload.rate_fraction_of_capacity are exclusive")
        if self.rate_fraction_of_capacity is not None and self.profile != "tpcc":
            raise ValueError("workload.rate_fraction_of_capacity is only defined for profile 'tpcc' "
                             "(the capacity test measures the TPC-C workload)")
        if self.rate_tps is None and self.rate_fraction_of_capacity is None and self.profile != "idle":
            raise ValueError(f"workload.rate_tps must be declared for profile {self.profile!r} (Framework §7.5)")
        return self

    @model_validator(mode="after")
    def _contract_fields(self) -> Workload:
        unknown = sorted(set(self.session) - workload_contract.SESSION_SETTINGS)
        if unknown:
            raise ValueError(f"workload.session: {', '.join(unknown)} not allowed; only "
                             f"{', '.join(sorted(workload_contract.SESSION_SETTINGS))}")
        bad = sorted(k for k, v in self.session.items() if not SESSION_VALUE_RE.match(str(v)))
        if bad:
            raise ValueError(f"workload.session: {', '.join(bad)} must be a number with an optional unit "
                             "(us, ms, s, min, h, d), e.g. 5s")
        problems = workload_contract.group_problems(
            self.concurrency, [{"name": g.name, "clerks": g.clerks} for g in self.groups])
        if problems:
            raise ValueError("workload.groups: " + "; ".join(problems))
        if self.profile == "tpcc" and self.tpcc is None:
            raise ValueError("workload.tpcc (warehouses, ...) must be given for profile 'tpcc'")
        if self.profile != "tpcc" and self.tpcc is not None:
            raise ValueError("workload.tpcc is only allowed with profile 'tpcc'")
        if self.tpcc is not None:
            names = {g.name for g in self.groups}
            for group, warehouse in self.tpcc.home_warehouse.items():
                if group not in names:
                    raise ValueError(f"workload.tpcc.home_warehouse: group {group!r} is not declared in workload.groups")
                if isinstance(self.tpcc.warehouses, int) and not 1 <= warehouse <= self.tpcc.warehouses:
                    raise ValueError(f"workload.tpcc.home_warehouse: warehouse {warehouse} of group {group!r} "
                                     f"is not between 1 and {self.tpcc.warehouses}")
        if self.contended_share is not None and (self.profile != "oltp_write_heavy" or self.history != "none"):
            raise ValueError("workload.contended_share is only defined for the plain oltp_write_heavy marker workload")
        return self


# A database state the fault must land inside (Framework §10.2 NL-C-02 "while the checkpointer
# is active", NL-C-03 "during a 10M-row INSERT", NL-C-06 "mid-build"; Framework §10.7 NL-M-03
# "kill -9 an autovacuum worker"). The orchestrator establishes the state, confirms it is in
# progress, then injects; which scenario asked is never consulted -- only this field.
FaultDuring = Literal["checkpoint", "large_transaction", "concurrent_index_build", "autovacuum_worker"]

# What a data_corruption fault damages (Framework §10.4): NL-I-01 a heap page, NL-I-02 a btree
# file. Absent means heap. The adapter owns the relation; the catalog only says which kind.
CorruptionRelationKind = Literal["heap", "btree_index"]


class LockPileup(_Model):
    """A lock pile-up behind a schema change (fault type lock_pileup): what holds the table,
    which schema change queues behind it, and the schema-change session's own lock timeout.

    `blocker: long_read` -- a session opens a read on the contended table and holds its
    transaction open; `ddl_after_s` later the schema change is issued and must wait for it, so
    every new query on the table queues behind the schema change. `blocker: none` -- nothing
    holds the table; a rewriting schema change gets its lock at once and holds it while it
    rewrites the table. `blocker: anti_wraparound_autovacuum` -- the engine's own vacuum holds
    the table: the harness makes the table due for an anti-wraparound vacuum (which, unlike an
    ordinary autovacuum, does not give way to a lock request) and slows it down through the
    table's own storage parameters -- written to the ledger first and reset at cleanup, where
    the vacuum is also stopped -- waits up to `blocker_wait_s` for it to start, and issues the
    schema change `ddl_after_s` after it was seen. `ddl_lock_timeout_s` is set on the
    schema-change session only (0: wait for ever). fault.duration bounds the whole pile-up."""

    blocker: Literal["long_read", "none", "anti_wraparound_autovacuum"]
    ddl: Literal["add_column", "add_column_rewrite"]
    ddl_lock_timeout_s: float = Field(ge=0)
    ddl_after_s: float = Field(default=0.0, ge=0)
    # The table the pile-up forms on: the harness's own contended table (marker workload with
    # contended_share), or the TPC-C stock table (workload profile tpcc; its users are
    # New-Order and Stock-Level). The adapter maps the name to the engine's table.
    table: Literal["contended_table", "tpcc_stock"] = "contended_table"
    # blocker anti_wraparound_autovacuum: how long to wait for the engine to start the vacuum
    # (one autovacuum cycle, plus the time its workers need to reach the table)
    blocker_wait_s: float = Field(default=600.0, gt=0)

    @model_validator(mode="after")
    def _consistent(self) -> LockPileup:
        if self.blocker == "anti_wraparound_autovacuum" and self.ddl != "add_column":
            raise ValueError("lock_pileup.blocker anti_wraparound_autovacuum needs ddl add_column: the "
                             "schema change must wait for the vacuum, not rewrite the table")
        if self.blocker == "none" and self.ddl_after_s:
            raise ValueError("lock_pileup.ddl_after_s needs a blocker to wait behind (blocker: long_read)")
        if self.blocker == "long_read" and not self.ddl_after_s:
            raise ValueError("lock_pileup.ddl_after_s must be set with blocker: long_read, so the read "
                             "is seen blocking nobody on its own before the schema change arrives")
        return self


class MemoryGuard(_Model):
    """Ends the reports when the target's available memory (MemAvailable: free plus reclaimable
    cache) falls below `available_min_mb`, when the memory swapped out since the guard was armed
    goes above `swap_out_max_mb`, or when no reading arrives for `stale_s`. Read every `interval_s`.
    Every value is NEEDS SIGN-OFF."""

    available_min_mb: float = Field(default=2048.0, gt=0)
    swap_out_max_mb: float = Field(default=512.0, gt=0)
    interval_s: float = Field(default=0.5, gt=0, le=1.0)
    stale_s: float = Field(default=2.0, gt=0)

    @model_validator(mode="after")
    def _consistent(self) -> MemoryGuard:
        if self.stale_s <= self.interval_s:
            raise ValueError("memory_guard.stale_s must be longer than interval_s")
        return self


class AnalyticsLoad(_Model):
    """Noisy analytics (fault type analytics_load, NL-N-I01): report sessions of the environment's
    analytics login read the TPC-C tables back to back for fault.duration, next to the workload.

    `full_table_sessions` read the whole of order_line with the parallel helpers the role allows
    (totals, a join, a big sort); `by_cores`: ceil(cores / 3) of them -- one session and its two
    helpers per three cores -- so the reports can occupy every core. `index_sessions` read old
    orders of the warehouses the workload does not use through the index, pulling cold pages into
    the memory cache. `limit_tests`: the first query of full-table sessions 1 and 2 needs more
    temporary space than the role's temp_file_limit, and runs longer than its statement_timeout."""

    full_table_sessions: Literal["by_cores"] | Annotated[int, Field(gt=0)] = "by_cores"
    index_sessions: int = Field(default=1, ge=0)
    limit_tests: bool = True
    # Run 1b, the misbehaving tenant (Resilience_Testing_ShaktiDB_v2, section 5.1): every report
    # session first changes these of its OWN settings (a session SET, which ends with the session;
    # the role is never altered), and reads them back. The database's answer per setting is the
    # finding: overridden, or enforced (refused, or read back unchanged).
    session_overrides: dict[str, str] = Field(default_factory=dict)
    # One report session (not limit test 1's) also tries to change these, which a normal login is
    # expected NOT to be allowed (temp_file_limit: superuser only, SQLSTATE 42501).
    hard_limit_attempts: dict[str, str] = Field(default_factory=dict)
    # Run 1b: full-table session k (from 0) starts its reports at the (k mod 3)-th of Q1 -> Q2 -> Q3
    # instead of every session at Q1. Without a time limit a report that does not finish holds its
    # session for the rest of the hold, so with every session at Q1 the later reports never start
    # (run f1eebe, 30 Nov 2026: Q2 did not finish in either session, and Q3 never started).
    staggered_reports: bool = False
    # Ends the reports early when the target runs short of memory (a shared machine): required
    # with session_overrides, which can raise memory per sort far above the role's default.
    memory_guard: MemoryGuard | None = None

    @field_validator("session_overrides", "hard_limit_attempts", mode="before")
    @classmethod
    def _settings_as_text(cls, v: Any) -> Any:
        """YAML gives `statement_timeout: 0` as a number; a setting's value is text to the engine."""
        if isinstance(v, dict):
            return {k: (str(x).lower() if isinstance(x, bool) else str(x)) for k, x in v.items()}
        return v

    @model_validator(mode="after")
    def _consistent(self) -> AnalyticsLoad:
        if self.limit_tests and isinstance(self.full_table_sessions, int) and self.full_table_sessions < 2:
            raise ValueError("analytics_load.limit_tests needs at least 2 full-table sessions (one per limit test)")
        bad = [n for n in (*self.session_overrides, *self.hard_limit_attempts) if not IDENT_RE.match(n)]
        if bad:
            raise ValueError(f"analytics_load: setting names must be snake_case identifiers: {bad}")
        if self.session_overrides and self.memory_guard is None:
            raise ValueError("analytics_load.session_overrides needs a memory_guard: the sessions may raise their "
                             "memory per sort far above the role's default on a shared machine")
        return self


TPCC_DISTRICTS = 10        # districts per warehouse (TPC-C); 2b's sessions share them out


class ConnectionLeak(_Model):
    """A leaking application module (fault type connection_leak, NL-N-I02): sessions of the
    environment's leak login (node.leak), whose CONNECTION LIMIT the operator set, each tagged so
    cleanup and the kill switch end exactly them. Every number is NEEDS SIGN-OFF (not a Framework row).

    `idle` (2a): one new connection every `step_s`, left idle; after the role's limit it tries
    `extra_attempts` more, one every `step_s`, then holds what it has until fault.duration ends.
    `open_transactions` (2b, 2d): `sessions` sessions each start a transaction, update their own share
    of the district rows of one warehouse (`active`: one the clerks use; `unused`: one no clerk uses,
    the control run) and send nothing more; the database's idle-in-transaction timeout should end
    them; fault.duration is the harness's cap. `storm` (2c): the limit filled over `storm_fill_s`, then
    login attempts at each of `storm_levels` x the pilot's maximum rate, `storm_level_s` each.

    `free_slots_min`: free connection slots required before the fault once the leak's limit and the
    probe are counted (fewer: the run is invalid). `wait_grace_s`: allowed beyond the timeout for the
    database to end a leaked transaction and the clerks to resume. `blocked_share_max`: most clerks of
    one warehouse (which 2b blocks) as a share of max_connections."""

    mode: Literal["idle", "open_transactions", "storm"]
    step_s: float = Field(default=2.0, gt=0)
    extra_attempts: int = Field(default=10, ge=1)
    sessions: int = Field(default=5, ge=1)
    warehouse: Literal["active", "unused"] = "active"
    storm_fill_s: float = Field(default=60.0, gt=0)
    storm_level_s: float = Field(default=180.0, gt=0)
    storm_levels: tuple[Annotated[float, Field(gt=0, le=1.0)], ...] = (0.25, 0.5, 1.0)
    free_slots_min: int = Field(default=5, ge=1)
    wait_grace_s: float = Field(default=5.0, ge=0)
    blocked_share_max: float = Field(default=0.20, gt=0, le=1.0)

    @model_validator(mode="after")
    def _consistent(self) -> ConnectionLeak:
        if self.mode == "open_transactions" and TPCC_DISTRICTS % self.sessions:
            raise ValueError(f"connection_leak.sessions must divide the {TPCC_DISTRICTS} districts of a warehouse "
                             "evenly: each session locks its own districts, so all of them hold rows at once")
        if self.mode == "storm" and (not self.storm_levels or list(self.storm_levels) != sorted(self.storm_levels)):
            raise ValueError("connection_leak.storm_levels must be a rising list of shares of the pilot's maximum")
        return self

    def storm_duration_s(self) -> float:
        return self.storm_fill_s + self.storm_level_s * len(self.storm_levels)


class LogicalBackup(_Model):
    """A full logical backup at peak (fault type logical_backup, NL-N-I06b): the engine's dump tool
    runs on the target with `jobs` parallel jobs, every connection tagged, writing to a directory
    of its own under the node's backup_dir; fault.duration is its cap (at the cap it is stopped
    and the run fails). Every number is NEEDS SIGN-OFF (docs/r5-internal-scenarios-plan.md 6.4).

    `expected_dump_fraction`: the dump's expected size as a share of the database's (the guard's
    estimate until a pilot measures it; each run records the real size). `disk_guard_factor`: the
    free space required before the fault, as a multiple of that estimate. `cleanup_wait_s`: how
    long after the dump autovacuum has to clean the tables that went past their trigger.
    `disk_read_ratio_min`: disk reads in the dump's first minute against the baseline's, for the
    fault to count as confirmed. `recovery_watch_s`: how long after the dump the run waits for the
    service to be back to normal -- the watch ends as soon as it is, so a longer watch costs time
    only when recovery is slow, and records the real time instead of "not measured".
    `vacuum_after`: workload tables (TPC-C names) the run VACUUMs itself right after the dump ends,
    the cleanup a DBA would do after a backup (NL-N-I06g, "backup plus cleanup"); empty: none, the
    database is left to its autovacuum (NL-N-I06b, "backup alone")."""

    jobs: int = Field(default=4, ge=1, le=16)
    vacuum_after: list[str] = Field(default_factory=list, max_length=9)
    expected_dump_fraction: float = Field(default=0.5, gt=0, le=2.0)
    disk_guard_factor: float = Field(default=1.5, ge=1.0)
    cleanup_wait_s: float = Field(default=900.0, gt=0)
    disk_read_ratio_min: float = Field(default=2.0, gt=1.0)
    recovery_watch_s: float = Field(default=600.0, ge=60.0, le=3600.0)

    @field_validator("vacuum_after")
    @classmethod
    def _table_names(cls, v: list[str]) -> list[str]:
        bad = [t for t in v if not re.fullmatch(r"[a-z_][a-z0-9_]*", t)]
        if bad:
            raise ValueError(f"vacuum_after holds plain table names (lower case, no schema), got {bad}")
        if len(set(v)) != len(v):
            raise ValueError(f"vacuum_after names a table twice: {v}")
        return v


class PhysicalBackup(_Model):
    """A full physical backup at peak with WAL archiving (fault type physical_backup, NL-N-I06a): the
    environment's physical-backup tool takes a full backup of the cluster on the target with
    `process_max` processes, while every finished WAL file is archived; fault.duration is its cap (at
    the cap it is stopped and the run fails). Afterwards the backup is listed, verified and restored to
    a scratch directory, where a server is started on it to prove it works. Every number is NEEDS
    SIGN-OFF (docs/r5-internal-scenarios-plan.md 6.4) until a pilot measures it.

    `process_max`: the tool's parallel processes (the plan's 6a: its default, one). `expected_backup_fraction`:
    the backup's expected size in the repository as a share of the database's; `expected_archive_fraction`:
    the WAL archived during a run, the same way -- both the disk guard's estimates until a pilot measures
    them (each run records the real sizes). `disk_guard_factor`: the free space required before the fault,
    as a multiple of those estimates (repository) and of the database's size (scratch restore).
    `disk_read_ratio_min`: disk reads in the backup's first minute against the baseline's, for the fault
    to count as confirmed. `restore_timeout_s`: the restore and the start of the server on it.
    `recovery_watch_s`: how long after the backup the run waits for the service to be back to normal
    (the watch ends as soon as it is). `cpu_share`: the share of the target's CPU cores the backup may
    use (NL-N-I06c: 0.25, "limited to a quarter of the CPU cores"); its processes are pinned to that many
    cores (at least one), read from the target, never assumed. `process_max` empty (null): as many
    processes as the cores the share allows; it needs cpu_share."""

    process_max: int | None = Field(default=1, ge=1, le=16)
    cpu_share: float | None = Field(default=None, gt=0, le=1)
    expected_backup_fraction: float = Field(default=0.8, gt=0, le=2.0)
    expected_archive_fraction: float = Field(default=1.5, gt=0, le=10.0)
    disk_guard_factor: float = Field(default=1.5, ge=1.0)
    disk_read_ratio_min: float = Field(default=2.0, gt=1.0)
    restore_timeout_s: float = Field(default=3600.0, gt=0)
    recovery_watch_s: float = Field(default=600.0, ge=60.0, le=3600.0)

    @model_validator(mode="after")
    def _processes(self) -> PhysicalBackup:
        if self.process_max is None and self.cpu_share is None:
            raise ValueError("physical_backup.process_max may be left empty only with cpu_share "
                             "(then it is the number of cores the share allows)")
        return self


class Fault(_Model):
    type: FaultType
    # The env-profile section that serves this fault type (os_ssh, power_control, ...); the
    # profile's <section>.driver then names the driver. Written `section:`; the former key
    # `driver:` is still accepted, so existing scenario files read unchanged.
    section: str = Field(validation_alias=AliasChoices("section", "driver"))
    target: FaultTarget
    duration: Literal["permanent"] | Annotated[float, Field(gt=0)] = "permanent"
    during: FaultDuring | None = None
    relation_kind: CorruptionRelationKind | None = None
    lock_pileup: LockPileup | None = None
    analytics_load: AnalyticsLoad | None = None
    connection_leak: ConnectionLeak | None = None
    logical_backup: LogicalBackup | None = None
    physical_backup: PhysicalBackup | None = None

    @model_validator(mode="after")
    def _driver_section(self) -> Fault:
        expected = FAULT_DRIVER_SECTION.get(self.type, DEFAULT_DRIVER_SECTION)
        if self.section != expected:
            raise ValueError(
                f"fault.section for {self.type} must be the env-profile section {expected!r}, got {self.section!r}"
            )
        if self.relation_kind is not None and self.type != "data_corruption":
            raise ValueError("fault.relation_kind is only defined for data_corruption")
        if (self.lock_pileup is not None) != (self.type == "lock_pileup"):
            raise ValueError("fault.lock_pileup is required for, and only defined for, lock_pileup")
        if self.lock_pileup is not None:
            if self.duration == "permanent":
                raise ValueError("lock_pileup is held and released by the harness: fault.duration must be seconds")
            if self.lock_pileup.ddl_after_s >= self.duration:
                raise ValueError("lock_pileup.ddl_after_s must fall inside fault.duration")
        if (self.analytics_load is not None) != (self.type == "analytics_load"):
            raise ValueError("fault.analytics_load is required for, and only defined for, analytics_load")
        if self.analytics_load is not None and self.duration == "permanent":
            raise ValueError("analytics_load is held and released by the harness: fault.duration must be seconds")
        leak = self.connection_leak
        if (leak is not None) != (self.type == "connection_leak"):
            raise ValueError("fault.connection_leak is required for, and only defined for, connection_leak")
        if leak is not None:
            if self.duration == "permanent":
                raise ValueError("connection_leak is held and released by the harness: fault.duration must be seconds")
            if leak.mode == "storm" and abs(float(self.duration) - leak.storm_duration_s()) > 1e-6:
                raise ValueError(f"connection_leak storm: fault.duration must be storm_fill_s + storm_level_s x levels "
                                 f"= {leak.storm_duration_s():g} s")
        if (self.logical_backup is not None) != (self.type == "logical_backup"):
            raise ValueError("fault.logical_backup is required for, and only defined for, logical_backup")
        if self.logical_backup is not None and self.duration == "permanent":
            raise ValueError("logical_backup runs until the dump ends, capped by fault.duration: it must be seconds")
        if (self.physical_backup is not None) != (self.type == "physical_backup"):
            raise ValueError("fault.physical_backup is required for, and only defined for, physical_backup")
        if self.physical_backup is not None and self.duration == "permanent":
            raise ValueError("physical_backup runs until the backup ends, capped by fault.duration: it must be seconds")
        return self


class BlastRadius(_Model):
    max_nodes_affected: int = Field(ge=1)
    environments: list[Environment] = Field(min_length=1)


class CompoundFaultB(_Model):
    trigger: Literal["on_state", "on_metric", "after_phase"]
    condition: str
    timeout_s: float = Field(gt=0)
    type: FaultType
    target: FaultTarget


class BlastRadiusOverride(_Model):
    max_nodes_affected: int = Field(ge=2, le=2)  # Arch §4.3 / §15: CL-X hard ceiling is 2


class Repeat(_Model):
    """Framework NL-C-05: a scenario that applies its fault repeatedly, measuring each cycle.

    `interval_s` is the settle time between one cycle's recovery and the next fault, so every
    cycle starts from a comparable state rather than from the tail of the previous recovery."""

    cycles: int = Field(ge=2, le=100)
    interval_s: float = Field(gt=0)


class Compound(_Model):
    fault_b: CompoundFaultB
    blast_radius_override: BlastRadiusOverride


class Scenario(_Model):
    id: ScenarioId
    name: str = Field(min_length=1)
    tier: Tier
    category: Category
    applies_to: list[Role] = Field(min_length=1)
    environment: EnvironmentAxis
    steady_state: SteadyState
    workload: Workload
    fault: Fault
    blast_radius: BlastRadius
    abort_if: list[str] = Field(default_factory=list)
    compound: Compound | None = None
    repeat: Repeat | None = None
    requires: list[Capability] = Field(default_factory=list)
    needs_infra: list[InfraFeature] = Field(default_factory=list)
    # Cluster-level settings this scenario runs under (e.g. NL-N-I03: log_lock_waits, so the
    # server logs who waited for whom). The harness records the current values, writes these
    # to the server's configuration file (the env profile names it), restarts the service,
    # verifies them, and restores the original file and values after the run. The change is
    # journalled in the ledger first, so the kill switch restores it after a crash. A value
    # already in effect is left alone. Values are given as the engine's own settings syntax.
    server_settings: dict[str, str | int | float | bool] = Field(default_factory=dict)
    # The data at the scenario's start may be at most this many percent above the size the common
    # workload's calibration was loaded at (its smallest size, right after the load). For a scenario
    # whose cost grows with the amount of data (a full backup: a longer run, a bigger cache refill),
    # so its pass lines hold only on data of that size. A common-workload session reloads the data
    # before the scenario when it is larger (or, with a workload it did not start, does not run it);
    # the run itself refuses at init if it still is. None: any size the calibration accepts.
    max_data_growth_pct: float | None = Field(default=None, gt=0, le=100)
    measure: list[str] = Field(min_length=1)
    accept: list[str] = Field(min_length=1)
    priority: Priority
    description: str | None = None
    see_also: list[ScenarioId] = Field(default_factory=list)

    @field_validator("measure")
    @classmethod
    def _measure_names(cls, v: list[str]) -> list[str]:
        bad = [m for m in v if not IDENT_RE.match(m)]
        if bad:
            raise ValueError(f"measure names must be snake_case identifiers: {bad}")
        if len(set(v)) != len(v):
            raise ValueError("duplicate measure name")
        return v

    @field_validator("server_settings")
    @classmethod
    def _server_settings(cls, v: dict[str, Any]) -> dict[str, str]:
        bad = sorted(k for k in v if not SETTING_NAME_RE.match(k))
        if bad:
            raise ValueError(f"server_settings: {', '.join(bad)} are not setting names (lower-case letters, digits, _)")
        out: dict[str, str] = {}
        for name, value in v.items():
            # YAML reads on/off as booleans; the server's syntax for them is on/off
            text = ("on" if value else "off") if isinstance(value, bool) else str(value)
            if not text or any(c in text for c in "\n\r\x00"):
                raise ValueError(f"server_settings.{name}: the value must be one non-empty line")
            out[name] = text
        return out

    @field_validator("accept", "abort_if")
    @classmethod
    def _predicates(cls, v: list[str]) -> list[str]:
        for text in v:
            predicates.parse(text)  # raises PredicateError -> ValidationError
        return v

    @model_validator(mode="after")
    def _cross_field(self) -> Scenario:
        m = SCENARIO_ID_RE.match(self.id)
        assert m is not None
        if m["category"] != self.category:
            raise ValueError(f"id {self.id} does not belong to category {self.category}")
        if TIER_OF_PREFIX[m["tier"]] != self.tier:
            raise ValueError(f"id {self.id} is tier {TIER_OF_PREFIX[m['tier']]}, not {self.tier}")
        if m["variant"] and not m["internal"]:
            raise ValueError(f"id {self.id}: only an internal scenario (`-I`) is run in lettered variants")

        # Arch §4.3 / §15: the node ceiling is 1 everywhere; CL-X alone carries an override of 2,
        # and it is category-scoped -- no other scenario may set it.
        if self.blast_radius.max_nodes_affected != 1:
            raise ValueError("blast_radius.max_nodes_affected must be 1 (CL-X uses compound.blast_radius_override)")
        if self.category == COMPOUND_CATEGORY and self.compound is None:
            raise ValueError("CL-X scenarios must define compound.fault_b")
        if self.category != COMPOUND_CATEGORY and self.compound is not None:
            raise ValueError("compound is only permitted in category CL-X (fails closed)")
        if self.repeat is not None and self.compound is not None:
            raise ValueError("a scenario is either repeated or compound, not both")

        # Framework §6.4: any RPO-measuring scenario declares transaction_markers: true.
        if "rpo_txn" in self.measure and not self.workload.transaction_markers:
            raise ValueError("rpo_txn is measured, so workload.transaction_markers must be true")
        if self.workload.transaction_markers and "transactional_markers" not in self.requires:
            raise ValueError("transaction_markers needs requires: [transactional_markers]")
        if "structural_integrity_errors" in self.measure and "structural_integrity_check" not in self.requires:
            raise ValueError("structural_integrity_errors needs requires: [structural_integrity_check]")
        if self.workload.history == "list_append" and "list_append_history" not in self.requires:
            raise ValueError("workload.history list_append needs requires: [list_append_history]")
        if "elle_anomalies_count" in self.measure and self.workload.history != "list_append":
            raise ValueError("elle_anomalies_count is measured, so workload.history must be list_append")
        if self.fault.during is not None and self.fault.type != "process_kill":
            raise ValueError("fault.during is only defined for process_kill")
        if self.workload.contended_share is not None and "contended_table" not in self.requires:
            raise ValueError("workload.contended_share needs requires: [contended_table]")
        pileup = self.fault.lock_pileup
        if pileup is not None and pileup.table == "contended_table" and self.workload.contended_share is None:
            # a pile-up on a table nobody uses blocks nobody: the fault would test nothing
            raise ValueError("lock_pileup needs workload.contended_share, so the table it locks has users")
        if pileup is not None and pileup.table == "tpcc_stock" and self.workload.profile != "tpcc":
            raise ValueError("lock_pileup.table tpcc_stock needs workload.profile tpcc, so the table it locks has users")
        reports = self.fault.analytics_load
        if reports is not None:
            # the reports read the TPC-C tables, as a login of their own with its own limits
            if self.workload.profile != "tpcc":
                raise ValueError("analytics_load needs workload.profile tpcc: the reports read the TPC-C tables")
            if "analytics_sessions" not in self.requires:
                raise ValueError("analytics_load needs requires: [analytics_sessions]")
            if "analytics_login" not in self.needs_infra:
                raise ValueError("analytics_load needs needs_infra: [analytics_login] (the operator's report login)")
            if reports.index_sessions and (self.workload.tpcc is None or self.workload.tpcc.active_warehouses is None):
                raise ValueError("analytics_load.index_sessions read the warehouses the workload does not use, so "
                                 "workload.tpcc.active_warehouses must be set")
        leak = self.fault.connection_leak
        if leak is not None:
            # the leaker logs in as its own login with a connection limit; 2b locks rows the clerks use
            if "connection_leak" not in self.requires:
                raise ValueError("connection_leak needs requires: [connection_leak]")
            if "leak_login" not in self.needs_infra:
                raise ValueError("connection_leak needs needs_infra: [leak_login] (the operator's leaking login)")
            if leak.mode == "open_transactions" and self.workload.profile != "tpcc":
                raise ValueError("connection_leak open_transactions needs workload.profile tpcc: it locks district rows")
            if (leak.mode == "open_transactions" and leak.warehouse == "unused"
                    and (self.workload.tpcc is None or self.workload.tpcc.active_warehouses is None)):
                raise ValueError("connection_leak warehouse: unused needs workload.tpcc.active_warehouses, so some "
                                 "warehouses are left to the leak alone")
        if self.internal and self.environment.env_sensitive:
            raise ValueError("an internal scenario is not a Framework §7.3 environment-sensitive row")

        # The TPC-C workload is judged on what it exists to prove (docs/tpcc-workload-guide.md 10.3):
        # a scenario file that selects it must gate those measures, so a partial commit can never
        # be reported while the run passes. (--tpcc-warehouses adds them: hooks.with_tpcc_workload.)
        if self.workload.profile == "tpcc":
            missing_gates = [g for g in workload_contract.TPCC_GATES if g not in self.accept]
            if missing_gates:
                raise ValueError(f"profile tpcc needs these accept predicates: {missing_gates}")

        # Every accept predicate must be computed from declared measures.
        declared = set(self.measure)
        for text in self.accept:
            missing = predicates.parse(text).names - declared
            if missing:
                raise ValueError(f"accept {text!r} references undeclared measures {sorted(missing)}")

        _reject_environment_leak(self)
        return self

    @property
    def accept_predicates(self) -> list[predicates.Predicate]:
        return [predicates.parse(t) for t in self.accept]

    @property
    def abort_predicates(self) -> list[predicates.Predicate]:
        return [predicates.parse(t) for t in self.abort_if]

    @property
    def number(self) -> int:
        m = SCENARIO_ID_RE.match(self.id)
        assert m is not None
        return int(m["num"])

    @property
    def internal(self) -> bool:
        """Ours, not a row of the Framework (`NL-N-I03`): kept out of check 2 and check 6."""
        m = SCENARIO_ID_RE.match(self.id)
        return bool(m and m["internal"])


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, BaseModel):
        value = value.model_dump()
    if isinstance(value, dict):
        return [s for v in value.values() for s in _strings(v)]
    if isinstance(value, (list, tuple)):
        return [s for v in value for s in _strings(v)]
    return []


def _reject_environment_leak(scenario: Scenario) -> None:
    for text in _strings(scenario.model_dump(exclude={"fault": {"driver"}})):
        if _IPV4_RE.search(text):
            raise ValueError(f"scenario contains an address ({text!r}); hosts belong in envs/")
        tokens = set(re.findall(r"[a-z0-9_]+", text.lower()))
        leaked = tokens & FORBIDDEN_ENV_TOKENS
        if leaked:
            raise ValueError(f"scenario names driver/environment {sorted(leaked)}; drivers belong in envs/")


# --- loading -----------------------------------------------------------------------------


@dataclass
class LoadError:
    path: Path
    message: str


@dataclass
class Catalog:
    scenarios: dict[str, Scenario] = field(default_factory=dict)
    errors: list[LoadError] = field(default_factory=list)


def load_scenario(path: Path) -> Scenario:
    with path.open() as fh:
        data = yaml.safe_load(fh)
    scenario = Scenario.model_validate(data)
    if path.stem != scenario.id:
        raise ValueError(f"file name {path.name} must be {scenario.id}.yaml")
    return scenario


def load_catalog(root: Path = CATALOG_ROOT) -> Catalog:
    catalog = Catalog()
    for tier_dir in ("NL", "CL", "DX"):
        for path in sorted((root / tier_dir).glob("*.yaml")):
            try:
                scenario = load_scenario(path)
            except (ValidationError, ValueError, yaml.YAMLError) as exc:
                catalog.errors.append(LoadError(path, str(exc)))
                continue
            if scenario.id in catalog.scenarios:
                catalog.errors.append(LoadError(path, f"duplicate id {scenario.id}"))
                continue
            catalog.scenarios[scenario.id] = scenario
    return catalog


# --- the six checks (Framework §13.7) ----------------------------------------------------


class Reference(_Model):
    """Declared figures from the Framework document that the catalog must reconcile to."""

    arch_sections: list[str]
    categories: dict[Category, dict[str, int]]  # {count, P0, P1, P2}
    tiers: dict[Tier, dict[str, int]]
    total: dict[str, int]
    env_sensitive: list[ScenarioId]
    runs: int
    framework_sections: list[str]


def load_reference(path: Path = CATALOG_ROOT / "reference.yaml") -> Reference:
    with path.open() as fh:
        return Reference.model_validate(yaml.safe_load(fh))


@dataclass
class CheckResult:
    number: int
    name: str
    passed: bool
    detail: list[str]


def run_checks(catalog: Catalog, reference: Reference, *, complete: bool = True) -> list[CheckResult]:
    """The six checks. `complete=False` is for the build-out period (Arch §16), while only part
    of the Framework catalog is authored: checks 1, 3, 4 and 5 are unchanged; check 2 reports
    gaps without failing; check 6 still fails on anything authored that CONTRADICTS the
    Framework (more scenarios or P0s than declared, a wrong env_sensitive flag, too many runs)
    but not on what is merely not written yet. The release gate always uses complete=True.

    Internal scenarios (`NL-N-I03`) are checked like any other by checks 1, 3, 4 and 5; checks
    2 and 6 compare the catalog with the Framework's own rows, so they see Framework rows only."""
    s = catalog.scenarios
    framework_rows = {sid: sc for sid, sc in s.items() if not sc.internal}
    return [
        _check1_wellformed(catalog),
        _check2_contiguity(framework_rows, complete=complete),
        _check3_falsifiability(s),
        _check4_scenario_refs(s),
        _check5_section_refs(s, reference),
        _check6_reconciliation(framework_rows, reference, complete=complete),
    ]


def _check1_wellformed(catalog: Catalog) -> CheckResult:
    detail = [f"{e.path.name}: {e.message}" for e in catalog.errors]
    return CheckResult(1, "Row well-formedness", not detail, detail)


def _check2_contiguity(s: dict[str, Scenario], *, complete: bool = True) -> CheckResult:
    by_cat: dict[str, list[int]] = defaultdict(list)
    for sc in s.values():
        by_cat[sc.category].append(sc.number)
    detail = []
    for cat, nums in sorted(by_cat.items()):
        expected = list(range(1, max(nums) + 1))
        missing = sorted(set(expected) - set(nums))
        if missing:
            detail.append(f"{cat}: missing {', '.join(f'{cat}-{n:02d}' for n in missing)}")
    return CheckResult(2, "ID contiguity", not detail or not complete, detail)


def _check3_falsifiability(s: dict[str, Scenario]) -> CheckResult:
    detail = []
    for sc in s.values():
        for text in sc.accept:
            try:
                predicates.parse(text)
            except predicates.PredicateError as exc:
                detail.append(f"{sc.id}: {exc}")
    return CheckResult(3, "Criterion falsifiability", not detail, detail)


def _check4_scenario_refs(s: dict[str, Scenario]) -> CheckResult:
    detail = []
    for sc in s.values():
        refs = set(sc.see_also) | set(SCENARIO_REF_RE.findall(sc.description or ""))
        for ref in sorted(refs - set(s)):
            detail.append(f"{sc.id}: references undefined scenario {ref}")
    return CheckResult(4, "Scenario cross-references", not detail, detail)


def _check5_section_refs(s: dict[str, Scenario], ref: Reference) -> CheckResult:
    known = {"Framework": set(ref.framework_sections), "Arch": set(ref.arch_sections)}
    detail = []
    for sc in s.values():
        for document, sec in SECTION_REF_RE.findall(sc.description or ""):
            if not document:
                detail.append(f"{sc.id}: §{sec} does not say which document -- "
                              f"cite it as 'Framework §{sec}' or 'Arch §{sec}'")
                continue
            name = "Framework" if document == "Framework" else "Arch"
            if sec not in known[name]:
                detail.append(f"{sc.id}: {name} §{sec} does not resolve to a heading in that document")
    return CheckResult(5, "Section cross-references", not detail, detail)


def _check6_reconciliation(s: dict[str, Scenario], ref: Reference, *, complete: bool = True) -> CheckResult:
    detail = []
    pending: list[str] = []  # not yet authored: a failure only for the complete catalog
    # The reference must be internally consistent first. Framework §9 gives count and P0 per
    # category; P1/P2 only per tier (§5).
    prefix_of = {v: k for k, v in TIER_OF_PREFIX.items()}
    for tier, figures in ref.tiers.items():
        cats = [v for c, v in ref.categories.items() if c.startswith(prefix_of[tier])]
        for key in ("count", "P0"):
            summed = sum(v[key] for v in cats)
            if summed != figures[key]:
                detail.append(f"reference: {tier} {key} categories sum {summed} != declared {figures[key]}")
        if figures["P0"] + figures["P1"] + figures["P2"] != figures["count"]:
            detail.append(f"reference: {tier} priority split does not sum to {figures['count']}")
    for key in ("count", "P0", "P1", "P2"):
        if sum(t[key] for t in ref.tiers.values()) != ref.total[key]:
            detail.append(f"reference: tier {key} sum != total {ref.total[key]}")

    # catalog rows against the declared figures
    cat_count = Counter(sc.category for sc in s.values())
    cat_p0 = Counter(sc.category for sc in s.values() if sc.priority == "P0")
    for cat, fig in sorted(ref.categories.items()):
        if cat_count[cat] > fig["count"] or cat_p0[cat] > fig["P0"]:
            detail.append(f"{cat}: {cat_count[cat]} scenarios / {cat_p0[cat]} P0 authored, "
                          f"framework declares {fig['count']} / {fig['P0']}")
        elif cat_count[cat] != fig["count"]:
            pending.append(f"{cat}: {cat_count[cat]} scenarios authored, framework declares {fig['count']}")
        elif cat_p0[cat] != fig["P0"]:
            detail.append(f"{cat}: {cat_p0[cat]} P0, framework declares {fig['P0']}")
    prio = Counter(sc.priority for sc in s.values())
    for key in ("P0", "P1", "P2"):
        if prio[key] > ref.total[key]:
            detail.append(f"total {key}: {prio[key]} authored, framework declares {ref.total[key]}")
        elif prio[key] != ref.total[key]:
            pending.append(f"total {key}: {prio[key]} authored, framework declares {ref.total[key]}")

    sensitive = {sc.id for sc in s.values() if sc.environment.env_sensitive}
    declared_sensitive = set(ref.env_sensitive)
    for sid in sorted(sensitive - declared_sensitive):
        detail.append(f"{sid}: marked env_sensitive but Framework §7.3 does not list it")
    for sid in sorted((declared_sensitive & set(s)) - sensitive):
        detail.append(f"{sid}: Framework §7.3 lists it env_sensitive but the catalog does not")

    runs = sum(len(sc.environment.classes) if sc.environment.env_sensitive else 1 for sc in s.values())
    if runs > ref.runs:
        detail.append(f"run plan: {runs} environment-qualified runs, framework declares {ref.runs}")
    elif runs != ref.runs:
        pending.append(f"run plan: {runs} environment-qualified runs, framework declares {ref.runs}")
    passed = not detail and (not pending or not complete)
    return CheckResult(6, "Numeric reconciliation", passed, detail + pending)


def main(argv: list[str] | None = None) -> int:
    """CI entry point (Arch §4.1, §14: the checks run on every catalog change and block merge).

        python -m catalog.schema             # release gate: the complete Framework catalog
        python -m catalog.schema --partial   # build-out: authored rows must not contradict it
    """
    import argparse

    ap = argparse.ArgumentParser(description="Run the six catalog checks (Framework §13.7).")
    ap.add_argument("--partial", action="store_true",
                    help="catalog is still being authored: report, but do not fail on, rows not yet written")
    args = ap.parse_args(argv)
    results = run_checks(load_catalog(), load_reference(), complete=not args.partial)
    for r in results:
        print(f"{r.number} {r.name:<28} {'PASS' if r.passed else 'FAIL'}")
        for d in r.detail:
            print(f"    {d}")
    return 0 if all(r.passed for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
