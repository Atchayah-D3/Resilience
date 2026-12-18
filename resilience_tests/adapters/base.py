"""Target adapters (Arch §8): the only place in the harness that knows what a database is.

Everything above this line -- orchestrator, workload driver, probes, markers, analysis --
speaks to a database only through these two interfaces, so a new engine is a new adapter
rather than a change to the framework.

An adapter declares what it can do. A capability it does not have is reported as
NOT_APPLICABLE, never as zero: a scenario whose acceptance criteria depend on a missing
capability fails rather than passing on a measurement nobody took.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, ClassVar

from resilience_tests.control.profile import DbEndpoint, Node


class Capability(str, Enum):
    """What an engine can offer. The names are the catalog's vocabulary (catalog/schema.py):
    a scenario lists what it requires, and the run plan skips engines that lack it."""

    TRANSACTIONAL_MARKERS = "transactional_markers"
    WORKLOAD_CHURN = "workload_churn"
    STRUCTURAL_INTEGRITY_CHECK = "structural_integrity_check"
    PAGE_CHECKSUMS = "page_checksums"
    DURABILITY_SETTINGS = "durability_settings"
    LIST_APPEND_HISTORY = "list_append_history"
    TPCC_WORKLOAD = "tpcc_workload"
    CONTENDED_TABLE = "contended_table"
    ANALYTICS_SESSIONS = "analytics_sessions"
    CONNECTION_LEAK = "connection_leak"
    LOGICAL_BACKUP = "logical_backup"
    PHYSICAL_BACKUP = "physical_backup"


class TransactionOutcome(str, Enum):
    """Arch §6.2, §7.1 -- the :fail-versus-:info rule.

    DEFINITELY_ABORTED is only for an error the server returned to say the transaction did
    not happen. A timeout, a reset connection or a killed server is UNKNOWN: the database is
    permitted to have committed it or not, and treating that as a failure produces confident,
    wrong results.
    """

    COMMITTED = "committed"
    DEFINITELY_ABORTED = "definitely_aborted"
    UNKNOWN = "unknown"


# One micro-operation of a list-append transaction: ("r", key, list-or-None) or
# ("append", key, value). The vocabulary is Elle's, not an engine's.
MicroOp = tuple[str, int, Any]


@dataclass(frozen=True)
class IntegrityResult:
    structural_errors: int | None      # None when the engine has no structural checker
    checksum_failures: int | None      # None when the engine has no page checksums
    raw_output: str = ""
    detail: dict[str, Any] = field(default_factory=dict)


class DatabaseSession(ABC):
    """One client connection. The workload and the probes use nothing else."""

    @abstractmethod
    async def commit_marker(self, seq: int, marker_id: str) -> TransactionOutcome:
        """One marker transaction: begin, record the marker, commit. Returns how it ended --
        the caller must not have to interpret engine-specific exceptions."""

    async def commit_marker_with_churn(self, seq: int, marker_id: str, churn_key: int,
                                       replace: bool) -> TransactionOutcome:
        """The marker transaction of `commit_marker`, plus UPDATE/DELETE traffic against a
        bounded side table, in the SAME transaction (workload profile `mixed`).

        The marker table stays append-only -- the RPO arithmetic is `acked - in_db`, which only
        holds if markers are never rewritten. The churn table is what produces dead tuples, and
        it is the one bloat is measured on: its live row count is held constant, so growth in
        its bytes is garbage that was never reclaimed and nothing else.

        Engines without Capability.WORKLOAD_CHURN inherit this refusal."""
        raise NotImplementedError(f"{type(self).__name__} does not implement the churn workload")

    async def commit_marker_list_append(self, seq: int, marker_id: str, read_key: int,
                                        append_key: int) -> tuple[TransactionOutcome, list[MicroOp]]:
        """The marker transaction of `commit_marker`, plus Elle's list-append micro-operations
        in the SAME transaction, at the isolation level Elle is told to check (Arch §10.3):

            read list `read_key`; append `seq` to list `append_key`; read list `append_key`

        Returns the outcome and the micro-operations as executed -- each read carries the
        list the database actually returned (None for a list that does not exist yet). The
        history is evidence only if the reads are real; nothing here may be filled in from
        what the client expected.

        Engines without Capability.LIST_APPEND_HISTORY inherit this refusal."""
        raise NotImplementedError(f"{type(self).__name__} does not implement the list-append workload")

    async def commit_marker_with_contended_row(self, seq: int, marker_id: str, key: int) -> TransactionOutcome:
        """The marker transaction of `commit_marker`, plus a read and an update of row `key` of
        the shared contended table, in the SAME transaction (workload.contended_share). The
        transaction never gives up on a lock by itself: a wait it meets is measured as latency,
        whatever lock timeout the role or server carries.

        Engines without Capability.CONTENDED_TABLE inherit this refusal."""
        raise NotImplementedError(f"{type(self).__name__} does not implement the contended-table workload")

    async def tpcc_execute(self, txn_type: str, inputs: Mapping[str, Any],
                           marker: tuple[int, str] | None) -> tuple[str, dict[str, Any], str | None]:
        """One TPC-C transaction as ONE call (docs/tpcc-workload-proposal.md 6.2): `txn_type` and
        `inputs` as tpcc/inputs.py makes them; `marker` = (seq, uuid) for a write transaction,
        whose marker row is saved in the same transaction. Returns (outcome, journal, sqlstate):
          outcome  contract outcome: committed / business_rollback / definitely_aborted / unknown
          journal  what the "committed" journal line records (New-Order: w, d, o_id, ol_cnt)
          sqlstate the server's error code when it rolled back, else None
        Engines without Capability.TPCC_WORKLOAD inherit this refusal."""
        raise NotImplementedError(f"{type(self).__name__} does not implement the TPC-C workload")

    @abstractmethod
    async def try_write(self) -> bool:
        """A single small write, for the write prober. True when it succeeded."""

    @abstractmethod
    async def ping(self) -> bool:
        """A single read, for the read prober."""

    @abstractmethod
    async def close(self) -> None: ...

    async def abandon(self, wait_s: float) -> None:
        """Give up on the statement this session's caller stopped waiting for (the workload's
        TXN_TIMEOUT_S): ask the server to stop it, then close, waiting at most `wait_s`; cut the
        connection if the server does not answer in time. Closing alone ends only the client's
        side: a server process waiting for a lock does not notice, keeps its connection slot and
        its place in the lock queue, and may still commit the statement when the lock is granted.
        Default (an engine with no cancel): close()."""
        await self.close()

    @property
    @abstractmethod
    def is_closed(self) -> bool: ...


class CoreAdapter(ABC):
    """What every engine provides: sessions for the workload and probes, the marker protocol's
    state, and the evidence every run records and gates on (settings, integrity, logs).

    A default here, and in the fault-support interfaces below, never returns a value that reads
    as an observation. It either refuses (NotImplementedError), or returns an explicit "cannot
    tell" (None, `supported: False`, `in_progress: False` with a note) that its caller turns
    into NOT_MEASURED or an abort -- an engine that has not implemented something can never
    make a run pass on an answer nobody measured."""

    engine: ClassVar[str]
    capabilities: ClassVar[frozenset[Capability]]
    # Roles or privileges the harness granted itself on the target in prepare_harness_state;
    # disclosed with every run (they persist after it).
    harness_grants: Sequence[str] = ()

    def __init__(self, node: Node) -> None:
        self.node = node

    def has(self, capability: Capability) -> bool:
        return capability in self.capabilities

    # --- client sessions -------------------------------------------------------------

    @abstractmethod
    async def session(self, endpoint: DbEndpoint | None = None, timeout_s: float = 5.0,
                      settings: Mapping[str, str] | None = None) -> DatabaseSession:
        """Open a session. `endpoint` defaults to the node's client endpoint. `settings`: session
        settings this connection sets for itself (docs/tpcc-contract.md §1, e.g. lock_timeout);
        never a role or server setting. The workload passes it only when the scenario has some."""

    # --- state the harness needs ------------------------------------------------------

    @abstractmethod
    async def prepare_harness_state(self) -> None:
        """Create whatever the marker protocol needs, and clear state from previous runs. Today's
        scenario init: the workload's part and the scenario's part below, together."""

    async def prepare_workload_state(self) -> None:
        """The workload's part (specs/007): the tables the workload writes -- the marker table, the
        churn table, the Elle lists -- created if missing, emptied and seeded. Done once, by the
        common workload at its start; never by a scenario while that workload runs. Default: the
        whole of prepare_harness_state (at the workload's start nothing else may run)."""
        await self.prepare_harness_state()

    async def prepare_scenario_state(self) -> None:
        """The scenario's part (specs/007): the harness's own needs (grants, objects) and what an
        earlier scenario's fault left behind -- never a table the workload writes. For a scenario
        that attaches to the running common workload instead of prepare_harness_state."""
        raise NotImplementedError(f"engine {self.engine!r}: prepare_scenario_state is not built")

    @abstractmethod
    async def marker_ids(self) -> set[str]:
        """Every marker present after recovery -- the `db` set of the RPO arithmetic."""

    async def marker_snapshot(self, path: Any) -> dict[str, Any]:
        """For a scenario attached to the running common workload (specs/007): the markers and,
        when the TPC-C data exists, its order count (`current_orders`, sum of D_NEXT_O_ID - 1),
        read in ONE snapshot while the workload keeps writing -- so the journals cut at that
        moment can be compared with both. The markers are streamed to `path` (sorted as text with
        the C collation, one per line, gzip -- as markers_db.txt.gz), never held in memory: a long
        run at a high rate has millions. Returns {"file", "count", "sha256", "current_orders",
        "snapshot_wall"}: the wall time just after the snapshot was taken (its first query), not
        after the markers were read."""
        raise NotImplementedError(f"engine {self.engine!r}: marker_snapshot is not built")

    @abstractmethod
    async def sentinel(self, table: str, hostname: str) -> dict[str, Any] | None:
        """The operator-created sentinel row (Arch §15). Adapters never create it."""

    # --- what the harness reports and gates on ----------------------------------------

    @abstractmethod
    async def durability_settings(self) -> dict[str, str]:
        """Engine-specific settings recorded as evidence in every run."""

    @abstractmethod
    async def certification_blockers(self) -> list[str]:
        """Conditions under which this engine must refuse to certify a result -- e.g. page
        checksums disabled (Framework §16.2, NL-I-09). Empty list means nothing blocks."""

    async def storage_footprint(self) -> dict[str, Any]:
        """On-disk footprint right now: bytes, live and dead rows, write-ahead log size, and
        whatever bound the engine itself declares for that log. Sampled before and after each
        crash cycle so growth the workload does not explain becomes visible (Framework
        NL-C-05, "no cumulative bloat"). An engine that cannot report this returns {}."""
        return {}

    # Live rows the churn table holds, and therefore the key space the workload may address.
    # The driver reads it from here rather than keeping its own copy: a mismatch would mean
    # UPDATEs that match no row, leaving the bloat measurement silently flat -- the exact
    # failure the churn workload exists to prevent.
    churn_key_space: int = 0

    # Rows of the contended table, and therefore the key space a contended transaction may
    # address (workload.contended_share). Read by the driver for the same reason as above.
    contended_key_space: int = 0

    async def prepare_contended_table(self) -> dict[str, Any]:
        """Create the contended table if it is not there and seed its rows; it is kept between
        runs. Called by the workload before it starts when workload.contended_share is set.
        Engines without Capability.CONTENDED_TABLE inherit this refusal."""
        raise NotImplementedError(f"{type(self).__name__} has no contended table")

    async def redo_distance_bytes(self) -> int | None:
        """Write-ahead log bytes between the last checkpoint's redo point and now: exactly the
        work a crash at this instant would leave to replay. Sampled immediately before each
        kill so a recovery time can be read against the work it actually did, rather than
        compared with another cycle that happened to crash with less outstanding.

        None when the engine cannot report it, or the role may not read it."""
        return None

    async def mark_integrity_baseline(self) -> dict[str, Any]:
        """Record integrity counters before the run, so `integrity_check` reports what happened
        during THIS run rather than since the counters were last reset. Returns the baseline as
        evidence. Engines with no cumulative counters need not override it."""
        return {}

    @abstractmethod
    async def integrity_check(self, timeout_s: float) -> IntegrityResult:
        """Structural and checksum verification, as far as the engine supports it. Counters
        are reported relative to `mark_integrity_baseline` when it was called."""

    # Relations deliberately damaged by the fault, left out of the run's whole-database
    # integrity check so that check still answers "is everything ELSE intact?". The damaged
    # relation is checked on its own (CorruptionSupport.amcheck_relation), where a finding is
    # the expected result.
    integrity_exclusions: tuple[str, ...] = ()

    def exclude_from_integrity_check(self, relations: Sequence[str]) -> None:
        """Leave these relations out of every later `integrity_check` of this adapter."""
        self.integrity_exclusions = tuple(relations)

    async def quick_integrity_check(self) -> dict[str, Any]:
        """A fast inter-cycle checksum check to localize corruptions to the cycle that caused them.
        {} when the engine has no quick check: no inter-cycle evidence, nothing gated on it."""
        return {}

    # Read -- never write -- the engine's configuration, so the run can say what it was
    # measured against.

    async def config_deviations(self) -> dict[str, str] | None:
        """Configuration currently active on the database that diverges from the deployment's
        own files (e.g. settings in postgresql.auto.conf): {} when there is none, None when the
        engine cannot tell -- which is disclosed, never reported as "none"."""
        return None

    @abstractmethod
    async def server_version(self) -> str: ...

    def fault_detection_log_patterns(self) -> tuple[str, ...]:
        """Regexes matching this engine's own log lines that evidence THIS PROCESS noticing a
        fault -- the signal MTTD is measured from (Framework §6.2: detection is unconditional).

        Only lines the faulted process itself can still write belong here. A process killed
        with SIGKILL writes nothing, so for that fault there is no detection signal and MTTD
        is NOT_MEASURED -- which is the honest answer. Lines written by the REPLACEMENT
        process as it starts recovering belong in `recovery_start_log_patterns`; counting
        those as detection would report a restart as if it were detection."""
        return ()

    def recovery_start_log_patterns(self) -> tuple[str, ...]:
        """Regexes matching the lines a replacement process writes when it begins recovering
        (e.g. crash recovery after an unclean stop). Reported as `recovery_started_s`."""
        return ()

    async def activity_snapshot(self) -> dict[str, Any]:
        """One read-only snapshot of database activity: connections by state, wait events, lock
        waiters, longest transaction, autovacuum workers, WAL position, checkpoint counters,
        transaction / cache / temporary-file / deadlock counters, dead and live rows. Counters
        are cumulative. An engine that cannot tell refuses, and the sampler says so once."""
        raise NotImplementedError(f"{type(self).__name__} cannot report database activity")

    async def close_activity(self) -> None:
        """Close whatever activity_snapshot() keeps open. Nothing by default."""

    async def state_fingerprint(self) -> dict[str, Any]:
        """Read only: what a calibration of normal depends on in the database itself
        (calibration.py): {"engine": version text, "settings": {name: value} of every setting the
        operator configured (configuration files, command line), "database_bytes": the database's
        size, "dead_share": dead rows / all rows of the user tables, "vacuum": per user table
        {"table", "dead", "trigger": the dead rows at which autovacuum vacuums it, "vacuuming": a
        vacuum runs on it now, "since_vacuum_s": seconds since its last vacuum, None if never}}."""
        raise NotImplementedError(f"{type(self).__name__} cannot describe its state for a calibration")

    async def watched_sessions(self, apps: Sequence[str], backend_types: Sequence[str],
                               application_name: str) -> list[dict[str, Any]]:
        """Read only: the server's sessions whose application name is one of `apps` and its
        processes of one of `backend_types`, each as {"pid", "app", "type", "state", "wait"}, for
        a sampler that follows them by process id. One connection (named `application_name`) is
        kept for the purpose; a lost one is dropped and raised as ConnectionError, and the next
        call connects again (the server may be restarting)."""
        raise NotImplementedError(f"{type(self).__name__} cannot list sessions")

    async def close_watched_sessions(self) -> None:
        """Close whatever watched_sessions() keeps open. Nothing by default."""

    def crash_restart_log_patterns(self) -> tuple[str, ...]:
        """Regexes matching the lines this engine logs when a server process crashes and every
        session is ended and restarted although the main process keeps running -- a restart
        its start time does not show. () when the engine cannot tell."""
        return ()

    def lock_wait_log_patterns(self) -> tuple[str, ...]:
        """Regexes matching the line this engine logs when a session has waited for a lock
        longer than its reporting threshold. () when the engine logs none."""
        return ()


class SessionFaultSupport:
    """Faults held in the database's own sessions: a session left idle in a transaction
    (NL-M-05), a connection flood (NL-R-04) and a lock pile-up behind a schema change
    (NL-N-I03)."""

    async def observe_lock_settings(self) -> dict[str, str]:
        """Read only: the settings that decide how a lock pile-up plays out (lock and statement
        timeouts, deadlock checking, lock-wait logging, connection limit)."""
        return {}

    async def start_lock_pileup(self, *, blocker: str, ddl: str, ddl_lock_timeout_s: float,
                                ddl_after_s: float, table: str = "contended_table",
                                blocker_wait_s: float = 600.0) -> dict[str, Any]:
        """Start a lock pile-up on `table` (the catalog's lock_pileup.table: "contended_table"
        or "tpcc_stock") and return at once, the pile-up in
        progress: with `blocker` "long_read" a tagged session holds a read open and the
        schema change `ddl` follows `ddl_after_s` later on a second tagged session, whose lock
        timeout is `ddl_lock_timeout_s` (0: none); with "none" the schema change starts at
        once; with "anti_wraparound_autovacuum" the table's own storage parameters make the
        engine start an anti-wraparound vacuum on it (waited for up to `blocker_wait_s`), and
        the schema change follows `ddl_after_s` after the vacuum was seen.
        {"supported": True, "t0_mono_ns", ...} once the engine itself shows it running.
        An engine that does not implement it refuses: the fault is then not applied."""
        raise NotImplementedError(f"{type(self).__name__} cannot pile up locks behind a schema change")

    async def lock_pileup_state(self) -> dict[str, Any]:
        """The pile-up as it stands: whether the schema change was issued and how it ended
        (`ddl_outcome`: None while it runs or waits, "lock_timeout", "completed", "cancelled",
        "error"), when (`ddl_issued_mono_ns`, `ddl_ended_mono_ns`), whether the blocking chain
        was seen from the engine (`chain_confirmed`: True/False/None) and the largest queue
        (`queue_max`). An engine that cannot tell refuses."""
        raise NotImplementedError(f"{type(self).__name__} cannot report a lock pile-up")

    async def end_lock_pileup(self) -> dict[str, Any]:
        """Release the pile-up from the sessions holding it: end the blocker, let a waiting
        schema change finish or cancel one still running, close both sessions. Idempotent.
        An engine that never started one has nothing to end: {}."""
        return {}

    async def revert_lock_pileup(self) -> dict[str, Any]:
        """End every session the pile-up tagged, wherever it came from (a fresh adapter: the
        kill switch after a crash), remove what its schema change added to the contended
        table, and -- where the pile-up set a table's storage parameters for an
        anti-wraparound vacuum -- stop that vacuum and reset the parameters. Idempotent. An
        engine that cannot pile up locks has nothing to revert: {}."""
        return {}

    async def lock_pileup_leftovers(self) -> dict[str, Any]:
        """Read only: {"sessions": tagged pile-up sessions still open, "probe_columns": probe
        columns still on a pile-up table, "table_options": storage parameters the pile-up set
        still on a pile-up table, "blocker_vacuums": anti-wraparound vacuums still running on a
        pile-up table}. An engine that cannot tell refuses."""
        raise NotImplementedError(f"{type(self).__name__} cannot report what a lock pile-up left behind")

    async def observe_idle_transaction_settings(self) -> dict[str, str]:
        """The setting that decides whether an idle-in-transaction session is ended (NL-M-05)."""
        return {}

    def idle_session_timeout_s(self, observed: dict[str, str]) -> float:
        """The engine's idle-in-transaction timeout in seconds, from the settings
        `observe_idle_transaction_settings` returned; 0.0 when it is disabled or unknown."""
        return 0.0

    async def inject_idle_transaction(self) -> dict[str, Any]:
        """Inject an open idle-in-transaction holding back the vacuum xmin horizon (NL-M-05).
        An engine that does not implement it refuses: the fault is then not applied."""
        raise NotImplementedError(f"{type(self).__name__} cannot hold a session idle in a transaction")

    async def check_idle_transaction(self, pid: int | None = None) -> dict[str, Any]:
        """Check status of the idle-in-transaction backend: whether it is gone and the harness's
        own session closed (`terminated_by_timeout`), or still open and holding xmin (NL-M-05).
        When the closed session reported why, its error code is `termination_sqlstate`. An
        engine that cannot tell refuses, so the outcome is NOT_MEASURED, never a guess."""
        raise NotImplementedError(f"{type(self).__name__} cannot report the state of an idle-in-transaction session")

    def idle_timeout_log_patterns(self) -> tuple[str, ...]:
        """Regexes matching the line this engine logs when it ends a session because of its
        idle-in-transaction timeout. Evidence of WHY a session ended (NL-M-05 path A)."""
        return ()

    idle_timeout_sqlstates: tuple[str, ...] = ()  # error codes with the same meaning

    async def probe_vacuum_horizon(self) -> dict[str, Any]:
        """Run the engine's vacuum on the churn table while the idle session is still open and
        report whether it found dead tuples it was NOT ALLOWED to remove (`dead_not_removable`)
        and the cutoff it used (`removable_cutoff`). This is direct evidence that the vacuum
        horizon is pinned. Default: not supported."""
        return {"supported": False}

    async def close_idle_transaction(self) -> dict[str, Any]:
        """Cleanly terminate or rollback any active idle-in-transaction connection injected
        during fault testing (NL-M-05). Must be idempotent. An engine that cannot hold one has
        nothing to close: {}."""
        return {}

    async def evaluate_vacuum_bloat(self) -> dict[str, Any]:
        """Dead-tuple counters on the churn table, as context for NL-M-05. Default: none."""
        return {}

    async def exhaust_connections(self, hold_s: float) -> dict[str, Any]:
        """NL-R-04: open max_connections + 50% sessions, hold them for `hold_s`, release them,
        and confirm a new session is accepted afterwards. An engine that does not implement it
        refuses: an empty answer would read as a flood that was applied."""
        raise NotImplementedError(f"{type(self).__name__} cannot flood its connections")

    async def revert_exhaust_connections(self) -> dict[str, Any]:
        """Terminate any flood session still open on the server, wherever it came from --
        including a harness process that died mid-hold. Must work from a fresh adapter (the
        kill switch has no other). An engine that cannot flood has nothing to release: {}."""
        return {}


class OperationSupport:
    """Operations a fault must land inside (`fault.during`): a checkpoint (NL-C-02), a large
    transaction (NL-C-03), a concurrent index build (NL-C-06), an autovacuum worker (NL-M-03).

    `start_*` launches the operation on its own session and returns only once the engine
    itself reports it in progress: {"in_progress": True, ...}. Anything else -- including an
    engine that does not implement it -- aborts the run before the fault: a kill that missed
    the operation would test nothing and must never be reported as a pass."""

    # Create what a `during` operation needs, in init, before the baseline is measured. The
    # `during` behaviour asks for its own objects. Default: nothing.

    async def prepare_checkpoint_objects(self) -> dict[str, Any]:
        """A table whose pages the checkpoint will be writing when the fault lands."""
        return {}

    async def prepare_index_build_objects(self) -> dict[str, Any]:
        """A table to build an index on."""
        return {}

    async def prepare_autovacuum_objects(self) -> dict[str, Any]:
        """A table an autovacuum worker will be vacuuming."""
        return {}

    async def observe_autovacuum_settings(self) -> dict[str, str]:
        """The settings that decide whether and when autovacuum workers run (NL-M-03)."""
        return {}

    async def trigger_checkpoint_and_await_active(self, timeout_s: float = 10.0) -> dict[str, Any]:
        """Trigger a checkpoint under the current workload and wait until the checkpointer is
        actively writing/syncing buffers (not idle), returning checkpointer evidence (PID, wait
        event, active state).

        Used by NL-C-02 to guarantee fault injection lands precisely while the checkpointer
        is active, replacing arbitrary sleep guessing with deterministic state synchronization.

        An engine that does not implement it refuses; the run is then aborted before the
        fault (Arch §8: anything not built refuses)."""
        raise NotImplementedError(f"{type(self).__name__} cannot synchronise with a running checkpoint")

    async def checkpoint_in_flight_at_kill(self, log_lines: Sequence[str]) -> dict[str, Any]:
        """Whether the checkpoint started by `trigger_checkpoint_and_await_active` was still
        unfinished when the process was killed, judged from what the REPLACEMENT process logged
        as it recovered (`log_lines`: the engine's log lines received after T0).

        Returns `in_flight`: True (proven unfinished), False (proven finished before the kill --
        the fault did not land) or None (no evidence either way). Default: None."""
        return {"in_flight": None, "note": "this engine cannot show where crash recovery started"}

    async def change_pages_before_checkpoint(self) -> dict[str, Any]:
        """Leave a known amount of changed-but-unwritten data in memory right before the
        checkpoint of `during: checkpoint`, so the checkpoint lasts long enough for the kill to
        land inside it. Default: not supported -- the run proceeds without it and the
        after-the-fact proof still decides whether the kill landed in time."""
        return {"supported": False}

    async def start_autovacuum_worker(self) -> dict[str, Any]:
        """NL-M-03: give autovacuum real work, then wait for one of THIS instance's autovacuum
        workers to be running and return it as a kill target:
        {"in_progress": True, "kill_target": {"pid", "parent_pid", "title_marker", ...}}."""
        return {"in_progress": False, "note": "not implemented by this engine"}

    async def verify_autovacuum_resumed(self) -> dict[str, Any]:
        """After the final recovery: {"autovacuum_worker_respawned", "relations_eligible",
        "relations_left_unvacuumed" (None when no relation became eligible), ...}. Evidence
        must post-date the last crash recovery."""
        return {}

    async def start_large_transaction(self) -> dict[str, Any]:
        """Begin the large uncommitted transaction of NL-C-03 (Framework §10.2: a 10M-row
        INSERT) and return once it has demonstrably written part of its rows."""
        return {"in_progress": False, "note": "not implemented by this engine"}

    async def verify_large_transaction(self) -> dict[str, Any]:
        """After recovery: {"rows_visible", "parent_rows_visible", "fk_violations"} -- every
        one must be 0 for a transaction that never committed."""
        return {}

    async def start_concurrent_index_build(self) -> dict[str, Any]:
        """Begin the online index build of NL-C-06 and return once the engine reports the
        build phase in progress."""
        return {"in_progress": False, "note": "not implemented by this engine"}

    async def verify_concurrent_index(self) -> dict[str, Any]:
        """After recovery: {"index_left_invalid", "table_readable", "rebuild_succeeds"}."""
        return {}

    async def abandon_background_operation(self) -> dict[str, Any]:
        """Close whatever session `start_*` left open (it was killed with the server).
        Idempotent; never raises."""
        return {}

    async def cleanup_scenario_objects(self) -> dict[str, Any]:
        """Remove objects a `during` operation created (an invalid index, aborted bulk rows),
        so the next run starts clean. Idempotent."""
        return {}


class CorruptionSupport:
    """Data-file corruption (fault type data_corruption, Framework NL-I): the harness-owned
    target relation, the byte to damage, and reading the damaged relation back."""

    # Error codes this engine raises when a read finds a corrupted page.
    corruption_sqlstates: tuple[str, ...] = ()

    async def prepare_corruption_target(self, kind: str = "heap") -> dict[str, Any]:
        """Create (or recreate) the harness-owned relation the fault will corrupt, and say
        where one of its populated pages lives on disk: `relation`, `relation_path` (relative
        to the data directory), `filenode`, `block`, `block_size`, `byte_in_page`, `rows`.

        `kind` is the catalog's fault.relation_kind (`heap`, `btree_index`). For an index the
        target also names `table` (the owning table, which revert drops), `integrity_exclusions`
        and a `page_check` -- {byte_in_page, mask, equals, meaning} -- that the page's own bytes
        must satisfy, read with the database down, before anything is written. A target may
        name `locate` (what it looks for) instead of `byte_in_page`: the byte is then chosen
        from the page itself by `locate_corruption_byte`."""
        raise NotImplementedError(f"{type(self).__name__} cannot host a corruption target")

    def locate_corruption_byte(self, target: dict[str, Any], page: bytes) -> dict[str, Any]:
        """For a target with `locate`: given the page's bytes (read with the database down),
        return {byte_in_page, ...what was found}. Raises ValueError when the page is not what
        the target expects -- the run is then aborted with no byte written."""
        raise NotImplementedError(f"{type(self).__name__} cannot locate a byte in a page")

    async def read_corruption_target(self, attempts: int = 2) -> dict[str, Any]:
        """Read every page of the corruption target, `attempts` times on fresh connections.
        Each attempt records either the rows read or the error (`sqlstate`, `message`, and the
        `block` / `relation_path` the error names)."""
        raise NotImplementedError(f"{type(self).__name__} cannot read a corruption target")

    async def read_index_target(self, attempts: int = 2) -> dict[str, Any]:
        """Read the corruption target's table THROUGH its index, `attempts` times on fresh
        connections. Each attempt records `used_index` (the plan was shown to scan that index;
        None when planning itself failed), and either the error (`sqlstate`, `message`, `block`,
        `relation_path`) or `rows` and `matches_written` (exactly the rows written)."""
        raise NotImplementedError(f"{type(self).__name__} cannot read an index target")

    async def rebuild_corruption_target(self) -> dict[str, Any]:
        """The engine's documented repair for a damaged index (REINDEX): {ok, duration_s,
        error, relation_path_after}."""
        raise NotImplementedError(f"{type(self).__name__} cannot rebuild a corruption target")

    async def amcheck_relation(self, relation: str, timeout_s: float, *,
                               heapallindexed: bool = False) -> dict[str, Any]:
        """The engine's structural checker on ONE relation. `detected`: True when it reported
        the relation damaged, False when it ran clean, None when it could not tell.
        `corrupt_pages`: [{block, relation_path}] for each page it reported unreadable.
        `heapallindexed`: also verify every table row is present in the table's indexes."""
        return {"detected": None, "note": f"{type(self).__name__} has no structural checker"}

    def corruption_log_locations(self, lines: Sequence[str]) -> list[tuple[int, str]]:
        """(block, relation_path) for every log line in which the engine reported reading a
        corrupted page. Used to show no OTHER relation was damaged."""
        return []


class TpccSupport:
    """The TPC-C-like workload (docs/tpcc-workload-proposal.md): its tables in the harness's own
    schema (contract.TPCC_SCHEMA), its loader, its five server-side functions and its
    consistency checks. All TPC-C SQL lives in the engine's adapter (constitution V), so the
    `tpcc` profile itself never sees SQL. An engine declares Capability.TPCC_WORKLOAD only when
    it implements all of it (build step 6); until then the defaults refuse."""

    _tpcc_layout: dict[str, Any] | None = None     # the run's TPC-C layout (set_tpcc_layout)

    async def tpcc_load(self, warehouses: int, *, jobs: int = 4, replace: bool = False,
                        progress: Callable[[str], None] | None = None, seed: int | None = None) -> dict[str, Any]:
        """Create and load the TPC-C data (Clause 4.3) with `warehouses` warehouses, check every
        row count and consistency rule, and only then record the load. Returns what was loaded."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_drop(self) -> bool:
        """Remove every TPC-C object; True when nothing is left."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_order_check(self, orders: Sequence[Mapping[str, Any]]) -> dict[str, int]:
        """The per-order check, in detail: of these New-Orders ({w, d, o_id, ol_cnt} each),
        `missing` have no order row at all, `incomplete` have an order row but not exactly ol_cnt
        lines, or no new-order row although no Delivery has touched them. checked = all given."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_orders_incomplete(self, orders: Sequence[Mapping[str, Any]]) -> int:
        """The per-order check: of these acknowledged New-Orders ({w, d, o_id, ol_cnt} each, from
        the "committed" journal), how many are missing, or lack their new-order row, or do not
        have exactly ol_cnt lines. 0 = every one is complete."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def data_fs_free_bytes(self) -> int | None:
        """Free bytes on the target's data filesystem, or None when it cannot be read."""
        return None

    async def tpcc_clock(self) -> Any:
        """The database's local time as history rows record it: the start of a run's own payments."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_payment_check(self, payments: Any, since: Any) -> dict[str, int]:
        """Confirmed Payments without their history row (written since `since`): {checked, missing}."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_columns(self) -> dict[str, dict[str, int]]:
        """Live and dropped columns of each TPC-C table (the reset before a run, build step 9)."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_checkpoint(self) -> str | None:
        """Flush the reloaded data to disk before the baseline; None, or why it could not run."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_record_capacity(self, tps: float, *, clerks: int | None = None,
                                   active_warehouses: int | None = None) -> None:
        """Store the target's measured maximum TPS (the capacity test, build step 8) in the meta row
        and, with `clerks`, as a capacity record of that layout (clerks, the loaded warehouses,
        `active_warehouses`; None: every warehouse), replacing an earlier record of the same layout."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_capacity_records(self) -> list[dict[str, Any]]:
        """Every stored capacity record: {clerks, warehouses, active_warehouses, tps, measured_at};
        empty when none was stored (or the data is not loaded)."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_cache_bytes(self) -> int | None:
        """The engine's own memory cache in bytes (PostgreSQL: shared_buffers), or None when it
        cannot be read; the TPC-C layout `by_cache` is calculated from it (tpcc/sizing.py)."""
        return None

    def set_tpcc_layout(self, layout: Mapping[str, Any] | None) -> None:
        """The run's TPC-C layout (warehouses, active_warehouses, extra_warehouses), handed over by
        the TPC-C profile in init, so a fault acting on the same data (NL-N-I01's reports) uses the
        same warehouses as the workload."""
        self._tpcc_layout = dict(layout) if layout is not None else None

    def tpcc_layout(self) -> dict[str, Any] | None:
        """The layout handed over by set_tpcc_layout, or None when there is none."""
        return self._tpcc_layout

    async def tpcc_install_functions(self) -> None:
        """Create or replace the five TPC-C transaction functions (before every run, so a newer
        harness brings its functions without reloading the data)."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_data_status(self) -> dict[str, Any]:
        """What is loaded -- {loaded, warehouses, items, loader_version, loaded_orders,
        current_orders, ...} or {loaded: False, reason} -- so a run can refuse missing,
        wrong-sized, grown or differently loaded data."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")

    async def tpcc_consistency(self, rules: Sequence[int], district_sample: int | None = None,
                               seed: int | None = None) -> dict[int, int]:
        """TPC-C consistency rules (Clause 3.3.2) -> number of violations each. With a district
        sample, the rules that read large tables look only at that many random districts."""
        raise NotImplementedError(f"{type(self).__name__} cannot run the TPC-C workload")


class AnalyticsSupport:
    """NL-N-I01, noisy analytics (fault type analytics_load): report sessions of the environment's
    analytics login (node.analytics) read the TPC-C tables back to back next to the workload. An
    engine declares Capability.ANALYTICS_SESSIONS only when it implements all of it; the defaults
    refuse, so a scenario can never run without its reports."""

    async def observe_analytics_settings(self) -> dict[str, str | None]:
        """Read only: the server settings and the report login's own limits that decide how the
        reports play out -- shared_buffers, max_parallel_workers, max_worker_processes,
        max_connections, cpu_cores, role_exists, role_can_login, role_connection_limit,
        role_max_parallel_workers_per_gather, role_work_mem, role_temp_file_limit,
        role_statement_timeout (None: not set for the role); pg_stat_statements (its version, None:
        not installed in the database) and pg_stat_statements_track (None: the library is not
        loaded), which the customers' cache hit ratio needs."""
        raise NotImplementedError(f"{type(self).__name__} cannot run noisy-analytics reports")

    async def start_analytics(self, *, full_table_sessions: int, index_sessions: int, limit_tests: bool,
                              extra_warehouses: tuple[int, int] | None,
                              session_overrides: Mapping[str, str] | None = None,
                              hard_limit_attempts: Mapping[str, str] | None = None,
                              staggered_reports: bool = False) -> dict[str, Any]:
        """Open the report sessions and start their queries; return once every session is open and
        running: {supported: True, t0_mono_ns, sessions, application_name} or {supported: False, error}.

        `session_overrides` (run 1b): before its first report, every session changes these of its
        own settings for the session only and reads them back; `hard_limit_attempts`: one session
        (never limit test 1's) tries to change these, each as a statement on its own. The answers
        are in analytics_state()["overrides"] / ["attempts"]; a refusal never stops a session.
        `staggered_reports` (run 1b): full-table session k (from 0) starts its cycle of reports at
        the (k mod 3)-th report instead of the first."""
        return {"supported": False, "error": f"{type(self).__name__} cannot run noisy-analytics reports"}

    async def analytics_sample(self) -> dict[str, Any]:
        """One read-only sample: report sessions open and active, helpers per report (by leader),
        temporary files and bytes of the database."""
        raise NotImplementedError(f"{type(self).__name__} cannot run noisy-analytics reports")

    async def analytics_state(self) -> dict[str, Any]:
        """The reports so far: per kind of query its counts, outcomes and plan figures; the limit
        tests' outcomes in full."""
        return {"started": False}

    async def stop_analytics(self) -> dict[str, Any]:
        """End the reports of this adapter: every running query cancelled, every session closed."""
        return {"stopped": False}

    async def revert_analytics(self) -> dict[str, Any]:
        """Idempotent, also from a fresh adapter (the kill switch): stop this adapter's reports,
        end every session carrying the reports' tag on the server, and report what is left."""
        raise NotImplementedError(f"{type(self).__name__} cannot run noisy-analytics reports")

    async def analytics_leftovers(self) -> dict[str, Any]:
        """After the run: {sessions: tagged sessions left, temp_files: temporary files left (None:
        unreadable)}."""
        raise NotImplementedError(f"{type(self).__name__} cannot run noisy-analytics reports")

    async def analytics_read_access(self) -> dict[str, Any]:
        """Whether the report login may read what the reports read: {schema: bool, tables:
        {name: bool}}; read with the harness's own connection, never as the login."""
        raise NotImplementedError(f"{type(self).__name__} cannot run noisy-analytics reports")

    async def customer_cache_counters(self) -> dict[str, Any]:
        """Cumulative cache counters. `clerks`: the customers' own pages over every table they
        read, from their TPC-C calls only -- {login, hit, read, calls, by_type: {type: {entries,
        calls, hit, read}}, dealloc, stats_reset} -- or None, with the reason in
        `clerks_unavailable`. Evidence only: `customers` (the TPC-C tables the reports never read)
        and `reports` (the tables they read), {hit, read} each, whoever read them."""
        raise NotImplementedError(f"{type(self).__name__} cannot run noisy-analytics reports")


class ConnectionLeakSupport:
    """NL-N-I02, a leaking application module (fault type connection_leak): sessions of the
    environment's leak login (node.leak), tagged, leak idle connections, open transactions, or a
    storm of logins past the login's CONNECTION LIMIT. An engine declares Capability.CONNECTION_LEAK
    only when it implements all of it; the defaults refuse, so a scenario never runs without it."""

    async def observe_leak_settings(self) -> dict[str, str | None]:
        """Read only, stable values (compared again after the run): max_connections,
        superuser_reserved_connections, reserved_connections, idle_in_transaction_session_timeout,
        idle_session_timeout, log_lock_waits, deadlock_timeout; leak_login, role_exists,
        role_can_login, role_superuser, role_connection_limit, role_<setting> for the role's own
        idle_in_transaction_session_timeout / idle_session_timeout / statement_timeout / lock_timeout
        (None: not set); probe_login, probe_superuser; district_usage, district_select,
        district_update (the leak login's rights for open transactions); cpu_cores."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def leak_slots(self) -> dict[str, int]:
        """Now: {client_backends: client connections open, usable: max_connections minus the
        reserved slots} -- the connection budget."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def start_leak(self, *, mode: str, limit: int, step_s: float, extra_attempts: int, sessions: int,
                         warehouse: int | None, in_flight_cap: int) -> dict[str, Any]:
        """Start the leak as the leak login, every connection tagged: `idle` opens one connection every
        `step_s` until limit + extra_attempts attempts were made and holds what opened; `open_transactions`
        opens `sessions` sessions, each updating its share of `warehouse`'s district rows inside a
        transaction left open (returns once all hold their rows); `storm` fills the limit, then
        waits for set_storm_rate. {supported: True, t0_mono_ns, ...} or {supported: False, error}."""
        return {"supported": False, "error": f"{type(self).__name__} cannot run a connection leak"}

    async def set_storm_rate(self, rate_per_s: float, level: int) -> None:
        """Storm: from now on, login attempts at this rate (never more in flight than the cap),
        counted under `level`; 0 stops the attempts."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def leak_sample(self) -> dict[str, Any]:
        """One read-only sample: client_backends, usable, free; the tagged sessions (pid, role, state,
        has a transaction id, holds rows); sessions blocked by a tagged one; t_mono_ns."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def leak_state(self) -> dict[str, Any]:
        """The leak so far: every attempt (outcome, SQLSTATE, message, seconds), the leaked
        transactions (pid, districts, transaction id, when it went idle, when it was gone and who
        ended it), the storm's levels, the samples taken while it ran."""
        return {"started": False}

    async def stop_leak(self) -> dict[str, Any]:
        """End this adapter's leak: attempts stopped, every leak connection closed (an open
        transaction is rolled back)."""
        return {"stopped": False}

    async def revert_leak(self) -> dict[str, Any]:
        """Idempotent, also from a fresh adapter (the kill switch): stop_leak, then end every tagged
        session on the server; raises if any is left."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def leak_leftovers(self) -> dict[str, Any]:
        """{sessions: tagged sessions still open}."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def leaked_xact_status(self, xids: Sequence[str]) -> dict[str, str | None]:
        """Each transaction id's final status as the database reports it (committed / aborted /
        in progress; None: unknown)."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def probe_connect(self) -> dict[str, Any]:
        """One new connection as the probe login (the other module): {ok, connect_s} or {ok: False,
        connect_s, sqlstate, error, refusal} (no key named `kind`: the result is recorded as an event's data)."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")

    async def storm_pilot(self, *, limit: int, in_flight: Sequence[int], step_s: float,
                          cpu_busy: Any) -> list[dict[str, Any]]:
        """Pilot of the storm: fill the limit, then for each in-flight count make attempts as fast as
        allowed for `step_s`, recording {in_flight, attempts, rate_per_s, cpu_busy_pct, wrong}; close
        everything. `cpu_busy()` returns the harness host's CPU busy % since its previous call."""
        raise NotImplementedError(f"{type(self).__name__} cannot run a connection leak")


class BackupSupport:
    """NL-N-I06b, a full logical backup at peak (fault type logical_backup): the engine's dump tool
    run on the target as the cluster's OS user, every connection tagged so the run and the kill
    switch find exactly them, and read back afterwards. An engine declares Capability.LOGICAL_BACKUP
    only when it implements all of it; the defaults refuse."""

    async def resolve_backup_tools(self) -> tuple[str, str]:
        """The (dump, restore) programs this installation has; raises when it has none."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a logical backup")

    def backup_dump_command(self, dump_dir: str, jobs: int) -> str:
        """The shell command (for RemoteHost.run) that dumps the database into `dump_dir` (created
        by the tool, must not exist) with `jobs` parallel jobs, tagged."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a logical backup")

    async def backup_read_back(self, dump_dir: str, timeout_s: float) -> dict[str, Any]:
        """Read the dump in `dump_dir` back on the target, restoring nothing: {bytes (its size, None if
        unreadable), listing_exit, tables_with_data (schema-qualified tables whose DATA it holds),
        read_back_exit (the WHOLE dump read), read_back_errors, read_back_s}."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a logical backup")

    async def backup_sessions(self) -> list[dict[str, Any]]:
        """The dump's tagged sessions on the server now: [{pid, state, backend_type}]."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a logical backup")

    async def end_backup_sessions(self) -> int:
        """End every tagged session (as the cluster's superuser: the dump runs as one); how many."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a logical backup")

    async def database_bytes(self) -> int:
        """The size of the harness database."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a logical backup")

    async def table_vacuum_state(self) -> list[dict[str, Any]]:
        """Read only, per user table: {table, dead, trigger (the dead rows at which autovacuum vacuums
        it), vacuuming (now), since_vacuum_s (None: never), autovacuum_count, vacuum_count}."""
        raise NotImplementedError(f"{type(self).__name__} cannot read its tables' vacuum state")

    async def vacuum_tables(self, tables: list[str], timeout_s: float) -> list[dict[str, Any]]:
        """VACUUM each schema-qualified table in turn, as the harness's role (the cleanup a DBA does
        after a backup; no setting is written): [{table, ok, seconds, error}] in the order given. A
        table that fails or passes `timeout_s` is reported with ok False; the others still run."""
        raise NotImplementedError(f"{type(self).__name__} cannot vacuum tables")


class PhysicalBackupSupport:
    """NL-N-I06a, a full physical backup at peak with WAL archiving (fault type physical_backup): the
    environment's physical-backup tool (node.physical_backup) run on the target as the cluster's OS
    user, the WAL archived through it, and the backup listed, verified and restored to a scratch
    directory afterwards. An engine declares Capability.PHYSICAL_BACKUP only when it implements all of
    it; the defaults refuse."""

    def physical_backup_archive_settings(self) -> dict[str, str]:
        """The server settings that archive every finished WAL file through the node's tool, in the
        engine's own syntax (applied and restored like a scenario's server_settings)."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def physical_backup_check(self) -> dict[str, Any]:
        """Read only: the tool's version and its own check of the setup (the stanza, and that WAL
        reaches the repository): {version, check_exit, check_output}."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    def physical_backup_command(self, annotation: str, process_max: int, prefix: Sequence[str] = ()) -> str:
        """The shell command (for RemoteHost.run) that takes a full backup with `process_max` processes,
        starting at once (a fast checkpoint) and labelled with `annotation` (the run's id). `prefix`: an
        OS program (full path, with its arguments) the tool runs under, as the same user -- the driver's
        CPU limit (`taskset -c <cores>`); the adapter adds nothing of its own."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def physical_backup_sessions(self) -> list[dict[str, Any]]:
        """The backup's sessions on the server now: [{pid, state, application_name}]."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def end_physical_backup_sessions(self) -> int:
        """End every session of the backup (as the cluster's superuser), which aborts it; how many."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def physical_backup_info(self, annotation: str, started_wall_s: float | None) -> dict[str, Any]:
        """The repository's listing of the backup labelled `annotation` (or, from a tool that keeps no
        labels, the full backup that started at or after `started_wall_s`): {info_exit, found, label,
        type, error (the tool marked it bad), size_bytes, repo_bytes, info_error}."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def physical_backup_verify(self, timeout_s: float) -> dict[str, Any]:
        """The tool's own verification of the repository (every file's checksum, the WAL needed):
        {verify_exit, verify_errors, verify_s}."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def physical_restore_check(self, label: str, target_dir: str, tables: list[str], count_tables: list[str],
                                     timeout_s: float) -> dict[str, Any]:
        """Restore backup `label` into `target_dir` (created here, must not exist), start a server on it on
        the node's restore port (local connections only, no archiving) until its recovery has ended, and
        read it: {restore_exit, restore_errors, started, in_recovery, tables_missing (of `tables`),
        counts ({table: rows} for `count_tables`)}. The server is left running for the caller to stop
        (stop_restore_server) -- also when this raises."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def stop_restore_server(self, target_dir: str) -> dict[str, Any]:
        """Stop a server running on `target_dir`, if any (idempotent): {was_running, stopped}."""
        raise NotImplementedError(f"{type(self).__name__} cannot take a physical backup")

    async def table_row_counts(self, tables: list[str]) -> dict[str, int]:
        """Read only: the exact row count of each of `tables` in the harness database."""
        raise NotImplementedError(f"{type(self).__name__} cannot count rows")

    async def archiver_state(self) -> dict[str, Any]:
        """Read only, the WAL archiver's counters: {archived_count, failed_count, last_failed_wal}."""
        raise NotImplementedError(f"{type(self).__name__} cannot report WAL archiving")

    async def wal_state(self) -> dict[str, Any]:
        """Read only: {wal_bytes (the WAL directory's size now), max_wal_bytes (the setting)}."""
        raise NotImplementedError(f"{type(self).__name__} cannot report its WAL directory")

    async def server_started_at(self) -> float:
        """Read only: when the server last started (epoch seconds); a restart moves it."""
        raise NotImplementedError(f"{type(self).__name__} cannot report its start time")

    async def observe_wal_settings(self) -> dict[str, str]:
        """Read only: the settings that decide how WAL piles up during a backup (max_wal_size,
        checkpoint_timeout, wal_level, archive_timeout)."""
        raise NotImplementedError(f"{type(self).__name__} cannot report its WAL settings")


class ConfigurationSupport:
    """Cluster-level settings a scenario runs under (catalog server_settings): recorded,
    written to the server's configuration file, applied by a restart, verified -- and restored
    after the run by the same route. Never through the engine's own ALTER-style commands: the
    change is one block in one file, so removing that block restores exactly what was there."""

    async def plan_server_settings(self, wanted: Mapping[str, str]) -> dict[str, Any]:
        """Read only: compare `wanted` with what the server runs now. Returns {"config_file",
        "changes": {name: {"from", "to"}}, "unchanged": {name: value}, "apply": "reload" or
        "restart" (how the changes would take effect)}. Raises
        ServerSettingsRefused for anything it cannot honestly change (an unknown setting, one
        the file cannot override, a configuration file other than the profile's)."""
        raise NotImplementedError(f"{type(self).__name__} cannot change server settings")

    async def apply_server_settings(self, plan: Mapping[str, Any], tag: str) -> dict[str, Any]:
        """Write the plan's changes to the configuration file as one block marked with `tag`,
        make them take effect (a reload when every change allows one, else a restart; the detail
        says which as "applied_by"), and verify every change is in effect. Restores and raises if
        one is not."""
        raise NotImplementedError(f"{type(self).__name__} cannot change server settings")

    async def restore_server_settings(self, detail: Mapping[str, Any]) -> dict[str, Any]:
        """Remove the block `apply_server_settings` wrote (from its ledger detail; idempotent),
        reload or restart by the same rule if it was there, and verify every setting is back to
        its recorded value. Raises
        if one is not, so the ledger keeps the change outstanding for the kill switch."""
        raise NotImplementedError(f"{type(self).__name__} cannot restore server settings")


class ServerSettingsRefused(RuntimeError):
    """A scenario's server_settings cannot be applied as declared; nothing was changed."""


class BaseDatabaseAdapter(CoreAdapter, SessionFaultSupport, OperationSupport, CorruptionSupport, TpccSupport,
                          AnalyticsSupport, ConnectionLeakSupport, BackupSupport, PhysicalBackupSupport,
                          ConfigurationSupport):
    """Per-engine implementation: the core plus every fault-support interface, which is what
    the harness types against. Registered by engine name; selected by the env profile. An
    engine overrides what it supports; everything else keeps the interfaces' defaults, which
    refuse or say they cannot tell."""



# --- registry ----------------------------------------------------------------------------

_ADAPTERS: dict[str, type[BaseDatabaseAdapter]] = {}


class EngineNotSupported(RuntimeError):
    pass


def register_adapter(cls: type[BaseDatabaseAdapter]) -> type[BaseDatabaseAdapter]:
    _ADAPTERS[cls.engine] = cls
    return cls


def adapter_for(engine: str, node: Node) -> BaseDatabaseAdapter:
    cls = _ADAPTERS.get(engine)
    if cls is None:
        raise EngineNotSupported(f"no adapter for engine {engine!r}; registered: {sorted(_ADAPTERS)}")
    return cls(node)


def registered_engines() -> list[str]:
    return sorted(_ADAPTERS)


def capabilities_of(engine: str) -> frozenset[Capability]:
    """What this engine can do -- read from the adapter class, no instance needed."""
    cls = _ADAPTERS.get(engine)
    if cls is None:
        raise EngineNotSupported(f"no adapter for engine {engine!r}; registered: {sorted(_ADAPTERS)}")
    return cls.capabilities
