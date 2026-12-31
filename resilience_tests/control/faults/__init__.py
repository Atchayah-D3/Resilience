"""Per-fault behaviours of a run (see base.py). Importing the package registers them all."""

from resilience_tests.control.faults import (  # noqa: F401  (registers behaviours)
    analytics,
    bulk_load,
    connection_exhaustion,
    connection_leak,
    corruption,
    during,
    idle_transaction,
    lock_pileup,
    resource_limit,
    service,
)
from resilience_tests.control.faults.base import (  # noqa: F401
    DuringBehaviour,
    FaultBehaviour,
    HeldFault,
    PhaseAbort,
    during_behaviour,
    fault_behaviour,
    has_fault_behaviour,
    summary_sections,
)
