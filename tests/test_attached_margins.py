"""The common workload's journal margins (attached.py) are derived from the longest time a clerk
waits for one transaction. If a margin were shorter, a long wait would be mislabelled: an
acknowledgement copied without its marker line counts as a harness defect, a Payment's history row
is not read (a false consistency failure), an answer after the validate cut-off is not matched."""
from __future__ import annotations

import pytest

from resilience_tests.execution.workload import attached
from resilience_tests.execution.workload.driver import TPCC_TXN_TIMEOUT_S, TXN_TIMEOUT_S


@pytest.mark.parametrize("name", ["SPAN_MARGIN_S", "PAYMENT_SINCE_MARGIN_S", "INFLIGHT_S"])
def test_every_journal_margin_is_longer_than_any_clerk_waits(name):
    margin = getattr(attached, name)
    assert margin > TPCC_TXN_TIMEOUT_S and margin > TXN_TIMEOUT_S, f"{name} = {margin} s"


def test_the_margins_follow_the_bound():
    assert attached.LONGEST_TXN_S == max(TPCC_TXN_TIMEOUT_S, TXN_TIMEOUT_S)
    assert attached.SPAN_MARGIN_S == attached.LONGEST_TXN_S + 30.0
    assert attached.PAYMENT_SINCE_MARGIN_S == attached.LONGEST_TXN_S + 30.0
    assert attached.INFLIGHT_S == attached.LONGEST_TXN_S + 5.0
