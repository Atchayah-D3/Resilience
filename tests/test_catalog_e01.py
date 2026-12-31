"""NL-N-E01 (spec 015): the external scenario IDs and the catalog vocabulary of fault type
resource_limit. NL-N is split into internal (`NL-N-I..`) and external (`NL-N-E..`) scenarios; both
are ours, not Framework rows."""

from __future__ import annotations

from typing import Any

import pytest
import yaml

from catalog.schema import (
    CATALOG_ROOT,
    SCENARIO_ID_RE,
    SCENARIO_REF_RE,
    Scenario,
    load_catalog,
    load_reference,
    run_checks,
)
from resilience_tests.reporting import cases

# --- T001: the IDs -----------------------------------------------------------------------------


@pytest.mark.parametrize("sid", ["NL-N-E01a", "NL-N-E01b", "NL-N-E01c", "NL-N-E01d", "NL-N-E02"])
def test_external_ids_are_scenario_ids(sid: str) -> None:
    m = SCENARIO_ID_RE.match(sid)
    assert m is not None and m["external"] == "E" and not m["internal"]


def test_internal_ids_still_parse_and_are_not_external() -> None:
    m = SCENARIO_ID_RE.match("NL-N-I03a")
    assert m is not None and m["internal"] == "I" and not m["external"]


@pytest.mark.parametrize("sid", ["NL-N-X01", "NL-N-EI01", "NL-N-E1", "NL-N-E01aa"])
def test_malformed_ids_are_refused(sid: str) -> None:
    assert SCENARIO_ID_RE.match(sid) is None


def test_external_ids_are_found_in_text() -> None:
    text = "see NL-N-E01b and NL-N-I03a, built from NL-N-02, not NL-N-02a"
    assert SCENARIO_REF_RE.findall(text) == ["NL-N-E01b", "NL-N-I03a", "NL-N-02"]


def test_the_report_code_finds_external_ids() -> None:
    assert cases.SCENARIO_ID_RE.findall("test_scenario[NL-N-E01a[E2:standalone:x]]") == ["NL-N-E01a"]


def _scenario(sid: str) -> dict[str, Any]:
    raw = yaml.safe_load((CATALOG_ROOT / "NL" / "NL-N-I03a.yaml").read_text())
    raw["id"] = sid
    return raw


def test_an_external_scenario_runs_in_lettered_variants() -> None:
    sc = Scenario.model_validate(_scenario("NL-N-E09a"))
    assert sc.external and not sc.internal and sc.number == 9


def test_a_framework_row_is_still_refused_lettered_variants() -> None:
    with pytest.raises(ValueError, match="lettered variants"):
        Scenario.model_validate(_scenario("NL-N-02a"))


def test_an_external_scenario_is_not_environment_sensitive() -> None:
    raw = _scenario("NL-N-E09a")
    raw["environment"]["env_sensitive"] = True
    with pytest.raises(ValueError, match="environment-sensitive"):
        Scenario.model_validate(raw)


def test_external_scenarios_are_left_out_of_the_framework_reconciliation(monkeypatch: pytest.MonkeyPatch) -> None:
    catalog = load_catalog()
    base = {r.number: (r.passed, r.detail) for r in run_checks(catalog, load_reference(), complete=False) if r.number in (2, 6)}
    extra = Scenario.model_validate(_scenario("NL-N-E09a"))
    monkeypatch.setitem(catalog.scenarios, extra.id, extra)
    after = {r.number: (r.passed, r.detail) for r in run_checks(catalog, load_reference(), complete=False) if r.number in (2, 6)}
    assert after == base                       # checks 2 and 6 (the Framework's rows) do not see it


# --- T004: fault.resource_limit ------------------------------------------------------------------


def _limit(fault: dict[str, Any] | None = None, *, infra: list[str] | None = None, **block: Any) -> dict[str, Any]:
    raw = _scenario("NL-N-E09a")
    raw["fault"] = fault if fault is not None else {
        "type": "resource_limit", "section": "os_ssh", "target": "primary", "duration": 360,
        "resource_limit": {"resource": "cpu", "level_pct": 50, **block}}
    raw["needs_infra"] = ["service_limits"] if infra is None else infra
    return raw


def test_a_cpu_limit_validates() -> None:
    sc = Scenario.model_validate(_limit())
    rl = sc.fault.resource_limit
    assert rl is not None and rl.resource == "cpu" and rl.level_pct == 50
    assert (rl.confirm_within_s, rl.disk_at_limit_min, rl.zero_loss_below) == (60.0, 0.9, 0.05)
    assert (rl.amplification_max, rl.zero_loss_tps_min) == (1.25, 0.95)


def test_a_derived_cpu_limit_and_a_disk_limit_validate() -> None:
    Scenario.model_validate(_limit(level_pct=None, level_of_measured_use=0.8))
    disk = _limit()
    disk["fault"]["resource_limit"] = {"resource": "disk_write_iops", "write_iops": 600}
    assert Scenario.model_validate(disk).fault.resource_limit.write_iops == 600


@pytest.mark.parametrize(("change", "message"), [
    ({"level_of_measured_use": 0.8}, "exactly one of level_pct and level_of_measured_use"),
    ({"level_pct": None}, "exactly one of level_pct and level_of_measured_use"),
    ({"write_iops": 600}, "takes no write_iops"),
    ({"level_pct": 0}, "greater than or equal to 1"),
    ({"level_pct": 801}, "less than or equal to 800"),
    ({"level_pct": None, "level_of_measured_use": 1.0}, "less than 1"),
    ({"level_pct": None, "level_of_measured_use": 0.0}, "greater than 0"),
])
def test_a_wrong_cpu_limit_is_refused(change: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Scenario.model_validate(_limit(**change))


@pytest.mark.parametrize(("block", "message"), [
    ({"resource": "disk_write_iops"}, "needs write_iops"),
    ({"resource": "disk_write_iops", "write_iops": 600, "level_pct": 50}, "takes no CPU level"),
    ({"resource": "memory", "level_pct": 50}, "resource"),
])
def test_a_wrong_disk_limit_is_refused(block: dict[str, Any], message: str) -> None:
    raw = _limit()
    raw["fault"]["resource_limit"] = block
    with pytest.raises(ValueError, match=message):
        Scenario.model_validate(raw)


def test_the_block_belongs_to_its_fault_type_only() -> None:
    raw = _limit()
    raw["fault"]["resource_limit"].clear()
    del raw["fault"]["resource_limit"]
    with pytest.raises(ValueError, match="required for, and only defined for, resource_limit"):
        Scenario.model_validate(raw)
    other = _scenario("NL-N-E09a")
    other["fault"]["resource_limit"] = {"resource": "cpu", "level_pct": 50}
    with pytest.raises(ValueError, match="required for, and only defined for, resource_limit"):
        Scenario.model_validate(other)


def test_a_permanent_limit_is_refused() -> None:
    raw = _limit()
    raw["fault"]["duration"] = "permanent"
    with pytest.raises(ValueError, match="held and removed by the harness"):
        Scenario.model_validate(raw)


def test_a_limit_on_another_section_is_refused() -> None:
    raw = _limit()
    raw["fault"]["section"] = "noisy_neighbour"
    with pytest.raises(ValueError, match="must be the env-profile section 'os_ssh'"):
        Scenario.model_validate(raw)


def test_a_limit_without_the_service_limits_feature_is_refused() -> None:
    with pytest.raises(ValueError, match="needs_infra: \\[service_limits\\]"):
        Scenario.model_validate(_limit(infra=[]))


# --- T008: alerting.source prometheus -----------------------------------------------------------


def test_the_prometheus_alert_source_needs_the_observability_section() -> None:
    from resilience_tests.control.profile import load_profile

    profile = load_profile("e2-u22-3")
    assert profile.observability is not None
    data = profile.model_dump()
    ok = type(profile).model_validate({**data, "alerting": {"source": "prometheus"}})
    assert ok.alerting.source == "prometheus"
    with pytest.raises(ValueError, match="needs the observability section"):
        type(profile).model_validate({**data, "alerting": {"source": "prometheus"}, "observability": None})
    with pytest.raises(ValueError):
        type(profile).model_validate({**data, "alerting": {"source": "checkmk"}})


# --- T014 / T022: the four entries -------------------------------------------------------------------

COMMON_GATES = {"fault_confirmed == true", "probe_max_s <= 5", "probe_failures == 0", "server_crash_restarts == 0",
                "checkpoints_incomplete == 0", "wal_dir_peak_ratio <= 1.5", "limit_restored == true",
                "rto_to_slo_s <= 60", "writer_max_gap_s <= 5", "rpo_txn == 0", "corruption_count == 0",
                "structural_integrity_errors == 0", "partial_commits == 0", "tpcc_consistency_violations == 0",
                "aborted_markers_present == 0"}
REPORT_ONLY = ("oltp_p99_ratio", "efficiency", "throttled_share", "throttling_alerted", "throttling_mttd_s")


def test_the_four_external_entries() -> None:
    catalog = load_catalog()
    levels = {}
    for sid in ("NL-N-E01a", "NL-N-E01b", "NL-N-E01c", "NL-N-E01d"):
        sc = catalog.scenarios[sid]
        assert sc.external and sc.category == "NL-N" and sc.fault.type == "resource_limit"
        assert sc.needs_infra == ["service_limits"] and sc.fault.duration == 360
        assert COMMON_GATES <= set(sc.accept), sid
        assert not any(name in a for a in sc.accept for name in REPORT_ONLY), sid   # report only, never judged
        rl = sc.fault.resource_limit
        levels[sid] = (rl.resource, rl.level_pct, rl.level_of_measured_use, rl.write_iops)
        cpu = rl.resource == "cpu"
        assert ("proportion_ok == true" in sc.accept) is cpu
        assert not any(a.startswith(("amplification", "limit_tps_ratio_zero_loss")) for a in sc.accept)
        if cpu:
            assert (rl.amplification_max, rl.zero_loss_tps_min, rl.zero_loss_below) == (1.25, 0.95, 0.05)
    assert levels == {"NL-N-E01a": ("cpu", 50, None, None), "NL-N-E01b": ("cpu", None, 0.8, None),
                      "NL-N-E01c": ("cpu", None, 0.6, None), "NL-N-E01d": ("disk_write_iops", None, None, 600)}


def test_a_not_applicable_rule_never_passes_so_the_proportion_is_one_gate() -> None:
    """Why proportion_ok exists: the verdict fails a predicate whose measure is NOT_APPLICABLE."""
    from resilience_tests.analysis import threshold_eval
    from resilience_tests.analysis.predicates import NOT_APPLICABLE
    assert not threshold_eval.evaluate(["amplification <= 1.25"], {"amplification": NOT_APPLICABLE}, {}).passed
    assert threshold_eval.evaluate(["proportion_ok == true"], {"proportion_ok": True}, {}).passed
