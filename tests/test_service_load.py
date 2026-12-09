"""The target's CPU split into the database service and everything else
(resilience_tests/execution/probes/service_load.py)."""

from __future__ import annotations

import pytest

from resilience_tests.execution.probes import service_load as sl


def test_proc_stat_busy_steal_and_total():
    st = sl.parse_proc_stat("cpu  100 10 50 800 20 5 15 40 7 0")
    assert st == {"busy": 180, "steal": 40, "total": 1040}
    assert sl.parse_proc_stat("intr 1 2 3") is None


def test_the_services_share_and_the_rest_of_the_machine():
    """8 cores, 10 s: 8000 jiffies at 100/s. The machine was 30% busy; the service used 1.6 core-
    seconds a second (20% of the machine): other = 10%."""
    prev = {"stat": {"busy": 0, "steal": 0, "total": 0}, "usage_usec": 0}
    cur = {"stat": {"busy": 2400, "steal": 80, "total": 8000}, "usage_usec": 16_000_000}
    load = sl.load_between(prev, cur, clk_tck=100, cpus=8)
    assert load == {"machine_busy_pct": 30.0, "steal_pct": 1.0, "cpus": 8, "service_pct": 20.0, "other_pct": 10.0}


def test_without_the_services_cgroup_only_the_machine_is_reported_never_zero():
    prev = {"stat": {"busy": 0, "steal": 0, "total": 0}, "usage_usec": None}
    cur = {"stat": {"busy": 800, "steal": 0, "total": 8000}, "usage_usec": None}
    load = sl.load_between(prev, cur, clk_tck=100, cpus=8)
    assert "service_pct" not in load and "other_pct" not in load and load["machine_busy_pct"] == 10.0
    assert sl.load_between(cur, cur, 100, 8) is None                    # no time passed


def test_usage_usec_is_read_from_cpu_stat():
    assert sl.parse_usage_usec("usage_usec 123456\nuser_usec 100\nsystem_usec 23") == 123456
    assert sl.parse_usage_usec("nr_periods 0") is None


def test_the_machine_fingerprint_parts():
    text = ("CPUS 8\nMemTotal:       15990000 kB\nCPUQuotaPerSecUSec=infinity\nMemoryMax=infinity\n"
            "MemoryHigh=infinity\nCPUWeight=[not set]\nIOWeight=[not set]\nOther=x\n")
    m = sl.parse_machine(text)
    assert m["cpus"] == 8 and m["mem_kb"] == 15990000
    assert m["limits"] == {"CPUQuotaPerSecUSec": "infinity", "MemoryMax": "infinity", "MemoryHigh": "infinity",
                           "CPUWeight": "[not set]", "IOWeight": "[not set]"}
    assert "systemctl show -p CPUQuotaPerSecUSec" in sl.machine_command("shaktidb-resilience.service")


@pytest.mark.parametrize("line", ["", "cpu 1 2 3"])
def test_a_short_stat_line_is_not_a_reading(line):
    assert sl.parse_proc_stat(line) is None


def test_a_reading_includes_available_memory_and_the_services_own_memory():
    text = ("cpu  100 10 50 800 20 5 15 40 7 0\nMemAvailable:   14800000 kB\n"
            "usage_usec 16000000\nuser_usec 1\nsystem_usec 1\nMEMCUR 2147483648\n")
    r = sl.parse_reading(text)
    assert r["mem_available_kb"] == 14800000 and r["memory_bytes"] == 2147483648 and r["usage_usec"] == 16000000
    prev = {"stat": {"busy": 0, "steal": 0, "total": 0}, "usage_usec": 0}
    load = sl.load_between(prev, {**r, "stat": {"busy": 2400, "steal": 80, "total": 8000}}, clk_tck=100, cpus=8)
    assert load["mem_available_kb"] == 14800000 and load["service_memory_kb"] == 2097152


def test_the_services_memory_is_split_into_processes_shared_buffers_and_file_cache():
    """9 Dec 2026: memory.current said 14.4 GiB with 13.1 GiB available -- it counts page cache the
    kernel gives back. memory.stat splits it; shared memory is inside 'file', so cache = file - shmem."""
    text = ("cpu  100 10 50 800 20 5 15 40 7 0\nMemAvailable:   13700000 kB\nMEMCUR 15461882265\n"
            "MEMSTAT anon 1073741824\nMEMSTAT file 14388140441\nMEMSTAT shmem 4294967296\n")
    r = sl.parse_reading(text)
    load = sl.load_between({"stat": {"busy": 0, "steal": 0, "total": 0}, "usage_usec": None},
                           {**r, "stat": {"busy": 800, "steal": 0, "total": 8000}}, clk_tck=100, cpus=8)
    assert load["service_process_kb"] == 1048576 and load["service_shared_kb"] == 4194304
    assert load["service_file_cache_kb"] == (14388140441 - 4294967296) // 1024
    assert "memory.stat" in sl.reading_command("/sys/fs/cgroup/system.slice/x.service")
    partial = sl.parse_reading("cpu  100 10 50 800 20 5 15 40 7 0\nMEMSTAT anon 1024\n")
    load = sl.load_between({"stat": {"busy": 0, "steal": 0, "total": 0}, "usage_usec": None},
                           {**partial, "stat": {"busy": 800, "steal": 0, "total": 8000}}, clk_tck=100, cpus=8)
    assert load["service_process_kb"] == 1 and "service_file_cache_kb" not in load   # no shmem: not guessed


def test_without_a_cgroup_the_services_memory_is_left_out_never_zero():
    r = sl.parse_reading("cpu  100 10 50 800 20 5 15 40 7 0\nMemAvailable:   14800000 kB\nMEMCUR \n")
    assert r["memory_bytes"] is None and r["usage_usec"] is None
    assert "memory.current" in sl.reading_command("/sys/fs/cgroup/system.slice/x.service")
    assert "cpu.stat" not in sl.reading_command(None)
