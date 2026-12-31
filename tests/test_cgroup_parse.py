"""The cgroup v2 and /proc texts the resource-limit driver and sampler read (spec 015). The no-limit
texts were read on BDB-QA-U22-3 on 30 Dec 2026."""

from __future__ import annotations

import pytest

from resilience_tests.execution import cgroup

CPU_STAT_30_DEC = """usage_usec 74986593344
user_usec 68152018782
system_usec 6834574562
core_sched.force_idle_usec 0
nr_periods 0
nr_throttled 0
throttled_usec 0
nr_bursts 0
burst_usec 0
"""

IO_STAT = ("252:0 rbytes=1003520 wbytes=0 rios=56 wios=0 dbytes=0 dios=0\n"
           "253:0 rbytes=99328000 wbytes=7340032000 rios=2048 wios=901234 dbytes=0 dios=0\n")


def test_cpu_stat() -> None:
    s = cgroup.parse_cpu_stat(CPU_STAT_30_DEC)
    assert s == {"usage_usec": 74986593344, "user_usec": 68152018782, "system_usec": 6834574562,
                 "nr_periods": 0, "nr_throttled": 0, "throttled_usec": 0}


@pytest.mark.parametrize("text", ["", "usage_usec 5\nnr_periods 0\n", "usage_usec x\nnr_periods 0\nnr_throttled 0\nthrottled_usec 0\n"])
def test_cpu_stat_without_a_counter_raises(text: str) -> None:
    with pytest.raises(ValueError):
        cgroup.parse_cpu_stat(text)


def test_io_stat_per_device() -> None:
    s = cgroup.parse_io_stat(IO_STAT)
    assert s["253:0"] == {"rbytes": 99328000, "wbytes": 7340032000, "rios": 2048, "wios": 901234}
    assert s["252:0"]["wios"] == 0
    assert cgroup.parse_io_stat("") == {}       # a unit that wrote nothing yet has no lines


def test_io_stat_malformed_raises() -> None:
    with pytest.raises(ValueError):
        cgroup.parse_io_stat("253:0 rbytes=1 wbytes=two rios=0 wios=0\n")


@pytest.mark.parametrize(("text", "expected"), [
    ("max 100000\n", (None, 100000)),
    ("50000 100000\n", (50000, 100000)),
    ("104000 100000", (104000, 100000)),
])
def test_cpu_max(text: str, expected: tuple[int | None, int]) -> None:
    assert cgroup.parse_cpu_max(text) == expected


@pytest.mark.parametrize("text", ["", "max", "fifty 100000", "50000 100000 7"])
def test_cpu_max_malformed_raises(text: str) -> None:
    with pytest.raises(ValueError):
        cgroup.parse_cpu_max(text)


def test_io_max() -> None:
    assert cgroup.parse_io_max("") == {}                        # no limit: the file is empty
    limited = cgroup.parse_io_max("253:0 rbps=max wbps=max riops=max wiops=600\n")
    assert limited == {"253:0": {"rbps": None, "wbps": None, "riops": None, "wiops": 600}}
    assert cgroup.write_iops_limits(limited) == {"253:0": 600}
    assert cgroup.write_iops_limits(cgroup.parse_io_max("253:0 rbps=max wbps=max riops=max wiops=max\n")) == {}


def test_io_max_malformed_raises() -> None:
    with pytest.raises(ValueError):
        cgroup.parse_io_max("253:0 wiops=six\n")


def test_proc_stat_cpu_line() -> None:
    text = "cpu  2255 34 2290 22625563 6290 127 456 7 0 0\ncpu0 1132 34 1441 11311718 3675 127 438 0 0 0\n"
    j = cgroup.parse_proc_stat_cpu(text)
    assert j["idle"] == 22625563 and j["iowait"] == 6290 and j["steal"] == 7
    assert j["total"] == 2255 + 34 + 2290 + 22625563 + 6290 + 127 + 456 + 7


def test_proc_stat_without_cpu_line_raises() -> None:
    with pytest.raises(ValueError):
        cgroup.parse_proc_stat_cpu("intr 5\n")


def test_pid_cgroup() -> None:
    assert cgroup.parse_pid_cgroup("0::/system.slice/shaktidb-resilience.service\n") == \
        "/system.slice/shaktidb-resilience.service"
    with pytest.raises(ValueError):
        cgroup.parse_pid_cgroup("12:cpu,cpuacct:/system.slice/x.service\n")   # cgroup v1: not built


def test_expected_cpu_max_and_paths() -> None:
    assert cgroup.expected_cpu_max(50) == "50000 100000"
    assert cgroup.expected_cpu_max(104) == "104000 100000"
    assert cgroup.cgroup_dir("/system.slice/shaktidb-resilience.service") == \
        "/sys/fs/cgroup/system.slice/shaktidb-resilience.service"
    with pytest.raises(ValueError):
        cgroup.cgroup_dir("system.slice/x.service")             # not absolute
    with pytest.raises(ValueError):
        cgroup.cgroup_dir("/system.slice/../x.service")         # no climbing out of /sys/fs/cgroup


def test_split_sample() -> None:
    text = CPU_STAT_30_DEC + cgroup.SAMPLE_MARK + "\n" + IO_STAT + cgroup.SAMPLE_MARK + "\n" + "cpu  1 2 3 4 5 6 7 8 0 0\n"
    sample = cgroup.parse_sample(text)
    assert sample["cpu"]["nr_throttled"] == 0 and sample["io"]["253:0"]["wios"] == 901234
    assert sample["host_cpu"]["total"] == 36
