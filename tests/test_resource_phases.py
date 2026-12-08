"""The per-process sampler's /proc parsing and the per-phase CPU and memory figures."""
import json

from resilience_tests.observability.proc_sampler import parse_proc, proc_command
from resilience_tests.reporting.resource_phases import processes, windows

STAT = "{pid} (postgres: harness resilience 10.11.21.13(41022) idle in transaction) S 1 {pid} {pid} 0 -1 4194560 " \
       "300 0 0 0 {utime} {stime} 0 0 20 0 1 0 100 300000000 2000 18446744073709551615"


def proc_text(pid, utime, stime, rss=12000, anon=2100, shmem=9800):
    return "\n".join([f"P {pid}", STAT.format(pid=pid, utime=utime, stime=stime),
                      f"VmRSS:\t   {rss} kB", f"RssAnon:\t    {anon} kB", f"RssShmem:\t    {shmem} kB"])


def test_parse_proc_reads_cpu_ticks_and_memory_even_with_spaces_in_the_process_title():
    got = parse_proc(proc_text(101, 7, 3) + "\n" + proc_text(202, 50, 25, rss=30000, anon=6000))
    assert got[101] == {"ticks": 10, "VmRSS": 12000, "RssAnon": 2100, "RssShmem": 9800}
    assert got[202]["ticks"] == 75 and got[202]["RssAnon"] == 6000


def test_a_process_that_ended_between_the_query_and_the_read_is_left_out():
    assert parse_proc("P 303\nP 101\n" + STAT.format(pid=101, utime=1, stime=1)) == {101: {"ticks": 2}}


def test_the_command_reads_each_pid():
    cmd = proc_command([11, 22])
    assert "for p in 11 22;" in cmd and "$p/stat" in cmd and "RssAnon" in cmd


def lock_run(**over):
    run = {"baseline_start": -130.0, "baseline_s": 120.0, "hold_end": 71.0, "recovery_end": 160.0,
           "lock": {"blocker": "long_read", "ddl_issued": 60.0, "ddl_ended": 65.0, "blocker_released": 70.0}}
    run["lock"].update(over)
    return run


def test_3a_phases_split_the_long_read_alone_the_freeze_and_the_read_after_the_alter():
    assert windows(lock_run()) == [("baseline", -130.0, -10.0), ("long transaction alone", 0.0, 60.0),
                                   ("ALTER TABLE waiting", 60.0, 65.0), ("long transaction after the ALTER", 65.0, 70.0),
                                   ("recovery", 70.0, 160.0)]


def test_3b_has_no_read_after_the_alter_because_the_alter_waits_until_the_read_ends():
    names = [w[0] for w in windows(lock_run(ddl_ended=120.1, blocker_released=120.0))]
    assert names == ["baseline", "long transaction alone", "ALTER TABLE waiting", "recovery"]


def test_3c_without_a_blocker_has_only_the_rewrite():
    w = windows(lock_run(blocker="none", ddl_issued=0.0, ddl_ended=134.0, blocker_released=None))
    assert [x[0] for x in w] == ["baseline", "ALTER TABLE running", "recovery"]


def test_cpu_is_the_ticks_used_between_samples_and_memory_is_summed_per_group(tmp_path):
    f = tmp_path / "proc.jsonl"
    rows = [{"kind": "start", "t": 1000.0, "clk_tck": 100}]
    for i, t in enumerate((1000.0, 1001.0, 1002.0)):          # 30 s .. 32 s after T0 (t0 = 970)
        rows.append({"kind": "sample", "t": t, "procs": {
            "1": {"app": "resilience-lock-reader", "type": "client backend", "ticks": 10 + i, "RssAnon": 2048, "VmRSS": 10240},
            "2": {"app": "resilience-workload", "type": "client backend", "ticks": 100 + 20 * i, "RssAnon": 1024, "VmRSS": 4096},
            "3": {"app": "resilience-workload", "type": "client backend", "ticks": 200 + 30 * i, "RssAnon": 1024, "VmRSS": 4096}}})
    f.write_text("\n".join(json.dumps(r) for r in rows))
    got = {r["group"]: r for r in processes(str(f), 970.0, [("long transaction alone", 0.0, 60.0)])}
    assert got["long read"]["cpu_mean"] == 1.0                # 1 tick per second at 100 ticks/s
    assert got["workload backends (sum)"]["cpu_mean"] == 50.0  # (20 + 30) ticks per second, summed
    assert got["long read"]["anon_max_mib"] == 2.0 and got["long read"]["rss_max_mib"] == 10.0
    assert got["workload backends (sum)"]["anon_max_mib"] == 2.0


def test_a_reused_pid_is_not_counted_as_cpu_of_the_new_process(tmp_path):
    f = tmp_path / "proc.jsonl"
    rows = [{"kind": "sample", "t": 1000.0, "procs": {"7": {"app": "resilience-workload", "type": "client backend", "ticks": 900}}},
            {"kind": "sample", "t": 1001.0, "procs": {"7": {"app": "resilience-lock-ddl", "type": "client backend", "ticks": 5}}}]
    f.write_text("\n".join(json.dumps(r) for r in rows))
    assert all(r["cpu_mean"] is None for r in processes(str(f), 970.0, [("x", 0.0, 60.0)]))




class FakeConn:
    """A database connection that is lost once (the scenario's init restarting the server)."""
    def __init__(self, log, fail):
        self.log, self.fail = log, fail

    async def fetch(self, *_):
        if self.fail:
            self.fail = False
            raise ConnectionError("InterfaceError: connection is closed")    # as the adapter reports a lost connection
        return [{"pid": 101, "app": "resilience-lock-reader", "type": "client backend", "state": "active", "wait": ""}]

    async def close(self):
        self.log.append("db closed")


class FakeHost:
    async def run(self, command, timeout_s, check=True):
        class R:
            stdout = "100" if "CLK_TCK" in command else proc_text(101, 1, 1)
        return R()

    async def close(self):
        pass


def test_the_sampler_reconnects_after_the_server_restarts_and_writes_the_gap(tmp_path, monkeypatch):
    import asyncio
    from resilience_tests.observability import proc_sampler as ps
    log, conns = [], iter([True, False, False, False])
    monkeypatch.setattr(ps, "RECONNECT_PAUSE_S", 0.0)

    async def connect_db(node, engine):
        log.append("db connect")
        return FakeConn(log, next(conns))

    async def connect_host(node):
        return FakeHost()

    monkeypatch.setattr(ps, "connect_db", connect_db)
    monkeypatch.setattr(ps, "connect_host", connect_host)
    node = type("N", (), {"name": "n1"})()
    out = tmp_path / "p.jsonl"
    asyncio.run(ps.sample("unused", out, seconds=0.35, interval=0.05, node=node))
    kinds = [json.loads(line)["kind"] for line in out.read_text().splitlines()]
    assert kinds[0] == "start" and "gap" in kinds and kinds.count("sample") >= 2
    assert kinds.index("gap") < max(i for i, k in enumerate(kinds) if k == "sample")   # samples go on after the gap
    assert log.count("db connect") == 2


def test_the_sampler_reads_sessions_only_through_the_adapter():
    """Only the adapter may know the engine (tests/test_adapter_seam.py): the sampler asks it for
    the sessions, and a lost connection comes back as ConnectionError, which the sampler treats as
    a gap."""
    import asyncio
    from resilience_tests.observability import proc_sampler as ps

    class Adapter:
        closed = 0

        async def watched_sessions(self, apps, types, application_name):
            assert application_name == ps.APPLICATION_NAME and "resilience-lock-reader" in apps
            assert "checkpointer" in types
            return [{"pid": 7, "app": "resilience-lock-reader", "type": "client backend", "state": "active", "wait": ""}]

        async def close_watched_sessions(self):
            Adapter.closed += 1

    watch = ps.SessionWatch(Adapter())
    assert asyncio.run(watch.fetch())[0]["pid"] == 7
    asyncio.run(watch.close())
    assert Adapter.closed == 1 and ConnectionError in ps.LOST
