"""Step 1: the skeleton. A generic command runs in a hardened container on
a host and its exit status comes back, through the CLI."""

from __future__ import annotations

import time

import pytest

from conftest import CLIError, generic
from env import ALPINE_IMAGE, wait_until


def test_echo_hello(lux, runners, hosts):
    runners.start(hosts[0])
    run_id = lux.submit(generic(ALPINE_IMAGE, "echo", "hello"))
    run = lux.wait_state(run_id, "succeeded", "failed")
    assert run["state"] == "succeeded", run
    assert run["exitCode"] == 0
    assert "hello" in lux.logs(run_id)


def test_run_follow_exits_with_the_runs_code(lux, runners, hosts):
    runners.start(hosts[0])
    p = lux.run("run", "--image", ALPINE_IMAGE, "--follow", "--", "sh", "-c", "echo out; echo err >&2; exit 7", check=False)
    assert p.returncode == 7, p.stderr
    assert "out" in p.stdout
    assert "err" in p.stderr


def test_invalid_spec_lists_every_problem(lux):
    with pytest.raises(CLIError) as e:
        lux.submit({"workload": {"adapter": "nope"}, "env": {"LUX_X": "1"}})
    assert e.value.code == 4
    assert "unknown adapter" in e.value.stderr
    assert "exactly one of ref or build" in e.value.stderr
    assert "LUX_ prefix is reserved" in e.value.stderr


def test_idempotent_submit(lux):
    spec = generic(ALPINE_IMAGE, "true")
    a = lux.submit(spec, "--idempotency-key", "k1")
    b = lux.submit(spec, "--idempotency-key", "k1")
    assert a == b
    assert lux.submit(spec, "--idempotency-key", "k2") != a


def test_container_is_hardened(lux, runners, hosts):
    """Checked from inside: no capabilities for a non-root workload, no
    privilege escalation, its own user namespace, and the limits applied."""
    runners.start(hosts[0])
    script = (
        "grep -E '^(CapEff|NoNewPrivs)' /proc/self/status; "
        "cat /proc/self/uid_map; "
        "cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max"
    )
    spec = generic(ALPINE_IMAGE, "sh", "-c", script,
                   resources={"memory": "256Mi", "pids": 100, "cpus": 1})
    spec["workload"]["user"] = "nobody"
    run_id = lux.submit(spec)
    assert lux.wait_state(run_id, "succeeded", "failed")["state"] == "succeeded"
    out = lux.logs(run_id)
    assert "CapEff:\t0000000000000000" in out, out
    assert "NoNewPrivs:\t1" in out, out
    uid_map = next(l for l in out.splitlines() if l.strip().startswith("0 "))
    assert int(uid_map.split()[1]) > 0, "container root must not be host root"
    assert str(hosts[0].memory_limit(256 * 1024 * 1024)) in out
    assert "100" in out.split()


def test_two_containers_get_different_uid_ranges(lux, runners, hosts):
    runners.start(hosts[0])
    ids = [lux.submit(generic(ALPINE_IMAGE, "sh", "-c", "cat /proc/self/uid_map; sleep 3")) for _ in range(2)]
    ranges = set()
    for i in ids:
        assert lux.wait_state(i, "succeeded", "failed")["state"] == "succeeded"
        ranges.add(lux.logs(i).split()[1])
    assert len(ranges) == 2, ranges


def test_failure_is_reported(lux, runners, hosts):
    runners.start(hosts[0])
    run_id = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", "exit 3"))
    run = lux.wait_state(run_id, "succeeded", "failed")
    assert run["state"] == "failed"
    assert run["exitCode"] == 3
    assert "exit code 3" in run["stateReason"]


def test_unknown_command_fails_cleanly(lux, runners, hosts):
    runners.start(hosts[0])
    run_id = lux.submit(generic(ALPINE_IMAGE, "no-such-binary"))
    run = lux.wait_state(run_id, "succeeded", "failed")
    assert run["state"] == "failed"
    assert "no-such-binary" in lux.logs(run_id, "--events") or "no-such-binary" in run["stateReason"] or run["exitCode"] == 125


def test_telemetry_is_recorded(lux, runners, hosts):
    runners.start(hosts[0])
    run_id = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", "head -c 30000000 /dev/zero > /tmp/x; sleep 12"))
    run = lux.wait_state(run_id, "succeeded", "failed", timeout=60)
    assert run["state"] == "succeeded"
    p = run["placements"][0]
    for field in ("assignedAt", "acceptedAt", "imageReadyAt", "volumesRestoredAt", "containerStartedAt",
                  "workloadStartedAt", "exitedAt", "snapshotDoneAt"):
        assert p.get(field), f"{field} missing: {p}"
    assert run["firstStartedAt"] and run["finishedAt"]
    assert p["peakMemoryBytes"] > 0
    assert run["usage"]["peakMemoryBytes"] > 0
    assert run["usage"]["queueSeconds"] is not None
    hosts_ = lux.json("hosts", "ls")
    h = next(h for h in hosts_ if h["name"] == hosts[0].name)
    assert h["times"]["registered"] and h["times"]["firstPlacement"] and h["lastHeartbeat"]


def test_polling_fallback(lux, runners, hosts):
    """A runner that cannot hold a WebSocket polls, and still runs work."""
    runners.start(hosts[0], "--poll")
    run_id = lux.submit(generic(ALPINE_IMAGE, "echo", "polled"))
    run = lux.wait_state(run_id, "succeeded", "failed")
    assert run["state"] == "succeeded"
    assert "polled" in lux.logs(run_id)


def test_tenants_cannot_see_each_other(tenant_factory, runners, hosts):
    a, b = tenant_factory(), tenant_factory()
    run_id = a.submit(generic(ALPINE_IMAGE, "true"))
    assert run_id not in [r["id"] for r in b.json("ls")]
    with pytest.raises(CLIError) as e:
        b.get(run_id)
    assert e.value.code == 3
    with pytest.raises(CLIError):
        b.run("stop", run_id)


def test_scopes_are_enforced(env, lux):
    key = env.luxd_admin("create-key", "--tenant", lux.tenant_id, "--scopes", "read")["apiKey"]
    from conftest import Lux
    reader = Lux(env, key, lux.tenant_id)
    reader.json("ls")
    with pytest.raises(CLIError) as e:
        reader.submit(generic(ALPINE_IMAGE, "true"))
    assert "scope" in e.value.stderr


def test_resource_defaults_and_requests_reach_the_container(lux, runners, hosts):
    """A Run without resources gets the defaults (2 CPUs, 8 GiB, 4096
    processes); one that asks gets what it asked for — as the container's
    own cgroup limits, its memory scaled to the host's share (the harness's
    runners offer 64 GiB, more than the machine's MemTotal less headroom)."""
    runners.start(hosts[0])
    show = "cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max"
    default = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", show))
    lux.wait_state(default, "succeeded")
    out = lux.logs(default).split()  # cpu.max is "<quota> <period>"
    assert out[:2] == ["200000", "100000"] and int(out[2]) == hosts[0].memory_limit(8 << 30) and int(out[3]) == 4096, out
    spec = lux.get(default)["spec"]["resources"]
    assert spec["cpus"] == 2 and spec["memory"] == 8 << 30 and spec["pids"] == 4096, spec

    asked = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", show, resources={"cpus": 0.5, "memory": "512Mi", "pids": 64}))
    lux.wait_state(asked, "succeeded")
    out = lux.logs(asked).split()
    assert out[:2] == ["50000", "100000"] and int(out[2]) == hosts[0].memory_limit(512 << 20) and int(out[3]) == 64, out
    assert lux.get(asked)["placements"][0]["memoryLimit"] == int(out[2])


def test_a_run_without_nested_containers_is_not_delegated(lux, runners, hosts):
    """Without sandbox.nestedContainers the shim leaves the Run's cgroup as
    the container got it: the workload is in its root, no controller is
    enabled below it, and it cannot make cgroups of its own."""
    runners.start(hosts[0], "--nested")
    run_id = lux.submit(generic(ALPINE_IMAGE, "sh", "-c",
                                "cat /proc/self/cgroup; echo subtree=$(cat /sys/fs/cgroup/cgroup.subtree_control); "
                                "mkdir /sys/fs/cgroup/x 2>/dev/null && echo MKDIR-OK; ls -d /sys/fs/cgroup/workload 2>/dev/null; true"))
    run = lux.wait_state(run_id, "succeeded", "failed")
    out = lux.logs(run_id).splitlines()
    assert run["state"] == "succeeded", (run, out)
    assert out == ["0::/", "subtree="], out
    warnings = [r["event"]["data"] for r in lux.records(run_id, "--events") if r.get("event", {}).get("type") == "lux.warning"]
    assert not warnings, warnings


def test_the_runs_size_is_in_its_environment(lux, runners, hosts):
    """LUX_CPUS is the Run's cpus as asked, LUX_MEMORY_LIMIT the bytes of
    its container's memory.max; a spec env naming any other variable keeps
    it, and OMP_NUM_THREADS is never set by lux."""
    runners.start(hosts[0])
    show = 'echo "cpus=$LUX_CPUS mem=$LUX_MEMORY_LIMIT max=$(cat /sys/fs/cgroup/memory.max) omp=${OMP_NUM_THREADS-unset}"'
    run_id = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", show, resources={"cpus": 0.5, "memory": "1Gi"}))
    lux.wait_state(run_id, "succeeded")
    line = lux.logs(run_id).split()
    limit = hosts[0].memory_limit(1 << 30)
    assert line == ["cpus=0.5", f"mem={limit}", f"max={limit}", "omp=unset"], line
    assert lux.get(run_id)["placements"][0]["memoryLimit"] == limit

    own = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", show, resources={"cpus": 3, "memory": "512Mi"},
                             env={"OMP_NUM_THREADS": "7"}))
    lux.wait_state(own, "succeeded")
    limit = hosts[0].memory_limit(512 << 20)
    assert lux.logs(own).split() == ["cpus=3", f"mem={limit}", f"max={limit}", "omp=7"], lux.logs(own)


def test_a_run_over_its_own_memory_is_oom(lux, runners, hosts):
    """A workload killed by its Run's memory limit ends failed, its
    placement's exit reason oom."""
    runners.start(hosts[0])
    run_id = lux.submit(generic(ALPINE_IMAGE, "awk", 'BEGIN{x="a";for(i=0;i<30;i++)x=x x;print length(x)}',
                                resources={"memory": "256Mi"}))
    run = lux.wait_state(run_id, "succeeded", "failed")
    assert run["state"] == "failed" and run["exitCode"] == 137, run
    assert run["placements"][0]["exitReason"] == "oom", run["placements"]


def test_an_oom_kill_in_a_running_run_is_an_event(lux, runners, hosts):
    """A child the Run's memory limit kills while its parent, and the
    container, run on is a memory.oom_kill event; the Run keeps running."""
    runners.start(hosts[0])
    alloc = 'BEGIN{x="a";for(i=0;i<30;i++)x=x x;print length(x)}'
    run_id = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", f"awk '{alloc}'; echo child=$?; exec sleep 600",
                                resources={"memory": "256Mi"}))
    lux.wait_output(run_id, "child=137")
    ev = wait_until(lambda: lux.events(run_id, "memory.oom_kill"), 10, 0.5, "no memory.oom_kill")
    assert len(ev) == 1, ev
    assert ev[0]["epoch"] == 1 and ev[0]["data"]["count"] == 1, ev
    assert ev[0]["data"]["limitBytes"] == hosts[0].memory_limit(256 << 20), ev
    time.sleep(3)
    assert lux.get(run_id)["state"] == "running"
    assert len(lux.events(run_id, "memory.oom_kill")) == 1
    lux.run("stop", run_id, "--wait")
    run = lux.get(run_id)
    assert run["placements"][0]["exitReason"] != "oom", run["placements"]


def test_memory_is_the_hosts_share(lux, runners, hosts):
    """A host offering exactly what Linux sees less the headroom gives a Run
    all it asked; offering twice that, half."""
    kb = next(l.split()[1] for l in hosts[0].exec("cat", "/proc/meminfo").splitlines() if l.startswith("MemTotal:"))
    allocatable = int(kb) * 1024 - (512 << 20)
    show = "cat /sys/fs/cgroup/memory.max"
    runners.start(hosts[0], "--memory", str(allocatable))
    whole = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", show, resources={"memory": "512Mi"}))
    lux.wait_state(whole, "succeeded")
    assert int(lux.logs(whole).split()[0]) == 512 << 20
    runners.stop(hosts[0])
    runners.start(hosts[0], "--memory", str(2 * allocatable))
    half = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", show, resources={"memory": "512Mi"}))
    lux.wait_state(half, "succeeded")
    assert int(lux.logs(half).split()[0]) == 256 << 20
    # The placement says the limit its container got.
    assert lux.get(whole)["placements"][0]["memoryLimit"] == 512 << 20
    assert lux.get(half)["placements"][0]["memoryLimit"] == 256 << 20


def test_a_run_over_its_disk_limit_is_stopped_and_fails(lux, runners, hosts):
    """resources.disk bounds what a Run writes (its writable layer and state
    volumes): past it, the Run is stopped and fails, its state kept."""
    runners.start(hosts[0], "--usage-every", "1s")
    # "kept": the state volume came back non-empty. "wrote": all 64 MiB are in it.
    script = ("[ -s /w/big ] && echo kept; echo start; dd if=/dev/zero of=/w/big bs=1M count=64 2>/dev/null && "
              '[ "$(stat -c %s /w/big)" -eq 67108864 ] && echo wrote; sleep 600')
    run_id = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", script, resources={"disk": "32Mi"},
                                volumes=[{"name": "w", "path": "/w", "kind": "state"}]))
    run = lux.wait_state(run_id, "failed", timeout=60)
    assert run["stateReason"] == "disk limit exceeded", run
    assert run["placements"][-1]["stopReason"] == "disk", run["placements"]
    exceeded = lux.events(run_id, "disk.exceeded")
    assert exceeded and exceeded[0]["data"]["limitBytes"] == 32 << 20, exceeded
    assert lux.json("snapshots", run_id), "its state was not kept"
    # Resumed with room to spare: it runs on, its /w/big still there. Epoch 1
    # was stopped only once over 32 MiB, nearly all of it /w/big, so the
    # restored volume always holds a non-empty /w/big. Only the resumed
    # placement's own stdout counts: `lux logs` joins every placement's.
    lux.run("resume", run_id, "--disk", "256Mi")
    lux.wait_state(run_id, "running", timeout=60)
    epoch = lux.get(run_id)["placements"][-1]["epoch"]
    assert epoch >= 2, lux.get(run_id)["placements"]
    stdout = lambda: "".join(r.get("data", "") for r in lux.records(run_id) if r.get("epoch") == epoch and r.get("ch") == "stdout")
    try:
        wait_until(lambda: stdout() == "kept\nstart\nwrote\n", 60, 0.5, f"epoch {epoch} did not find its state and write 64 MiB")
    except AssertionError as e:
        raise AssertionError(f"{e}; epoch {epoch} stdout {stdout()!r}") from None
    run = lux.get(run_id)
    assert run["state"] == "running" and run["spec"]["resources"]["disk"] == 256 << 20, run
    lux.run("terminate", run_id, "--wait")

    # Under the limit: untouched. The default is 20 GiB.
    ok = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", "dd if=/dev/zero of=/tmp/f bs=1M count=8 2>/dev/null; sleep 3"))
    run = lux.wait_state(ok, "succeeded", timeout=60)
    assert run["spec"]["resources"]["disk"] == 20 << 30, run["spec"]["resources"]


def test_a_run_over_its_effective_disk_limit_is_stopped(lux, runners, hosts):
    """A runner given a nominal disk and a disk headroom (here through its
    environment, as a provisioned host's) holds each Run to
    its share of the real filesystem. With the nominal disk the filesystem's
    whole capacity and half of it kept back, a Run asking 64 MiB is held to
    about 32 MiB: one writing 48 MiB (over its share, under what it asked)
    is stopped, its event carrying both limits and the factor; one writing
    16 MiB is left alone. The host advertises what it scaled by, and the
    CPUs LUX_RUNNER_CPUS gives."""
    # Capacity as the runner reads it (Go's statfs: f_bsize units): used
    # plus unprivileged-free blocks, which writes do not change.
    hosts[0].exec("mkdir", "-p", "/var/lib/lux")
    blocks, free, avail, bsize = map(int, hosts[0].exec("stat", "-f", "-c", "%b %f %a %s", "/var/lib/lux").split())
    capacity = (blocks - free + avail) * bsize
    headroom = capacity // 2
    # Through the environment alone: no size flag.
    runners.start(hosts[0], "--usage-every", "1s", environ={
        "LUX_RUNNER_CPUS": "4", "LUX_RUNNER_DISK": str(capacity), "LUX_RUNNER_DISK_HEADROOM": str(headroom)})
    nominal = 64 << 20
    effective = nominal * (capacity - headroom) // capacity
    assert 31 << 20 < effective <= 32 << 20, effective
    host = lux.json("hosts", "get", hosts[0].name)
    assert host["capacity"]["cpus"] == 4 and host["capacity"]["disk"] == capacity \
        and host["capacity"]["diskHeadroom"] == headroom and host["capacity"]["fsCapacity"] == capacity, host["capacity"]

    vols = [{"name": "w", "path": "/w", "kind": "state"}]
    over = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", "dd if=/dev/zero of=/w/big bs=1M count=48 2>/dev/null; echo wrote; sleep 600",
                              resources={"disk": "64Mi"}, volumes=vols))
    run = lux.wait_state(over, "failed", timeout=60)
    assert run["stateReason"] == "disk limit exceeded", run
    data = lux.events(over, "disk.exceeded")[0]["data"]
    assert data["limitBytes"] == effective and data["nominalLimitBytes"] == nominal and data["usedBytes"] > effective \
        and data["usedBytes"] < nominal and abs(data["limitFactor"] - (capacity - headroom) / capacity) < 1e-9, data
    assert run["spec"]["resources"]["disk"] == nominal, run["spec"]["resources"]

    under = lux.submit(generic(ALPINE_IMAGE, "sh", "-c", "dd if=/dev/zero of=/w/small bs=1M count=16 2>/dev/null; sleep 4",
                               resources={"disk": "64Mi"}, volumes=vols))
    lux.wait_state(under, "succeeded", timeout=60)
    assert not lux.events(under, "disk.exceeded")


def test_disk_is_reserved_on_the_host(lux, runners, hosts):
    """The scheduler reserves resources.disk against what the host offers."""
    runners.start(hosts[0], "--disk", str(1 << 30))
    big = lux.submit(generic(ALPINE_IMAGE, "sleep", "600", resources={"disk": "768Mi"}))
    lux.wait_state(big, "running", timeout=60)
    second = lux.submit(generic(ALPINE_IMAGE, "true", resources={"disk": "512Mi"}))
    from env import wait_until
    wait_until(lambda: lux.get(second).get("stateReason") == "waiting for capacity: 1 host in its pool lacks disk (requested 512.0 MiB)",
               20, 0.5, "not held for disk")
    lux.run("terminate", big, "--wait")
    lux.wait_state(second, "succeeded", timeout=60)


def test_a_timeout_failed_run_resumes_with_more_time(lux, runners, hosts):
    """A Run failed on its timeout resumes with --timeout and runs on; lux
    extend then adds to its timeout while it runs."""
    runners.start(hosts[0])
    spec = generic(ALPINE_IMAGE, "sh", "-c", "echo up; trap 'exit 0' TERM; while :; do sleep 1; done",
                   volumes=[{"name": "w", "path": "/w", "kind": "state"}])
    spec["timeout"] = "5s"
    run_id = lux.submit(spec)
    run = lux.wait_state(run_id, "failed", timeout=90)
    assert run["stateReason"] == "timeout", run
    lux.run("resume", run_id, "--timeout", "2m", "--wait")
    time.sleep(8)  # several reaper ticks past the old 5s
    run = lux.get(run_id)
    assert run["state"] == "running" and run["timeout"] == "2m0s", run
    assert 0 < run["timeoutRemainingSeconds"] <= 120 - 5, run
    out = lux.run("extend", run_id, "1m").stdout
    assert out.startswith(f"{run_id} timeout 3m0s ("), out
    events = [e for e in lux.json("events", run_id) if e["type"] == "timeout.changed"]
    assert [(e["data"]["from"], e["data"]["to"]) for e in events] == [("5s", "2m0s"), ("2m0s", "3m0s")], events
    lux.run("terminate", run_id, "--wait")


def test_a_timeout_counts_running_time_only(lux, runners, hosts):
    """A Run's timeout is time spent running, over its placements: parked
    (stopped) time does not count, so a Run resumed later keeps what it had
    left. With no timeout there is no limit at all."""
    runners.start(hosts[0])
    spec = generic(ALPINE_IMAGE, "sh", "-c", "echo up; trap 'exit 0' TERM; while :; do sleep 1; done",
                   volumes=[{"name": "w", "path": "/w", "kind": "state"}])
    spec["timeout"] = "12s"
    run_id = lux.submit(spec)
    lux.wait_output(run_id, "up", timeout=60)
    time.sleep(4)
    lux.run("stop", run_id, "--wait")
    time.sleep(14)  # parked past the whole timeout: it must not count
    lux.run("resume", run_id, "--wait")
    time.sleep(3)  # about 8s of running so far
    assert lux.get(run_id)["state"] == "running", "stopped on resume for time it spent parked"
    run = lux.wait_state(run_id, "failed", timeout=30)
    assert run["stateReason"] == "timeout", run

    # No timeout: never stopped for time; nothing else stops it here.
    spec.pop("timeout")
    free = lux.submit(spec)
    lux.wait_output(free, "up", timeout=60)
    assert lux.get(free)["spec"].get("timeout") in (None, "0s"), lux.get(free)["spec"]
    time.sleep(5)
    assert lux.get(free)["state"] == "running"
    lux.run("terminate", free, "--wait")
