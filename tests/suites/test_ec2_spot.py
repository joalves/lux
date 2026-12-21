"""EC2 pools, spot instances: an interruption notice moves the host's Runs
to another host, in time, even when a stop is already under way; a host
lost before its exit snapshot is uploaded costs only the work since the
last live snapshot, and an agent session that cannot be restored starts
afresh rather than failing."""

from __future__ import annotations

import json

import pytest

from conftest import AGENT_VOLUMES, FAKE_EC2_TIMERS, fake_only, generic
from ec2_helpers import _clean, pool  # noqa: F401 (_clean is an autouse fixture)
from env import ALPINE_IMAGE, wait_until

pytestmark = pytest.mark.ec2


def ended_or_replaced(run):
    """run, once it is no longer running or stopping, or has a second
    placement; else None."""
    return run if run["state"] not in ("running", "stopping") or len(run["placements"]) > 1 else None


def running_again(run):
    """run, once it runs on a second placement; else None."""
    return run if len(run["placements"]) == 2 and run["state"] == "running" else None


def test_a_spot_interruption_moves_runs_to_another_host(lux, ec2):
    """EC2 takes a spot instance back, with two minutes' notice. Its runner
    sees the notice; the Run on it stops, snapshots, and resumes on a new
    instance with its state, before the old one is gone. Nothing is lost."""
    fake_only(ec2)
    pool(lux, ec2, spot=True, max=2)
    script = "echo start >> /w/log; echo starts=$(wc -l < /w/log); trap 'exit 0' TERM; while :; do sleep 1; done"
    spec = generic(ALPINE_IMAGE, "sh", "-c", script, placement={"pool": "burst"},
                   volumes=[{"name": "w", "path": "/w", "kind": "state"}])
    spec["workload"]["grace"] = "30s"
    run_id = lux.submit(spec)
    lux.wait_output(run_id, "starts=1", timeout=120)
    (inst,) = ec2.running()
    assert inst["market"] == "spot", inst

    ec2.interrupt(inst["id"], seconds=40)
    # Moved before EC2 takes the instance: a new placement, its state carried.
    lux.wait_output(run_id, "starts=2", timeout=85)
    run = lux.get(run_id)
    assert run["state"] == "running", run
    first, second = run["placements"][-2:]
    assert first["host"] != second["host"], run["placements"]
    assert first["stopReason"] == "preempt" and first["state"] == "exited", first
    # The interrupted host was drained and let go of, not written off.
    wait_until(lambda: inst["id"] not in {i["id"] for i in ec2.running()}, 90, 0.3, "the interrupted instance stayed")
    lux.run("terminate", run_id, "--wait")


def test_a_spot_interruption_terminates_a_run_that_is_never_resumed(lux, ec2):
    """A one-shot Run (resumePolicy: never) on a spot instance EC2 takes
    back is stopped and ends terminated, saying why; it is not placed again,
    even with room for it in the pool."""
    fake_only(ec2)
    pool(lux, ec2, spot=True, max=2)
    spec = generic(ALPINE_IMAGE, "sh", "-c", "echo up; trap 'exit 0' TERM; while :; do sleep 1; done",
                   placement={"pool": "burst"}, resumePolicy="never")
    run_id = lux.submit(spec)
    lux.wait_output(run_id, "up", timeout=120)
    (inst,) = ec2.running()

    ec2.interrupt(inst["id"], seconds=40)
    run = wait_until(lambda: ended_or_replaced(lux.get(run_id)), 85, 0.3, "the interrupted Run never ended")
    assert run["state"] == "terminated", run
    assert run["stateReason"] == "preempt: not resumed (resumePolicy never)", run
    assert run["placements"][-1]["stopReason"] == "preempt", run["placements"]
    wait_until(lambda: inst["id"] not in {i["id"] for i in ec2.running()}, 90, 0.3, "the interrupted instance stayed")
    run = lux.get(run_id)
    assert run["state"] == "terminated" and len(run["placements"]) == 1, run
    assert not [e for e in lux.events(run_id, "state") if e["data"]["state"] == "resuming"]
    assert ec2.running() == [], "an instance was launched for a Run that is not resumed"


def test_a_spot_interruption_restarts_a_restart_run_from_scratch(lux, ec2):
    """A Run with resumePolicy: restart is started again on another
    instance from scratch: its state volume is empty there (what the first
    placement wrote is not restored) and its command runs from the start."""
    fake_only(ec2)
    pool(lux, ec2, spot=True, max=2)
    script = "echo start >> /w/log; echo starts=$(wc -l < /w/log); trap 'exit 0' TERM; while :; do sleep 1; done"
    spec = generic(ALPINE_IMAGE, "sh", "-c", script, placement={"pool": "burst"},
                   volumes=[{"name": "w", "path": "/w", "kind": "state"}], resumePolicy="restart")
    run_id = lux.submit(spec)
    lux.wait_output(run_id, "starts=1", timeout=120)
    (inst,) = ec2.running()

    ec2.interrupt(inst["id"], seconds=40)
    run = wait_until(lambda: running_again(lux.get(run_id)), 120, 0.5, "the interrupted Run never ran again")
    first, second = run["placements"]
    assert first["host"] != second["host"] and first["stopReason"] == "preempt", run["placements"]
    states = [e["data"] for e in lux.events(run_id, "state")]
    assert {"state": "resuming", "reason": "auto-restart after preempt"} in states, states
    # Scheduled from no snapshot: its volumes start empty.
    assert [d for d in states if d["state"] == "scheduled"][-1].get("snapshotId") is None, states
    wait_until(lambda: lux.logs(run_id).count("starts=1") == 2, 60, 0.5, "the restart did not start from an empty volume")
    assert "starts=2" not in lux.logs(run_id)
    lux.run("terminate", run_id, "--wait")


def test_a_spot_interruption_shortens_a_stop_already_under_way(lux, ec2):
    """A Run already stopping with a long grace when the notice comes still
    snapshots and uploads before the instance goes."""
    fake_only(ec2)
    pool(lux, ec2, spot=True, max=1)
    # Ignores SIGTERM: only the grace's SIGKILL ends it.
    script = "trap '' TERM; echo kept > /w/f; echo up; while :; do sleep 1; done"
    spec = generic(ALPINE_IMAGE, "sh", "-c", script, placement={"pool": "burst"},
                   volumes=[{"name": "w", "path": "/w", "kind": "state"}])
    spec["workload"]["grace"] = "10m"
    run_id = lux.submit(spec)
    lux.wait_output(run_id, "up", timeout=120)
    (inst,) = ec2.running()
    lux.run("stop", run_id)
    wait_until(lambda: lux.get(run_id)["state"] == "stopping", 30, 0.3, "never stopping")
    ec2.interrupt(inst["id"], seconds=16)
    run = lux.wait_state(run_id, "stopped", timeout=15)
    assert run["placements"][-1]["exitReason"] != "lost", run
    wait_until(lambda: (s := lux.json("snapshots", run_id)) and s[-1]["uploaded"], 30, 0.5, "snapshot not uploaded in time")


def test_a_non_preemptible_pool_launches_on_demand_for_a_non_preemptible_run(lux, ec2):
    """A pool with preemptible false launches on-demand instances, even from
    a template that asks for none, and a Run with placement.preemptible
    false runs there; the same Run naming no pool is refused."""
    fake_only(ec2)
    lux.run("pools", "set", "burst", "--provider", "ec2", "--max", "1", "--preemptible=false",
            "--template", json.dumps(ec2.template))
    [pl] = [p for p in lux.json("pools", "ls") if p["name"] == "burst"]
    assert pl["preemptible"] is False, pl
    spec = generic(ALPINE_IMAGE, "sh", "-c", "echo up; trap 'exit 0' TERM; while :; do sleep 1; done",
                   placement={"pool": "burst", "preemptible": False})
    run_id = lux.submit(spec)
    lux.wait_output(run_id, "up", timeout=120)
    (inst,) = ec2.running()
    assert inst["market"] is None, inst
    r = lux.run("run", "--preemptible=false", "--image", ALPINE_IMAGE, "--", "true", check=False)
    assert r.returncode == 4 and "needs a pool named by placement.pool or placement.poolId" in r.stderr, (r.returncode, r.stderr)
    # Making the pool preemptible while the Run lives there is refused.
    r = lux.run("pools", "set", "burst", "--provider", "ec2", "--max", "1", "--preemptible=true",
                "--template", json.dumps(ec2.template), check=False)
    assert r.returncode == 4 and "before making it preemptible" in r.stderr, (r.returncode, r.stderr)
    lux.run("terminate", run_id, "--wait")


def _restart_luxd(env, ec2, live_every: str):
    """luxd as the ec2 fixture starts it, taking live snapshots every
    live_every ("0s": none)."""
    fake_only(ec2)
    env.stop_luxd()
    env.start_luxd(LUX_EC2_ENDPOINT=ec2.url, AWS_ACCESS_KEY_ID="fake", AWS_SECRET_ACCESS_KEY="fake",
                   AWS_REGION="us-east-1", LUX_LIVE_SNAPSHOT_EVERY=live_every, **FAKE_EC2_TIMERS)
    return ec2


@pytest.fixture
def live_snapshots(env, ec2):
    return _restart_luxd(env, ec2, "2s")


@pytest.fixture
def no_live_snapshots(env, ec2):
    return _restart_luxd(env, ec2, "0s")


def claude_on_spot(fake_image: str, prompt: str) -> dict:
    """A Claude Code Run (lux-fake speaking its protocol) on the burst pool."""
    return {
        "image": {"ref": fake_image},
        "workload": {"adapter": "claude-code", "prompt": prompt, "workdir": "/workspace",
                     "command": ["lux-fake"]},
        "volumes": [dict(v) for v in AGENT_VOLUMES],
        "placement": {"pool": "burst"},
    }


def test_a_spot_host_lost_without_notice_resumes_from_its_live_snapshot(lux, live_snapshots, fake_image):
    """The worst case of a reclaim: the instance goes before any exit
    snapshot is taken. A Claude Code Run on a spot host took live snapshots
    while it ran, so its next placement restores the newest one: its files
    and its conversation (the agent answers from its history), not empty
    volumes and a session it cannot resume."""
    ec2 = live_snapshots
    pool(lux, ec2, spot=True, max=2)
    run_id = lux.submit(claude_on_spot(fake_image, "write /workspace/word.txt PINEAPPLE\necho first"))
    first = lux.wait_activity(run_id, "idle", timeout=120)
    (inst,) = ec2.running()
    assert inst["market"] == "spot", inst
    # A live snapshot of the finished turn reaches S3, and is the Run's.
    live = wait_until(lambda: [s for s in lux.json("snapshots", run_id) if s.get("live") and s["uploaded"]],
                      30, 0.5, "no live snapshot uploaded")
    assert lux.events(run_id, "snapshot.live"), "no snapshot.live event"
    wait_until(lambda: lux.get(run_id).get("snapshotId") == live[-1]["id"], 10, 0.3, "the live snapshot is not the Run's")

    # The first placement's output is only on this host. Save the cursor
    # while it is still reachable, so only new output can prove recovery.
    before_loss = wait_until(lambda: lux.records(run_id), 30, 0.5, "no output from the first placement")
    since = before_loss[-1]["cursor"]

    # Gone without a notice: no stop, no exit snapshot. The Run is lost;
    # resumed, it restores the live snapshot on a new instance.
    ec2.kill(inst["id"])
    lux.wait_state(run_id, "lost", timeout=90)
    lux.run("resume", run_id, "--input", "history")
    wait_until(lambda: "history: write /workspace/word.txt PINEAPPLE" in lux.logs(run_id, "--since", since), 120, 1,
               "the resumed session did not remember its conversation")
    run = lux.get(run_id)
    assert len(run["placements"]) == 2 and run["placements"][0]["hostName"] != run["placements"][1]["hostName"], run
    assert run["sessionId"] == first["sessionId"], "the conversation restarted instead of continuing"
    assert not lux.events(run_id, "session.lost"), "the session was restored, yet reported lost"
    # The files came back too, not just the conversation.
    lux.wait_activity(run_id, "idle", timeout=60)
    since = lux.records(run_id)[-1]["cursor"]
    lux.run("steer", run_id, "read /workspace/word.txt")
    wait_until(lambda: "PINEAPPLE" in lux.logs(run_id, "--since", since), 60, 0.5,
               "the restored workspace does not hold the file written before the host was lost")
    # Paused for each export, and resumed after it: a successful one was
    # paused for some time.
    done = [e for e in lux.events(run_id, "snapshot.local.completed") if e["data"].get("live")]
    assert done and all(e["data"].get("outcome") == "success" and e["data"].get("paused_ms", 0) > 0 for e in done), done
    lux.run("terminate", run_id, "--wait")


def test_a_lost_claude_session_starts_afresh_instead_of_failing(lux, no_live_snapshots, fake_image):
    """A Claude Code Run resumed with a session whose transcript the
    restored volumes do not hold (no snapshot reached S3: its host went
    first) does not exit 1 on `claude --resume`: a new session starts with
    a recovery note and the original prompt, and session.lost says so."""
    ec2 = no_live_snapshots
    pool(lux, ec2, spot=True, max=2)
    run_id = lux.submit(claude_on_spot(fake_image, "echo first"))
    first = lux.wait_activity(run_id, "idle", timeout=120)
    (inst,) = ec2.running()
    ec2.kill(inst["id"])
    lux.wait_state(run_id, "lost", timeout=90)
    # No snapshot reached S3: the volumes start empty, and the transcript
    # of the session the Run keeps is not in them.
    assert lux.get(run_id).get("snapshotId") is None, lux.get(run_id)
    lux.run("resume", run_id)
    wait_until(lambda: lux.get(run_id).get("sessionId") not in (None, "", first["sessionId"]), 120, 0.5, "no new session")
    lux.wait_activity(run_id, "idle", timeout=60)
    run = lux.get(run_id)
    assert run["state"] == "running", run
    lost = lux.events(run_id, "session.lost")
    assert lost and lost[0]["data"]["sessionId"] == first["sessionId"], lost
    # The new session was told what happened, then given the task again.
    since = lux.records(run_id)[-1]["cursor"]
    lux.run("steer", run_id, "history")
    wait_until(lambda: "history:" in lux.logs(run_id, "--since", since), 60, 0.5, "no history")
    out = lux.logs(run_id, "--since", since)
    assert "previous session was interrupted" in out and "echo first" in out, out
    lux.run("terminate", run_id, "--wait")
