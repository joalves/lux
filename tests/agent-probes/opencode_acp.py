#!/usr/bin/env python3
"""Drive `opencode acp` over raw stdio to re-check the protocol facts lux's
opencode adapter relies on (docs/agent-protocols.md §3b; docs/development.md
"Re-verifying an agent CLI"). Not part of any suite: it makes model calls.

Run it with an isolated HOME and a config whose model is cheap, for example:

    H=/tmp/oc-home-1; mkdir -p $H/.config/opencode && cp opencode.json $H/.config/opencode/
    env -u OPENCODE_CONFIG_CONTENT HOME=$H XDG_CONFIG_HOME=$H/.config \
        XDG_DATA_HOME=$H/.local/share XDG_STATE_HOME=$H/.local/state XDG_CACHE_HOME=$H/.cache \
        OC=/path/to/opencode PROBE_CWD=/tmp/oc-work timeout 200 python3 opencode_acp.py steer1

Every message in and out is appended to $PROBE_LOG (ndjson, {"t", "dir", "msg"}),
the agent's stderr to $PROBE_STDERR. $PROBE_CAPS (JSON) is merged into the
client capabilities: '{"session":{"compaction":{}}}' for compaction updates,
'{"_meta":{"opencode/child-session-updates":true}}' for child-session
notifications. Unset any OPENCODE_* variables of your own shell first: a
background service started with them keeps them.

Scenarios: init, prompt, steer, steer1 (steer during a tool; the reply should
be BANANA), steerfinal (steer during the final step), steer2prompt (a second
session/prompt mid-turn), cancel, cancelempty (steer, cancel, then an empty
prompt reads it), image (IMG=<png>), perm, permext <path>, child, compact,
mcp <url> (see the X-Probe header), remember <word>, load <session id>.
"""

import json, os, subprocess, sys, threading, time, queue, base64

OC = os.environ.get("OC", "opencode")
LOG = open(os.environ.get("PROBE_LOG", "/tmp/acp_probe.ndjson"), "a")
CWD = os.environ.get("PROBE_CWD", os.getcwd())
EXTRA = os.environ.get("PROBE_ARGS", "").split()


class Client:
    def __init__(self, argv=None):
        argv = argv or [OC, *EXTRA, "acp"]
        self.p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=open(os.environ.get("PROBE_STDERR", "/tmp/acp_probe.stderr"), "a"),
                                  cwd=CWD, start_new_session=True)
        self.id = 0
        self.pending = {}
        self.updates = queue.Queue()
        self.all = []
        self.t0 = time.time()
        threading.Thread(target=self._read, daemon=True).start()

    def log(self, d, m):
        LOG.write(json.dumps({"t": round(time.time() - self.t0, 3), "dir": d, "msg": m}) + "\n")
        LOG.flush()

    def _read(self):
        for line in self.p.stdout:
            try:
                m = json.loads(line)
            except Exception:
                continue
            self.log("in", m)
            self.all.append((time.time() - self.t0, m))
            if "id" in m and "method" not in m:
                q = self.pending.pop(m["id"], None)
                if q:
                    q.put(m)
            elif "method" in m and "id" in m:
                self.on_request(m)
            else:
                self.updates.put(m)

    def on_request(self, m):
        if m["method"] == "session/request_permission":
            opts = m["params"].get("options", [])
            choice = next((o["optionId"] for o in opts if o.get("kind") == "allow_once"), opts[0]["optionId"] if opts else "")
            self.send({"jsonrpc": "2.0", "id": m["id"], "result": {"outcome": {"outcome": "selected", "optionId": choice}}})
        else:
            self.send({"jsonrpc": "2.0", "id": m["id"], "error": {"code": -32601, "message": "no"}})

    def send(self, m):
        self.log("out", m)
        self.p.stdin.write((json.dumps(m) + "\n").encode())
        self.p.stdin.flush()

    def start(self, method, params):
        self.id += 1
        q = queue.Queue()
        self.pending[self.id] = q
        self.send({"jsonrpc": "2.0", "id": self.id, "method": method, "params": params})
        return q

    def call(self, method, params, timeout=120):
        r = self.start(method, params).get(timeout=timeout)
        return r

    def notify(self, method, params):
        self.send({"jsonrpc": "2.0", "method": method, "params": params})

    def init(self, caps=None):
        caps = caps or {"fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False}
        caps.update(json.loads(os.environ.get("PROBE_CAPS", "{}")))
        return self.call("initialize", {"protocolVersion": 1, "clientCapabilities": caps,
            "clientInfo": {"name": "probe", "version": "1"}})

    def new(self, mcp=None):
        r = self.call("session/new", {"cwd": CWD, "mcpServers": mcp or []})
        return r["result"]["sessionId"]

    def close(self):
        self.p.stdin.close()


def text(s):
    return [{"type": "text", "text": s}]


def kinds(c):
    out = []
    for t, m in c.all:
        if m.get("method") == "session/update":
            out.append((round(t, 2), m["params"]["update"].get("sessionUpdate")))
        elif "method" in m:
            out.append((round(t, 2), m["method"]))
    return out


def main():
    sc = sys.argv[1]
    c = Client()
    r = c.init()
    print("init:", json.dumps(r.get("result"))[:600])
    if sc == "init":
        c.close(); c.p.wait(30); return
    if sc == "load":
        sid = None
    else:
        sid = c.new()
    print("session:", sid)
    if sc == "prompt":
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Reply with just the word: pong")})
        print("result:", json.dumps(r))
    elif sc == "steer":
        q = c.start("session/prompt", {"sessionId": sid, "prompt": text(
            "Use the bash tool to run `sleep 6; echo one`, then after it finishes run `echo two` with bash, then reply with just: finished")})
        time.sleep(float(os.environ.get("STEER_AFTER", "3")))
        t = time.time() - c.t0
        r = c.call("_session/steering", {"sessionId": sid, "prompt": text("Also: end your final reply with the word BANANA.")})
        print(f"steer at {t:.2f}:", json.dumps(r))
        res = q.get(timeout=180)
        print("result:", json.dumps(res))
        time.sleep(2)
        r = c.call("_session/steering", {"sessionId": sid, "prompt": text("idle steer")})
        print("idle steer:", json.dumps(r))
    elif sc == "steer1":
        # One tool call, then the final step: a steer sent during the tool
        # is read by the final step only if delivered at the next step.
        q = c.start("session/prompt", {"sessionId": sid, "prompt": text(
            "Use the bash tool to run `sleep 6; echo one`, then reply with just: finished")})
        time.sleep(float(os.environ.get("STEER_AFTER", "3.5")))
        t = time.time() - c.t0
        r = c.call("_session/steering", {"sessionId": sid, "prompt": text("Change of plan: instead of 'finished', reply with just: BANANA")})
        print(f"steer at {t:.2f}:", json.dumps(r))
        res = q.get(timeout=180)
        print(f"result at {time.time()-c.t0:.2f}:", json.dumps(res))
        time.sleep(3)
        print("late messages after result:", [k for k in kinds(c) if k[0] > time.time() - c.t0 - 3])
    elif sc == "steerfinal":
        # Steer while the final (text-only) step streams.
        q = c.start("session/prompt", {"sessionId": sid, "prompt": text(
            "Without using any tools, write the numbers 1 to 150 separated by spaces, then the word: finished")})
        while not any(k == "agent_message_chunk" for _, k in kinds(c)):
            time.sleep(0.05)
        time.sleep(0.5)
        t = time.time() - c.t0
        r = c.call("_session/steering", {"sessionId": sid, "prompt": text("After that, also reply with the word: BANANA")})
        print(f"steer at {t:.2f}:", json.dumps(r))
        res = q.get(timeout=180)
        print(f"result at {time.time()-c.t0:.2f}:", json.dumps(res))
        time.sleep(8)
        txt = "".join(m["params"]["update"]["content"].get("text", "") for _, m in c.all
                      if m.get("method") == "session/update" and m["params"]["update"].get("sessionUpdate") == "agent_message_chunk")
        print("reply tail:", txt[-200:])
        print("updates after result:", [k for k in kinds(c) if k[0] > float(json.dumps(0))][-6:])
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Reply with just: ok")})
        print("next prompt:", json.dumps(r))
        txt2 = "".join(m["params"]["update"]["content"].get("text", "") for _, m in c.all
                       if m.get("method") == "session/update" and m["params"]["update"].get("sessionUpdate") == "agent_message_chunk")
        print("reply after next prompt (new text):", txt2[len(txt):][:300])
    elif sc == "cancelempty":
        q = c.start("session/prompt", {"sessionId": sid, "prompt": text("Use bash to run `sleep 20; echo one`, then reply with just: finished")})
        while not any(k == "tool_call_update" for _, k in kinds(c)):
            time.sleep(0.1)
        time.sleep(1)
        r = c.call("_session/steering", {"sessionId": sid, "prompt": text("Reply with just the word: BANANA")})
        print("steer:", json.dumps(r))
        time.sleep(0.3)
        c.notify("session/cancel", {"sessionId": sid})
        print("result:", json.dumps(q.get(timeout=60)))
        time.sleep(1)
        n = len(c.all)
        r = c.call("session/prompt", {"sessionId": sid, "prompt": []})
        print("empty prompt:", json.dumps(r))
        print("reply:", "".join(m["params"]["update"]["content"].get("text", "") for _, m in c.all[n:]
                              if m.get("method") == "session/update" and m["params"]["update"].get("sessionUpdate") == "agent_message_chunk"))
    elif sc == "steer2prompt":
        q = c.start("session/prompt", {"sessionId": sid, "prompt": text("Use bash to run `sleep 5; echo one`, then reply with just: finished")})
        time.sleep(2)
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("second prompt")})
        print("second prompt:", json.dumps(r))
        print("result:", json.dumps(q.get(timeout=180)))
    elif sc == "cancel":
        q = c.start("session/prompt", {"sessionId": sid, "prompt": text("Use bash to run `sleep 20; echo one`, then reply with just: finished")})
        time.sleep(4)
        r = c.call("_session/steering", {"sessionId": sid, "prompt": text("Also say BANANA at the end.")})
        print("steer:", json.dumps(r))
        time.sleep(0.5)
        c.notify("session/cancel", {"sessionId": sid})
        print("result:", json.dumps(q.get(timeout=60)))
        time.sleep(1)
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Reply with just: ok")})
        print("next prompt:", json.dumps(r))
    elif sc == "image":
        png = open(os.environ["IMG"], "rb").read()
        r = c.call("session/prompt", {"sessionId": sid, "prompt": [
            {"type": "image", "mimeType": "image/png", "data": base64.b64encode(png).decode()},
            {"type": "text", "text": "What single word is written in this image? Reply with just the word."}]})
        print("result:", json.dumps(r))
    elif sc == "compact":
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Remember the secret word: kiwi. Reply with just: ok")})
        print("r1:", json.dumps(r))
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("/compact")})
        print("compact:", json.dumps(r))
    elif sc == "perm":
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text(
            "Use bash to run `cat /etc/hostname > ./perm-test.txt` and then reply with just: done")})
        print("result:", json.dumps(r))
    elif sc == "child":
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text(
            "Use the task tool to launch a general subagent whose job is to reply with the word: cherry. Then reply with just what it said.")})
        print("result:", json.dumps(r))
    elif sc == "load":
        # resume: a new process loads a session made by an earlier one.
        sid = sys.argv[2]
        r = c.call("session/load", {"sessionId": sid, "cwd": CWD, "mcpServers": []})
        print("load:", json.dumps(r)[:300])
        print("replayed:", kinds(c))
        n = len(c.all)
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Without using any tools: what was the secret word? Reply with just the word.")})
        print("result:", json.dumps(r))
        print("reply:", "".join(m["params"]["update"]["content"].get("text", "") for _, m in c.all[n:]
                              if m.get("method") == "session/update" and m["params"]["update"].get("sessionUpdate") == "agent_message_chunk"))
    elif sc == "remember":
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Remember the secret word: " + sys.argv[2] + ". Reply with just: ok")})
        print("result:", json.dumps(r))
    elif sc == "permext":
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text(
            "Use the write tool (not bash) to create the file " + sys.argv[2] + " containing the word hi, then reply with just: done")})
        print("result:", json.dumps(r))
    elif sc == "mcp":
        url = sys.argv[2]
        c2 = c.call("session/new", {"cwd": CWD, "mcpServers": [{"type": "http", "name": "probe", "url": url,
                                                                "headers": [{"name": "X-Probe", "value": "hdr-ok"}]}]})
        print("new with mcp:", json.dumps(c2)[:300])
        sid = c2["result"]["sessionId"]
        r = c.call("session/prompt", {"sessionId": sid, "prompt": text("Call the probe MCP tool `ping` once and reply with what it returned.")})
        print("result:", json.dumps(r))
    print("kinds:", kinds(c))
    print("session:", sid)
    c.close()
    try:
        print("exit:", c.p.wait(30))
    except subprocess.TimeoutExpired:
        print("exit: still running after 30s")


if __name__ == "__main__":
    main()
