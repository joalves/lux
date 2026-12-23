# The RunSpec

A RunSpec describes what a Run executes. You submit it as YAML or JSON
(`lux run -f spec.yaml`). luxd validates it and fills in defaults,
reporting every problem at once. It stores the result without secret
values.

```yaml
name: fix-flaky-test            # optional, for humans; changeable later (see Name)
labels: { team: payments }      # free-form; filter with `lux ls -l team=payments`

image:
  ref: ghcr.io/acme/agent@sha256:…        # exactly one of ref or build

workload:
  adapter: claude-code          # generic | acp | claude-code | codex | opencode | agy
  command: [claude, --model, sonnet]      # default: the adapter's
  prompt: "Fix the flaky test in tests/api"
  attachments:                  # images with the first prompt (agent adapters)
    - { name: failing.png, contentType: image/png, data: iVBORw0KGgo… }   # base64
  workdir: /workspace/repos/api
  user: agent                   # default: the image's USER; its groups: docs/podman.md
  grace: 30s                    # graceful stop before SIGKILL
  idleTimeout: 5m               # agent only; stop when idle; unset or 0: never
  beforeStop:                   # run in the container on every stop, first
    command: [sh, -c, "git -C /workspace/repos/api diff > /tmp/final.patch && /.lux/bin/lux-shim publish /tmp/final.patch"]
    timeout: 10s                # default 10s or half of `grace`; at most `grace`
  resume: { command: [...] }    # generic only: what to run on resume
  mcpServers:                   # remote MCP servers the agent is given
    - name: tracker
      url: https://mcp.acme.dev/mcp
      headers:
        - { name: Authorization, secret: TRACKER_TOKEN }  # the value is the secret's
  services:                     # HTTP services called through a local socket
    - name: tracker-api         # /.lux/services/tracker-api.sock, $LUX_SERVICE_TRACKER_API
      url: https://api.acme.dev/v2
      headers:
        - { name: Authorization, secret: TRACKER_TOKEN }  # added by lux; the workload never has it
  servers:                      # named ports, started on every start of the Run
    - name: web                 # its preview: https://web-<8 of its id>.<preview domain>
      port: 3000
      command: [sh, -c, "npm run dev -- --host 0.0.0.0 --port 3000"]   # optional
      workdir: repos/api        # optional; relative: against workdir
      env: { VITE_API_URL: "http://localhost:8080" }                   # optional, not secret
      afterSync: [npm, ci]      # optional: run first when it starts after a sync
      inject: '<script src="/banner.js"></script>'   # optional: added after <head> on its preview's pages

init:
  script: npm ci                # runs before the workload, on every start

env: { NODE_ENV: test }

secrets:                        # values supplied by the caller; never stored
  - { name: ANTHROPIC_API_KEY, value: sk-…, as: env }
  - { name: npmrc, value: "…", as: file, path: /home/agent/.npmrc }
  - { name: GITHUB_TOKEN, value: ghp_… }   # used as a git credential below
  - { name: TRACKER_TOKEN, value: "Bearer …" }  # an MCP header above

git:
  repositories:
    - name: api
      url: https://github.com/acme/api.git
      ref: main                 # branch, tag or sha; default: the remote's HEAD
      credential: GITHUB_TOKEN  # a secret name; the runner uses it, the container never sees it
      path: /workspace/repos/api  # default: /workspace/repos/<name>
    - name: shared-lib
      url: https://github.com/acme/shared-lib.git
      push: false               # for context: `lux push` leaves it alone
  push:
    branch: lux/fix-flaky-test  # where `lux push` pushes

volumes:
  - { name: workspace, path: /workspace, kind: state }     # snapshotted on every exit
  - { name: home, path: /home/agent, kind: state }
  - { name: cache, path: /cache, kind: ephemeral }         # empty on every start

resources: { cpus: 4, memory: 8Gi, disk: 50Gi, pids: 2048, diskGrace: 5m }   # diskGrace: time allowed over disk
# resources: { size: m-2-arm64 }  # on a shaped pool: one of its sizes instead (lux pools sizes <pool>)
timeout: 4h                     # running time, over all placements; unset: no limit; `lux extend` changes it
resumePolicy: auto              # auto | restart | manual | never | transient: after a drain, preemption or migration (see below)

placement:
  pool: default                 # omitted: the tenant's default pool (see Rules)
  # poolId: pool_…              # or the pool by id, which a rename keeps; not with pool
  requires: { arch: amd64 }     # host labels that must match
  prefers: { region: eu-west-1 }
  # preemptible: false          # lux never takes it away on its own; needs a named non-preemptible pool (see Non-preemptible Runs)

network:
  egress:                       # default deny: only these are reachable
    - host: api.anthropic.com
    - host: mcp.acme.dev        # the MCP server needs its own rule
    - cidr: 140.82.112.0/20
    # - host: "*.actions.githubusercontent.com"  # any name under it, not the apex
  # unrestricted: true          # no egress filtering (the hard blocks still apply)
  ports:
    - { port: 3000, name: web }

sandbox:
  nestedContainers: false
  cgroupDelegation: false
  readOnlyRoot: false

artifacts:
  paths: ["/workspace/out/**"]
```

## Name

`name` is for humans: lux shows it and sorts by it, and nothing else depends on
it. It is at most 200 bytes of UTF-8 with no control characters (C0, DEL, C1),
kept as given, whitespace included. A submit with an invalid name is refused
(422 `invalid_spec`).

The name can be changed later, in any state, terminated included, under the
same rules: `PATCH /v1/runs/{id}` with `{"name": "…"}` (`lux rename <run>
<name>`), `""` to clear it. The Run's `name` and `spec.name` change together,
and a `renamed` event records `from`, `to` and `by`. Labels cannot be changed.

## Labels

`labels` are free-form `key: value` strings. `lux ls -l key=value` and
`GET /v1/runs?label=key=value` filter Runs by them, and costs can be
grouped and filtered by them (`lux costs --by label:KEY`, `--label`;
[Run costs](costs.md)).

By convention, `app` names the tool that submitted the Run: jervasion sets
`app=jervasion`. The console's Cost panel breaks cost down by `app` by
default when Runs carry it. luxd does not enforce it. Who submitted a Run
(the API key, or the person signed in) is recorded apart from its labels,
as `submittedBy` on `GET /v1/runs/{id}`.

## Spot Runs

`spot: true` opts the Run into opportunistic scheduling, independent of whether
its host is EC2 spot, on-demand or static. Spot Runs only use existing live,
connected, compatible hosts; their demand never launches a host or keeps one
alive. Admission requires the requested CPU, memory, disk and run-slot vector to
have been continuously free for **more than 60s**, with no eligible queued normal
Run winning that space. Spot Runs may wait in the queue like normal submissions.

Omitted `resumePolicy` is stored as `never`. Explicit `never` is accepted; any
other policy (including `auto`, `restart` and `manual`) is rejected with 422
`invalid_spec`: `resumePolicy: spot Runs require never (or omit resumePolicy), got
"VALUE"`. A spot Run cannot be resumed or automatically restarted. When normal
work needs its capacity, or an idle host scales down, the placement is reclaimed:
SIGTERM immediately on the runner's first notice, then SIGKILL at 15s if it is
still alive. Workload `grace` and `beforeStop` cannot postpone either signal;
the reclamation does not run the beforeStop hook. The Run ends terminated with
an explicit cause. No state-volume snapshot is exported, but existing output and
artifacts retain the usual `never` behavior (they are not erased).

A spot Run's end frees its disk for other work, so the runner removes its
container and its state, ephemeral and engine volumes before reporting the end,
also when the Run ends while still starting. While that removal fails the runner
retries it and the Run stays `stopping` with its disk reserved; the first
failure adds a `disk.release_failed` event to the Run (`data.error`: podman's
error), once per runner process.

```yaml
spot: true
image: { ref: alpine }
workload: { command: [sh, -c, "make test"] }
# resumePolicy: never             # optional; this is the stored default
```

`lux run --spot --dry-run` (API `POST /v1/runs?validateOnly=true`) checks the same
normalization, validation, shaped sizing and spot admission as submission. It
writes nothing and needs only secret names, not values. The structured result
distinguishes a valid spec from one that would start now, with effective resources
and pool, an eligible host, or blockers and remaining settling wait. It is advisory,
not a reservation or a workload-success guarantee: concurrent work can change
availability immediately. See [CLI](cli.md#runs).

## Non-preemptible Runs

`placement.preemptible: false` opts the Run into a guarantee: lux never takes
it away on its own initiative. Omitted, it is `true`: every Run is
preemptible unless it opts out.

```yaml
image: { ref: alpine }
workload: { command: [sh, -c, "make release"] }
placement: { pool: steady, preemptible: false }
```

At submit, `validateOnly` (`lux run --dry-run`) and on a resume that moves the
Run to another pool, the same rules apply:

- The pool must be named, by `placement.pool` or `placement.poolId`. Without
  one the submit is refused with 422 `pool_required`: a tenant's or the
  platform's default pool is never used.
- That pool must have `preemptible: false`
  ([Hosts and pools](concepts.md#hosts-and-pools)); otherwise 422
  `pool_preemptible`. So must the pool a resume moves it to
  (`lux resume --pool`, `placement.poolId`). Sizes resolve against it as for
  any Run.
- `spot: true` does not go with it: 422 `invalid_spec`.

The Run is placed only on a host that is not a spot instance (`hosts.market`
is not `spot`; a static host has none) and whose lux-runner exempts it from
its disk guard. Other hosts are `capability` blockers in a `validateOnly`
answer, and its wait reason says they cannot take a non-preemptible Run.
An operator's `lux resume --to` or `lux migrate --to` naming such a host is
refused with 422 `invalid_spec`, before the Run is stopped or changed.

What the guarantee covers, exactly:

- **Host disk pressure.** The runner's low-free-space guard
  ([operations](operations.md#disk-pressure)) never stops the Run, whatever
  its excess. With nothing else to stop, the host reports the pressure as
  unrelieved and takes no new Run until it recovers.
- **Spot interruption.** None: the Run is never on a spot instance.
- **Spot reclamation.** None: only `spot: true` Runs are reclaimed.
- **Scale-down and outdated-binary drains.** None, as for every Run: they
  wait for a host's live Runs to end.

What still applies, as to any Run:

- its own `timeout` and `workload.idleTimeout`;
- a stop or terminate asked for;
- its own disk limit: over `resources.disk` for longer than `diskGrace`, or
  at twice it, it is stopped and fails (`disk`);
- an operator's forced action: `lux hosts drain --force-evict`,
  `lux pools rm --force-evict`, `lux migrate`.

A host lost to its provider (an AWS maintenance or retirement event of an
on-demand instance, a hardware failure) is not lux's initiative and is not
covered.

## Rules

- `image`: exactly one of `ref` or `build`.
- `workload.adapter` decides how the workload is started, steered, stopped
  and resumed (see [adapters](adapters.md)). Agent adapters need their
  session paths on a state volume (for example `/home/agent` for Claude
  Code's `~/.claude`). A spec that leaves them off is rejected, because it
  would lose its conversation on the first resume.
- `env` names must be valid variable names and must not start with `LUX_`.
- **The Run's identity is in the workload's environment**: `LUX_RUN_ID` is
  the Run's id and `LUX_EPOCH` its placement's number, for the workload,
  init, `beforeStop`, servers and `lux exec`.
- **The Run's size is in the workload's environment**, for tools that
  size their parallelism or heap: `LUX_CPUS` is `resources.cpus` as
  given (`0.5`, `2`), and `LUX_MEMORY_LIMIT` is the container's memory
  limit in bytes, the value of its `/sys/fs/cgroup/memory.max` (the
  placement's `memoryLimit`: `resources.memory` scaled to the host's
  share, in whole pages). They are set for the workload, init,
  `beforeStop`, servers and `lux exec`. lux sets no other sizing variable
  (`OMP_NUM_THREADS` and the like are the spec's to set). Nested
  containers do not inherit them: pass them on (`docker run -e
  LUX_CPUS`). They take precedence over the image's environment; an `env`
  secret of the same name overrides them. Spec `env` cannot use `LUX_` names.
- **On a host whose runner pins Runs (`lux-runner --cpuset`)**, a Run is
  also confined to `ceil(resources.cpus)` of the host's CPUs: `nproc`,
  its affinity and its cgroup's `cpuset.cpus.effective` show that many,
  and `LUX_CPUSET` holds them in cpu-list form (`4-5`). `cpu.max` still
  holds `resources.cpus` of CPU time. The runner places by demand (each
  pinned Run's `cpus` spread over its set): a fractional Run joins a CPU
  other fractions already use, as long as their sum stays within one CPU,
  and whole-CPU Runs take CPUs nothing else uses, then the least used
  ones. A set is chosen when the container is created and never moved:
  CPUs a Run frees go to later Runs, not to Runs already running, so a
  host whose Runs come and go can have pinned Runs sharing CPUs while
  others are idle. A resume may be pinned to other CPUs.
- **Containers a nested Run with `sandbox.cgroupDelegation: true` starts
  with Podman default to the Run's size.** One started without `-m` has
  the Run's memory limit as its `memory.max`, with swap off as for the Run
  itself, and one without `--cpus` the Run's `resources.cpus` as its
  `cpu.max`; its own `-m` or `--cpus` win up to the Run's and are lowered
  to the Run's above it, and `--cgroup-conf memory.max=`/`cpu.max=` win,
  still capped by the Run's limits. Programs that size themselves from
  their cgroup (ClickHouse, the JVM) then size to the Run, not the host
  ([why](podman.md#default-limits-of-nested-containers)).
  lux does it with a Podman `precreate` hook registered through
  `CONTAINERS_CONF_OVERRIDE`; a spec that sets `CONTAINERS_CONF_OVERRIDE`
  itself opts out, and a runner whose `--shim` predates the hook registers
  none. Without delegation lux registers no hook: inner containers stay
  in the Run's cgroup (see *Limits of nested containers* below).
- Secrets are `env` (the default) or `file` (placed on a tmpfs and linked
  at `path`). A file secret is never in a snapshot. Every resume must
  supply every secret again.
- Volume paths must be absolute. `/.lux` is reserved.
  `kind` is `state` (the default), `ephemeral` or `cache`.
  Cache names match `[a-z0-9][a-z0-9._-]{0,62}`. A cache cannot overlap
  a state volume, a repository path, an adapter session path or `$LUX_INPUTS`.
  Use separate state mounts for the checkout and session, not a state
  mount over the whole home when a cache lives inside it.
  For example:

  ```yaml
  volumes:
    - { name: workspace, path: /workspace, kind: state }
    - { name: session, path: /home/agent/.claude, kind: state }
    - { name: gomod, path: /home/agent/go/pkg/mod, kind: cache }
  ```

  A cache is shared by the tenant's Runs on that host with the same name,
  workload UID and GID, never another tenant's. Different UID or GID means
  a separate cache, so ownership stays stable. It is never snapshotted,
  uploaded or restored. A resume here reuses it; another host has its own
  cache, possibly empty. Contents may vanish anytime: no secrets or files
  needed to resume. Concurrent mounts are allowed; lux does not lock.
  Use tools whose caches support concurrent writers (Go, npm, uv, pip,
  Gradle). Cache bytes belong to the host, not `resources.disk`.
- **Resources** are what a Run gets and what the scheduler reserves on its
  host: `cpus` (a CPU quota; `0.5` is half a CPU), `memory` (what the Run
  asks for, in its host's terms, the machine's gross memory; the
  container's limit, with no swap beyond it, is this × the host's factor,
  [MemTotal less headroom over what the host offers](concepts.md#memory-the-hosts-terms-scaled-to-what-linux-sees),
  and a placement reports it as `memoryLimit`), `disk` (what it may write: its container's
  writable layer plus its state volumes), `pids` (processes). They default
  to **2 CPUs, 8 GiB of memory, 20 GiB of disk and 4096 processes**, and an
  operator can change the defaults (`LUX_DEFAULT_CPUS`,
  `LUX_DEFAULT_MEMORY`, `LUX_DEFAULT_DISK`, `LUX_DEFAULT_PIDS` on luxd).
  Sizes accept `512Mi`, `8Gi`, `1G`, or bytes. A Run waits until a host in
  its pool has that much free; an image build is held to the same CPU,
  memory and process limits.
- **Disk is measured, not capped by the filesystem**, so lux needs no
  special storage on hosts. The runner samples each Run's use (every 15s
  by default, `lux-runner --usage-every`). `resources.diskGrace` (a
  duration, `0` to `1h`, e.g. `5m`) is how long a Run may stay over its
  `disk` before it is stopped: once every sample for that long has been
  over the limit, the Run gets a `disk.exceeded` event, is stopped and
  snapshotted as usual, and ends `failed` with reason `disk limit
  exceeded`. A sample at or under the limit restarts the count, so a
  brief overshoot (image layers extracted, a large temporary file, a cache
  restored then cleaned) is not stopped. The grace is counted in samples,
  so a Run over its disk is stopped between `diskGrace` and `diskGrace`
  plus one interval from the first sample over. With `diskGrace` `0` the
  Run is stopped on the first sample over. Unset, it is luxd's default
  (`LUX_DEFAULT_DISK_GRACE`, `0` unless an operator changed it), which
  luxd writes into the Run's stored spec at submit; an explicit `0s`
  stands over a non-zero default. Each placement (a resume, a move)
  starts its grace from zero.
  **On a host that does not scale disk, at its ceiling, twice its
  `disk`, a Run is stopped at once, whatever its grace**: the host's disk
  is shared, and a write left unbounded for the whole grace could fill it
  for every other Run. Between two samples a Run can write about one
  interval's worth past its ceiling. **On a host that scales disk** (a
  shaped pool's: [shaped pools](concepts.md#shaped-pools)) there is no
  ceiling: its runner guards the host's free space instead ([disk
  pressure](operations.md#disk-pressure)). When the host runs low on
  disk, a Run over its limit, even within its grace, may be stopped: it
  gets a `disk.pressure_stop` event (`usedBytes`, `limitBytes`,
  `excessBytes`, `freeBytes`, `lowFreeBytes`, `recoverFreeBytes`, and
  `reason`) and ends `failed`, snapshotted as usual, with a reason such as
  `stopped: host disk pressure, 12.3 GiB over its 37.5 GiB disk limit`. A
  Run at or under its limit is never stopped for the host's disk.
  A sample whose measurement failed never restarts the count; it still
  counts if what was measured is already over the limit, so a Run whose
  disk cannot be measured at all is not stopped for it; the runner logs
  a failing probe once per placement, with the error. The event's
  data carries `usedBytes`, `limitBytes`, `graceSeconds` and `ceiling`
  (`true` when the sample that stopped it was at the ceiling, whether or
  not its grace had also run out). On a host that scales disk (a shaped
  pool's: [shaped pools](concepts.md#shaped-pools)), `limitBytes` is the
  limit the Run was held to, its `disk` scaled to the host's filesystem,
  and the data adds `nominalLimitBytes` (its `disk`) and `limitFactor`;
  the grace counts from `limitBytes`, and `ceiling` is always `false`. Its state is kept: resume it with a
  larger limit (`lux resume <run> --disk 40Gi`, or `resources.disk` in the
  resume request) or a longer grace (`--disk-grace`,
  `resources.diskGrace`), or it is stopped again. tmpfs mounts (with
  `readOnlyRoot`) count against memory, not disk.
- **A resume can change cpus, memory, disk and diskGrace** of a stopped
  Run: cpus and memory larger or smaller, disk larger, or smaller only if
  its saved state fits with headroom, diskGrace to any value from 0 to 1h
  ([resizing on resume](concepts.md#resizing-on-resume)).
- **Disk is reserved only where the host says how much it has**
  (`lux-runner --disk`); otherwise each Run's limit still applies, but
  the scheduler does not add them up.
- **`resources.size`** names a size of a [shaped pool](concepts.md#shaped-pools)
  (`lux pools sizes <pool>` lists them; `lux run --size`): the Run gets
  that size's cpus, memory and disk. `pids` stays its own field, with its
  default. On a shaped pool:
  - `size` with any of `cpus`, `memory` or `disk` is refused, 422
    `size_conflict`; a name not in the pool's ladder (another family or
    arch included), 422 `unknown_size`.
  - without `size`, the `cpus`, `memory` and `disk` given are **rounded up**
    to the smallest size that covers every one of them: on an 8-CPU, 32 GiB,
    160 GiB `m` pool, `{cpus: 3, memory: 10Gi}` and `{cpus: 1, memory: 12Gi}`
    both get `m-4-arm64` (4 CPUs, 16 GiB, 80 GiB). A field left out is not
    filled from luxd's defaults first, so `{cpus: 1}` gets `m-1-arm64`
    whatever `LUX_DEFAULT_MEMORY` or `LUX_DEFAULT_DISK` say.
  - with none of `size`, `cpus`, `memory` and `disk`, the Run gets the
    pool's default size (its shape's `defaultCpus`).
  - more than the whole host in any of them is refused, 422
    `size_too_large`, naming what was asked and the largest size; a zero or
    negative value, 422 `invalid_spec`.
  - the Run's `spec.resources` is the size's: the scheduler reserves it and
    costs price it. `size` itself is not kept in the spec: the Run's
    `sizing` (submit's answer, `GET /v1/runs/{id}`, `GET /v1/runs`) has
    `requested` (what the submit gave, only those fields) and `resolved`
    (`size`, `cpus`, `memory`, `disk`).
  - an `Idempotency-Key` retry is compared by what it asks for: the same
    `resources` returns the first Run; other ones, even ones rounding to
    the same size, are 409 `idempotency_conflict`.

  On an unshaped pool (every pool without a `shape`), `size` is refused
  with 422 `size_unsupported`; `cpus`, `memory` and `disk` are taken as
  given, luxd's defaults filling the rest, exactly as before, and the Run
  has no `sizing`. A luxd that predates sizes refuses `size` as an unknown
  field; a client should check that the release lists `pool-sizes` in
  `FEATURES`.
- `placement.pool` names the pool a Run runs in. Omitted: the tenant's
  default pool, else the platform's default pool, else the pool named
  `default` ([default pools](operations.md#pools-and-the-default-pool)).
  luxd chooses when the Run is submitted and writes the choice into the
  stored spec, so the Run stays in that pool when the default changes; its
  `submitted` event carries `pool`, `poolFrom` (`tenant-default`,
  `platform-default`, `fallback` or `spec`) and `poolOwner` (`tenant` or
  `platform`, absent when no pool has the name). A named pool, `default`
  included, is used as it is: the tenant's pool of that name if it has
  one, else the platform's.
- `placement.poolId` names the pool by its id (`pool_…`, the `id` of
  `GET /v1/pools`), which a rename does not change: the tenant's pool with
  that id, else the platform's. luxd writes that pool's current name into
  `placement.pool` of the stored spec (`poolFrom` `spec`). An id that no
  such pool has (none, another tenant's, a removed pool) is refused at
  submit with 422 `unknown_pool`; the Run is not created. A spec that sets
  both `pool` and `poolId` is refused with 422 `invalid_spec`.

## Timeout

`timeout` is the most running time a Run may have, summed over all its
placements: from each placement reaching running to its end. Time stopped,
lost or waiting for a host does not count. luxd checks it on each reaper
tick; past it the Run is stopped (stop reason `timeout`) and ends `failed`
with reason `timeout`. `GET /v1/runs/{id}` shows `timeout` and
`timeoutRemainingSeconds`, counted as the reaper counts.

It can change while the Run runs, or before it is resumed
(`POST /v1/runs/{id}/timeout`, `lux extend`):

```bash
lux extend run_x 1h            # add an hour
lux extend run_x --to 4h       # a total of 4h
lux extend run_x --unlimited   # no timeout
```

The new timeout counts at once, for the placement running now too. It must
leave at least a minute past the time already run (`timeout_too_short`
says both). A `timeout.changed` event (`from`, `to`, `by`) records each
change. A terminated Run's timeout cannot change (409 `run_terminated`).
Once the Run is being stopped for its timeout, the stop cannot be called
back (409 `timeout_stop_started`). A Run failed on its timeout has used its
time up: resumed as it is, it is stopped again as soon as it runs. Resume
it with a longer one, the total including the time already run:

```bash
lux resume run_x --timeout 4h  # 0s: no timeout
```

## Idle timeout

`workload.idleTimeout` parks an agent after it has been idle for this long.
Unset or `0` disables it. Otherwise it must be between `1m` and `24h`.
Only `acp`, `claude-code`, `codex`, `opencode` and `agy` report activity;
`generic` with a non-zero idle timeout is refused, 422 `invalid_spec`.

The Run must be running and idle with no pending input. Pending means:

- an input request (`lux steer`, `POST /v1/runs/{id}/input`) with text,
  raw bytes or attachments that has neither failed nor been consumed and,
  if its delivery had no consumption receipt, has not been followed by
  an activity change since the request;
- a delivery with a consumption receipt, including the first prompt and
  a resume prompt, that has neither failed nor been consumed.

A delivery without a receipt settles at the next activity change after
its request: busy when it starts a turn, idle when the turn it joined
ends, even if a short turn's idle is recorded before the delivery. An
interrupt with no content (`lux interrupt`) reports no delivery and is
never pending; it still resets the clock.

The clock starts at the latest idle activity change, input request, or
placement reaching running. Busy activity and new input reset it; repeated
idle reports do not. A resume starts a fresh clock. luxd checks on each
reaper tick, so the stop can be one tick later than the duration.

This is a graceful stop, not a failure: `beforeStop` runs and state volumes
are snapshotted. The stop and state reasons are `idle`; an `idle` event
carries `reason: idle` and `idleSeconds`. Resume with `lux resume --input`
as usual. `timeout` still limits total running time and fails the Run;
`lux extend` gives a running Run more, and a Run failed on its timeout
resumes with `lux resume --timeout` ([timeout](#timeout)).
`resumePolicy` is unchanged, including `never`, which forbids resuming any stop.

## Resume policy

lux moves a Run when a force-evicting drain (`lux hosts drain --force-evict`,
`lux pools rm --force-evict`), a spot preemption or an operator's
`lux migrate` stops it. `resumePolicy` says what happens next:

- `auto` (the default, also when unset): resumed elsewhere, restored from its snapshot.
- `restart`: started again from scratch elsewhere, for workloads safe to
  rerun whose saved state must not be trusted on another host. It is placed
  as a first placement: empty state volumes, the spec's command through the
  adapter's start path, no agent session. Its snapshot is not restored, but
  is kept (`lux resume --from-snapshot` can still use it). Its `state` event
  says `auto-restart after preempt` (or `drain`, `migrate`). `lux migrate`
  restarts it on the target host.
- `manual`: ends `failed`, with `stateReason` naming the cause and the
  policy, e.g. `preempt: not resumed (resumePolicy manual)`. It is
  snapshotted as usual and its servers stop; a person may resume it.
  `lux migrate` refuses it with 409 `not_movable` and leaves it running.
- `never`: for one-shot work such as a CI job holding a single-use token.
  It can never be resumed, so no end leaves it resting resumable: one that
  would leave it `stopped`, `lost`, `succeeded` or `failed` ends it `terminated`
  instead (and its storage goes after the tenant's retention), its
  `exitCode` kept and its outcome in `stateReason`: `succeeded; resumePolicy
  never`, `exit code 1; resumePolicy never`, `stop; resumePolicy never`,
  `host lost: missed heartbeats; resumePolicy never`,
  or for a move `preempt: not resumed (resumePolicy never)` (or `drain`).
  Its state volumes are not snapshotted on exit: its snapshot lists no
  volume, and only its output and artifacts are uploaded.
  `lux migrate` refuses it with 409 `not_movable`, as `manual`. A requested
  resume of one still resting from an older luxd is refused whatever its
  state: 409 `not_resumable`, "resumePolicy never: this Run cannot be
  resumed". `lux ls --resumable` leaves it out. An assignment no runner
  started (refused by an outdated runner) may still be placed again: none
  of the work ran.
- `transient`: for read-only one-shot work such as a code review or an
  audit. A move resumes it elsewhere with its session, as `auto` (and `lux
  migrate` moves it), but only from a snapshot its runner exported for that
  move. A move during its start, before its container ran, resumes it from
  the Run's current snapshot (none on a first placement). Every other end
  ends it `terminated`, as `never`: `succeeded; resumePolicy transient`,
  `stop; resumePolicy transient`, `idle; resumePolicy transient`, and so
  on; its state volumes are not snapshotted on that exit. A move ends it
  `terminated` too when the workload had already exited on its own, when
  the move's export failed or was interrupted, or when its host was lost
  before that export. Once it is terminated, the next reaper pass deletes
  the volumes of every snapshot it took (its earlier moves'), without
  waiting for the tenant's retention, and marks those snapshots
  unavailable; its output and artifacts keep normal retention, so `lux
  collect` and `lux logs` still work. A requested resume is refused, 409
  `not_resumable`, "resumePolicy transient: this Run cannot be resumed",
  and `lux ls --resumable` leaves it out. Spot Runs still require `never`.

Except for `never` and `transient`, the policy covers only what lux does by itself: a resume
you ask for restores the snapshot as usual. A cordon-only drain does not stop
the Run. If a host disappears during an already requested drain, preemption or
migration, `auto` continues the move using the persisted recovery state supported
by ordinary resume; `restart` starts from scratch. Work not saved may be lost.
A refused snapshot still blocks automatic restoration, even with an older snapshot.
An unannounced host loss ends `lost` and is never resumed automatically (a `never`
or `transient` Run ends `terminated` instead, as above). Any other value is refused with
422 `invalid_spec`.

An older luxd ignores `resumePolicy` and treats the Run as `auto`. A client
that relies on `restart`, `manual`, `never` or `transient` should check that the release
lists `resume-policy` in `FEATURES`, or that `GET /v1/runs/{id}` echoes
`spec.resumePolicy`. Where several luxd share a database, an older one that
rewrites the Run's spec (a resume adding secrets or repositories, a failed
clone dropping one) drops the field for good: upgrade every luxd before
submitting a policy other than `auto`.

## Images

`image.ref` names an image. Pin it by digest (`name@sha256:…`) for a Run
that is the same everywhere. It is pulled once per host and cached.

`image.build` builds a Containerfile on the host that runs the Run. It
needs no registry (see [the build cache](#a-shared-build-cache) for
sharing builds between hosts):

```yaml
image:
  build:
    containerfile: |
      FROM docker.io/library/node:24
      RUN npm install -g pnpm
    args: { NODE_ENV: test }      # --build-arg
```

- **The first build pins every `FROM` to a digest.** The pinned
  Containerfile and the image id are recorded on the Run (`lux get` shows
  them). Every later placement, on any host, builds from the pinned form,
  so a tag that moves in between does not change the base.
- A host builds each distinct pinned Containerfile, args, tenant and
  network rules once, and reuses the image after that. A build's result
  depends on what it could reach, so no image, and no layer cache, is
  shared between tenants or between different egress rules. Built images a
  host has not used for its host TTL are removed.
- `COPY --from` and `RUN --mount=from=` may name earlier stages only. An
  image named there would not be pinned, so it is refused. Add
  `FROM image AS name` and use the name instead.
- A build has the Run's limits: CPUs, memory (no swap), and processes.
- A stop or terminate during a build ends the build.
- If a rebuild on another host produces a different image, the Run
  continues and records an `image.rebuild-differs` event. That happens when
  a `RUN` step is not reproducible, for example one that downloads the
  latest of something. State volumes do not depend on the image.
- **Builds are contained like the workload:** their own user namespace, the
  same dropped capabilities, the Run's resource limits, and the Run's
  network, so a `RUN` step has the Run's egress (and needs its registries
  and package mirrors allowed).
- A `FROM` naming its image through a build argument can't be pinned and
  is refused. `scratch` and earlier stages are left alone.
- Not yet: a build context. `COPY` and `ADD` have nothing to copy from, so
  a spec with `image.build.context` is refused.

### Private registries

`image.registryAuth` logs the runner in to registries, for every pull and
push of the placement: the `image.ref` pull, `FROM` bases, and the
[build cache](#a-shared-build-cache).

```yaml
image:
  ref: ghcr.io/acme/agent@sha256:…
  registryAuth:
    - { registry: ghcr.io, secret: GHCR }
secrets:
  - { name: GHCR, value: "acme-bot:ghp_…" }
```

- `registry` is the registry's host, in lowercase, with an optional port:
  `ghcr.io`, `123.dkr.ecr.eu-west-1.amazonaws.com`, `10.0.0.5:5000`. No
  scheme or path. Each registry once. Registries not listed get no
  credentials. Not `localhost`, a loopback or a link-local address: the
  runner pulls from the host itself, outside the Run's egress rules.
- **A private image is its puller's.** Images are kept per host, not per
  tenant, so a Run reuses a local copy only if its tenant has pulled that
  image itself. Otherwise it pulls it again, with its own credentials,
  which is cheap when the layers are already there, and fails without
  access. Images the host had before lux are anyone's.
- The secret's value is `user:password`, or a bare token. A bare token is
  sent as the password of the user `lux`. Many registries take a token
  with any user name. For those that want a particular user (Docker Hub,
  for example), use `user:token`.
- **The credential is the runner's.** Like a git credential, it is
  runner-only and `as: none` by default. It never enters the container,
  even with an explicit `as`, and no MCP or service header may use it. The
  runner writes it to a temporary `auth.json` (mode 0600, in its data
  directory), passes it to podman with `--authfile`, and deletes it once
  the image is ready. It is redacted from errors, and no event or log line
  carries it.
- **ECR:** the secret can be `AWS:<token>` from
  `aws ecr get-login-password`, which expires after 12 hours. Resuming a
  Run later needs a fresh token, supplied with the resume like any secret.
  For the operator's registry, see below: no secret is needed.
- Registries should be HTTPS. A plain-HTTP registry must be listed as
  insecure on every host ([operations](operations.md#hosts)).

### The operator's registry

When the operator configured luxd's `[registry]`
([operations](operations.md#registry-pull-credentials)), a Run pulls from
that registry with no `registryAuth` and no secret, much as any GitHub
token reads public GHCR images. luxd mints a short-lived pull token for
each repository owner (`<host>/<owner>/...`) the Run names and its tenant
is granted, and gives it to the runner with the assignment, on every
placement, resumes and moves included. How luxd mints it depends on the
registry's provider (today, Amazon ECR); what a Run sees does not.

```yaml
image:
  ref: 123456789012.dkr.ecr.eu-west-1.amazonaws.com/acme/agent@sha256:…
```

- It covers every pull of the placement: `image.ref`, `FROM` bases, and a
  build cache in a granted owner's repositories.
- **Pull only.** The token cannot push, nor do anything but pull its
  owner's images (for ECR, whatever the registry's repository policies
  grant). A
  build cache there is read, and its push fails with an `image.cache`
  warning, as with any read-only credential. Pushes need a `registryAuth`
  entry for the registry.
- **An explicit entry wins.** A `registryAuth` entry for the registry's
  host replaces every minted token for it, on every owner's repositories;
  luxd then mints none for the Run.
- **Only the owners the Run names.** luxd reads the owner of each
  reference to the registry in `image.ref`, `image.build.cache` and the
  `FROM`s of `image.build.containerfile`, and mints for those of them its
  tenant is granted. A Run naming only `acme` gets no token for `team`. A
  `FROM` given by a build argument names no owner: such a `FROM` cannot be
  pinned, so the build fails before it pulls.
- The token is handled like a `registryAuth` credential: in lux-runner's
  memory with the assignment and in its temporary 0600 `auth.json` while
  it pulls or pushes, redacted from errors, never in the container, an
  event or a log. luxd keeps it in memory, never in its database.
- If luxd cannot mint a token within 10 seconds, the Run is still placed,
  without it: the pull then fails as it would have without the registry
  configured. The operator sees a warning in luxd's log. While the
  assignment waits, a stop or input for the Run waits behind it (a runner
  ignores those for a Run it has not been assigned yet).
- A Run whose tenant has no grant, or whose host's `lux-runner` predates
  this feature, gets no token.

### Registry access

`registry.access` asks for access to repositories of the operator's
registry beyond pulling the Run's own image: the paths an integration
(a CI bridge, a bot) needs its Run to read and push.

```yaml
registry:
  access:
    read: [base/*, widgets/*]
    push: [widgets/cache/feature-x]
```

The Run gets a **registry proxy**, an HTTP registry on its own loopback
that holds the credential and forwards what the grant allows:

- **Address.** `127.0.0.1:40999`, in `$LUX_REGISTRY`, the same in every
  such Run. `$LUX_REGISTRY/widgets/app:1` is the integration's
  `<host>/<repo_prefix>/widgets/app:1`. It is also served on the socket
  `/.lux/services/.registry.sock`. It is plain HTTP: a client that
  wants TLS even on loopback needs it listed as an insecure registry.
- **No login.** The proxy asks for no credentials and ignores any it is
  sent. The workload never sees the registry's token
  ([where it is held](security.md#workloads)).
- **Not ready at first.** The Run starts without waiting for its token.
  Until it arrives, normally within seconds, registry requests get 503 with
  `Retry-After`; build clients take that as a cache miss. The same happens
  if luxd cannot renew the token before it expires.
- **Status.** `GET http://$LUX_REGISTRY/_lux/registry` answers
  `{"revision":0,"ready":true,"read":[...],"push":[...]}`: the grant in
  force, and whether requests can be served now.
- **Refusals.** A path outside `read` (or, for a push, `push`) gets 403
  `DENIED`; deletes and anything that is not a repository's manifests,
  blobs, tags or referrers are refused.
- **Egress.** A Run with restricted egress needs no rule for it: lux also
  allows the registry's host and its region's ECR layer bucket, on port 443
  only. They are not added to the Run's `network.egress`. Like `host:`
  rules, these match addresses, which AWS shares among its customers: the
  workload itself can also reach other S3 buckets and other registries
  served from them, with credentials of its own, and can send data there.
  lux's token gives it no access to those.
- **Hosts.** The Run is placed only on a host whose lux-runner has the
  registry proxy; until one is available it waits and its `stateReason`
  says so.

The grant itself:

- **Who may set it.** Only a service account's key whose account the
  operator gave a ceiling ([operations](operations.md#registry-access-ceilings)).
  The match is on the key's authenticated service account, never on
  anything in the request; the operator configures no tenant, since an
  account belongs to one tenant and so implies it. A person's key, an operator's, or
  another account's is refused with 403 `registry_access_denied`, as is
  any Run when the operator configured no integration. Omitted, nothing
  changes: the Run is a legacy Run with no grant.
- **Paths are relative** to the integration's repository prefix, which the
  operator sets; `widgets/app` above is
  `<host>/<repo_prefix>/widgets/app`. A path names no host, tag or digest.
- **Grammar.** Segments of lowercase ASCII letters and digits, with single
  `.`, `_` or `-` between them (`[a-z0-9]+(?:[._-][a-z0-9]+)*`), joined by
  `/`. An entry is an exact repository path, or a literal path followed by
  `/*`, meaning every repository below it, at any depth: `team/*` matches
  `team/a` and `team/a/b`, never `team` itself nor `teamx/a`. Refused: a
  leading or trailing `/` (but the final `/*`), empty segments, `.` and
  `..`, whitespace, uppercase, `%`, `:`, `\`, `{}`, `$`, `?`, `@`, `*`
  anywhere else, control characters, a first segment with a `.` or
  `localhost` (a registry host), more than 32 entries per list, and an
  entry over 256 characters. Entries are checked as sent, never trimmed or
  lowercased into validity.
- **Canonical form.** luxd sorts each list, removes duplicates and drops
  an entry another entry already covers (`a/*` covers `a/b` and `a/b/*`,
  not `a`). An empty list is allowed: `{read: [], push: []}` opts in with
  no grant.
- **push needs read.** Every `push` entry must lie within the request's
  own `read` (an image push reads it too); otherwise 422 `invalid_spec`.
- **Within the ceiling, or not at all.** Every `read` entry must lie
  within the integration's `read` ceiling and every `push` within its
  `push` ceiling: equal to an entry, or under one ending in `/*`. A `/*`
  request fits only a `/*` ceiling (`x/*` fits `x/*`, not exact `x`). One
  entry outside refuses the whole Run with 403 `registry_access_denied`,
  each such entry in `details`; nothing is narrowed or dropped.
- **Size.** luxd compiles the grant into the session policy that scopes
  the credential. Over 2,048 bytes it is refused with 422
  `registry_policy_too_large`: ask for fewer or broader paths. The full
  name `<repo_prefix>/<path>` must also fit ECR's 256 characters (422
  `invalid_spec`).
- **Reserved port.** Port 40999 is reserved in a Run with
  `registry.access` (empty lists included): neither `network.ports` nor a
  server can use it.
- **Reading it back.** `GET /v1/runs/{id}`, and each Run in `GET /v1/runs`,
  shows the recorded grant as `registryAccess`: the canonical `read` and `push`, the submitting
  `serviceAccountId` (fixed for the Run's life), and a `revision`, 0 at
  submit. It is not part of the stored `spec`. No credential is ever
  shown or stored.
- A replay with the same `Idempotency-Key` must carry the same canonical
  grant (409 `idempotency_conflict` otherwise). It is checked against the
  ceiling as it is now, before the earlier Run is looked up: after the
  operator narrows the ceiling below the grant, or removes the
  integration, the replay gets 403 `registry_access_denied`, not the Run
  the first submit made.
- Errors found after canonicalisation (a `push` entry outside `read`, an
  entry outside the ceiling, a full name too long) quote the entry, with
  no list index: the canonical list's order is not the one sent. Invalid
  entries are reported before it, with the index as sent
  (`registry.access.read[0]`).

### A shared build cache

`image.build.cache` names a registry repository, with no tag, where hosts
share their builds:

```yaml
image:
  build:
    containerfile: |
      FROM docker.io/library/node:24
      RUN npm install -g pnpm
    cache: registry.example.com/team/lux-cache
  registryAuth:
    - { registry: registry.example.com, secret: CACHE_CREDS }
```

- A build is cached as `<cache>:<key>`. The key is the same one the host
  tags its local build with: the tenant, the egress rules, the pinned
  Containerfile, and the args. Different tenants or rules never share an
  image, as on a single host.
- A host without the image locally first pulls `<cache>:<key>`. On a hit
  it runs that image, with no build (an `image.cache` event,
  `{hit: true, ref}`). When the cache does not have it, the host builds.
  Any other pull error is recorded as `image.cache` with a `warning`, and
  the host builds too.
- After a build, the host pushes it to the cache in the background. The
  Run doesn't wait for the push. Then comes an `image.cache` event with
  `{pushed: true, ref}`, or with a `warning` if the push failed.
- Pinning is unchanged: the first placement pins every `FROM` and records
  the result, and later placements use it. A hit is therefore the same
  pinned Containerfile. The `image.built` event records the cached image's
  id (with `fromCache: true`), and `image.rebuild-differs` compares it as
  it would a build.
- Each Run pins an unpinned `FROM` on the host of its first placement, to
  the digest that host has for it. Two hosts can have different digests
  for the same image (for example, one that loaded it and one that pulled
  it), and different digests give different keys. So for cache hits
  across Runs, pin `FROM` by digest yourself.
- The cache's registry usually has a `registryAuth` entry. Without one,
  the cache is used anonymously, or with the
  [operator's registry](#the-operators-registry)'s pull-only token, which
  reads it but cannot push to it.
- Two hosts that build the same key at once both push it. The last push
  wins, and either image is the build.
- lux never deletes from the cache. Old keys go through the registry's own
  retention (an ECR lifecycle rule, for example).
- Keys keep tenants apart, but a credential that can push to the
  repository can push any tag. Share a cache repository's push
  credentials only among tenants you trust with each other's images.

### Images on hosts

Hosts remove the images lux put there once they go unused:

- lux records the images it pulled (`image.ref`, `FROM` bases, cache
  pulls), built, or tagged, with their last use on the host. After the
  host TTL (`lux-runner --host-ttl`, 24h by default) without use, it
  removes them. A Run's stop counts as a use of its image, so a resume on
  the host within the TTL finds the image there, as it finds the volumes.
- Images the host already had when a Run needed them are the operator's.
  lux never removes them, and never prunes unnamed images either.
- An image a starting Run is about to use is never removed, however long
  its volumes take to restore.
- When the disk holding Podman's storage is over `--image-disk-high` (80%
  by default), each pass removes lux's images that no container uses,
  least recently used first, until it is under the mark. Images used in
  the last ten minutes are spared, and so is an image that also has a name
  lux didn't give it, and the image of a stopped Run whose volumes the host
  keeps for a resume.
- An image a container still uses is never removed. A later pass retries.

## Nested containers

`sandbox.nestedContainers: true` lets the workload run containers itself,
with rootless Podman or rootless Docker inside its container. The Run is
placed only on hosts started with `lux-runner --nested`: a static host's
own flag, or an EC2 pool whose template sets `"nestedContainers": true`
(see [operations](operations.md#ec2-pools)). Its image must
have the engine (Podman, or `dockerd-rootless` with RootlessKit and
`slirp4netns`), `fuse-overlayfs`, and `newuidmap`/`newgidmap`, and the
workload user needs `/etc/subuid` and `/etc/subgid` entries. For Podman
on Ubuntu hosts with the passt package's AppArmor profiles,
`/usr/bin/pasta` (and `/usr/bin/pasta.avx2` where it exists) must be hard
links to or copies of `passt`, not symlinks, made after the last
install or upgrade of passt; otherwise inner containers get no network
(see [podman](podman.md#nested-containers)).
`tests/images/nested` (Podman) and `tests/images/docker` (Docker, with
BuildKit and compose) are minimal examples.

The runner mounts an **ephemeral volume at each engine's store**:
`$XDG_DATA_HOME/docker` and `$XDG_DATA_HOME/containers` for a non-root
workload (`~/.local/share` by default, from the spec's `env` when it sets
`XDG_DATA_HOME` or `HOME`), `/var/lib/docker` and `/var/lib/containers`
for root. On the
container's own overlay root an engine cannot use kernel overlay (Linux
has no overlay on overlay) and falls back to `fuse-overlayfs`, which takes
about twice as long for file-heavy builds; on a volume it gets `overlay2`
at native speed. Images and layers are never snapshotted, even under a
state volume (at the home, at `/home`, or at a directory holding
`XDG_DATA_HOME`), and every placement starts with an empty store. A spec
that puts its own volume at or inside one of those paths, or around one
strictly under the home (say `~/.local/share`), keeps it: a `state` volume
there makes the images survive a move, at the cost of snapshotting them.
An engine configured elsewhere (a Docker `data-root`, or `XDG_DATA_HOME`
set through a secret rather than `env` or the image) is not seen, and its
store stays on the slow root.

On a host whose AppArmor restricts unprivileged user namespaces (Ubuntu
24.04 and later), the runner also runs nested Runs `apparmor=unconfined`:
without it, rootless Docker cannot create its network namespace.

Every placement, a same-host resume included, starts in a new container:
`/tmp` and `/run` hold nothing of an earlier one's engine.

```bash
# inside the container, as the workload user
mkdir -p /tmp/xdg
export XDG_RUNTIME_DIR=/tmp/xdg DOCKER_HOST=unix:///tmp/xdg/docker.sock
dockerd-rootless >/tmp/dockerd.log 2>&1 &
docker build -t app . && docker compose up
```

A nested Run is never `--privileged`. Beyond what every Run gets, it gets:

- `CAP_SYS_CHROOT` in its bounding set;
- no `no-new-privileges`, so that `newuidmap`/`newgidmap` can take
  `CAP_SETUID`/`CAP_SETGID` from their file capabilities. The workload
  itself starts with no capabilities. But without `no-new-privileges`, any
  setuid-root program in the image (`sudo`, `su`) can make it root in its
  container, exactly as a Run whose workload runs as root. That is within
  the Run: container root is an unprivileged uid range on the host, with
  the same bounding set as every Run. Leave setuid programs out of nested
  images if the workload should stay unprivileged in its own container;
- `/dev/fuse` and `/dev/net/tun`;
- `unmask=ALL` and `label=disable`;
- the host's seccomp profile, plus `sethostname`, `setdomainname` and
  `setns` (normally allowed only with `CAP_SYS_ADMIN`, which it does not
  get).

A host started without `--nested` refuses nested Runs.

It is still in its own user namespace (an unprivileged uid range on the
host). The containers it starts use the Run's network, so they have its
egress rules and hard blocks, and nothing more.

**Limits of nested containers.** Cgroup delegation is off by default: a
non-root workload cannot create cgroups (the Run's cgroup belongs to the
Run's root), so its nested containers stay in the Run's cgroup, share its
limits and see them at their cgroup root. A root workload in a nested Run
can create cgroups; lux does not split or delegate its cgroup when the flag
is off. Set `sandbox.cgroupDelegation: true` to opt in; this requires
`sandbox.nestedContainers: true` and adds no host permissions.
Changed: existing nested Runs that need Podman inner limits must set
`sandbox.cgroupDelegation: true`; resumed Runs created before this change
lose delegation unless their spec opts in.
With delegation, rootless Podman enforces `-m`, `--cpus`
and `--pids-limit` within the Run's host-owned limits. The workload starts
in `/workload/main`; engines create siblings under `/workload`, bounded
to 1024 descendants including `main` for non-root workload users. Root
workloads can change that bound, but cannot raise the Run's limits.
Delegation failures emit `lux.warning`; nested limits may then be unenforced.
Rootless Docker uses cgroup driver `none` and does not enforce per-container
limits. See [Podman](podman.md#limits-of-nested-containers) for the layout,
ownership boundary and fallback behavior.

A placement's `oom` attribution uses cumulative Run-limit pressure over
that placement and an exited workload's SIGKILL/137, not a nested limit's
own count; see the attribution caveats in [out of memory](podman.md#out-of-memory).
A process the OOM killer takes at the Run's limit while the container runs
on (the agent, say, while the shim survives) is a `memory.oom_kill` event
(`count`, `limitBytes`) within about two seconds; the Run is not stopped.
It is counted on the killed process's cgroup: a host-wide OOM kill of the
agent is reported too, a kill inside a nested container is not. Delivery
is at least once (a runner crash can resend the same epoch and `count`
once; dedup on them) ([out of memory](podman.md#out-of-memory)).

## Images with the prompt

`workload.attachments` gives the agent images with its first prompt
(request id `prompt`), as one message: the images, then the prompt's text
(which may be empty). Each is `{name, contentType, data}`:

- `contentType`: `image/png`, `image/jpeg`, `image/webp` or `image/gif`;
  the decoded bytes' magic number must match it.
- `data`: the image in standard base64, without a `data:` prefix; at most
  5 MiB decoded.
- `name`: 1 to 255 bytes of UTF-8 without `/`, `\`, NUL or control
  characters. It is shown, and never used as a path as given.
- At most 10. The whole request stays under luxd's 8 MiB body limit.

luxd checks them at submit: a bad one is refused with 400
`invalid_attachment` (its message names each by index and why), and any on
a `generic` Run with 400 `attachments_unsupported`. They go with the initial
prompt: resuming an existing agent session does not send them again. Any
placement before the agent has a session — a move during init, a resume of a
Run stopped or failed there, or `--from-snapshot` of a sessionless snapshot —
restores the saved files and still sends the initial prompt, including
image-only prompts. With `--input`, the agent gets the initial prompt first,
then that input. The
shim also writes each to `$LUX_INPUTS/prompt/<n>-<name>`, on a state
volume, so they are there after any resume ([adapters](adapters.md#images)
says where, and how each agent gets them). luxd keeps their bytes apart
from the stored spec until a placement resumes an existing agent session
or the Run is terminated; a failed or succeeded Run without a session keeps
them for a fresh agent start. The
spec, and so a Run's views (`GET /v1/runs/{id}`), keep their names and
types. Steers take
images the same way (`attachments` on `POST /v1/runs/{id}/input`,
`lux steer --image`).

## Before stop

`workload.beforeStop` is what a Run leaves behind as it stops. On **every
stop** — a `lux stop`, a terminate, the Run's `timeout`, a drain, a
preemption — the shim runs the command in the container first, while the
workload is still whole, and only then signals the workload. It runs as
the workload's user, with its environment and working directory; its
output is the Run's (and the shim's own record brackets it with
`lux.beforeStop` events: `start`, then `done` with the exit code and
whether it timed out). It can [publish](#artifacts) files: the shim
is still up while it runs, and what it publishes is reported before the
placement's end.

It is bounded: after `timeout` (default 10s, or half the grace if that is
shorter, so the workload keeps the rest) its process group is killed
and the stop goes on; so is anything it left running when it ends. It runs
inside the stop's grace — its time comes out of the grace, never adds to
it — so `timeout` may not exceed `grace`. A preemption that shortens the
grace gives it at most half of what is left, including one that arrives
while it is already running. A workload that exits on its own meanwhile
leaves the container up until the hook is done. A container that dies, or a host that is lost, runs
nothing, so the last state a caller has is whatever the Run wrote before.
The hook runs once per placement, only after the workload has started.

`lux diff` works only while a Run is running; to keep a repository's changes past a stop, save a patch and publish it: `command: [sh, -c, "cd /workspace/repos/app && git add -N . && git diff --binary <base> > /tmp/final.patch && /.lux/bin/lux-shim publish /tmp/final.patch"]`, then fetch it with `lux artifacts`.

## Servers

A **server** is a named URL that reaches a port in a Run, optionally with a
command lux runs in its container. `workload.servers` declares servers the
Run owns (lifetime `run`: they go when it is terminated). More
can be added while it runs, and servers of the tenant's own attached to it
(`lux server`, the API: see [concepts](concepts.md#servers), which also
says when they start).

- `name`: 1-30 of `a-z`, `0-9` and `-`, a letter first, not ending in `-`,
  unique in the Run. It names the server's default preview hostname
  ([concepts](concepts.md#servers)).
- `port`: the TCP port it listens on in the container, 1-65535, not a
  service's loopback port. It must listen on the container's address
  (`0.0.0.0`), not only on `127.0.0.1`: that is where lux reaches it.
- `command` (optional): argv, run with the workload's `PATH`. Without one,
  only the port is exposed: something else (the workload, a person in
  `lux shell`) starts the server, and lux marks it `ready` once the port
  accepts connections.
- `workdir` (optional): where the command runs; relative paths are against
  `workload.workdir`. Default: the workload's.
- `env` (optional): more environment for the command, on top of the
  workload's (secrets included). Stored with the Run: nothing secret.
- `afterSync` (optional, needs `command`): argv run before the command
  whenever the server starts after a [sync](#syncing-checkouts) (an
  install when the lockfile changed, a migration); the command runs only if
  it succeeds.
- `inject` (optional): HTML added right after the `<head>` tag of the HTML
  pages a browser navigates to: a `<script>`, `<link>` or `<meta>`
  (a preview banner, a third-party widget, a debug tool). Not secret: it is
  stored with the Run and visible to anyone who can read the page. At most
  8 KiB of UTF-8, no NUL; lux does not otherwise check the HTML. Empty: off.

### What `inject` touches

Only the preview listener adds it, and only to a document navigation (a
`GET` with `Sec-Fetch-Dest: document` or `iframe`, or, from a browser that
sends no `Sec-Fetch-Dest`, an `Accept` with `text/html`) answered `200`
with `Content-Type: text/html`. For such a request lux asks the server for
`Accept-Encoding: identity` and drops `If-None-Match` and
`If-Modified-Since` (a `304` would replay a page cached without the
snippet). Assets, API calls, `HEAD`, WebSockets, other statuses, and lux's
own pages (`/.lux/…`, its status pages) pass untouched, as do the pages of
a server without `inject`.

lux looks at most at the page's first 32 KiB for the first complete
`<head …>` or `<body …>` tag (case-insensitive; `<header>` is not one),
skipping `<!-- … -->` comments; the first of the two wins, as a browser
ignores a `<head>` after `<body>`. The snippet goes right after a
`<head …>` tag's `>`, or right before a `<body …>` tag; without either,
after a leading `<!doctype …>`, else at the very start. The result does not
depend on how the page's bytes arrive. lux does not parse HTML: a `<head` or
`<body` inside an earlier tag's attribute value or a script is taken for the
tag. The rest of the page streams as it comes. A page the server compresses
anyway (`Content-Encoding` other than `identity`) passes untouched: lux
never decompresses. An injected page loses its
`Content-Length`, `ETag`, `Content-MD5`, `Digest` and `Last-Modified`,
and gains `Vary: Sec-Fetch-Dest, Accept`; `Cache-Control` stays as the
server sent it.

lux does not rewrite `Content-Security-Policy`: a page whose policy
forbids the snippet's script blocks it. A change to `inject`
(`PATCH /v1/servers/{id}`, `lux server update --inject`) applies to the
next request, without a restart.

The command runs once `init` is done, beside the workload and detached
from it, in its own process group, as the workload's user. There is no
restart policy: a command that exits is `exited`, with its code and the
last line it wrote to stderr, until someone starts it again. Its output
is the Run's, as records with `ch: "server"` (see
[concepts](concepts.md#output)).

### A Run that only serves

A preview's Run has no agent: it is its servers. The RunSpec expresses
that already, with no special adapter: a `generic` workload that waits
until it is stopped.

```yaml
image: { ref: ghcr.io/acme/web-dev:latest }
workload: { adapter: generic, command: [sleep, infinity], workdir: /workspace }
volumes: [{ name: workspace, path: /workspace, kind: state }]
git: { repositories: [{ name: app, url: https://github.com/acme/web.git, ref: feat/x, path: /workspace/app }] }
init: { script: "cd /workspace/app && npm ci" }
```

Init runs on every placement, then the servers start; `sleep` takes no
input (steering it does nothing useful), and a stop ends it (SIGTERM),
leaving the Run `stopped` and its state volume snapshotted.

## Artifacts

Artifacts are files a Run produces, kept after it ends and downloadable
with `lux artifacts <run> --download DIR`. There are two kinds:

- **Published**: the workload runs, inside its container,

  ```sh
  /.lux/bin/lux-shim publish FILE [--name NAME] [--description TEXT] [--content-type TYPE]
  ```

  and FILE becomes an artifact while the Run keeps running, listed as
  `/.lux/artifacts/<name>`. `--name` defaults to FILE's base name and may
  have sub-directories (`design/notes.md`); it must be relative, with no
  `.` or `..` segment, no control characters, and segments of at most 255
  bytes. The command sends FILE's bytes to the shim, which keeps its own
  copy before it answers: one JSON line, `{"id", "name", "size",
  "sha256"}`; on failure it says why and exits non-zero. FILE may be
  changed or deleted straight after. The content type is TYPE, else
  guessed from the name and the first bytes. A `beforeStop` command can
  publish too.
- **Collected**: files matching `artifacts.paths`, absolute globs on the
  Run's volumes where `*` matches within a directory and `**` any depth
  (`/workspace/out/**`, `/workspace/**/*.xml`), are collected **on every
  exit** (a stop, a failure, a terminate, not only success).

Nothing else is collected: a file written anywhere without publishing it,
and not under `artifacts.paths`, stays where it is.

Each artifact is stored like a snapshot blob (uploaded from the host to S3)
with its size, sha256 and content type, and listed with the placement
epoch that made it. When it is uploaded and can be downloaded, the Run's
event stream gets `artifact.published` `{artifactId, path, name, version,
description, size, sha256, contentType}`, once per artifact. Downloads
stream through luxd as the file the Run wrote.

**Versions.** Nothing is overwritten: each new file at a path (a name
published again, or a collected file whose content changed) is the next
version of that path, from 1. A collected file the same as its path's
latest version is not recorded again. `lux artifacts` and `GET
/v1/runs/{id}/artifacts` list each path's latest version;
`--all-versions` (`?versions=all`) lists them all.

**Delivery.** A published file is reported to luxd as soon as the runner
has stored it, and uploaded in the background; everything published
before the container exits is reported before the placement's end. A
host lost before the runner reported a file loses that file.

Artifacts are never deleted by time, not even with the Run's snapshots and
output after retention. Once a Run has been terminated, its
owner deletes them with `lux artifacts <run> --delete` (`DELETE
/v1/runs/{id}/artifacts`); a download after that is 410 `gone`.

Limits: 1000 collected and 1000 published artifacts per placement (past
them, an `artifacts.failed` event), 1 GiB per file (a publish over it
fails; it is never truncated). Symlinks are never collected: a
workload's link could point anywhere on the host; publishing reads
FILE as the workload user.

## Git

lux clones repositories for you, on the host, before the container
starts:

1. Each repository is fetched into a **mirror** on the host. The mirror is
   shared by the tenant's Runs there (never another tenant's: one may hold
   what another can't read) and updated on use, so a second Run on the
   same host fetches only what is new. The scheduler prefers hosts that
   already hold the mirrors a spec needs.
2. It is cloned from the mirror into the Run's `path`, which must be on a
   **state volume**, at `ref`: a branch checked out as a local branch, or a
   tag or sha detached. The clone is self-contained, so it moves with the
   Run to hosts that have no mirror.
3. The checkout's `origin` is the plain `url`. The credential is used by
   the runner for the fetch, and later the push. It is **never in the
   container**: not in the environment, not in `.git/config`, and not on
   the host's disk. A `url` that carries credentials (`https://user:tok@…`)
   is refused; use `credential:`.
   The `url` must be `http://` or `https://` with a host: not a local path,
   `file://`, `ssh://`, `git@host:…`, `git://` or `ext::`. The runner
   only sends credentials as an HTTP header, and it runs git on the host.
   Hostnames must be ASCII (use Punycode for internationalized names).
   Use the final repository URL: the runner's Git commands do not follow
   HTTP redirects. If a repository has moved, configure its new URL directly.
   The host must not be `localhost`, and literal loopback, link-local or
   unspecified addresses (`127.0.0.1`, `::1`, `169.254.169.254`, `fe80::…`,
   `0.0.0.0`) are refused. An IPv4 host must be a dotted quad. Private
   addresses (`10.0.0.5:8080`) are allowed. These literal-address checks
   do not enforce policy on the IPs a hostname resolves to. The runner
   fetches from the host, outside the Run's egress rules. An invalid `url`
   is a 422 `invalid_spec` naming `git.repositories[i].url`. A Run stored
   before these rules may carry such a `url`. A resume that validates the
   stored spec again (one that adds repositories, or declares or removes
   secrets) is refused with that 422 before any Git work. Otherwise the
   runner checks the `url` again before any Git command that talks to it,
   and allows only the http and https transports, so that repository's
   clone from its remote, sync or push fails. A checkout made from a
   checkpoint, or already on the volume, needs no remote and is kept; a
   sync or push of it fails.
4. On a **resume**, the checkout is already on the restored volume and is
   left exactly as the workload left it, unless the resume asks for a
   [sync](#syncing-checkouts).

Every clone is a `git.clone` event: `{repo, status: "cloned", commit}`, or
`{repo, status: "failed", error}` (git's output, with the token redacted).
`git.checkout` still follows a successful clone, with its ref and branch.

Clones are the runner's, on the host, never the Run's, so a repository
needs no `network.egress` rule and none is checked.

### Checkpoints and clones from Runs

A checkpoint is a bundle of a checkout's local branches and `HEAD`.
Uncommitted changes are not included: commit what you want others to see.
The shim stages bundles after the workload and `beforeStop` finish, before
it exits. The runner uploads them like snapshot blobs. A crash that prevents
staging leaves the previous checkpoint; it does not record a new one.
`lux checkpoint <run> --wait` asks a running Run for a checkpoint now.
Each uploaded checkpoint is a `git.checkpoint` event `{repo, head, refs,
size}`; a repository whose branches and `HEAD` have not moved since its
latest checkpoint keeps that one and is a `git.checkpoint` event `{repo,
unchanged: true}`. `--wait` returns once every repository has one or the
other.
`lux get` lists the latest uploaded checkpoints.

A repository can use `from` instead of `url`:

```yaml
git:
  repositories:
    - name: review
      from: {run: run_source, repo: api}
```

The source must belong to the same tenant and have an uploaded checkpoint.
It may be running, stopped or ended. luxd pins that checkpoint at submission,
so later source commits do not change the clone. The reference keeps its
bundle until the destination's retention expires, even if the source expires.
The default ref is the source's HEAD branch, or detached HEAD. `origin` is
the source repository's URL. No forge credential is needed to clone the bundle.
A clone's `git.clone` event includes `from: {run, checkpoint}`.
A resume request's `git.repositories` accepts the same `from` shape; the
`lux resume --add-repo` flag takes only a `url`.

Bundles default to a 512 MiB limit (`checkpoint_limit` in luxd, or
`LUX_CHECKPOINT_LIMIT`). A failed or oversized bundle warns and never fails
the stop. Checkpoints follow snapshot retention, except while pinned.
Fresh-source requests, remote refresh after bundle cloning, and stopped-Run
diffs are not supported.

### Adding repositories on resume

A resume can add repositories to a stopped, lost, failed or succeeded Run. Pass them in
the request's `git.repositories` (`lux resume --add-repo`), in the same shape
as the spec's:

```json
POST /v1/runs/{id}/resume
{"requestId": "r-1",
 "git": {"repositories": [{"name": "two", "url": "https://github.com/o/two.git", "credential": "GIT_TOKEN"}]},
 "secrets": [{"name": "GIT_TOKEN", "value": "…"}]}
```

- They join the Run's spec, each with `addedBy` set to the request id
  (`requestId`, or one luxd generates; the response's `Lux-Request-Id`
  header). Only luxd sets `addedBy`: a submitted spec that sets it is
  refused with 422 `invalid_spec`.
- The merged spec is validated like a submitted one (422 `invalid_spec`).
  Names must be new, and paths must be on a state volume.
- A credential the spec doesn't declare becomes a secret the runner alone
  uses (`as: none`). Its value must be in the resume's `secrets`, like the
  Run's others (422 `secrets_required`). An operator's resume without
  secrets has only the values luxd holds, so it cannot add a new
  credential. A secret the workload already sees can't be a credential.
- The runner clones them into the restored workspace before the container
  starts, next to the existing checkouts. Their `git.clone` events carry
  the `requestId`.
- **A failed clone does not fail the Run.** The agent keeps its
  conversation, so the Run starts without that repository. Its `git.clone`
  event says `failed`, and luxd removes it from the spec, so later resumes
  don't retry it and `lux push` doesn't list it. Its credential goes with
  it when nothing else in the spec uses it (another repository, registry
  auth, an MCP server's or service's header): it leaves the Run's secrets,
  later resumes don't need its value, and the event carries
  `droppedSecret`. A value still sent under that name is ignored, never
  declared as a secret the workload sees (`as: env` or `file`: 422
  `invalid_spec`); a repository added again with it makes it a runner-only
  credential again. A repository in the
  submitted spec that can't be cloned still fails the placement (stage
  `git`).
- `push: false` works as for any repository. Pushes include the added
  repositories.
- Every resume records a `resume.requested` event:
  `{requestId, by, addedRepositories}`, and `addedSecrets` and
  `removedSecrets` when it declared or removed secrets
  ([Secrets](concepts.md#secrets)), `resources {requested, applied, disk?}`
  when it asked for resources, and `pool {from, to, platformUnchecked?}`
  (each pool `{name, id}`) when it moved the Run to another pool.
- Adding needs a Run that is stopped, lost, failed or succeeded. While it is
  resuming, the request gets 409.

### Syncing checkouts

A resume can move restored checkouts to new commits (a preview woken on
its branch's latest commit), and so can a running Run:

```json
POST /v1/runs/{id}/resume   {"secrets": [...], "sync": [{"repo": "app", "ref": "feat/x"}]}
POST /v1/runs/{id}/sync     {"sync": [{"repo": "app", "ref": "9f31c2e…", "mode": "fast-forward"}]}
```

`repo` is a repository's `name` in the spec; `ref` a branch, tag or sha;
`mode` how the checkout may move: `move` (the default), `fast-forward` or
`fetch`. Any other mode is refused (422 `invalid_request`, naming it), as
are an unknown repo, an empty ref and a repo given twice. From the CLI,
the mode is the call's, for every repository in it: `lux resume --sync
app=feat/x [--sync-mode fast-forward]`, `lux sync <run> app=feat/x [--mode
fast-forward] [--wait]`. Releases that take `mode` list `sync-modes` in
`FEATURES`.

- **Credentials stay out.** The runner fetches the ref through the host's
  mirror with the repository's credential and writes a bundle of the
  commit (no credential, no remote) on the Run's runtime volume, removed
  once the checkout has fetched it. The bundle holds only the history
  after the commit lux last knew the checkout at (its clone or its last
  sync); a checkout that no longer has that commit is retried once with
  the whole history (`fullBundle: true` on its event). The
  checkout is moved by `lux-shim sync`, as the workload's user inside the
  container: the runner never runs git in a checkout the workload
  controls (its hooks and config would run as root on the host).
- **When:** on a resume, after the volumes are restored and before
  `init`; on a running Run, at once.
- **The image needs `git`** (the checkout moves inside the container); an
  image without it reports every sync `failed` and the Run goes on.
- In every mode the commit is fetched into the checkout as
  `refs/lux/sync` first.
- **Mode `move`** makes the checkout the ref's, per repository:
  - already at the commit, nothing changed: `up-to-date`;
  - no tracked file changed, and the checkout's `HEAD` is an ancestor of
    the commit: `fast-forward` (a branch is checked out as itself, at the
    commit; a tag or sha detached);
  - tracked files changed, or the histories diverged: `reset`. What was
    there is saved first as `refs/lux/pre-sync` (a stash commit of the
    changes, or the old `HEAD`; the next reset replaces it), then tracked
    files become the commit's.
    **Untracked and ignored files are kept** (a database file, `node_modules`,
    a build cache); an untracked file the commit now tracks is replaced.

  Right for a preview; wrong for a checkout an agent edits.
- **Mode `fast-forward`** never discards anything in the checkout, and
  moves it only where `HEAD` already is:
  - at the commit, nothing changed: `up-to-date`;
  - `HEAD` an ancestor of the commit, no tracked file changed, and `HEAD`
    on the branch to sync to (or detached, for a tag or sha):
    `fast-forward`, `HEAD` advancing with its branch;
  - `HEAD` an ancestor of (or at) the commit, tracked files changed: not
    moved, `kept` with `dirty: true`;
  - the commit an ancestor of `HEAD` (local commits on top): not moved,
    `ahead`;
  - the histories diverged: not moved, `kept` with `diverged: true`;
  - `HEAD` on another branch than the one to sync to, detached with a
    branch to sync to, or on a branch with a tag or sha to sync to: not
    moved, `kept`; no branch moves or is created;
  - a merge, rebase, am, cherry-pick or revert in progress: not moved, `kept`
    (with `operation`, below);
  - an ignored or untracked file at a path the commit adds: not
    overwritten, `failed`.

  The move is a fast-forward merge of whatever `HEAD` is when it runs: a
  commit, branch switch or detach the workload makes while the sync runs
  makes it fail (or keep), and nothing it made is lost.
- **Mode `fetch`** never moves the checkout: `fetched`.
- `fast-forward` and `fetch` need a host whose lux-runner and lux-shim
  have sync modes: `POST /v1/runs/{id}/sync` answers 409
  `sync_modes_unsupported` on an older runner, a resume waits for a host
  that has them, and a Run whose container started with an older lux-shim
  fails each such sync (`this Run's lux-shim predates sync modes; resume it
  to update`). `move` goes everywhere. A host that re-registers with an
  older runner before such a sync reaches it is never sent it: a running
  Run's sync ends `failed` (`the host's lux-runner no longer supports sync
  modes`), and a resume not yet started there is placed again, waiting for
  a host that has them.
- In `fast-forward` and `fetch`, a branch's commit is also
  `refs/remotes/lux/<branch>` in the checkout, after every sync, moved or
  not, so the workload can `git log HEAD..lux/<branch>`, `git merge
  lux/<branch>` or `git rebase lux/<branch>` itself. A checkout that does
  not move keeps its working tree, index, `HEAD` and `refs/lux/pre-sync`
  exactly as they were. Their results carry `ahead` and `behind`: the
  commits `HEAD` has that the commit has not, and the reverse.
- In `fast-forward` and `fetch`, a result whose checkout has a git
  operation in progress names it as `operation`, whatever its status:
  `merge` (`MERGE_HEAD`), `rebase` (`rebase-merge`, or `rebase-apply`
  without `applying`: either rebase backend), `am` (`rebase-apply/applying`:
  a `git am` session, finished with `git am --continue` or `--abort`, never
  `git rebase`), `cherry-pick` (`CHERRY_PICK_HEAD`), `revert` (`REVERT_HEAD`) or
  `sequencer` (`sequencer/todo`: a sequence of picks or reverts between
  two of them, such as a range cherry-pick whose stopped pick was
  committed by hand and not continued; a range stopped on a pick's
  conflict has `CHERRY_PICK_HEAD` too, and is `cherry-pick`; a `sequencer`
  directory without `todo` is stale, ignored and left as it is),
  looked up where git resolves them (`git rev-parse --git-path`) as the
  result is made, after the fetch, so an operation that starts or ends
  while the sync fetches is reported as it then stands. A `fast-forward`
  checks once more immediately before it moves, and moves only with none
  in progress. The
  operation is the workload's to finish (`git rebase --continue`, `git
  merge --continue`) or abort: commands that switch branches or start
  another merge are refused by git until then. A checkout restored
  mid-operation on another host (a resume) keeps it, and reports it.
  `move` does not report it.
- Anything that fails: `failed` with git's message, and **the Run goes
  on** (a resume still starts). A failure before the move (the fetch, a
  missing checkout) leaves the checkout as it was; one during a reset
  leaves it where git stopped, with `refs/lux/pre-sync` holding what was
  there.
- Each repository's outcome is a `git.sync` event: `{repo, ref, mode,
  from, to, status, dirty?, diverged?, ahead?, behind?, operation?, saved?, error?,
  missingBase?, fullBundle?}`, status one of `up-to-date`,
  `fast-forward`, `reset`, `kept`, `ahead`, `fetched`, `failed` (and
  `requestId` for a running Run's sync, which ends with `sync.done
  {requestId, changed}`; `changed` is true only if a checkout moved:
  `fast-forward` or `reset`). A moved checkout is the base of `lux diff`
  from then on.
- After a running Run's sync that moved a checkout, servers with
  `afterSync` run it and restart; the others keep running (a dev server
  reloads by itself). On a resume, servers run `afterSync` before their
  command when its sync has a `move` repository; with only `fast-forward`
  and `fetch` ones, only if a checkout moved.

`lux push <run> [--wait]` pushes each repository's current commit to
`git.push.branch`, again with the runner's credential:

- The push is **leased**: it replaces the branch only if the branch still
  points where this Run last pushed it (or, the first time, only if the
  branch does not exist). If someone else pushed in between, the push is
  `rejected` and their commit stays. luxd keeps the lease, not the
  checkout.
- **The runner never runs git in the checkout.** The workload controls its
  `.git`, including hooks and config such as URL rewrites. So the push works
  from a bundle: the workload's user writes a bundle of `HEAD` inside the
  container, and the runner pushes that bundle from a repository it owns.
  The checkout's hooks and config never run as the runner and never see the
  token.
- Pushing with nothing new reports `up-to-date`.
- A checkout with a merge, rebase, am, cherry-pick, revert or sequencer in
  progress is not pushed: its `HEAD` is a half-done result (mid-rebase,
  the commit rebased onto plus whatever was replayed so far). It is
  reported `refused`, with `operation` naming it and `error` saying so
  (`a rebase is in progress in the checkout: finish or abort it, then
  push`); the other repositories push as normal. The check runs where the
  bundle is made, as the workload's user, with the container's `sh` and
  `git` (the same `git rev-parse --git-path` lookup as a sync's), so it
  holds whichever lux-shim the container started with. If it cannot run
  (no `sh` in the image, the container gone, not a checkout), the
  repository is `failed` and nothing is pushed.
- The workload keeps running while its checkout is bundled, and lux does
  not lock it out, so the push verifies what it bundled instead: it checks
  for an operation, reads `HEAD` as S, checks again, bundles `HEAD`,
  checks a third time, and requires the bundle's one head to be S. An
  operation seen at any of the three checks is `refused` as above; a
  bundle whose head is not S is `failed` (`the checkout changed while it
  was being pushed; push again`). Either way the bundle is deleted and
  nothing is pushed. The guarantee is exactly this: what is pushed is the
  commit S that `HEAD` was at between the first two checks, and only if no
  operation was seen at any of the three checks and the bundle holds S. It
  is a snapshot: an operation that starts and ends between two checks, or
  starts after the third, is not seen, and a change to the checkout after
  the bundle is made does not change what is pushed.
- A repository with `push: false` is never pushed: it is reported
  `skipped`, and `expect` may not name it. Use it for repositories cloned
  for context; their credential may be read-only. The workload can still
  commit in such a checkout; lux just never pushes it.
- Each repository's outcome is a `git.push` event: `{repo, branch,
  commit?, status, operation?, error?}`, status one of `pushed`,
  `up-to-date`, `rejected`, `refused`, `failed`, `skipped`. `--wait` prints the
  outcomes and exits non-zero unless every repository was pushed or already
  up to date.

A push or a sync can carry a fresh git credential for a repository, for
credentials that expire (a GitHub App's installation token lasts an hour):

```json
POST /v1/runs/{id}/push   {"credentials": {"app": "ghs_…"}}
POST /v1/runs/{id}/sync   {"sync": [{"repo": "app", "ref": "main"}], "credentials": {"app": "ghs_…"}}
```

- The runner uses the value instead of the repository's `credential`
  secret, for the mirror's fetch and the push. It keeps the latest value,
  in memory, for every later fetch and push of that repository by the same
  placement, so a push or sync without `credentials` uses it too. A
  repository not named keeps its credential. A new placement (a resume)
  starts again from the `credential` secret: supply a current value there.
- It is never stored: not in the spec, events, logs or the database.
  `push.requested` and `sync.requested` events list the repository names
  only (`credentials: ["app"]`). luxd holds the values in memory until the
  runner has the request. If it no longer holds them (it restarted, or
  the runner reconnected to another luxd before taking it), the push ends
  with every repository `failed`, and the sync with failed `git.sync`
  events and `sync.done`, saying to send it again.
- Only the luxd holding the runner's connection can deliver them, so the
  request must reach it: a single luxd, or routing that sends a Run's
  requests to the luxd its host is connected to, as interactive streams
  need. Elsewhere it is 503 `host_unreachable`, nothing queued; send it
  again. Without `credentials`, any luxd takes the request.
- 422 `invalid_request` for a name that is not one of the Run's
  repositories, a repository without a `credential`, or an empty value.
  409 `git_credentials_unsupported` when the Run's host runs a lux-runner
  that predates them; without `credentials`, the request goes as before.
- From the CLI: `lux push <run> --credential app=VALUE` and
  `lux sync <run> app=main --credential app=VALUE` (repeatable). A VALUE of
  `${VAR}` is read from the environment, keeping it off the command line
  when single-quoted so the shell does not expand it:
  `--credential 'app=${GIT_TOKEN}'`.

The workload commits as it likes. The checkout is a normal git repository
owned by the workload user.

## MCP servers

`workload.mcpServers` gives an agent remote MCP servers (streamable HTTP),
through its own protocol, so the same spec works for every agent adapter:

```yaml
workload:
  adapter: claude-code
  mcpServers:
    - name: tracker                   # unique; lowercase, digits, - and _
      url: https://mcp.acme.dev/mcp   # http or https, no user:password@
      headers:
        - { name: Authorization, secret: TRACKER_TOKEN }
secrets:
  - { name: TRACKER_TOKEN, value: "Bearer …" }
network:
  egress:
    - host: mcp.acme.dev
```

- **To keep the credential from the agent, back the server with a
  service.** With `headers`, the agent's MCP client holds the value
  (that's how it sends it). Instead, name a [service](#services) that has
  `loopback: true`. The agent is given its loopback address and no
  headers, and the service adds them on the way out:

  ```yaml
  workload:
    services:
      - name: tracker
        url: https://mcp.acme.dev
        headers: [{ name: Authorization, secret: TRACKER_TOKEN }]
        loopback: true
    mcpServers:
      - { name: tracker, service: tracker, path: /mcp }   # → http://127.0.0.1:41000/mcp
  ```

  `service` replaces `url` and `headers`. `path`, if given, is appended to
  the service's URL (without it, the agent is sent to the URL itself, so
  `url: https://mcp.acme.dev/mcp` with no `path` works as well). The
  service's URL, egress and headers are checked as the service's.
- **Header values come only from secrets.** A header names a secret in
  `secrets`, and its value is the secret's whole value (`Bearer …` for a
  bearer token). The spec stores the secret's name, never its value, and
  every resume must supply it again, like any secret. It is redacted from
  output like any secret. A git credential can't be a header's secret: it
  never enters the container. A secret used only as headers (or as a git
  credential) is not put in any process's environment or files unless its
  `as:` says so (its default is then `none`).
- **Egress must allow the server,** or the spec is refused: its host must
  equal a `host:` rule, or, for an IP address, fall in a `cidr:` rule. An
  unrestricted Run needs no rule. (This matches on the name only; the
  runner's firewall enforces the rest, as for any egress.)
- **Never the control plane.** Every Run is blocked from luxd's address, so
  a spec whose MCP server is luxd's host (or a name resolving to one of its
  addresses) is refused at submit with a 422: run the MCP server
  elsewhere. This holds whatever `runners.control_plane_ports` opens: those
  ports are for other services on the control host, not MCP servers or
  services.
- **How each adapter delivers them.** None of them puts a header value in
  the command line, which the `lux.workload` event records.

  | Adapter | Delivery |
  | --- | --- |
  | `acp`, `opencode` | `mcpServers` on `session/new` and `session/load`, as ACP `http` servers with their headers. An agent that does not advertise `mcpCapabilities.http` gets none, and the Run gets a `lux.warning` saying so. |
  | `claude-code` | `--mcp-config` with a file on the secrets tmpfs (mode 0400, the workload user's; never on a volume or in a snapshot). The user's own MCP config still applies: no `--strict-mcp-config`. |
  | `codex` | `-c mcp_servers.<name>.url="…"` and `-c mcp_servers.<name>.env_http_headers={"Header"="LUX_MCP_<n>_<m>"}`; the values are in those environment variables of the agent's process (not init's, nor `lux exec`'s). Codex passes its environment on to the shell commands it runs, so those see them too. |
  | `agy` | an agy plugin, `~/.gemini/config/plugins/lux-mcp/` (`plugin.json`, and `mcp_config.json` with each server's `url` and `headers`), each file a link to the secrets tmpfs (mode 0400, the workload user's). Not in `session/new`: agy would store the header values in its conversation, on the state volume. |
  | `generic` | nothing: the servers are not passed on. |
- **A custom `workload.resume.command` is run as written:** an adapter adds
  nothing to it, so the MCP flags (claude-code and codex) are not added on
  resume. Put them in it yourself if you need them there.

## Services

`workload.services` lets the workload call an HTTP service as its Run
without ever holding the credential. lux-shim serves each service on a
unix socket in the container and adds the service's headers to every
request:

```yaml
workload:
  services:
    - name: tracker-api
      url: https://api.acme.dev/v2
      headers:
        - { name: Authorization, secret: TRACKER_TOKEN }
network:
  egress:
    - { host: api.acme.dev }
secrets:
  - { name: TRACKER_TOKEN, value: "Bearer …" }
```

```bash
# inside the container
curl --unix-socket /.lux/services/tracker-api.sock http://tracker-api/items?open=1
echo $LUX_SERVICE_TRACKER_API   # unix:/.lux/services/tracker-api.sock
```

- **The socket:** `/.lux/services/<name>.sock`, mode 0600 and owned by the
  workload user, on a tmpfs, so it is never in the image or a snapshot.
  `LUX_SERVICE_<NAME>=unix:/.lux/services/<name>.sock` (the name
  upper-cased, `-` as `_`) is set for the agent, init and `lux exec`.
- **Requests:** any method, forwarded to `url` with the request's path
  appended to `url`'s path (`/items` above goes to `/v2/items`) and its
  query kept. The service's headers are set over any the workload sent
  with the same names. Request and response bodies stream both ways (SSE
  and chunked responses arrive as they are sent). Nothing is cached. If the
  service can't be reached, the workload gets `502` with a short text body.
- **The credential stays out of the workload's reach.** Header values come
  only from secrets, and a secret used only for headers is placed nowhere
  else (its `as:` defaults to `none`). They live only in lux-shim's memory:
  never in a file, an environment or argv. The shim is not dumpable, so its
  `/proc` entries and memory are closed to the workload even when it runs
  as container root: Runs have no `CAP_SYS_PTRACE`. They are redacted from
  output like any secret.
- **The same rules as MCP servers:** unique names (lowercase, digits, `-`,
  `_`); an http or https URL with no credentials; `network.egress` must
  allow its host (`host:`) or address (`cidr:`), unless unrestricted;
  never the control plane's address; no duplicate header names; a git
  credential can't be a header's secret.
- **`loopback: true`** also serves the service on
  `http://127.0.0.1:<port>` inside the Run, for clients that take a URL
  rather than a socket (an agent's MCP client). The port is
  41000 plus the service's position in `workload.services`, the same on
  every placement, and `LUX_SERVICE_<NAME>_URL` holds the full address.
  A `network.ports` entry can't use that port.
  Anything in the container can call it while the Run lives, as with the
  socket; the credential still never leaves the shim.
- **Each placement** serves them again: a resume supplies the header
  secrets with the rest, as always.
- Requests leave from the Run's network, under its egress rules.
- **Point a service only at an API that never echoes request headers
  back.** The workload chooses the path. A debug, echo or verbose-error
  endpoint anywhere on that host would hand it the credential in a
  response body. Prefer a narrow base URL, and a token scoped to what the
  Run needs.
- A path with a `..` segment is refused (400), so the workload can't climb
  out of `url`'s path. Paths are otherwise forwarded as sent: trailing
  slashes and escaped characters (`%2F`) are kept.

## Network egress

**Default deny.** A Run can reach only the CIDRs and hostnames in
`network.egress`. A spec with no rules reaches nothing. The one exception
is what [`registry.access`](#registry-access) adds.

- **CIDRs** are allowed as written.
- **Hostnames** are resolved by the runner (not the container) when the Run
  starts, and every minute after that. New addresses are added and none are
  removed while the Run lives, so a connection is not cut when a CDN
  rotates.
- **Wildcards:** `host: "*.example.com"` allows every name one or more
  labels under `example.com` (`a.example.com`, `a.b.example.com`), not
  `example.com` itself: list the apex separately if you want it. `*` is
  only ever the whole first label, before a domain of at least two labels.
  A name is admitted on its first lookup and is then a hostname as above.
  A Run admits at most 256 names through wildcards; past that, a matching
  name is refused like an unlisted one. Only an A lookup admits a name
  and spends a slot, and a name counts toward the cap even if it does not
  resolve. A restarted runner admits them afresh as the Run looks them up
  again; until then, new connections to a cached address are dropped.
- **DNS:** the Run's resolver is a stub on its network's gateway. It
  answers only allowed names, with exactly the addresses the firewall
  allows. It refuses every other name and records each distinct lookup
  (name, allowed or not) as a `dns` event, so "what did this Run try to
  reach" has an answer. Queries sent to
  any other DNS server are redirected to the stub, so DNS can't be used to
  get data out (except through a wildcard; see below).
- **IPv4 only.** Allow rules are IPv4; a restricted Run's IPv6 traffic is
  dropped, and the stub answers no AAAA queries.
- **Always blocked, whatever the spec says:** link-local and the cloud
  metadata services (`169.254.0.0/16`, `fe80::/10`, `fd00:ec2::254`),
  loopback, the control plane, and other Runs on the same host. An allowed hostname that resolves into a blocked range does
  not open it. The one exception: the TCP ports an operator lists in
  `runners.control_plane_ports` ([operations](operations.md#configuration))
  on the control plane's own addresses. A restricted Run reaches them only
  if its own egress allows the address (a `host:` rule for luxd's host, or
  a `cidr:` covering it); an unrestricted Run reaches them outright. Every
  other port on the control plane stays blocked, and loopback and
  link-local never open.
- `unrestricted: true` switches the filtering off, and the Run resolves
  names through the host's resolvers. The hard blocks above still apply.
- **A known limitation, by choice:** rules match IP addresses, so allowing
  a name hosted on a CDN allows everything else on those shared addresses.
  Filtering on hostnames (SNI) through a proxy is the upgrade path.
- **Security of wildcards:** the workload can look up any name under a
  wildcard's domain, and those queries reach the domain's authoritative
  servers: a data channel to whoever runs the domain. Whoever controls a
  subdomain under it can point it at any address, which the Run can then
  reach (the hard blocks still apply). Wildcard only domains whose owner
  you trust as much as the Run's own destinations.

How it works: each Run gets its own bridge network, with Podman's own DNS
turned off. The runner owns an nftables table, `inet lux`, which netavark
never touches:

- Traffic from each Run's bridge is sent to that Run's chain, which allows
  replies and the Run's allow set, drops the hard-blocked ranges, and drops
  everything else.
- Traffic from a lux bridge with no rules loaded, for example while the
  runner restarts, is dropped, so a Run fails closed, never open. The
  runner replaces the table in one transaction, so there is no moment
  without it. A restarted runner re-applies the rules for the Runs it
  re-adopts before anything else.
- The rules and the DNS stub are in place before the container starts,
  so its first packet and its first lookup are covered. They are removed
  when the container exits.
- The control plane is blocked by every address its URL's host resolves
  to when the runner starts.
