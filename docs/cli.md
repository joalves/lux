# CLI

## People, keys and roles

All these commands support `-o json`. Tenant selection uses `--tenant` as
elsewhere. Personal keys follow your role; `--read-only` only reads.
Secrets appear only at creation. Five active personal keys per tenant;
two per service account. Rotate by creating a replacement then revoking
its predecessor.

```bash
lux whoami
lux keys create --name laptop --expires 90d [--read-only]
lux keys ls
lux keys rename <id|prefix> new-name
lux keys revoke <id|prefix>
lux members ls
lux members add person@example.com --role member # operator only
lux members set-role person@example.com admin
lux members set-role me admin                    # your own role (owners while another owner exists; operators always)
lux members rm person@example.com
lux invites create one@example.com two@example.com --role member
lux invites ls --status pending
lux invites renew <email|id>
lux invites revoke <email|id>
lux sa create ci --role member --owner person@example.com --description CI
lux sa ls
lux sa get ci
lux sa set ci --role admin --owner person@example.com
lux sa set external-app --name jervasion          # rename; its key named external-app becomes jervasion too
lux sa disable ci
lux sa rm old-bot                                  # only with no Runs (else 409 has_runs: disable it); its keys are revoked
lux sa convert jonas jonas@example.com             # its keys become Jonas's personal keys, its Runs his; the account is deleted
lux sa keys create ci --name rotation
lux sa keys ls ci
lux sa keys revoke ci <id|prefix>
lux ls --mine
lux ls --owner person@example.com
lux ls --owner user:usr_…,sa:sa_… # any of several owners
lux costs --by member
lux costs --by owner
lux tenants create team --owner first@example.com # operator
lux tenants set-owner team person@example.com     # operator: a member becomes Owner, anyone else joins as Owner
```

`members set-role me` resolves you from `lux whoami` (a service account's
key, or a platform operator key with no person, has no `me`: name the
member by email). `tenants set-owner` is one call, `POST /v1/members
{email, role: "owner", upsert: true}` in that tenant: no invitation, so it
works in key console mode too; existing owners stay owners.

Viewers read everything but cannot submit, input or open terminals. Members
act on their own Runs and their service accounts' Runs; Admins act on all
and manage members/service accounts/infrastructure. Owners additionally
manage Owners; only operators may remove/demote the last Owner. Invitations
need Cloudflare Access mode and return links to send yourself (no emails).


`lux` talks to luxd. It reads its configuration from flags, then the
environment, then `~/.config/lux/config.toml`:

```toml
url = "https://luxd.example.com"
api_key = "lux_…"
tenant = "acme"   # optional: the default --tenant
```

| Flag | Env | |
| --- | --- | --- |
| `--url` | `LUX_URL` | luxd's address |
| `--api-key` | `LUX_API_KEY` | an API key (scopes: `read`, `run`, `admin`; or an operator key) |
| `--tenant` | `LUX_TENANT` | with an operator key: one tenant only (id or name) |
| `-o json` | | machine-readable output, for every command that prints data |

For the tenant, a flag or variable set to the empty string still counts:
`--tenant ""` or `LUX_TENANT=` means all tenants, even with `tenant` in the
config file. A tenant key ignores it, wherever it comes from.

**Exit codes:** `0` success; the Run's own exit code for `run --follow`,
`run --wait`, `resume --follow` and `wait`; `3` not found; `4` conflict or
invalid spec (for example, steering a stopped Run); `5` a tenant quota
was reached; `1` anything else.

## Runs

```bash
lux run -f spec.yaml [--spot] [--preemptible=false] [--dry-run | --follow | --wait] [--name N] [--idle-timeout D] [-l k=v] [--pool P] [--size NAME] [--idempotency-key K] [--secrets-from .env]
lux run --image alpine -- echo hello           # a quick generic Run
lux run --image alpine --pool arm64 -- uname -m
lux run --image alpine --pool m --size m-2-arm64 -- make test   # a size of a shaped pool
lux ls [--state running,stopped] [-l team=x] [--resumable] [--host H] [--limit N]   # with RUNTIME and COST columns; --resumable omits Runs whose only snapshot report was refused, and resumePolicy never
lux get <run>                                  # state, stage, placements, usage; timeout and time left; size: on a shaped pool, its size and what it asked for
lux logs <run> [-f] [--since <cursor>] [--events] [--stderr=false] [--server NAME | --servers]
lux events <run>                               # lifecycle events
lux wait <run> [--state s1,s2] [--timeout 5m]  # default: until it ends; exits with its code
lux rename <run> <name>                        # in any state; '' clears it; prints "renamed <id> to <name>"
lux extend <run> <duration> | --to <duration> | --unlimited   # add to its timeout, set it, or remove it; prints "<id> timeout <t> (<left> left)"
```

Specs are YAML or JSON (`-f -` reads stdin). A secret's value can come from
the environment (`value: ${GITHUB_TOKEN}`), from a `.env` file
(`--secrets-from`), or, when the spec omits the value, from an environment
variable of the same name.

Flags win over the spec file: `--pool` replaces `placement.pool`, as
`--image` and `--name` replace theirs, and `--size` sets
`resources.size`. Without `--pool` or `placement.pool`, the server picks
the pool.

`--idle-timeout D` overrides `workload.idleTimeout`, including `0` to
disable it. Agent adapters only; otherwise `1m` to `24h`. An idle stop
saves state for `lux resume --input`. `lux get` shows the configured timeout.

`--size` names a size of a [shaped pool](concepts.md#shaped-pools)
(`lux pools sizes <pool>`); it cannot be combined with `resources.cpus`,
`memory` or `disk` in the spec (exit 4, `size_conflict`). On a shaped
pool, those are rounded up to the smallest size covering them; on an
unshaped pool `--size` is refused (exit 4, `size_unsupported`). See
[`resources.size`](runspec.md#rules).

`--spot` opts the Run into opportunistic scheduling, independently of the
host's EC2 market. It only uses existing connected hosts' spare capacity that
has been continuously free for **more than 60s**, and normal Runs go first.
Omitted `resumePolicy` becomes `never`; an explicit policy other than `never`
is refused (422 `invalid_spec`). A spot Run cannot resume. A normal Run or
scale-down may reclaim it: SIGTERM immediately, SIGKILL after 15s, then
terminated with an explicit cause. Its existing output and artifacts are kept;
state volumes are not exported. `--spot=false` overrides `spot: true` in a file.

`--preemptible=false` sets `placement.preemptible: false`: lux never takes
the Run away on its own initiative
([Non-preemptible Runs](runspec.md#non-preemptible-runs)). It needs a pool
named by `--pool` or the spec (exit 4, `pool_required`: default pools are
not used) whose `preemptible` is false (exit 4, `pool_preemptible`), and
does not go with `--spot` (`invalid_spec`). The flag is sent only when
given; `--preemptible` overrides `preemptible: false` in a file. `--dry-run`
applies the same checks, and lists hosts that are spot instances or run an
older lux-runner as `capability` blockers.

`--dry-run` validates the submission and checks current admission without
creating a Run, caching secrets, reserving space, launching hosts or stopping
anything. Secret **names** are enough: values are neither required nor resolved
from the environment or `--secrets-from`. It cannot be combined with `--wait`
or `--follow`. A valid but unavailable Run exits successfully and lists blockers.
`-o json` returns `valid`, `wouldStartNow`, `effectiveResources`, `effectivePool`,
`effectivePoolId`, `eligibleHost` when it fits, otherwise `blockers` (including
`space_not_settled` and `remainingSeconds`). Normal Runs' `wouldStartNow` means
current free-host fit only: no reclamation or host launch is promised. This is
**advisory**, not a reservation or a guarantee that the workload succeeds; facts
can change as soon as the check returns. Real spot submissions simply wait when
capacity is temporarily unavailable.

```bash
lux run --spot --dry-run --image alpine -- echo hello
lux run -f spot.yaml --dry-run -o json
```

`lux rename` changes a Run's name (`PATCH /v1/runs/{id}`). Like `lux stop`, it
takes the Run's full id and needs the `run` scope. The name follows the
RunSpec's rules ([name](runspec.md#name)); a name luxd refuses exits 4
(`invalid_spec`). Labels never change.

`lux extend` changes a Run's timeout (`POST /v1/runs/{id}/timeout`, `run`
scope), its running time summed over all placements
([timeout](runspec.md#timeout)), in any state but terminated:
`lux extend <run> 1h` adds an hour, `--to 4h` sets a total, `--unlimited`
removes it. It counts at once. A timeout that leaves less than a minute
past the time already run exits 4 (`timeout_too_short`, with that time).
Once the Run is being stopped for its timeout it exits 4
(`timeout_stop_started`): let it fail, then `lux resume --timeout`.

`lux logs -o json` prints one JSON record per line:
`{"cursor","epoch","seq","t","ch","data"|"event"}`. Pass a record's
`cursor` to `--since` to continue from it, across placements and hosts.
The Run's servers' output is left out: `--server web` prints one
server's, `--servers` adds all of theirs, each line prefixed with its
server's name (records with `ch: "server"`, `server` and `stream`).

## Steering

```bash
lux steer <run> "also add a test" [--interrupt] [--request-id ID]
lux steer <run> "what is wrong here?" --image shot.png [--image more.jpg]
lux interrupt <run>
```

Agents get the text as a message. Generic workloads get it on stdin. See
[adapters](adapters.md) for when a message is delivered. `--image`
(repeatable) sends image files with the message, as one message, and the
message may be left out; each file's type is read from its bytes (PNG,
JPEG, WebP or GIF). See [images](adapters.md#images).

## Stop, resume, terminate

```bash
lux stop <run> [--wait]         # graceful; snapshot; resumable
lux resume <run> [--wait | --follow] [--input "..."] [--secret NAME=VALUE] [--secrets-from .env] [--remove-secret NAME] [--from-snapshot ID] [--cpus N] [--memory SIZE] [--disk SIZE] [--disk-grace DURATION] [--size NAME] [--pool NAME|ID] [--timeout DURATION] [--dry-run] [--to HOST]
           [--add-repo name=url[@ref][,ref=REF][,credential=SECRET][,path=/abs][,push=false]]... [--request-id ID]
           [--sync repo=ref]... [--sync-mode move|fast-forward|fetch]  # move restored checkouts to ref before init
lux sync <run> repo=ref... [--mode move|fast-forward|fetch] [--wait] [--request-id ID] [--credential repo=VALUE]   # a running Run's checkouts
lux terminate <run> [--wait]    # ends it for good: terminated, never resumable (a snapshot is still taken); a Run left stopped, lost, failed or succeeded is terminated after its tenant's expiry (default 90 days). `lux cancel` is a deprecated alias.
lux snapshots <run>             # where each snapshot lives; only the current one is kept once uploaded (older ones: available false)
lux snapshots download <run> [--snapshot ID] [--volume NAME]... [--out PATH | --extract DIR]   # a snapshot's volumes, any Run state (terminated too)
```

`lux snapshots download` fetches a snapshot's state volumes, in whatever
state the Run is while the snapshot is available: it is how a terminated
Run's uncommitted work comes back. `--snapshot` defaults to the newest
snapshot that is available and uploaded (it says which on stderr);
`--volume` (repeatable) picks volumes, every one by default. Each volume is
a zstd-compressed tar, fetched from S3 through a short-lived URL (the API
key is never sent there) and checked against the manifest's size and
sha256; a mismatch leaves nothing behind. `--out PATH` keeps the raw
`.tar.zst`: PATH is the file for one volume, a directory of
`<volume>.tar.zst` for several; with neither flag each goes to
`./<snapshot>-<volume>.tar.zst`. `--extract DIR` unpacks each volume into
`DIR/<volume>/` (absent or empty), refusing absolute or `..` paths and paths
through a symlink, skipping devices and fifos, dropping setuid/setgid bits
and owners. Nothing existing is overwritten. `-o json` lists what was
written. It needs a key with the `run` scope: a volume holds whatever the
workload wrote, credentials included. Each URL is a `snapshot.downloaded`
event on the Run.

A resume needs the Run's secrets again. lux looks for each one in
`--secret`, then `--secrets-from`, then an environment variable of the same
name.

`--secret NAME=VALUE` for a name the Run does not have adds a secret (an
environment variable) from this resume on; later resumes need it too.
`--remove-secret NAME` (repeatable) removes one: the workload no longer has
it, and resumes no longer need it. A git or registry credential, or a
secret valuing a header, cannot be removed (422).

```bash
lux resume run_x --secret GIT_TOKEN=… --secret LLM_PROXY_KEY=…   # adds LLM_PROXY_KEY
lux resume run_x --secret GIT_TOKEN=… --remove-secret LLM_PROXY_KEY
```

`--cpus`, `--memory` and `--disk` change what the Run gets from now on
([resizing on resume](concepts.md#resizing-on-resume)): cpus and memory
apply, larger or smaller; a smaller disk applies only if the Run's saved
state fits it with headroom. When it does not, the Run keeps its disk,
resumes anyway, and lux prints `disk kept: <why>` on stderr.
`--disk-grace` sets how long it may stay over its disk before it is
stopped from now on (`0s` to `1h`; `0s` stops it on the first sample over).

`--timeout` sets the Run's timeout from this resume on: the total running
time over all its placements, the time already run included (`0s`: none).
A Run failed on its timeout needs a longer one to run again.

```bash
lux resume run_x --cpus 4 --memory 2Gi    # more CPUs, less memory
lux resume run_x --disk 10Gi              # smaller, if its state fits
lux resume run_x --disk-grace 5m          # tolerate 5 minutes over its disk
```

`--size` resizes to a size of the Run's pool (with `--pool`, the new
pool's) instead; on a shaped pool `--cpus`, `--memory` and `--disk` are
rounded up to a size too, and moving into one rounds the Run's current
resources up to one of its sizes. lux prints `size: <name>` on stderr. A
size whose disk cannot hold the Run's saved state with headroom is raised
to the smallest that can, and lux says so: `size: m-4-arm64 (raised from
m-1-arm64 for its saved state, which needs 62.5 GiB of disk)`; `lux get`
shows it on the size line. With no size large enough, or no final
measurement of the saved state, it is refused (exit 4,
`size_below_saved_state`).

```bash
lux resume run_x --size m-4-arm64          # in its shaped pool
lux resume run_x --pool m --size m-2-arm64 # into shaped pool m
```

`--pool` moves the Run to another pool from this resume on
([moving to another pool](concepts.md#moving-to-another-pool)), by name or
id; a name is your tenant's pool before the platform's. Its saved state
follows, as on any host change, and later resumes stay in the new pool.
lux refuses, changing nothing, a pool you cannot use (exit 4,
`unknown_pool`), one whose hosts' platform the image does not offer
(`platform_mismatch`), or one that can never take the Run (`pool_unfit`:
nested containers, required labels, or a size beyond every host it has and
the host it would launch). A Run with `placement.preemptible: false` moves
only to a pool whose `preemptible` is false (exit 4, `pool_preemptible`).
With `--to`, that host must be in the pool
`--pool` names (exit 4, `invalid_spec`).
When lux cannot tell the platform it moves the Run anyway and prints
`platform unchecked: ...` on stderr.

`--dry-run` runs every check the resume would and changes nothing: it
prints `valid`, or fails as the resume would. Secret values may be left
out. A running Run is checked as if it were stopped (`state unchecked:
...` on stderr), so you can ask before stopping it.

```bash
lux resume run_x --pool big --cpus 16 --memory 64Gi   # a larger size that lives in pool big
lux resume run_x --pool big --cpus 16 --dry-run       # would it be accepted?
```

`--add-repo` (repeatable) adds a repository to a stopped, lost, failed or succeeded
Run. The runner clones it into the restored workspace before the Run
starts again (see [Git](runspec.md#git)):

```bash
lux resume run_x --add-repo two=https://github.com/o/two.git@main,credential=GIT_TOKEN
lux resume run_x --add-repo docs=https://github.com/o/docs.git,ref=v2,push=false --request-id r-1
```

- The URL is `http://` or `https://` (see [Git](runspec.md#git)); luxd
  refuses `git@host:…`, `ssh://`, local paths and the runner's own host.
- An `@` names the ref only after the URL's last `/` and `:`.
  `ref=` names it explicitly (don't use both).
- A new `credential` is a secret the runner alone uses, and its value is
  found like any other secret's.
- The name must be new (422 otherwise). A Run already resuming refuses an
  added repository (409).
- The request id, from `--request-id` or generated, is printed on stderr
  as `request <id>`. The repository's `git.clone` event carries it.

`--sync repo=ref` (repeatable) moves a repository's restored checkout to
`ref` before init; `lux sync` does it for a running Run, after which
servers with `afterSync` restart if a checkout moved ([syncing
checkouts](runspec.md#syncing-checkouts) has the rule). `--sync-mode`
(resume) and `--mode` (sync) apply one mode to every repository of the
call: `move` (default), `fast-forward` (moves only a checkout that loses
nothing, where `HEAD` already is; a dirty, diverged or ahead one, or one
on another branch, is kept as it is) or `fetch`
(never moves; the ref's commit is `refs/remotes/lux/<branch>` in the
checkout). `lux sync --wait` prints each repository's outcome
(`up-to-date`, `fast-forward`, `reset`, `kept`, `ahead`, `fetched`,
`failed`; with the ahead and behind counts in the new modes, and
`[rebase in progress]` when the checkout has a merge, rebase, am,
cherry-pick, revert or sequencer in progress) and exits 1
if one failed.

## Git

```bash
lux checkpoint <run> [--wait]              # save committed git refs for other Runs
lux push <run> [--wait] [--credential repo=VALUE]   # push each repository to git.push.branch (leased)

lux diff <run> [--base clone|head] [--stat]   # what a running Run changed, per repository
```

`lux diff` computes each repository's diff now, inside the Run's container,
as its workload user, without writing anything in the checkout: committed,
staged, unstaged and untracked (not ignored) changes, from the commit it was
cloned at or last synced to (`--base clone`, kept across resumes) or from its `HEAD`
(`--base head`). Each repository's patch is headed by
`# repo <name>: <base12>..<head12>`, a line `git apply` skips; `--stat`
prints git-style stat lines instead, and `-o json` the whole result
(`repos[]`: `repo`, `base`, `head`, `patch`, `files`, `insertions`,
`deletions`, `truncated`, `omitted`, `omittedCount`, `error`).

- An untracked file over 32 KiB carries only its first 32 KiB, then
  `\ lux: truncated at 32768 of <size> bytes`; if the whole diff would pass
  1 MiB, 8 KiB each instead. A binary untracked file is named only
  (`Binary files /dev/null and b/<path> differ`). Either marks the
  repository `truncated`, said on stderr: its patch does not apply cleanly.
- Tracked changes are never cut. A diff over 16 MiB in all is refused.
- Tracked files marked assume-unchanged or skip-worktree and untracked
  nested repositories (`dir/`) are not diffed: they are listed in `omitted`
  (at most 50, `omittedCount` all of them), named on stderr, and mark the
  repository `truncated`. Like `git status`, the diff does not see fifos or
  sockets.
- One diff per Run at a time (`diff_busy`); a runner too old for diffs is
  `diff_unsupported`.
- Exit 4 when the Run is not running (keep a patch with
  [beforeStop](runspec.md#before-stop)), 3 when it has no repositories, 1
  when a repository's diff failed.

`lux push` and `lux sync` take `--credential repo=VALUE` (repeatable): a
git credential for that repository in place of its credential secret, such
as a fresh short-lived token. The runner keeps it for the repository's
later fetches and pushes; luxd never stores it. `${VAR}` reads VALUE from
the environment, keeping it off the command line when single-quoted so the
shell does not expand it: `--credential 'app=${GIT_TOKEN}'`
([git](runspec.md#git)).

## Files

```bash
lux artifacts <run> [--download DIR]   # each path's latest version, with its description
lux artifacts <run> --all-versions [--download DIR]
lux artifacts <run> --delete    # a terminated Run's artifacts, every version, from storage; retention never deletes them
```

`--download` writes each artifact to `DIR/<epoch>/<path>`; with
`--all-versions`, to `DIR/<epoch>/<path>.v<version>`.

## Hosts and pools

```bash
lux hosts ls [--all] [--pool P] [--state S]   # --state launch_failed: hosts whose launch the provider refused (STATE "launch failed")
lux hosts get <host>            # lifecycle, capacity, allocation, live Runs
lux hosts drain <host> [--force-evict]   # admin: no new Runs; without --force-evict its live Runs finish where they are
lux hosts price <host> --hourly-price 0.40 --currency USD   # admin: a static host's flat price, from now on
lux hosts price <host> --clear           # admin: no price, so its Runs get no compute cost from now on
lux hosts set <host> --network-local 10.1.0.0/24 --network-zone 10.1.0.0/16 \
  --price-transfer internet=0.0010,zone=0.01 --price-public-ip 0.005 --currency USD
                                # admin: a static host's network catalog and transfer prices (omitted flags clear)
lux pools ls                             # DEFAULT: * on the pool Runs naming no pool go to; operators without --tenant: every tenant's, OWNER platform or the tenant; PREEMPTIBLE: false for a non-preemptible pool
                                         # -o json: each pool's platforms (os/arch) and capabilities.nestedContainers, as lux resume --pool checks them; absent/null when unknown
lux pools set <name> --provider static|ec2 [--min N] [--max N] [--warm N] [--template JSON] [--shape SHAPE] [--preemptible=BOOL] [--default] [--replace] [--dry-run]
lux pools set <name> --default           # admin: make it the tenant's default pool (moves the mark); changes nothing else
lux pools set <name> --default=false     # admin: clear it
lux pools set <name> --provider static --hourly-price 0.40 --currency USD   # default price of hosts registering into it
lux pools set m --provider ec2 --template "$TEMPLATE" --shape family=m,arch=arm64,cpus=8,memory=32Gi,disk=160Gi,min-cpus=0.5,default-cpus=2   # a shaped pool
                                          # --shape ...,disk-headroom=20Gi: disk each host keeps from Runs (default 10Gi)
lux pools sizes <pool> [--platform]      # a shaped pool's sizes: SIZE, DEFAULT (*), CPUS, MEMORY, DISK, FRACTION; -o json the list
lux pools rm <name> [--force-evict]      # admin: cordons its provisioned hosts, terminated once idle; --force-evict stops their live Runs too
lux pools rename <name> <new-name> [--platform]   # admin: only the name changes; hosts, Runs and instances stay with the pool
lux pools events <name> [--platform] [--limit N] [--before ID] [--all]   # what happened to it, newest first
lux hosts events <host> [--limit N] [--before ID] [--all]
```

A pool name is 1-32 characters: lowercase letters, digits and `-`,
starting and ending with a letter or digit (`arm64`, `gpu-a100`). The name
reaches AWS in each instance's `lux:pool` tag and in its host name
(`<pool>-xxxxxxxx`, which must fit a hostname). A pool created before this
rule keeps its name and can still be updated; a new one cannot take it.

A pool's identity is its id; its name is what you call it. Hosts, host
tokens, Runs, costs and EC2 instances (`lux:pool-id`) refer to the id, and
a Run is bound to its pool's id when it is submitted, and rebound only by a
resume that names another pool (`lux resume --pool`). `lux pools rename`
therefore changes the name and nothing else: running Runs keep running,
hosts stay in the pool, a default pool stays the default, and a new Run
naming the new name goes where the old name went. The old name is free at
once; a Run naming it no longer finds the pool. A name the owner already
uses, by a live or removed pool, is refused (exit 4, `pool_exists`), as is
one outside the rule above (`invalid_pool`). Instances keep the `lux:pool`
tag of their launch. A Run's spec keeps the name it was submitted with;
`lux get` and the console show the pool's current name (`pool`, `poolId`).

`lux pools events` and `lux hosts events` print one line per event: its
time, type and what it says (`-o json`: the events as the API has them).
A pool's are `pool.scale_up` (how many hosts and why: `waiting runs`,
`warm` or `minimum`, with the counts and, since capacity planning, the
plan behind it: see [Telemetry](telemetry.md#capacity-planning)), `pool.launch_requested`,
`pool.host_launched` (`recovered` when luxd found the instance by its tag
after losing the provider's reply), `pool.launch_failed` (the provider's error),
`pool.host_registered`, `pool.placement` (a Run placed on one of its
hosts, with the resources it requested), `pool.host_released` (why: `idle` for how long, `pool removed`,
`outdated`, `manual`, `evicted`, or why it was terminated),
`pool.spot_interrupted`, `pool.config_changed` (each field, old→new;
the default mark is `isDefault`: marking a pool records it on that pool,
and on the pool that was the default before, which loses it),
`pool.renamed` (`from`, `to`), `pool.retired` (removed: `lux pools rm`) and `pool.restored` (set again
after it was removed; a pool keeps its events across both), and
`pool.provider_error`, and `pool.scale_blocked` (Runs wait but no host
is launched, with the capacity plan saying why). A host's are `host.registered`, `host.ready`,
`host.placement_assigned`, `host.placement_ended` (with the Run's
outcome), `host.capacity_decision` (the capacity planner's verdict on the
host, when it changes), `host.drain_requested` (its cause), `host.lost`,
`host.terminate_requested`, `host.terminated`, `host.provider_error`, and
`host.disk_pressure` / `host.disk_pressure_ended` (its runner's
[disk pressure](operations.md#disk-pressure) started, changed whether it
finds relief, or ended). `lux hosts ls` shows a host under disk pressure as
`ready (disk pressure)`.
A failure that repeats on every provisioner pass is one event, shown with
`(×N, last <time>)`. A tenant sees its own pools' and hosts' events; a
platform pool's or host's are the operators' (not shown with `--tenant`,
which shows what that tenant would see). A tenant's pool and the
platform's may share a name: `lux pools events <name>` is the tenant's
(for an operator without `--tenant`, an error when two pools share the
name), `--platform` the platform's.

A static pool's `--hourly-price` is copied to each host when it first
registers. Changing it later does not reprice the pool's existing hosts:
use `lux hosts price` for those. `lux pools set` replaces the whole pool,
the default price included, like every other field: a `pools set` without
`--hourly-price` leaves the pool with no default price. Each price or
capacity change starts a new rate period, and earlier periods are never
changed ([Run costs](costs.md), section 2). `ec2` pools take no price: the
provider prices their hosts.

A Run whose spec names no pool goes to the tenant's default pool, else the
platform's, else the pool named `default`
([operations](operations.md#pools-and-the-default-pool)). `--default` is
the one flag `pools set` does not replace when omitted: a `pools set`
without it keeps the pool's mark. Given alone, it changes only the mark;
with any other flag, `--provider` is needed too (the pool is replaced).
An operator without `--tenant` marks a platform pool as the platform's
default.

Because `pools set` replaces the whole pool, it first reads the pool it
would replace (the same owner) and prints each change, one per line, as
`pool.config_changed` names them: `maxHosts 4→10`,
`template.nestedContainers true→-` (`-`: absent). A set that would
**remove** something is refused (exit 4, nothing written) with the list of
removals: a template key the pool has and the set leaves out, or a
`--scale-down-after`, `--warm-while-active` or `--hourly-price`/`--currency`
the pool has and the set does not give. Pass `--replace` to write it
anyway. A value change alone (`4→10`) is printed and written. A set naming
no pool of that owner prints `creating pool <name> (no pool of that name
for <owner>)` and creates it, so a set aimed at a pool that was renamed
shows it. `--dry-run` prints the changes (or `no changes`) and writes
nothing. The check is the CLI's: the API's `POST /v1/pools` stays a full
replace.

```bash
$ lux pools set default --provider ec2 --max 10 --template "$TEMPLATE"
maxHosts 4→10
template.nestedContainers true→-
lux: pools set would remove template.nestedContainers from pool default; nothing written. Pass --replace to remove them, or give them again.
```

An `ec2` pool is stored only if EC2 says its template would launch: luxd
sends a dry-run `RunInstances` for it first
([operations](operations.md#ec2-pools)). A refusal is exit 4,
`template: ec2 cannot launch it: <EC2's code>: <message>`, e.g.
`InvalidLaunchTemplateName.NotFound` for a launch template that no longer
exists, and the pool keeps what it had. A set that keeps the pool's
template as it is (changing only `--max`, say) is not checked again.

`--shape family=..,arch=..,cpus=..,memory=..,disk=..,min-cpus=..,default-cpus=..`
(every key) makes the pool [shaped](concepts.md#shaped-pools). luxd
checks it, and an `ec2` pool's instance types against it, before storing
it (exit 4, `invalid_pool`). Like the template, a set that leaves out a
shape the pool has would remove it, each field printed as `shape.cpus
8→-`, and is refused without `--replace`. `lux pools sizes <pool>`
lists the sizes; `luxd admin create-pool --shape` takes the same value.
`lux pools sizes` on an unshaped pool exits non-zero (`pool <name> has no
shape`), with `-o json` too; an operator naming a pool several tenants
have must add `--tenant`.

`--placement spread|pack` chooses how Runs are placed among the hosts
they fit ([placement](concepts.md#placement-spread-or-pack)): `spread`
(fewest Runs first) or `pack` (most allocated host first). Omitted, the
pool has its default: `pack` when shaped, `spread` otherwise. A set that
leaves out a placement the pool has would remove it (`placement
pack→-`), refused without `--replace`. Another value is refused before
anything is sent. `luxd admin create-pool --placement` takes the same.

`--preemptible=false` makes the pool non-preemptible
([Hosts and pools](concepts.md#hosts-and-pools)): an `ec2` pool launches
on-demand instances, and only such a pool takes Runs submitted with
`--preemptible=false`. Like `--default`, it is not replaced when omitted:
a new pool then follows its template's `spot` (else `true`), and an
existing one keeps its own. A template `spot` that contradicts it is
refused (exit 4, `invalid_pool`). `--preemptible=true` on a pool holding a
non-preemptible Run that is queued, live or resumable is refused (exit 4,
409 `pool_has_non_preemptible_runs`): terminate or move those Runs first.
The change prints as `preemptible false→true`. `luxd admin create-pool
--preemptible` takes the same.

## Status and history

```bash
lux status                      # Runs by state, queue, time to start, hosts, capacity now
lux history [--since 24h]       # the same over time
lux history <run>               # a Run's resource use, across placements
lux history --host <host>
lux events --all                # every Run's events as they happen
lux events --all -l team=x --type state,exited   # only those Runs' events of those types
```

## Costs

```bash
lux cost <run>                  # totals per currency (final/estimate), families, lines, sources
lux costs [--since 7d] [--by family] [--by label:team] [--family ai] [--interval day]
lux costs --by key -l app=jervasion -l app=dude --no-label phase   # who submitted them, filtered by label
lux costs --from 2026-09-01T00:00:00Z --to 2026-09-08T00:00:00Z --by tenant   # operators
```

Amounts are list prices ([Run costs](costs.md)), per currency: amounts in
different currencies are never added. They are shown rounded half-even to
4 decimals with trailing zeros trimmed, and a non-zero amount below that
as `<0.0001`; `-o json` prints luxd's exact response. The console rounds
the same way. A value lux does not have is `—`, never `0`.

- `lux cost` prints the status: `pending` (nothing reported yet),
  `incomplete` (naming the sources that have not answered), `complete`, or
  `final`. The compute source's lines are two families: Compute (the
  machine) and Block storage (its disk, item e.g. `gp3:100GiB`).
- `lux costs --by` takes `tenant` (operators), `pool`, `host`, `family`,
  `run`, `key` (who submitted the Runs: the key's name, a person's email,
  `(none)` before luxd recorded it) or `label:KEY`, up to twice.
  `--label KEY=VALUE` (`-l`, repeatable: one key's values are
  alternatives, different keys all apply) and `--no-label KEY` count only
  matching Runs. `--interval hour|day` adds a series.
  Ranges are whole UTC hours, at most 90 days. Without a label filter, the
  hosts' unallocated cost is shown too, per family (compute, block-storage):
  an operator's over every host, a tenant's (or `--tenant`'s) over the hosts
  of its own pools, never a platform pool's; `--by host`
  adds each host's FAMILY, ALLOCATED and UNALLOCATED. A host's allocated plus
  unallocated is its billed cost for those hours and need not equal the sum
  of its Runs' lines: host hours refresh on their own schedule and include
  idle time.
- `lux ls` has a RUNTIME column: the time the Run's placements have spent
  running, summed (`runtimeSeconds`, see [Concepts](concepts.md#placement-and-epoch));
  `-` for a Run that never ran.
- `lux ls` has a COST column: the Run's total when it has one currency,
  `multi` when it has several, `—` while nothing has been reported. A
  leading `~` (`~0.0421 USD`) marks a total that may still change.

## Operators

With an operator key, every command covers every tenant (`--tenant`
narrows it), and there is more: `lux tenants ls`, `lux migrate`,
`lux resume --to`. See [Operators and the console](operators.md).

## Interactive

All three go through luxd, which relays to the Run's host. The client
never talks to the host. They need the Run `running` on a host with a live
connection.

```bash
lux exec <run> [-t | -T] -- command...
lux shell <run>
lux attach <run> [--restore]
lux port-forward <run> <port-name> <local-port> [--address 127.0.0.1]
```

- **exec** runs a command in the container as the workload user, with the
  workload's environment and working directory. Its stdin, stdout, stderr
  and exit code are yours. A terminal is allocated when your stdin is one
  (`-t` forces it, `-T` turns it off). If the client goes away, the
  command is killed. Exec output is not part of the Run's output.
- **attach** joins the terminal of a `generic` workload started with
  `workload.tty: true`: its output from now on, and your typing. Ctrl-]
  detaches; the workload keeps running. What the workload prints on its
  terminal is also the Run's output, as always.

  `--restore` first redraws the terminal as it is now, as tmux does on
  attach: lux-shim keeps the terminal's parsed state (not its bytes) —
  the screen, main or alternate (a full-screen program's), with colours
  and attributes; up to 2000 lines of the main screen's scrollback, which
  land in your terminal's own history; the cursor, title, scroll region
  and the modes a program sets (application cursor and keypad, bracketed
  paste, mouse reporting). The Run's terminal is resized to yours first.
  Live output follows with nothing lost or repeated in between. If your
  side falls behind the workload by more than the redraw's own budget
  (4 MiB queued, each read counted as 64 bytes more than its length,
  so many tiny writes reach it sooner), the attach is ended with
  `attach fell behind; attach again` rather than continued with a gap;
  attach again to redraw. The
  redraw is ordinary output (StreamOpen `restore`; on the API,
  `GET /v1/runs/{id}/attach?restore=true&rows=R&cols=C`), followed by
  one `{"restored": true}` message with no data where live output
  starts; it comes first when the host sends no redraw (its emulator
  failed, or the screen alone is over the 4 MiB budget). A host whose
  lux-shim predates it sends neither redraw nor marker, and attach just
  continues live.
- **shell** opens a login shell on a terminal: `bash -l` where bash is
  on the workload's PATH, `sh -l` otherwise (`lux exec -t <run> --
  /bin/sh -c 'command -v bash >/dev/null && exec bash -l; exec /bin/sh -l'`).
- **port-forward** listens locally and tunnels each connection to a port
  the Run declares in `network.ports`, or to one of its servers, by name.
  No other port can be reached.

## Servers

Named URLs that reach a port in a Run, optionally with commands lux runs
in its container (see [concepts](concepts.md#servers)). A server is named
by its id (`srv_…`) or, for a Run's, by the Run and its name.

```bash
# The tenant's servers
lux server create <name> <port> [--hostname H] [--wake request|never] [--idle-after 10m] [--wake-timeout 5m]
           [--lifetime owner|run] [--expire-after 720h] [--run RUN] [-l K=V]... [--env K=V]... [--workdir DIR]
           [--after-sync WORD]... [--inject HTML] [-- command...]
lux server ls [--state asleep,waking] [--wake request] [-l K=V]   # id, state, run, last request, idle in, URL
lux server show <srv_id | hostname>
lux server update <srv_id> [--port N] [--wake ...] [--idle-after ...] [--inject HTML] [-l K=V]... [-- command...]
lux server attach <srv_id> <run>               # a Run on a host starts it now; a stopped one at its next placement
lux server detach <srv_id>                     # its command stops; the Run is untouched
lux server start|stop|restart <srv_id>
lux server rm <srv_id>                         # detaches it first; its URL is gone

# A Run's servers
lux server add <run> <name> <port> [--workdir DIR] [--env K=V]... [--inject HTML] [--no-start] [-- command...]
lux server ls <run> [name]                     # state, since, preview URL, command
lux server start|stop|restart <run> <name>
lux server rm <run> <name>                     # stops it first
lux server logs <run> <name> [--tail N] [-f]   # its recent lines, across placements; -f follows
lux server wait <run> <name> [--state ready] [--timeout 2m]
```

`add` starts a server with a command at once (the Run must be running)
unless `--no-start`; one without a command is only its port; it ends with
its Run (lifetime `run`). `create` makes one of the tenant's: a server
that wakes on request is lifetime `owner`. `--inject` is HTML its preview
adds after `<head>` on its HTML pages ([runspec](runspec.md#what-inject-touches));
`update --inject ''` removes it. `lux get` lists the Run's
servers too. Every command takes `-o json` (the API's object, or a list
of them). `lux events --all` prints server events as what happened to
which URL: `server.wake_requested srv_… web.pr9.<domain>  by ada@… at /goals`.

`create --hostname` (the API's `POST /v1/servers` `hostname`) also accepts
one relative DNS label without a dot, up to 63 characters: lux appends its
preview domain and returns the full hostname and URL. `GET /v1/servers?hostname=`
finds the same server by either form; dotted names must already be under the
preview domain, and a relative label with a trailing dot is refused on create.
