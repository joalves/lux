# Telemetry

lux records when things happened and how much they used, in Postgres, for
every Run, placement and host. The API returns all of it, and
`lux get <run> -o json` shows a Run's.

## Runs

| Field | When |
| --- | --- |
| `createdAt` | Requested (`POST /v1/runs`). |
| `firstScheduledAt` | First assigned to a host. |
| `firstStartedAt` | First reached `running`. |
| `finishedAt` | Reached a terminal state. |
| `stage`, `stageSince` | Where it is now and since when ([stages](concepts.md#stages)); `stageReason` while stopping. |
| `usage` | Rolled up over placements: peak memory, disk and PIDs (maxima), CPU seconds, network bytes and `netClasses` (sums), placement count, and `queueSeconds` (requested → first workload start). `peakCpuCores` is the placements' maximum and the `*StallSeconds` their sum, each absent when no placement reported it. |

## Placements

Each stint on a host, in `placements[]`:

| Field | When |
| --- | --- |
| `assignedAt` | luxd chose the host and queued the assignment. |
| `acceptedAt` | The runner acknowledged it. |
| `imageReadyAt` | The image was pulled or built. |
| `volumesRestoredAt` | State volumes were restored (or found locally). |
| `reposReadyAt` | Its repositories were cloned and a resume's sync fetched; the same instant as `volumesRestoredAt`, near enough, for a spec without repositories. |
| `containerStartedAt` | The container started. |
| `workloadStartedAt` | The init script finished and the workload was started. |
| `stopRequestedAt` | A stop, terminate, drain or timeout was requested (`stopReason` says which). |
| `exitedAt` | The container exited. |
| `snapshotDoneAt` | Its state was saved on the host. |
| `uploadedAt` | All its blobs reached S3. |

`assignedAt`, `acceptedAt`, `stopRequestedAt` and the ends are luxd's
clock; `imageReadyAt` through `workloadStartedAt` are the runner's marks,
on its host's clock, and so is `exitedAt` when the runner reports it
(luxd's time of the exit report otherwise). The runner sends each start
mark as it reaches it, in a `starting` status carrying every mark so far;
the Run's [stage](concepts.md#stages) follows from them.

Resource figures are read from the container's cgroup (v2):

| Field | Source |
| --- | --- |
| `peakMemoryBytes` | `memory.peak`, which the kernel keeps, so short spikes between samples are not missed. |
| `peakPids` | `pids.peak`. |
| `cpuSeconds` | `cpu.stat` `usage_usec`. |
| `peakCpuCores` | The highest CPU rate, in cores, between two consecutive readings of `usage_usec` by the runner (about 10 s apart; readings under a second apart are not used). A burst shorter than the interval is averaged over it. |
| `cpuStallSeconds` | `cpu.pressure` `some` `total`: time in which at least one of the container's tasks waited for a CPU (PSI). |
| `memoryStallSeconds`, `memoryFullStallSeconds` | `memory.pressure` `some` and `full` `total`: time in which some, or all, of its tasks stalled on memory (reclaim, swap-in). |
| `ioStallSeconds`, `ioFullStallSeconds` | `io.pressure` `some` and `full` `total`, for I/O. |
| `peakDiskBytes` | The largest sampled size of the state volumes plus the writable layer. |
| `netRxBytes`, `netTxBytes` | Network I/O of the container's network namespace. |
| `netClasses` | Network transfer by billing class: see [Network transfer](#network-transfer). |
| `snapshotBytes` | Compressed size of its final snapshot. |

The stall figures are absent, never 0, where the kernel has no PSI (no
`*.pressure` files: a kernel built without it, or booted with `psi=0`),
and from runners that predate them; so is `peakCpuCores`. A CPU stall on a
host means its Runs together asked for more CPU than it had; a memory
stall, that the container worked against its memory limit.

`imagePlatforms` lists the platforms (`os/arch[/variant]`, e.g.
`linux/arm64/v8`) the placement's image reference offers, sent with the
`imageReady` mark: every entry of the manifest list or OCI index the pull
fetched (attestation entries, `unknown/unknown`, left out); a single-arch
image's own platform; for an image built on the host (`image.build`), the
host's. The runner reads what Podman stored when it pulled the image
(containers/storage keeps the list beside the image) and makes no registry
call; a reference pinned by the digest of one platform's manifest offers
that platform only. Storage does not record which tag came by which list:
when one image is reached through several lists, or through a list and
other names, a tag's platforms are unknown (a digest-pinned reference
still offers its own list's). When the runner cannot tell, the field is
absent and the start goes on (a debug line in the runner's log).

The runner sends these with **every heartbeat** (about every third of the
lease period, 10 s by default) and once more at exit. So a placement whose
host dies still has its last-known values. Values only ever grow: a late or
reordered report cannot lower a peak.

## Hosts

`lux hosts ls -o json`, under `times`:

| Field | When |
| --- | --- |
| `provisionRequested` | luxd asked a provider (EC2) for this host. |
| `provisioned` | The provider reported it running (or, for static hosts, first contact). |
| `registered` | Its runner first said hello. |
| `firstPlacement` | The first container started on it. |
| `lastPlacementEnded` | The most recent placement ended. It is idle since then, and scale-down uses this. |
| `drainRequested` | Draining was requested. |
| `terminateRequested` | luxd asked the provider to terminate it. |
| `terminated` | The provider confirmed. |
| `lost` | It missed heartbeats for a whole lease period (not counting time no luxd could hear it: see `LUX_LEASE` in [operations](operations.md)). |

Plus `lastHeartbeat`, which is updated with every heartbeat, and, for a
host its pool's provider launched, `network` (its zone, its own subnets,
every subnet of its network with its zone, and `publicIPv4`, how many
public IPv4 addresses it holds, which providers bill by the hour), and
`netClasses`, the host's own traffic: see [Network transfer](#network-transfer).

## Network transfer

Providers bill bytes by where they go and in which direction, not all
bytes alike. Per placement (`placements[].netClasses`, summed in the Run's
`usage.netClasses`) and per host (`netClasses` on `GET /v1/hosts`), lux
counts cumulative bytes per **class**, `rx` (received from a peer in it),
`tx` (sent to one) and `rxDelivered` (received, counted ahead of every
filter; see below):

| Class | Peer | AWS example |
| --- | --- | --- |
| `local` | Same zone, private network | Same-AZ private IP: free |
| `zone` | Another zone of the region, private network | Cross-AZ: billed each direction |
| `region-service` | The provider's free services in the region | S3, DynamoDB in-region |
| `region-public` | The provider's other public addresses in the region | EC2/Elastic IP public addresses: billed each direction |
| `provider:<region>` | The provider's addresses in another region, per region | Inter-region, which is priced per destination |
| `provider-global-free` | Provider prefixes with no region whose transfer is free | CloudFront (`GLOBAL`, service `CLOUDFRONT`) |
| `provider-global` | The other provider prefixes with no region | Route 53, Global Accelerator, `AMAZON` (`GLOBAL`): billed as internet out |
| `internet` | Anything else, when a provider catalog is known | Internet out |
| `unknown` | Anything off the host's own subnets with **no** catalog | — |

`unknown` is not `internet` and not free: it is traffic lux could not
classify (a host luxd knows no provider for, or a runner whose luxd sent no
catalog yet). It is never priced.

**What counts.** The runner counts in nftables (`table inet lux`), in base
chains of their own that only count and accept: they can never change a
verdict (the Run's filtering script is byte-identical with and without
them). Two boundaries:

- `rx` and `tx`: chains at priority 100, after the known lux (priority -10)
  and netavark (priority 0) filters. They count accepted L3 traffic: what
  a Run actually exchanged. Outbound bytes counted here may still be
  dropped by later chains, postrouting or network failures.
- `rxDelivered`: chains `count_in` (forward hook) and `count_in_host`
  (input hook) at priority **-300**, ahead of every filter. They count
  inbound as the provider delivered it to the host, including packets a
  filter then drops (unsolicited traffic to a restricted Run, a scan the
  host's firewall refuses). The provider bills those bytes too.

Both exist because they answer different questions: `rx` is what the Run
received, `rxDelivered` what the host was billed for receiving. **Cost
uses `rxDelivered`** ([costs](costs.md#data-transfer-built-in)); where it is
absent (an older runner) or lower than `rx` (a runner upgraded mid-
placement, whose ingress counter started later), cost uses `rx`, a lower
bound. Replies count too. A Run's counters see only forwarded packets, so its traffic to its
own host (its DNS stub, the gateway) and to other containers on the host
is not counted. The host's own counters (input and output) leave out
loopback and container bridges: those bytes stay on the host, and a Run's
are its own. Unrestricted Runs are counted the same way.

**Classification.** luxd builds each provider host's lists on every
provider check (EC2: `DescribeInstances` and `DescribeSubnets` for the
host's VPC, and `https://ip-ranges.amazonaws.com/ip-ranges.json`, fetched at
most once a day with `If-None-Match`, the last good copy kept on failure and
a failed refresh retried no sooner than a minute later;
`LUX_IPRANGES_URL` overrides it): `local` is the subnets of the host's zone,
`zone` the rest of its VPC's; in-region `S3` and `DYNAMODB` prefixes are
`region-service`, other in-region ones `region-public`, every other
region's `provider:<region>`; `GLOBAL` ones `provider-global-free` for
service `CLOUDFRONT` and `provider-global` otherwise (one extra class rather
than a service tag in the key, so the counter count grows by one per
owner, not per service). An address in several lists takes the first in
that table's order. The lists, their source (`ec2-ip-ranges`, `static` for
a static host's operator-supplied catalog (`lux hosts set <host>
--network-local … --network-zone …`), or `none` when no catalog is known)
and when the catalog was fetched reach the runner in its Welcome; a heartbeat's ack carries their
version, and a runner holding another fetches `GET /runner/v1/network`. A
change of lists only refills nftables sets, in one transaction: no counter
is reset. With no lists from luxd, lists with neither `local` nor `zone`, or
provisional lists, the runner's own interface subnets are `local`, read
again on each new version; lists with a `zone` but no `local` that are not
provisional (a static host's declared catalog) keep `local` empty. With no
lists, everything else is `unknown`.

**A new host's first seconds.** Discovery is never part of the runner's
hello or of a launch. A provider host that registers with no catalog is
discovered on the provisioner's next tick (`LUX_TICK`, 1s) after registering,
not at the next provider check. Every provider check then refreshes it. If
discovery fails, or gives no catalog, the host is asked again at most every
10s for its first 5 minutes. After that only the provider check asks.

Until discovery stores any classes for the host, the Welcome carries
**provisional** lists (`provisional: true`),
so a new host classifies its Runs' traffic from its first second. luxd keeps
each region's published lists in `network_catalog`, per (provider, region),
written by the provider check and the per-tick pass whenever they change,
and also fetched on every provider check for the region of each non-retired
pool, including pools with no host yet. Registration reads that row; it calls
no provider. The provisional lists are that region's lists, the runner's own
interface subnets as `local`, and the private address space (`10.0.0.0/8`,
`100.64.0.0/10`, `172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7`) as `zone`:
before discovery, private traffic off the host's own subnets is most likely
to its own network, and `zone` prices it between free `local` and `internet`.
They are never stored as the host's classes. Discovery replaces them: the
next heartbeat's ack names the discovered lists' version and the runner
fetches them. Once discovery has stored classes, those are served even
with source `none` (the prefix fetch failed): their `local` and `zone` are
the host's own, which provisional lists would replace with guesses. Only
runners advertising the `provisional-net` capability get
provisional lists. An older runner treats a `zone` list without `local` as
complete and would price its own subnet as `zone`, so it keeps today's
behaviour.

This is provider-agnostic: only where a region's lists come from in the
first place is provider-specific (EC2: ip-ranges.json); storing them,
building provisional lists and sending them need nothing from the
provider. A region with no stored row (no provider check has fetched it
since its first pool was created) still starts with no lists. In that case
the runner's interface subnets are `local` and everything else is
`unknown` until discovery, which picks up the lists after the runner's
next heartbeat (a third of the lease, 10s by default). Some `unknown`
traffic in such a host's first seconds is therefore expected. It is bounded
to about a tick plus a heartbeat.

**Continuity and limits.** A runner restart preserves named kernel counters,
including removed regions. Host offsets and last observations are atomically
stored in the runner data directory with Linux boot identity. A same-boot
restart restores that offset; a new boot seeds server-known history once,
then adds current-boot bytes. Welcome floors are persisted. Without a saved
offset, a maximum cannot recover the historical/current-boot split.
Placement baselines are stored in run state; host reboot ends running
placements, so no placement continuity across that lifecycle is promised.
A successful present-zero observation detects a reset; missing owners and
failed reads are not zero observations. Arbitrary external nft resets are
unsupported: a reset whose first value exceeds the last sample cannot be
inferred from values alone.

Final counters are sampled before deletion, not atomically with it. Traffic
between that read and deletion can be lost. A host crash/reboot can lose the
tail since its last durable report; there is no byte bound without a traffic
rate bound. Table replacement preserves its snapshot but host traffic between
snapshot and replacement can be lost. Accounting remains separate from
filtering. Inbound dropped before priority -300 (a provider's security
group, an earlier nftables table at a lower priority) never reaches the
host and is not billed as host transfer either; what reaches the NIC and is
dropped below the IP layer is not counted.

luxd keeps per-class/direction maxima in `placements.net_classes` and
`hosts.host_net_classes`, and heartbeat samples carry them when they
changed (`placement_samples.net_classes`, `host_samples.net_classes`), so
cost can place transfer in the hours it happened. Prices, the
`data-transfer` and `public-ip` families and what is not priced:
[costs](costs.md#data-transfer-built-in).

### Operational state and launch outcome

A host's `state` is operational: what the scheduler, the provisioner, the
reapers, token checks and cost work act on. `terminated` means the host is
gone from all of them, whatever ended it. How luxd's *launch* of a
provisioned host went is recorded apart, in `launch`:

| `launch.outcome` | Meaning |
| --- | --- |
| `requested` | luxd asked the provider; no answer recorded yet. |
| `launched` | The provider started an instance (`finishedAt`: when it answered). The host may since have ended the usual ways; its `stateReason` says which (never registered, lost, gone at the provider, drained). |
| `failed` | The provider refused (`error`: its message). No instance ever existed: the host is `terminated` operationally (its one-use token revoked, as before), but reports no `terminateRequested` or `terminated` time and has no uptime or host cost. The console shows it as "Launch failed", and `GET /v1/hosts?state=launch_failed` lists these (`state=terminated` then lists the others). |
| `abandoned` | No answer was ever recorded (luxd stopped mid-launch) and the row was written off; an instance found later by its tags is an orphan and is terminated. |

Hosts that registered themselves have no `launch`. Migration 040 filled in
history only where it is unambiguous: a terminated provisioned host whose
reason starts `launch failed:` and that never had an instance id or a
registration is `failed` (its reason text is kept); one with an instance id
is `launched`; everything else was left without an outcome.

## Pools over time

Each system sample also writes one row per pool into `pool_samples`
(migration 041), keyed by the pool's id, so a rename keeps a pool's history.
A pool removed (`DELETE /v1/pools/{name}`) and then set again under the same
name by the same owner is the same pool: `POST /v1/pools` revives the
retired row, with its id, so its samples and cost history continue. The
pool's own row (tenant `''`) holds its hosts by state, the capacity of its
ready and draining hosts, what live placements on its hosts hold, its Runs
running and queued, Runs first started and finished in the sample's
window, and the launches it requested and the provider refused. A row per
tenant holds that tenant's part (its Runs, allocation, starts and
finishes) and nothing of the pool's hosts.

A Run's first start counts under the pool of the host it first ran on (the
placement whose `started_at` is the Run's `first_started_at`, else its
earliest started placement), and its finish under the pool of the host of
its last placement (its highest epoch). So a Run that a resume moved
([moving to another pool](concepts.md#moving-to-another-pool)) from A to B
and that finished in B counts its start in A and its finish in B, once
each, in the pool's row and in its tenant's. A Run with no placement, or
whose placement's host has no pool or is gone, counts under the pool it is
bound to (`runs.pool_id`). Running and queued are where the Run is now: the
pool it is bound to. `runsStarted` in `GET /v1/pools/stats` counts starts
the same way. Its cost stays with each placement's host's pool. A retired
pool's starts stay in its history (its samples), but `GET /v1/pools/stats`
lists live pools only, so they are in no pool's current stats. The
start's pool is recorded once, with `first_started_at`, as
`runs.first_pool_id` (migration 078; 079 filled it in for the Runs that had
ended before it; for a Run still live or resting then, and where it could
not be told, it is NULL and the rule above is applied when counting).

Samples written before this rule (lux releases before it) are not
rewritten: in them, a moved Run's start and finish both count under the
pool it was bound to when the sample was taken.

The pool rows roll up and expire with the other samples. The first rows are
written when this ships: an older range is a gap, never an invented zero
(`historyFrom` says where a pool's history starts).

Sizing: one row per key per sample, where the keys are the pools sampled
(live ones, and retired ones with hosts or Runs) plus each (tenant, pool)
pair with Runs or placements on it. At the default resolutions (raw every
10 s, minutes and hours) a pool's history takes about
`keys × (8640 × raw_days + 1440 × minute_days + 24 × hour_days) × 210 B`,
indexes included: 143 keys at 2 days raw, 30 days of minutes and 400 days of
hours is about 10 M rows and 2.1 GB. A pool's own row is written every
sample, idle or not. Each minute's rollup reads only the rows since the
newest bucket already rolled up, not the whole retention.

`GET /v1/pools/{name}/metrics` reads them (with the pool's figures now),
`GET /v1/pools/{name}/cost` reads `cost_hourly` by the pool's id (its Runs'
cost by family per hour, or per day, top Runs, and for operators its host
time, allocated and idle, which is never added to the Runs' cost), and
`GET /v1/pools/stats` is every pool's figures in one read for the Pools
list. A tenant looking at a shared platform pool sees its hosts and
capacity, as `GET /v1/hosts` shows them, and only its own Runs, allocation
and cost: its sample rows, and cost rows under its RLS scope. Money is per
currency and never summed across currencies.

## Lists: sort and pages

`GET /v1/hosts`, `GET /v1/runs`, `GET /v1/pools/{name}/events` and
`GET /v1/hosts/{id}/events` page when asked to (`sort`, `dir`, `limit`, or a cursor): keyset pages over (the sort
column's value, id), in any sortable column's order, with missing values
last in either direction. A response carries `next`, `prev` and `page`
cursors, sent back as `?next=`, `?prev=` and `?at=` (`at` re-reads the page
from its first row, so a refresh never moves a reader to another page).
Values that grow with time (uptime, runtime, placement time) are sorted at
the clock the first page was read at, which the cursors carry. Hosts also
take `offset` for numbered pages and return `total` and `offset`. Without
any of these, each list answers as it always has (hosts: every one, by
name; Runs: newest first with `before` and `limit`; events: by id with
`before`/`after`). For hosts, `limit` or `offset` alone pages too (newest
first); for Runs and events `limit` alone does not, and keeps its unpaged
meaning (Runs: 1 to 1000, out of range ignored; paged: 1 to 200, out of
range a 400). The unpaged-only parameters (`before`, events' `after`), and
`offset` with a cursor, are 400s in a paged request. Events sort by `time`,
`id` or `type`, each from an index, so a page costs the same however many
events there are; there is no sort by an event's data.

**Host totals.** `GET /v1/hosts/summary` is the unfiltered host list's
totals in one read: the live hosts, and the capacity of the ready and
draining ones against what their live placements hold (a tenant: its own),
as a sum over `GET /v1/hosts`' rows gives them.

A Run carries its **placement time**: for each placement, from when the Run
needed a host (it was created, or its previous placement ended, or it was
resumed) until that placement's workload started, summed over its
placements (`placementSeconds` = `placementWaitSeconds`, waiting for a host,
+ `placementStartSeconds`, starting on it). A placement's start ends when
its workload starts, else when luxd saw it running (a runner that does not
report the workload's start), else when it ended. While a Run waits or
starts it counts up (`placing`).

What happened to a host, and to its pool, is also an event log of its own
(`lux hosts events <host>`, `lux pools events <pool>`; see the
[CLI](cli.md#hosts-and-pools)): each event is written in the transaction
of the change it records. Like Run events they are kept as long as their
host or pool.

## Capacity planning

On each provisioner pass an `ec2` pool simulates placing its waiting Runs
(state `provisioning`, oldest first) to decide how many hosts to launch.
The simulation reserves capacity only for sizing; the scheduler places
Runs independently.

**Where new-host capacity comes from.** Only hosts luxd launched for the
same pool and the same tenant, that have registered, and whose launch
template is exactly the pool's current one count as observations, and of
those only the latest 8 by registration time, terminated ones included.
The expected capacity of a new host is, per resource (`cpus`, `memory`,
`disk`, `runs`), the smallest value those 8 reported, and its labels
are those every one of them shares with the same value. A reported `0`
means that resource is unlimited on that host; the expectation is
unlimited only when every observation reported `0`, otherwise the
smallest non-zero value wins. With no observation (a new pool, or a
changed template) the capacity is unknown, which is never taken as
unlimited: luxd launches one host to learn it, and none while a host of
the current template is already starting.

**Probe hosts.** The pool's template names an EC2 launch template, and
the instance type behind its `$Default` version can change without the
pool's template changing. The expectation then still describes the old
instance type until 8 newer hosts register. When a Run fits no expected
new host (a resource or a label), no host of the current template is
starting, and none has registered since the Run entered `provisioning`,
the pool launches one *probe* host (`pool.scale_up` with `probe: true`),
as it does for unknown capacity. Once the probe registers, the Runs that
were waiting are older than it, so it is at most one probe per group of
Runs that began waiting together; if the probe is no larger, those Runs
stay unmet and `pool.scale_blocked` says so.

**Planning order.** Each Run is tried against:

1. ready hosts the scheduler would consider, by id;
2. hosts already starting from the current template (not draining, within
   `LUX_LAUNCH_TIMEOUT`), sized by the expected capacity;
3. new hosts of the expected capacity, added one at a time as needed.

A Run whose prerequisites are unmet (its secrets are not in this luxd's
memory; its snapshot is missing, unavailable, not yet uploaded, or
references blobs it cannot read), or that waits for a chosen host, is
*blocked* and never causes a launch. A Run that fits nowhere, including a
new host, is *unmet*. The pool launches the new hosts of step 3, plus
warm hosts not already covered by unreserved idle or starting hosts,
at least enough for `--min` and never beyond `--max`. Idle ready hosts
the simulation reserved are not drained by scale-down.

**`pool.scale_up`** keeps its earlier fields (`hosts`, `reason`,
`waiting`, `warm`, `min`, `max`, `total`, `idle`, `provisioning`) and
adds the plan; rows written before planning have none of these:

| Field | Meaning |
| --- | --- |
| `ready` | Runs the simulation fitted on ready hosts. |
| `starting` | Runs fitted on hosts already starting. |
| `planned` | Runs fitted on new hosts (the launches' reason). |
| `unmet` | Capacity-eligible Runs no ready, starting or new host fits. |
| `blocked` | Runs excluded before simulation (prerequisites, chosen host). |
| `expected` | New-host `capacity` (`cpus`, `memory` and `disk` in bytes, `runs`; `0` unlimited) and how many `observations` it is from; `null` when unknown. |
| `unknown` | Why `expected` is `null`. |
| `deficits` | Per Run: prerequisite (`stage` `prerequisite`) or new-host (`new_host`) blockers. |
| `exhausted` | Per actual host (`host`, `stage` `ready` or `starting`): the first Run it could not fit and why. |
| `ineligible` | Ready hosts the scheduler skips: `draining`, `no heartbeat`, `heartbeat stale`. |
| `omitted` | Entries left out of `deficits` and `exhausted`, each capped at 8; `ineligible` is capped at 8 too. |
| `probe` | `true` when the one host launched is a probe (above). |

**`pool.scale_blocked`** is written on a pass that launches nothing while
hosts are wanted or Runs stay unmet. `cause` says why: `max` (`--max`
stops the hosts the plan, warm or `--min` wanted), `quota` (the tenant's
host quota is reached), `no_fit` (unmet Runs that no new host fits) or
`launch_backoff` (the pool's launches failed and it waits before the next
attempt; see [EC2 pools](operations.md#ec2-pools)). It
is not written while unmet Runs wait for a probe or bootstrap host of the
current template that is still starting: the pass is waiting, not blocked.
It carries `waiting`, `total`, `max`, the same plan fields as
`pool.scale_up` (`ready` through `omitted`) and, for `max` and `quota`,
`wanted`: how many hosts the pool asked for. For `launch_backoff` it also
carries `failures` (consecutive failed launches), `retryInSeconds` (until
the next attempt), `error` (the provider's last error, request IDs stripped
and limited to 200 runes) and `detail`, the line `lux pools events` prints, e.g.
`launch backing off after 5 failures; next attempt in 2m0s: <error>`.

It records a state, not each pass. For `max` and `quota`, only `cause` and
`max` distinguish states; changes to queue size, fit or expected capacity
do not write another row. For `no_fit`, identity also includes `unmet`,
`blocked`, `planned`, `expected`, `unknown`, and the deficits' Runs and
blockers. A scale-up ends the state. Evidence values are those of the pass
that wrote the row, not live usage. A state is recorded again whenever its
last record falls outside the latest 32 pool events; more than 32 events
per pass can make it repeat each pass. Clearing demand without a scale-up
does not reset this bounded event lookup, and a folded scale-up retains
its original position in the stream.

`launch_backoff` instead counts each waiting pass, folding best-effort
into the latest backoff row with updated `failures`, `retryInSeconds`,
`error` and `detail`. Folding searches only the pool's latest 8 events
and permits intervening retry-loop events. Differing launch errors can
push the row outside that window; other intervening pool events can also
prevent folding. Either starts a new `pool.scale_blocked` row.

A blocker is either a resource, with `resource` (`cpus`, `memory`, `disk`
or `runs`), `requested`, `used`, `capacity` and `available`
(`capacity - used`) in that resource's unit (CPUs, bytes, placements), or
a constraint `reason` (another tenant's host, a removed pool, no nested
containers; a label mismatch is `required labels do not match`, without
the label values).

**`host.capacity_decision`** is the planner's verdict on one actual host,
written only when it differs from that host's previous one: `pool`;
`stage` (`ready` or `starting`; for `idle`, the host's state then:
`ready`, `starting`, `draining` or `lost`); `decision`
`reserved` (it holds simulated Runs and every Run tried on it fit),
`exhausted` (it holds some, and at least one other Run did not fit),
`blocked` (it holds none), `idle` (no waiting Run considered it this
pass, after an earlier decision that was not `idle`: the provisioner keeps
the hosts it decided on in memory, and reads a previous provisioner's
decisions once per pool when it takes over) or `ineligible` (with
`reason`, as above); and `blockers` for `exhausted` and `blocked`: those of
the first Run that did not fit, in queue order. A pass records at most 32
hosts per pool, in host id order starting after the last host the previous
pass recorded and wrapping around, so on a larger pool each host's
decision lands within a few passes (after a luxd restart the rotation
starts again from the first id).

`pool.placement` and `host.placement_assigned` carry the Run's requested
`resources` (`cpus`, `memory` and `disk` in bytes, `pids`).

`lux pools events`, `lux hosts events` and the console render all of these
as one line each, with memory and disk in binary units.

## Events

Every lifecycle change is also an event on its Run (`lux events <run>`).
This includes state changes, inputs and their delivery acknowledgements,
snapshots, image pulls, and volume restores, each with a timestamp and
epoch. Events are append-only: the application's database role cannot
update or delete them. `lux events --all` follows every Run's events at
once (`GET /v1/events`, SSE).

Followers are woken, not polling: each insert into `run_events` notifies
the `lux_events` channel, and every luxd holds one connection listening
to it. The feed and output streams then re-read under their own tenant's
scope (a notification carries nothing), so an event reaches a browser or
`lux logs -f` within milliseconds, whichever luxd wrote it.

## History

The columns above are lifecycle times, peaks and totals. Use over time is
kept as samples, in these tables, at three resolutions (`res`: 0 raw, 60,
3600 seconds; reads can also fold the hours into days, below):

| Table | Written | What |
| --- | --- | --- |
| `host_samples` | each heartbeat | the host's CPU seconds (counter), memory and disk in use; `disk_free`, what unprivileged writers can still use on the filesystem of the runner's data directory (a level); for a runner scaling disk (`disk-scale`), `fs_capacity` and `disk_headroom`, that filesystem's capacity and the bytes kept from Runs, as read at its start (a rollup's maximum; NULL otherwise); its live placements and the CPU and memory they asked for; the runner process's own use (below) |
| `placement_samples` | each heartbeat, per live placement | CPU seconds (counter), memory and pids now, disk, network counters; `peak_cpu_cores`, the CPU rate over the interval the reading ends (a peak); `cpu_stall`, `mem_stall`, `mem_full_stall`, `io_stall`, `io_full_stall`, the PSI totals in seconds (counters, NULL without PSI) |
| `system_samples` | every `LUX_SAMPLE_EVERY` | for the system (tenant `''`) and each tenant with anything live or with bytes in S3: Runs by state, busy, idle, queued, started and finished since the last sample, time to start p50/p95, hosts by state, capacity, allocated, and stored bytes by kind (below) |
| `control_samples`, `control_disk_samples` | with the whole system's sample, at its instant | the control host, the machine luxd runs on: CPU seconds (counter) and cores, memory used and total; its Postgres database's size and connections (read with SQL, so a remote database works too); for each of `LUX_HISTORY_DISK_PATHS` its filesystem's used, free (writable without root) and total bytes; the luxd process's own use (below); `luxd_fds`, the file descriptors luxd holds open (Linux, from `/proc/self/fd`; NULL elsewhere), and `runner_sockets`, the runner WebSockets connected to it (both levels: a rollup's mean). Served as `openFds` and `runnerSockets` on luxd's samples: fds growing while runners do not is a socket leak |

lux's own processes, luxd on its control samples and each host's runner on
its host samples, are recorded as `proc_started` (when the process
started), `proc_cpu_seconds` (user and system seconds since then),
`proc_rss`, `proc_peak_rss` (the highest RSS since the previous stored
sample: the kernel's high-water mark, reset at each reading with the peak
kept until a sample is stored, so a spike between samples still shows, and
one in a sample that was lost carries to the next; absent where the process
cannot reset it, e.g. a non-dumpable one, rather than a lifetime peak), `proc_heap` (Go heap objects, live or not yet swept) and
`goroutines`. The runner's are the runner process only, not the podman
and conmon processes it starts; a runner that predates them sends none.
A restart starts the CPU counter again, so a CPU rate is only taken between
two samples of the same start, and a minute or hour bucket keeps its last
reading's counter and start (not the maximum, which may be the previous
process's); RSS, heap and goroutines are averaged, the peak is the
bucket's maximum. The API has the runner's as `runner` on a host's
samples, with the CPU as cores, and the filesystem's as `diskFreeBytes`,
`fsCapacityBytes` and `diskHeadroomBytes`.

A Run's disk is three figures, kept apart: what it asked for
(`sizing.requested`), the nominal reservation the scheduler and costs use
(`spec.resources.disk`, a placement's `resources.disk`), and on a host
scaling disk the effective limit it was held to (`disk.exceeded`'s
`limitBytes`, with `nominalLimitBytes` and `limitFactor` beside it).

A host's disk pressure ([operations](operations.md#disk-pressure)) is
recorded as host events, not samples: `host.disk_pressure` when its runner
reports it (with `freeBytes`, `lowFreeBytes`, `recoverFreeBytes` and
`noRelief`, and again when `noRelief` changes) and
`host.disk_pressure_ended` when a heartbeat with usage no longer carries
it (one without usage changes nothing). The free
bytes over time are the host samples' `disk_free`. A Run the guard stopped
has a `disk.pressure_stop` event and its placement's stop reason
`disk-pressure`.

A process killed by the OOM killer at the Run's memory limit while its
container runs on is a `memory.oom_kill` event on the Run, with the
placement's epoch: `count` (kills in this placement so far) and
`limitBytes` (the Run's limit, when known). It stops nothing. It is
counted on the killed process's cgroup, so a host-wide OOM kill of the
agent is reported too and a kill inside a nested container is not.
Delivery is at least once: a runner that crashes after luxd recorded a
count, before it saved the ack, sends the same (epoch, `count`) once
more, so dedup on that pair ([out of memory](podman.md#out-of-memory)).
It may arrive after the Run's exit status.

Stored bytes are what lux keeps in S3 for the tenant (every tenant for
`''`) at the sample's instant: the sum of `blobs.size` over blobs whose
`location` is `s3`, by `kind`. A blob still only on its host is not
counted yet, and one retention deleted no longer is. `size` is the
compressed (zstd) size, what S3 holds and bills, not the size of the files
inside. A tenant whose Runs have all ended is still sampled while it has
bytes in S3.

| Column | API (`/v1/history`) | Blob kind | Console |
| --- | --- | --- | --- |
| `stored_volume` | `storedVolume` | `volume`: state volume snapshots | Snapshots |
| `stored_output` | `storedOutput` | `output`: a placement's output | Output |
| `stored_artifact` | `storedArtifact` | `artifact` | Artifacts |
| `stored_context` | `storedContext` | `context`: image build contexts | not charted |

They are levels: a rollup bucket is their mean. The four add up to the
tenant's bytes in S3. The Overview's **Stored** chart (its Storage tab) stacks only the first
three: `stored_context` remains sampled but is always 0 because lux has no
build context writer yet ([RunSpec](runspec.md)).
Migration 052 filled them into the samples written before they existed,
from each blob's `uploaded_at` and `deleted_at` (in S3 from its upload
until its deletion), so the chart reaches back as far as the samples kept.

Control samples are keyed by the luxd process that took them (`instance`:
a `luxd_...` id new at each start, so no two processes share one, on one
machine or several), with its machine's `hostname` beside it (rows from
before process ids have the hostname as both). `/v1/history` serves them
as `control`, by what each figure is of: `machines`, a series per
hostname (its CPU rate spans luxd restarts; a counter that drops, a
reboot, gives no rate for that point); `postgres`, one series; and
`luxd`, a series per luxd process, so a restart is a new series.

Every minute, luxd rolls complete buckets up into the next resolution
(levels averaged, counters and peaks their maximum, starts and finishes
summed, states the bucket's last) and deletes what is older than that
resolution's retention (`LUX_HISTORY_RAW`, `_MINUTES`, `_HOURS`). The API
(`/v1/history`, `/v1/hosts/{id}/history`, `/v1/runs/{id}/history`) serves
counters as rates. A Run's history carries `peakCpuCores` as stored (a
rollup bucket's highest rate) and the stall counters as `cpuStallRate`,
`memoryStallRate`, `memoryFullStallRate`, `ioStallRate` and
`ioFullStallRate`: seconds stalled per second. `/v1/history` carries the control host (`control`)
only for an operator key reading the whole system: never for
a tenant key, nor for an operator's `?tenant=`. See
[Operators](operators.md#history).

A read can also ask for `res=86400`, UTC days. Days are not stored: the
read folds each day's hourly samples with the same rule per column as the
stored rollups (a level's mean of the hours' means, a counter's maximum,
a p95 the maximum and a p50 the mean of the hours' values, flows summed,
states the day's last hour). So days reach back as far as hours are kept
(`LUX_HISTORY_HOURS`, 400 days by default). As with the stored
resolutions, a range gets the buckets that start in it; a day with no
hourly samples is a gap (no point), and today folds the hours rolled up
so far. A pool's metrics (`/v1/pools/{name}/metrics`) take `res=86400`
too. Without `res`, a read still gets the finest resolution kept for its
range, never days.

## Market data

For each `ec2` pool, luxd records what its candidate instance types cost
and how likely EC2 is to have spot capacity for them, per availability
zone. Nothing in lux reads it yet: it accumulates for a pool advisor, and
until then operators read it with SQL. Both tables are the system's only
(row-level security `system_only`, as `price_cache` and `host_rates`).

**Candidates** are, per region, every live `ec2` pool's template
`instanceType` and `fallbackInstanceTypes`, plus `[market] candidates`
(`LUX_MARKET_CANDIDATES`), which applies to every pool. **Zones** are those
of the pools' subnets (`ec2:DescribeSubnets`; a template without subnets:
the region's default subnets'). Without that permission, the zones the
pool's hosts were launched in are sampled instead, by name only.

`market_samples`, one row per (provider, region, zone, instance type)
per sample:

| Column | Source |
| --- | --- |
| `zone`, `zone_id` | The zone's name (`us-east-1a`, which differs between accounts) and id (`use1-az1`, which does not). |
| `spot_per_hour` | The latest Linux/UNIX spot price within the last 24 hours (`ec2:DescribeSpotPriceHistory`). |
| `on_demand_per_hour` | The Linux on-demand list price, through `price_cache` (`pricing:GetProducts`, refreshed per `LUX_COSTS_PRICES_REFRESH`). Per region: the same in every zone's row. |
| `currency` | Of both prices (`USD`). |
| `placement_score` | EC2's spot placement score, 1 to 10, for one instance of the type in that zone (`ec2:GetSpotPlacementScores` with that one type, `TargetCapacity` 1 in `units`, `SingleAvailabilityZone`, the pool's region). EC2 scores its top 10 zones; a zone it leaves out has none. |

Each figure is fetched on its own and is NULL on its own: a refused or
throttled call (a role without `ec2:GetSpotPlacementScores`, say) leaves
its column NULL and the other figures are stored. A pass logs one warning
naming what failed, whatever the count, and the types it tried are not
tried again until their next turn.

EC2 documents that a placement score asked for fewer than three instance
types is always low. lux asks per type, so each type gets its own figure:
its scores compare one type across zones and hours, not with what a fleet
of several types would get.

`instance_types`, one row per (provider, region, instance type): from
`ec2:DescribeInstanceTypes`, its `vcpus`, `memory_bytes`, `architectures`,
`nested_virtualization` (`nested-virtualization` among the processor's
supported features), `burstable`, `network_baseline_gbps` (the sum of its
network cards' baselines) and `network_performance` (EC2's wording), and
`fetched_at`. A row is fetched when its type first becomes a candidate and
again once it is a day old; a failed fetch keeps the old row.

**Cadence.** Every type is sampled once per `[market] every`
(`LUX_MARKET_EVERY`, default `1h`; `0s` turns the sampler off) by the luxd
holding the provisioner lease; the others' loops find they do not hold it
and do nothing. A pass checks the lease when it starts and again before it
writes each type's rows and the catalog's, and stops once it no longer
holds it. The lease can still move between that check and the write, so
around a handover two luxds may both sample a type in the same hour. It
costs per pass one `DescribeSubnets`
per pool, and per candidate type one `GetSpotPlacementScores`, one
`GetProducts` (cached for `LUX_COSTS_PRICES_REFRESH`) and one
`DescribeSpotPriceHistory` per zone.

**The placement score quota.** EC2 limits how many *new* request
configurations an account may score in 24 hours; a configuration it has
seen in the last 24 hours can be asked again. The limit is not published:
the AWS guidance for a score tracker gives about 10 configurations, and
past it EC2 answers `MaxConfigLimitExceeded` until the window passes. lux
sends one configuration per (region, instance type) and asks the same ones
every pass, so a pool with 5 candidate types in 3 zones uses 5
configurations a day (the zones come in one answer), however often it
samples: 120 requests a day at the hourly default, all of them repeats
after the first hour. The cadence does not change the count; the number of
distinct (region, type) pairs does. Keep them, over every pool and
`candidates`, under 10; beyond that the extra types' scores are NULL and
their prices are still stored.

**Retention.** Rows older than the hourly history's retention
(`LUX_HISTORY_HOURS`, 400 days by default) are deleted by the minute's
rollup pass. `instance_types` is replaced, never deleted.

Sizing: a row is about 240 B with its indexes, so a pool's market data
takes `types × zones × 24 × hour_days × 240 B` at the hourly default: 5
types in 3 zones for 400 days is 144,000 rows, about 35 MB.
