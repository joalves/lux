# A preempted Run lost 29 s after its snapshot was taken

Incident: `run_t4caoy7kcnsk4yfn`, epoch 1, host `host_bcl4ypmae7iu6xvr`
(spot, pool `default`, `m-2-arm64`).

| time | what |
| --- | --- |
| 13:33:22.831 | state `stopping`, reason `preempt` (spot interruption notice: about 2 min left) |
| 13:33:49 | `snapshot.local.started` `snap_eaa75ptafkwgys6l` (the workload took ~26 s to exit) |
| … | workspace volume: 3.06 GB raw, 970 MB compressed, 91 s; home volume: 63 MB raw |
| 13:35:22.217 | `snapshot` event (1,000,158,496 bytes, 2 volumes): luxd accepted the report |
| 13:35:22.226 | `snapshot.local.completed` (success) |
| 13:35:22.230 | `exited` (0, preempt), `stopped`, then `resuming` "auto-resume after preempt" |
| 13:35:22.318 | waiting for capacity: no host in the pool fits |
| 13:35:51.826 | `lost`: "its snapshot is no longer available" |

No event says the blobs ever reached S3; `lux snapshots` shows the snapshot
`unavailable`.

## The path

1. **Preempt.** The runner polls IMDS every 5 s (`internal/runner/spot.go:27`)
   and reports `host.evicting`; luxd drains the host with stop reason
   `preempt` (`internal/server/runner.go:999`, `hostEvicting`). The stop's
   grace is the workload's own, at most half the time left
   (`internal/runner/spot.go:77`, `evictionGrace`). Nothing budgets the
   snapshot export or the upload: the comment at `spot.go:20` ("leaving the
   rest to snapshot and upload") is the only allowance.
2. **Snapshot, local.** `placement.finish` → `reportSnapshot` → `snapshot`
   (`internal/runner/placement.go:765`, `:836`, `:1888`) exports each state
   volume through zstd (SpeedDefault, concurrency 1) into a file
   (`internal/runner/blobs.go:54`, `writeBlobStats`), sequentially, then
   reports `snapshot.done`. Only once luxd acks the report does the record
   become uploadable (`blobs.go:304`, `snapshotAcked`) and the uploader is
   kicked (`placement.go:867`). The upload cannot start earlier: luxd only
   learns the blob rows from the report (`internal/server/lifecycle.go:822`,
   `insertSnapshot` → `insertBlob`), and `/runner/v1/blobs/{id}/upload`
   answers 404 for a blob it does not know (`internal/server/blobs.go:47`).
3. **Exit.** `finish` reports `exited` right after the snapshot ack
   (`placement.go:804`), without waiting for the upload: uploads are
   background work (`blobs.go:169`, `uploader.loop`). luxd ends the
   placement and, for a move stop, immediately requeues the Run
   (`internal/server/lifecycle.go:571`, `requestResume`).
4. **Schedule.** `pickHost` (`internal/server/scheduler.go:444`) reads the
   snapshot's `available`, `uploaded` and `host_copy`. An un-uploaded
   snapshot on another host makes a fitting host wait ("waiting for snapshot
   upload", `scheduler.go:498`); here no host fitted, so the reason was
   capacity.
5. **Host gone.** The spot host stopped heartbeating. After `LUX_LEASE`
   (default 30 s) `reapHosts` marks it lost and calls `hostsGone`
   (`internal/server/reaper.go:282`); a provider reconcile that finds the
   instance gone does the same through `markTerminated` → `terminateTx`
   (`internal/server/provisioner.go:686`, `:1174`). `hostsGone`
   (`provisioner.go:1217`) sets `available = available AND uploaded`: a
   snapshot not yet uploaded becomes unavailable **for good**: nothing ever
   sets `available` back, not even the host's return (`runner.go:636`
   restores the host to `ready` only) or a later upload (`markUploaded`,
   `blobs.go:366`, sets `uploaded` only).
6. **Lost.** On the next pass `pickHost` returns "snapshot unavailable"
   (`scheduler.go:455`) and `noHost` ends the Run `lost` with
   `snapshotUnavailableReason` (`scheduler.go:563`).

29.6 s between the last report (13:35:22.2) and `lost` (13:35:51.8) is the
30 s lease, less a heartbeat interval: the reaper path, step 5.

## What the evidence supports

- **The bytes never reached S3.** No upload is recorded, and the time budget
  leaves none: the notice came at about 13:33:20 (the stop followed it
  within the 5 s poll), so the instance was due back at about 13:35:20; the
  report was accepted at 13:35:22.2, and the upload (970 MB) could only
  start after it. Stop (~26 s) + export (~92 s) used the whole two minutes.
  The uploader would retry a failed blob every 5 s (`blobs.go:169`) and
  never deletes a pending upload (`blobs.go:425`), so neither a give-up nor
  a deletion on the runner explains it: the host went away.
- **The Run was declared lost by the 30 s host-loss path**, not by the
  snapshot reaper (superseded/retention/transient reapers never touch a
  snapshot whose blobs are still on their host: `reaper.go:703`, `:805`,
  `:828`).

## What it cannot distinguish

- Whether the upload started at all, and how far it got: the runner logs
  `blob upload attempt` only on the (now gone) host, and no Run event
  records upload progress.
- Whether `reapHosts` (missed heartbeats) or the provider reconcile
  (instance gone) wrote the snapshot off first. The host's events settle it
  (`host.lost` with "missed heartbeats" before `host.terminated`), as does
  the pool's `pool.spot_interrupted` deadline.
- Why the export ran at ~33 MB/s raw: `stream_ms` vs `finalize_ms`/`sync_ms`
  on the `snapshot.volume.completed` event say whether it was the export, the
  compressor or the disk (PR #169 notes `stream_ms` is not compressor time).

## Two defects

1. **Time budget (root cause of the loss).** A spot interruption gives two
   minutes; the stop takes up to half, and the export plus upload of a
   large state volume do not fit in what is left. The export is sequential
   and only then is the upload allowed to start. No code change here makes a
   1 GB upload complete inside a window the export already used up; that
   needs faster or overlapping export and upload (streaming multipart parts
   as they are compressed, which needs a protocol change: the parts' SHA-256s
   are presigned up front today, `blobs.go:116`).
2. **A host merely unreachable writes its snapshots off for good (lost too
   eagerly).** `reapHosts` makes every un-uploaded snapshot on a host
   unavailable after one lease (30 s), and nothing restores it: a runner
   restart, a network blip or a slow upload past the lease turns a
   recoverable Run into `lost` even though the host comes back and the
   upload then completes (`uploaded` true, `available` still false). The
   only copy is invalidated before its loss is confirmed.

## Fix in this branch

- luxd no longer writes off a lost host's un-uploaded snapshots when it
  marks the host lost (`reapHosts`): only uploaded copies are forgotten
  there. The rest become unavailable when the host is terminated (as
  before: the provider says the instance is gone) or has been lost longer
  than `LUX_LOST_GRACE` (`reapLostCopies`, default 5 min, the grace after
  which a provisioned host's instance is terminated anyway). Meanwhile the
  Run waits ("waiting for snapshot upload"); a host that comes back
  uploads, and the Run resumes from that snapshot.
- An upload that lands after the write-off makes the snapshot available
  again (not a terminated Run's), so `lux resume` of the lost Run works.
- Events: the runner reports `snapshot.upload.started`,
  `snapshot.upload.failed` (once until it completes) and
  `snapshot.upload.completed`, best effort as PR #169's telemetry; luxd
  records `snapshot.uploaded` when a snapshot's last volume is in S3, and
  `snapshot.unavailable` (its host, whether it was uploaded) when a Run is
  lost for it.

What this does **not** change: a spot instance EC2 really takes back
before the upload starts still loses the only copy. In the incident the
provider reconcile (once a minute) would have found the instance gone and
terminated the host, so the Run would still have ended `lost`, a minute or
so later, now with events saying why. Defect 1 needs the export and upload
to fit in the notice: uploading each volume as soon as it is exported (luxd
must learn a blob before the snapshot report, a protocol change), streaming
multipart parts while compressing (parts' SHA-256s are presigned up front
today), or a faster export on eviction (which phase is slow is not known:
see `stream_ms`). Left as follow-up.
