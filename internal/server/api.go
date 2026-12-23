package server

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/marcioapm/lux/internal/hostboot"
	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
	"github.com/marcioapm/lux/internal/store"
)

func (s *Server) routes(api huma.API) {
	register(s, api, huma.Operation{
		OperationID: "health", Method: http.MethodGet, Path: "/health",
		Summary: "Check luxd is up",
	}, "", func(context.Context, *struct{}) (*statusOutput, error) {
		out := &statusOutput{}
		out.Body.Status = "ok"
		return out, nil
	})

	// Runs.
	register(s, api, huma.Operation{
		OperationID: "submitRun", Method: http.MethodPost, Path: "/v1/runs", Tags: []string{"runs"},
		Summary: "Submit a Run",
		Description: "Validates and normalizes the RunSpec (docs/runspec.md) and queues the Run. Secret values are held in memory until the Run is placed, never stored. " +
			"A Run with placement.preemptible false must name its pool (422 pool_required) and that pool must have preemptible false (422 pool_preemptible); validateOnly applies the same checks.",
		DefaultStatus: http.StatusCreated,
		Responses:     map[string]*huma.Response{"200": {Description: "An earlier submission with the same Idempotency-Key.", Content: jsonContent(schemaRef[Run](api))}},
		Errors:        []int{http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusTooManyRequests},
	}, "run", forTenant(s.submitRun))
	register(s, api, huma.Operation{
		OperationID: "listRuns", Method: http.MethodGet, Path: "/v1/runs", Tags: []string{"runs"},
		Summary: "List Runs", Description: "Newest first. Each Run carries `cost`: its totals per currency (final and estimate parts) and its cost status, as `GET /v1/runs/{id}/cost` has them.",
	}, "read", s.listRuns)
	register(s, api, huma.Operation{
		OperationID: "getRun", Method: http.MethodGet, Path: "/v1/runs/{id}", Tags: []string{"runs"},
		Summary: "Get a Run", Description: "With its placements and resource usage.",
		Errors: []int{http.StatusNotFound},
	}, "read", s.getRun)
	register(s, api, huma.Operation{
		OperationID: "patchRun", Method: http.MethodPatch, Path: "/v1/runs/{id}", Tags: []string{"runs"},
		Summary: "Change a Run",
		Description: "Renames it, in any state, terminated included: `name` and `spec.name` both become the new name, and a `renamed` event (`from`, `to`, `by`) is recorded. " +
			"Nothing else changes: not its workload, placement, epoch, snapshots or labels. The same name again changes nothing and records no event. " +
			"422 invalid_spec: no name, or one over 200 bytes, not UTF-8, or with a control character. Answers the Run as GET /v1/runs/{id} does.",
		Errors: []int{http.StatusNotFound, http.StatusUnprocessableEntity},
	}, "run", s.patchRun)
	register(s, api, huma.Operation{
		OperationID: "timeoutRun", Method: http.MethodPost, Path: "/v1/runs/{id}/timeout", Tags: []string{"runs"},
		Summary: "Change a Run's timeout",
		Description: "Gives a Run more (or less) running time while it runs, or before it is resumed: exactly one of `add` (added to its timeout), `set` (the new total) or `unlimited: true` (no timeout). " +
			"The timeout is the Run's running time summed over its placements (spec.timeout); the new one counts at once, for the placement running now too. " +
			"It must leave at least a minute past the time the Run has already run (runtimeSeconds): 422 timeout_too_short, whose message says both. " +
			"add on a Run without a timeout: 422 invalid_spec (use set). Concurrent adds each count. " +
			"Any state but terminated (409 run_terminated). Once the Run is being stopped for its timeout the stop cannot be called back: 409 timeout_stop_started; resume it with a timeout instead. " +
			"A `timeout.changed` event (`from`, `to`, `by`; \"\" for none) is recorded; the same timeout again changes nothing and records no event. Answers the Run as GET /v1/runs/{id} does.",
		Errors: []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity},
	}, "run", s.timeoutRun)
	register(s, api, huma.Operation{
		OperationID: "listEvents", Method: http.MethodGet, Path: "/v1/runs/{id}/events", Tags: []string{"runs"},
		Summary: "List a Run's lifecycle events",
		Errors:  []int{http.StatusNotFound},
	}, "read", s.listEvents)
	register(s, api, huma.Operation{
		OperationID: "streamOutput", Method: http.MethodGet, Path: "/v1/runs/{id}/output", Tags: []string{"runs"},
		Summary: "Stream a Run's output",
		Description: "The Run's output as server-sent events, from wherever it is: relayed from its host while it runs, from S3 once uploaded. " +
			"Events: `record` (one output record; its `cursor` resumes the stream with `since`), " +
			"`lux` (a lifecycle event, with `events=true`), `gap` (output that cannot be had, e.g. lost with its host), " +
			"`error` (the stream failed) and `end` (the last event: where to resume and the Run's state). " +
			"Without `follow` the stream ends after what is there now. " +
			"The output of the Run's servers (ch `server`) is left out unless `servers=true`, or `server=<name>` for one server's alone.",
		Responses: map[string]*huma.Response{"200": {Description: "OK", Content: map[string]*huma.MediaType{"text/event-stream": {Schema: sseEvents(
			sseEvent("record", "One output record.", schemaRef[OutputRecord](api)),
			sseEvent("lux", "A lifecycle event (events=true).", schemaRef[Event](api)),
			sseEvent("gap", "Output of a placement that cannot be had.", schemaRef[outputGap](api)),
			sseEvent("error", "The stream failed.", schemaRef[outputError](api)),
			sseEvent("end", "The last event.", schemaRef[outputEnd](api)),
		)}}}},
		Errors: []int{http.StatusBadRequest, http.StatusNotFound},
	}, "read", streamed(s, s.serveOutput))
	register(s, api, huma.Operation{
		OperationID: "stopRun", Method: http.MethodPost, Path: "/v1/runs/{id}/stop", Tags: []string{"runs"},
		Summary:       "Stop a Run",
		Description:   "Gracefully: its state volumes are snapshotted and it can be resumed. Idempotent.",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound},
	}, "run", s.stopRun)
	register(s, api, huma.Operation{
		OperationID: "resumeRun", Method: http.MethodPost, Path: "/v1/runs/{id}/resume", Tags: []string{"runs"},
		Summary: "Resume a stopped, lost, failed or succeeded Run",
		Description: "From its latest snapshot (or fromSnapshot), on any host, through the adapter's resume path with its session: a succeeded Run like a stopped one. " +
			"Its secrets must be supplied again. Idempotent while resuming. A terminated Run is not resumable (409 not_resumable). " +
			"A Run left stopped, lost, failed or succeeded longer than its tenant's expireAfterDays has been terminated. " +
			"A Run whose spec has resumePolicy never (or transient, except after a move, which places it again) ends terminated whenever it would rest resumable, and a requested resume of one is refused: 409 not_resumable, whatever its state " +
			"(an assignment no runner started may still be placed again).\n\n" +
			"git.repositories adds repositories: the runner clones them into the restored workspace before the Run starts, each reported as a git.clone event " +
			"with the request id (Lux-Request-Id). One whose clone fails is dropped from the spec and the Run goes on without it; " +
			"its credential leaves the Run's secrets with it when nothing else uses it (another repository, registry auth, a header), so later resumes no longer need its value. " +
			"Adding needs a Run resume accepts (not one already resuming: 409). " +
			"A Run whose only snapshot report was refused has nothing to restore: 409 no_snapshot, unless fromSnapshot names one, or unless its resumePolicy is restart and it has no session, which restores nothing.\n\n" +
			"resources changes what the Run gets from now on, written into its spec: cpus and memory, larger or smaller; disk larger, or smaller " +
			"only down to the snapshot's measured use plus headroom (otherwise kept, and resize.disk in the answer says why). " +
			"A Run already resuming refuses other sizes (409).\n\n" +
			"timeout sets the Run's timeout (its total running time) from this resume on, as POST /v1/runs/{id}/timeout does: a Run failed on its timeout needs a longer one to run again.\n\n" +
			"placement.poolId moves the Run to another pool, checked first (422 unknown_pool, platform_mismatch, pool_unfit, and pool_preemptible for a Run with placement.preemptible false into a preemptible pool; nothing changes). " +
			"validateOnly runs every check and changes nothing: 200 with valid: true, or the error the resume would meet.",
		DefaultStatus: http.StatusAccepted,
		Responses:     map[string]*huma.Response{"200": {Description: "validateOnly: the resume would be accepted.", Content: jsonContent(schemaRef[ResumeAnswer](api))}},
		Errors:        []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity, http.StatusTooManyRequests},
	}, "run", s.resumeRun)
	register(s, api, huma.Operation{
		OperationID: "terminateRun", Method: http.MethodPost, Path: "/v1/runs/{id}/terminate", Tags: []string{"runs"},
		Summary:       "Terminate a Run",
		Description:   "It ends as terminated, for good: it cannot be resumed, and its snapshots and output go after its tenant's retention. Idempotent.",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound},
	}, "run", s.terminateRun)
	register(s, api, huma.Operation{
		OperationID: "cancelRun", Method: http.MethodPost, Path: "/v1/runs/{id}/cancel", Tags: []string{"runs"},
		Summary:       "Terminate a Run (deprecated alias)",
		Description:   "The old name of POST /v1/runs/{id}/terminate, which it is in every way: the Run ends as terminated.",
		Deprecated:    true,
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound},
	}, "run", s.terminateRun)
	register(s, api, huma.Operation{
		OperationID: "migrateRun", Method: http.MethodPost, Path: "/v1/runs/{id}/migrate", Tags: []string{"runs", "operators"},
		Summary: "Move a running Run to another host",
		Description: "It is stopped (its state snapshotted), then resumed at once on `to`, or on any host but the one it was on. " +
			"An agent resumes its session; `input`, if given, is delivered once it runs again. " +
			"A Run whose spec has resumePolicy restart starts again from scratch there; one with manual or never is refused (409 not_movable).",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound, http.StatusConflict},
	}, "operator", s.migrateRun)
	register(s, api, huma.Operation{
		OperationID: "runHistory", Method: http.MethodGet, Path: "/v1/runs/{id}/history", Tags: []string{"runs", "history"},
		Summary: "A Run's resource use over time", Description: "Across its placements: each sample carries its epoch.",
		Errors: []int{http.StatusNotFound},
	}, "read", s.runHistory)
	register(s, api, huma.Operation{
		OperationID: "runCost", Method: http.MethodGet, Path: "/v1/runs/{id}/cost", Tags: []string{"runs"},
		Summary: "What a Run cost",
		Description: "Its cost lines (one per source and item), with totals per currency and per family and currency. " +
			"Amounts in different currencies are never added together. Each total splits into the part from final lines " +
			"and the part from estimates, which may still change. Amounts are list prices (basis: list).",
		Errors: []int{http.StatusNotFound},
	}, "read", s.runCost)
	register(s, api, huma.Operation{
		OperationID: "costSummary", Method: http.MethodGet, Path: "/v1/costs", Tags: []string{"costs"},
		Summary: "Summarize costs by currency, time and up to two groups",
		Errors:  []int{http.StatusBadRequest},
	}, "read", s.costSummary)
	register(s, api, huma.Operation{
		OperationID: "costLabels", Method: http.MethodGet, Path: "/v1/costs/labels", Tags: []string{"costs"},
		Summary:     "The label keys on Runs with cost in a range",
		Description: "Each key with how many Runs with cost in the range carry it, after the label and nolabel filters. A key's values and their cost: GET /v1/costs?group=label:<key>.",
		Errors:      []int{http.StatusBadRequest},
	}, "read", s.costLabels)
	register(s, api, huma.Operation{
		OperationID: "pushRun", Method: http.MethodPost, Path: "/v1/runs/{id}/push", Tags: []string{"runs"},
		Summary: "Push a running Run's repositories",
		Description: "To the spec's git.push branch, with the runner's credentials. The outcome arrives as a git.push event carrying the request id: " +
			"per repository {repo, branch, commit?, status, operation?, error?}, status pushed, up-to-date, rejected (the lease failed: the branch moved), " +
			"refused (a merge, rebase, am, cherry-pick, revert or sequencer is in progress in the checkout, named by operation: nothing was pushed), failed (with error, e.g. the checkout changed while it was being pushed) or skipped (push: false).\n\n" +
			"expect: per repository, the commit the push branch must be at for the push to go ahead (a compare-and-swap). " +
			"Without it, the lease is what this Run last pushed, or, the first time, that the branch does not exist.\n\n" +
			"credentials: per repository name, a git credential (e.g. a short-lived installation token) used in place of the repository's credential secret, " +
			"for this push and every later fetch and push of that repository by the running placement (the runner keeps the latest in memory). " +
			"luxd never stores it: it holds it in memory until the runner has the push, so the request must reach the luxd holding the runner's connection " +
			"(a single luxd, or sticky routing, as interactive streams need): any other luxd answers 503 `host_unreachable` and queues nothing. " +
			"A queued push whose credentials luxd no longer holds (it restarted, or the runner reconnected to another luxd first) ends failed. " +
			"422 `invalid_request` for a name that is not one of the Run's repositories, a repository without a credential, or an empty value. " +
			"409 `git_credentials_unsupported` when the Run's host runs a lux-runner that does not take them.",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity, http.StatusServiceUnavailable},
	}, "run", s.pushRun)
	register(s, api, huma.Operation{
		OperationID: "syncRun", Method: http.MethodPost, Path: "/v1/runs/{id}/sync", Tags: []string{"runs"},
		Summary: "Move a running Run's checkouts to new commits",
		Description: "The runner fetches each ref through the host's mirror, and the checkout moves as on a resume's sync (see resume), as its mode allows: " +
			"each repository is a git.sync event, then sync.done (changed: whether a checkout moved). " +
			"In modes fast-forward and fetch, a git.sync event's operation names a git operation in progress in the checkout: merge, rebase, am (a git am session), cherry-pick, revert or sequencer (a sequence of picks or reverts between steps); such a checkout never moves. " +
			"Servers with afterSync run it and restart once a checkout moved; the others keep running.\n\n" +
			"409 `sync_modes_unsupported` when a mode other than move is asked for and the Run's host runs a lux-runner without sync modes.\n\n" +
			"credentials: as on a push: per repository name, a git credential to fetch with in place of the repository's credential secret, kept by the runner for later fetches and pushes; never stored by luxd. " +
			"luxd holds it in memory until the runner has the sync, so the request must reach the luxd holding the runner's connection " +
			"(a single luxd, or sticky routing, as interactive streams need): any other luxd answers 503 `host_unreachable` and queues nothing. " +
			"A queued sync whose credentials luxd no longer holds (it restarted, or the runner reconnected to another luxd first) ends failed (git.sync and sync.done). " +
			"422 `invalid_request` for a name that is not one of the Run's repositories, a repository without a credential, or an empty value; " +
			"409 `git_credentials_unsupported` when the Run's host runs a lux-runner that does not take them.",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity, http.StatusServiceUnavailable},
	}, "run", s.syncRun)
	register(s, api, huma.Operation{OperationID: "checkpointRun", Method: http.MethodPost, Path: "/v1/runs/{id}/checkpoint", Tags: []string{"runs"}, Summary: "Checkpoint a running Run's committed git refs", Errors: []int{404, 409, 503}}, "run", s.checkpointRun)
	register(s, api, huma.Operation{OperationID: "listCheckpoints", Method: http.MethodGet, Path: "/v1/runs/{id}/checkpoints", Tags: []string{"runs"}, Summary: "List the latest git checkpoints", Errors: []int{404}}, "read", s.listCheckpoints)
	register(s, api, huma.Operation{
		OperationID: "runDiff", Method: http.MethodGet, Path: "/v1/runs/{id}/diff", Tags: []string{"runs"},
		Summary: "What a running Run changed in its repositories",
		Description: "Per repository, from its base to its working tree: committed, staged, unstaged and untracked (not ignored) changes, " +
			"computed now in the Run's container. `base=clone` (default) diffs from the commit the repository was cloned at, or last synced to (`lux sync`, a resume's sync), `base=head` from its HEAD. " +
			"Untracked files are cut at 32 KiB each, or 8 KiB each if the whole diff would pass 1 MiB, and binary ones are named only: " +
			"such a patch is `truncated` and does not apply as it is. A diff over 16 MiB is refused (502 `diff_failed`).\n\n" +
			"Only while the Run is running: otherwise 409 `run_not_running`. 404 `no_diff` when the Run has no repositories. " +
			"One diff per Run at a time (409 `diff_busy`). 503 `diff_unsupported` when the Run's runner predates diffs.",
		Errors: []int{http.StatusNotFound, http.StatusConflict, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout},
	}, "read", s.runDiff)
	register(s, api, huma.Operation{
		OperationID: "listSnapshots", Method: http.MethodGet, Path: "/v1/runs/{id}/snapshots", Tags: []string{"runs"},
		Summary: "List a Run's snapshots",
		Description: "Every snapshot it took. A Run that can resume keeps only its current one (the one a resume starts from) once that is uploaded; " +
			"a terminated Run keeps them for its tenant's retention. A deleted one stays listed, available false.",
		Errors: []int{http.StatusNotFound},
	}, "read", s.listSnapshots)
	register(s, api, huma.Operation{
		OperationID: "downloadSnapshotVolume", Method: http.MethodGet, Path: "/v1/runs/{id}/snapshots/{snap}/volumes/{name}", Tags: []string{"runs"},
		Summary: "Download a volume of a Run's snapshot",
		Description: "A 302 to a presigned S3 URL of the volume as stored: a zstd-compressed tar of the volume's files, valid 15 minutes and fetched without an Authorization header. " +
			"With redirect=false, the URL as JSON instead, with the size and sha256 of those compressed bytes (`lux snapshots download` checks both). " +
			"Works in any state of the Run while the snapshot is available, terminated included; each URL handed out is a snapshot.downloaded event. " +
			"404 for a snapshot not of this Run or a volume not in its manifest; 410 snapshot_unavailable once retention deleted it; " +
			"409 not_uploaded (with Retry-After) while the volume is still on its host. " +
			"Every role of the tenant may download one, viewers included (a viewer reads everything of the tenant's); a volume holds whatever the workload wrote, credentials included.",
		Responses: map[string]*huma.Response{
			"200": {Description: "With redirect=false: the URL.", Content: jsonContent(schemaRef[SnapshotVolumeURL](api))},
			"302": {Description: "To the presigned URL.", Headers: map[string]*huma.Header{
				"Location": {Description: "The presigned URL.", Schema: &huma.Schema{Type: huma.TypeString}},
			}},
		},
		Errors: []int{http.StatusNotFound, http.StatusConflict, http.StatusGone},
	}, "read", streamed(s, s.downloadSnapshotVolume))
	register(s, api, huma.Operation{
		OperationID: "listArtifacts", Method: http.MethodGet, Path: "/v1/runs/{id}/artifacts", Tags: []string{"runs"},
		Summary: "List a Run's artifacts",
		Description: "Each path's latest version, or with versions=all every version. A Run publishes a file (lux-shim publish) as it runs; " +
			"artifacts.paths are collected at each exit. Ordered by path, then version.",
		Errors: []int{http.StatusNotFound},
	}, "read", s.listArtifacts)
	register(s, api, huma.Operation{
		OperationID: "deleteArtifacts", Method: http.MethodDelete, Path: "/v1/runs/{id}/artifacts", Tags: []string{"runs"},
		Summary: "Delete a Run's artifacts",
		Description: "Every artifact of a terminated Run, from storage; retention never deletes artifacts. Their listing stays, " +
			"available false, and a download answers 410 gone. Works however long ago the Run ended. Idempotent: deleted is 0 once none are left. " +
			"409 not_terminal on any other Run (a stopped, lost, failed or succeeded one can still be resumed).",
		Errors: []int{http.StatusNotFound, http.StatusConflict},
	}, "run", s.deleteArtifacts)
	register(s, api, huma.Operation{
		OperationID: "downloadArtifact", Method: http.MethodGet, Path: "/v1/artifacts/{aid}", Tags: []string{"runs"},
		Summary: "Download an artifact",
		Description: "The file the Run wrote, streamed through luxd. Content-Length and X-Lux-SHA256 let a client tell a whole download " +
			"from one cut short (the response is aborted, never ended cleanly, on a failure mid-way). " +
			"409 not_uploaded (with Retry-After) while it is still on its host; 410 gone once deleted (DELETE /v1/runs/{id}/artifacts).",
		Responses: map[string]*huma.Response{"200": {
			Description: "The file.",
			Content:     map[string]*huma.MediaType{"application/octet-stream": {Schema: &huma.Schema{Type: huma.TypeString, Format: "binary"}}},
			Headers: map[string]*huma.Header{
				"Content-Length":      {Description: "The file's size.", Schema: &huma.Schema{Type: huma.TypeInteger}},
				"X-Lux-SHA256":        {Description: "The file's SHA-256, hex.", Schema: &huma.Schema{Type: huma.TypeString}},
				"Content-Disposition": {Description: "attachment, with the file's name.", Schema: &huma.Schema{Type: huma.TypeString}},
			},
		}},
		Errors: []int{http.StatusNotFound, http.StatusConflict, http.StatusGone},
	}, "read", streamed(s, s.downloadArtifact))

	// Interactive.
	register(s, api, huma.Operation{
		OperationID: "postInput", Method: http.MethodPost, Path: "/v1/runs/{id}/input", Tags: []string{"interactive"},
		Summary:       "Steer a running Run",
		Description:   "Agents get text as a message, read at their next model step where the adapter can (the Run's steer says), else when the current turn ends; generic workloads get it on stdin. Its first answer is one lux.input record (phase accepted, or failed) and an input.delivered or input.failed event; after acceptance, lux.input.consumed (where the adapter has a receipt) or lux.input.failed records, and input.consumed or input.failed events. A stopped Run takes its input through resume instead. Images (attachments) are one message with the text, images first; records and events carry their name, contentType, size and sha256, never their bytes. 400 invalid_attachment: a bad image (by index); 400 attachments_unsupported: a generic Run.",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusBadRequest, http.StatusNotFound, http.StatusConflict},
	}, "run", s.postInput)
	register(s, api, s.streamOp(api, "execRun", "/v1/runs/{id}/exec", "exec", "Run a command in a running Run",
		"The client's first message is a StreamOpen: `{\"command\": [...], \"tty\": true, \"rows\": 24, \"cols\": 80}`. "),
		"run", streamed(s, s.runStream("exec")))
	register(s, api, s.streamOp(api, "attachRun", "/v1/runs/{id}/attach", "attach", "Attach to a running Run's terminal",
		"Needs a generic workload with workload.tty. Without `?restore=true` the output is what the terminal writes from now on; with it, it starts with a snapshot of the terminal's screen (see restore). "),
		"run", streamed(s, s.attachStream()))
	register(s, api, s.streamOp(api, "portForward", "/v1/runs/{id}/ports/{name}", "tunnel", "Reach one of a running Run's ports",
		"A TCP connection to a port the spec declares in network.ports, or to one of the Run's servers (by its name), carried as StreamData. "),
		"run", streamed(s, s.streamHandler("tunnel")))
	register(s, api, huma.Operation{
		OperationID: "mintTicket", Method: http.MethodPost, Path: "/v1/runs/{id}/tickets", Tags: []string{"interactive"},
		Summary: "Mint a stream ticket",
		Description: "A single-use credential, good for 60 seconds, for what a browser cannot send an Authorization header with. " +
			"kind exec: `?ticket=` on this Run's exec, attach and ports streams, which then act as the caller. " +
			"kind preview: the sign-in of this Run's preview URLs (`https://<host>/.lux/auth?ticket=...&to=/path`). " +
			"An exec ticket needs the `run` scope; a preview one, `read`.",
		DefaultStatus: http.StatusCreated,
		Errors:        []int{http.StatusNotFound, http.StatusUnprocessableEntity},
	}, "read", s.mintTicket)

	// Servers.
	s.serverRoutes(api)
	register(s, api, huma.Operation{
		OperationID: "listServers", Method: http.MethodGet, Path: "/v1/runs/{id}/servers", Tags: []string{"servers"},
		Summary: "List a Run's servers", Errors: []int{http.StatusNotFound},
	}, "read", s.listServers)
	register(s, api, huma.Operation{
		OperationID: "addServer", Method: http.MethodPost, Path: "/v1/runs/{id}/servers", Tags: []string{"servers"},
		Summary: "Add a server to a Run",
		Description: "A named port of the Run, with an optional command lux runs in its container. " +
			"It starts now if start (default: when it has a command), which needs the Run running. Any state but finished may add one. " +
			"One without a command is watched: ready whenever its port accepts connections while the Run runs.",
		DefaultStatus: http.StatusCreated,
		Errors:        []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity},
	}, "run", s.addServer)
	register(s, api, huma.Operation{
		OperationID: "putServer", Method: http.MethodPut, Path: "/v1/runs/{id}/servers/{name}", Tags: []string{"servers"},
		Summary: "Change a server", Description: "Its port, command, workdir, env, afterSync and inject: what the body leaves out is cleared. A running one keeps what it was started with until it is started again.",
		Errors: []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity},
	}, "run", s.putServer)
	for _, a := range []struct{ action, summary, doc string }{
		{"start", "Start a server", "Runs its command. Idempotent while it runs. 409 not_running unless the Run is running; 409 no_command for a server without one (its port is watched whenever the Run runs)."},
		{"stop", "Stop a server", "Stops its command; a server without one is no longer watched, until the Run's next placement. Idempotent."},
		{"restart", "Restart a server", "Stops its command and runs it again, as it is defined now. 409 not_running unless the Run is running; 409 no_command without a command."},
	} {
		register(s, api, huma.Operation{
			OperationID: a.action + "Server", Method: http.MethodPost, Path: "/v1/runs/{id}/servers/{name}/" + a.action, Tags: []string{"servers"},
			Summary: a.summary, Description: a.doc,
			Errors: []int{http.StatusNotFound, http.StatusConflict},
		}, "run", s.serverAction(a.action))
	}
	register(s, api, huma.Operation{
		OperationID: "removeServer", Method: http.MethodDelete, Path: "/v1/runs/{id}/servers/{name}", Tags: []string{"servers"},
		Summary: "Remove a server", Description: "Stops it first. A server of lifetime owner is not the Run's to remove: 409 lifetime_owner (detach or delete it through /v1/servers/{id}).",
		DefaultStatus: http.StatusNoContent,
		Errors:        []int{http.StatusNotFound, http.StatusConflict},
	}, "run", s.removeServer)
	register(s, api, huma.Operation{
		OperationID: "serverLog", Method: http.MethodGet, Path: "/v1/runs/{id}/servers/{name}/log", Tags: []string{"servers"},
		Summary: "A server's recent output",
		Description: "The last lines its command wrote, newest last, across placements: the current one's from its host, earlier ones' from their uploaded output. " +
			"A placement whose output cannot be had (lost with its host, or on a host not connected to this luxd) is skipped.",
		Errors: []int{http.StatusNotFound},
	}, "read", s.serverLog)

	// Hosts and pools.
	register(s, api, huma.Operation{
		OperationID: "listHosts", Method: http.MethodGet, Path: "/v1/hosts", Tags: []string{"hosts"},
		Summary: "List hosts", Description: "The tenant's own hosts, and platform hosts in pools it can use. Operators: every host.",
	}, "read", s.listHosts)
	register(s, api, huma.Operation{
		OperationID: "hostSummary", Method: http.MethodGet, Path: "/v1/hosts/summary", Tags: []string{"hosts"},
		Summary: "Live hosts in total",
		Description: "Over the hosts GET /v1/hosts lists without filters (not terminated, the caller's view): how many, and the capacity of the ready and draining ones against what their live placements hold (a tenant: its own placements). " +
			"A host named summary is read by its id.",
	}, "read", s.hostSummary)
	register(s, api, huma.Operation{
		OperationID: "getHost", Method: http.MethodGet, Path: "/v1/hosts/{id}", Tags: []string{"hosts"},
		Summary: "Get a host", Description: "With its live placements.",
		Errors: []int{http.StatusNotFound, http.StatusConflict},
	}, "read", s.getHost)
	register(s, api, huma.Operation{
		OperationID: "hostHistory", Method: http.MethodGet, Path: "/v1/hosts/{id}/history", Tags: []string{"history"},
		Summary: "A host's resource use over time",
		Description: "CPU cores and memory in use, disk used, and its live placements and what they asked for. " +
			"A tenant sees its own hosts' history only.",
		Errors: []int{http.StatusNotFound, http.StatusConflict},
	}, "read", s.hostHistory)
	register(s, api, huma.Operation{
		OperationID: "hostCost", Method: http.MethodGet, Path: "/v1/hosts/{id}/cost", Tags: []string{"hosts", "costs"},
		Summary: "A host's hourly allocation and rate periods",
		Errors:  []int{http.StatusNotFound, http.StatusForbidden, http.StatusConflict},
	}, "read", s.hostCost)
	register(s, api, huma.Operation{
		OperationID: "listHostEvents", Method: http.MethodGet, Path: "/v1/hosts/{id}/events", Tags: []string{"hosts"},
		Summary: "List a host's events",
		Description: "What happened to the host, newest first: registered, ready, placements assigned and ended, drains and their cause, lost, termination, provider errors. " +
			"A tenant sees its own hosts' events only, and so does an operator narrowed to it with `?tenant=`.",
		Errors: []int{http.StatusNotFound, http.StatusForbidden, http.StatusConflict},
	}, "read", s.listHostEvents)
	register(s, api, huma.Operation{
		OperationID: "drainHost", Method: http.MethodPost, Path: "/v1/hosts/{id}/drain", Tags: []string{"hosts"},
		Summary: "Drain a host",
		Description: "No new placements; its live Runs finish where they are. With forceEvict, they are also stopped and resumed elsewhere " +
			"(a Run with resumePolicy manual fails instead, one with never ends terminated; also applies to a host that is already draining). Only the tenant's own hosts; operators, any host.",
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusNotFound},
	}, "admin", s.drainHost)
	register(s, api, huma.Operation{
		OperationID: "setHostPrice", Method: http.MethodPut, Path: "/v1/hosts/{id}/price", Tags: []string{"hosts"},
		Summary: "Set a static host's hourly price",
		Description: "The flat price its compute cost is worked out at, from now: the host's current rate period closes and a new one opens. " +
			"Only for a host that registered itself (a provisioned host is priced by its provider). " +
			"The tenant's own hosts; operators, any host (a platform host's price is theirs to set).",
		Errors: []int{http.StatusNotFound, http.StatusUnprocessableEntity},
	}, "admin", s.setHostPrice)
	register(s, api, huma.Operation{
		OperationID: "clearHostPrice", Method: http.MethodDelete, Path: "/v1/hosts/{id}/price", Tags: []string{"hosts"},
		Summary:     "Clear a static host's hourly price",
		Description: "Its current rate period closes now and no new one opens: its Runs get no compute cost from then on. Who may: as for setting it.",
		Errors:      []int{http.StatusNotFound, http.StatusUnprocessableEntity},
	}, "admin", s.clearHostPrice)
	register(s, api, huma.Operation{
		OperationID: "setHostNetwork", Method: http.MethodPut, Path: "/v1/hosts/{id}/network", Tags: []string{"hosts"},
		Summary: "Set a static host's network catalog and transfer prices",
		Description: "A host that registered itself (a static pool's) has no provider to describe its network or price its transfer: " +
			"network lists the subnets in its own zone (local, free) and in its region's other zones (zone); with them, traffic " +
			"outside them is internet rather than unknown. transferPrices prices each class per GB, and publicIPv4PerHour its public IPv4 addresses per hour. " +
			"The body replaces both: an absent field clears it. A host its pool's provider launched is refused (422). Who may: as for its price.",
		Errors: []int{http.StatusNotFound, http.StatusUnprocessableEntity},
	}, "admin", s.setHostNetwork)
	register(s, api, huma.Operation{
		OperationID: "listPools", Method: http.MethodGet, Path: "/v1/pools", Tags: []string{"pools"},
		Summary: "List pools", Description: "The tenant's pools and the platform pools it can use. Operators: every pool.",
	}, "read", s.listPools)
	s.poolRoutes(api)
	register(s, api, huma.Operation{
		OperationID: "listPoolEvents", Method: http.MethodGet, Path: "/v1/pools/{name}/events", Tags: []string{"pools"},
		Summary: "List a pool's events",
		Description: "What happened to the pool, newest first: scale-ups and why, launches and their failures, placements on its hosts, hosts released and why, spot interruptions, configuration changes, removal (retired) and being set again (restored). " +
			"A failure repeated on every provisioner pass is one event, its `count` and `lastTime` updated in place. " +
			"A tenant's own pool of that name, else the platform's (`?owner=` picks one); a platform pool's events are the operators' (they name other tenants' Runs), and not shown to an operator narrowed with `?tenant=`.",
		Errors: []int{http.StatusNotFound, http.StatusForbidden, http.StatusConflict},
	}, "read", s.listPoolEvents)

	// People.
	s.peopleRoutes(api)
	s.keyRoutes(api)
	s.serviceAccountRoutes(api)
	s.memberRoutes(api)
	s.invitationRoutes(api)
	s.operatorPeopleRoutes(api)

	// Operators and the system.
	register(s, api, huma.Operation{
		OperationID: "whoami", Method: http.MethodGet, Path: "/v1/whoami", Tags: []string{"operators"},
		Summary: "Who the caller is", Description: "An API key (whether an operator's, its tenant, its scopes), or a person signed in through the console auth (their email and name); and luxd's console auth.",
	}, "read", s.whoami)
	register(s, api, huma.Operation{
		OperationID: "listTenants", Method: http.MethodGet, Path: "/v1/tenants", Tags: []string{"operators"},
		Summary: "List tenants", Description: "Their quotas and what they use.",
	}, "operator", s.listTenants)
	register(s, api, huma.Operation{
		OperationID: "status", Method: http.MethodGet, Path: "/v1/status", Tags: []string{"history"},
		Summary: "The state of the system now",
		Description: "Runs by state, the queue, time to start, hosts by state, and capacity against what live placements hold: " +
			"the caller's (a tenant's Runs and the hosts it may use), or the whole system's for an operator.",
	}, "read", s.status)
	register(s, api, huma.Operation{
		OperationID: "history", Method: http.MethodGet, Path: "/v1/history", Tags: []string{"history"},
		Summary: "The state of the system over time", Description: "Samples of what GET /v1/status reports. " +
			"For an operator key reading the whole system (no tenant), each sample also carries `control`: the machine luxd runs on and its Postgres.",
	}, "read", s.systemHistory)
	register(s, api, huma.Operation{
		OperationID: "eventFeed", Method: http.MethodGet, Path: "/v1/events", Tags: []string{"runs"},
		Summary: "Every Run's and server's events, as they happen",
		Description: "Server-sent events: one `lux` event per Run or server event, oldest first, each with its id (`id:`, and resume with Last-Event-ID or `after`). " +
			"A server's event (server.created, updated, deleted, attached, detached, state, wake_requested, idle, expired) carries `serverId`, and in `data` its id, name, host, hostname, url, labels and runId; " +
			"`runId` is null only for one of a server attached to no Run. " +
			"From now, from `after`, or the `last` N; with `follow=false` the stream ends after what is there now. " +
			"`label` and `type` send only the events of Runs with those labels and of those types (`last` then counts those); " +
			"without them, every event.",
		Responses: map[string]*huma.Response{"200": {Description: "OK", Content: map[string]*huma.MediaType{"text/event-stream": {Schema: sseEvents(
			sseEvent("lux", "A Run's or a server's event.", schemaRef[FeedEvent](api)),
			sseEvent("error", "The stream failed.", schemaRef[outputError](api)),
		)}}}},
	}, "read", streamed(s, s.serveFeed))
	register(s, api, huma.Operation{
		OperationID: "putPool", Method: http.MethodPost, Path: "/v1/pools", Tags: []string{"pools"},
		Summary: "Create or update a pool",
		Description: "`isDefault: true` makes it the tenant's default pool, where Runs whose spec names no pool go from then on " +
			"(Runs already submitted keep theirs); the tenant's previous default loses the mark. `false` clears it. " +
			"A body of exactly `name` and `isDefault` marks an existing pool and changes nothing else; " +
			"any other field without `provider` is a 422 `invalid_pool`. " +
			"From an operator key naming no tenant, a marker-only body marks a platform pool as the platform's default, " +
			"for tenants without one of their own. " +
			"An `ec2` pool is stored only if EC2 would launch its template (a dry-run RunInstances per subnet and fallback type, within 10s); " +
			"otherwise 422 `invalid_pool` `template: ec2 cannot launch it: <EC2's code>: <message>`. " +
			"A pool set again with the same provider, preemptible and an identical template is not checked; the check launches with the market `preemptible` gives. " +
			"`preemptible` omitted on create follows an `ec2` template's `spot` (else true), omitted on update leaves it; a `spot` contradicting it is 422 `invalid_pool`. " +
			"409 `pool_has_non_preemptible_runs`: the set makes the pool preemptible while a Run with placement.preemptible false is queued, live or resumable in it. " +
			"409 `pool_changed`: another set created or replaced the pool while its template was being checked; set it again.",
		Errors: []int{http.StatusBadRequest, http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity},
	}, "admin", s.putPool)
	register(s, api, huma.Operation{
		OperationID: "deletePool", Method: http.MethodDelete, Path: "/v1/pools/{name}", Tags: []string{"pools"},
		Summary: "Remove a pool",
		Description: "Its provisioned hosts are cordoned and terminated once idle; its Runs wait for a pool of that name again. " +
			"If it was the tenant's default pool, the tenant has none until another is marked. " +
			"forceEvict also stops its hosts' live Runs so they resume elsewhere (a Run with resumePolicy manual fails instead, one with never ends terminated).",
		Errors: []int{http.StatusNotFound},
	}, "admin", forTenant(s.deletePool))
	register(s, api, huma.Operation{
		OperationID: "renamePool", Method: http.MethodPost, Path: "/v1/pools/{name}/rename", Tags: []string{"pools"},
		Summary: "Rename a pool",
		Description: "Changes the pool's name and nothing else: a pool is its id, which hosts, host tokens, Runs, costs and instances refer to, so they all stay with it. " +
			"A default pool stays the default. Runs keep the name they were submitted with in their spec; lists show the pool's current name. " +
			"The old name is free at once: a Run naming it no longer finds this pool. " +
			"409 pool_exists if the owner has a pool (live or removed) of the new name; 422 invalid_pool for a name outside the pool-name rule. " +
			"A tenant's own pools; with an operator key and no tenant, or with `owner=platform`, a platform pool.",
		Errors: []int{http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity},
	}, "admin", s.renamePool)
}

type statusBody struct {
	Status string `json:"status" example:"ok"`
}

type statusOutput struct {
	Body statusBody
}

// streamOp declares an interactive stream: a WebSocket (stream.go),
// authenticated by a key, the console's sign-in or a ticket (streamAuth).
func (s *Server) streamOp(api huma.API, id, path, kind, summary, doc string) huma.Operation {
	// OpenAPI cannot describe WebSocket messages: named in x-websocket.
	ws := map[string]any{"message": schemaRef[proto.StreamData](api)}
	if kind == "exec" {
		ws["open"] = schemaRef[proto.StreamOpen](api)
	}
	return huma.Operation{
		OperationID: id, Method: http.MethodGet, Path: path, Tags: []string{"interactive"},
		Summary: summary,
		Description: "A WebSocket (send `Upgrade: websocket`), relayed to the Run's host, carrying JSON text messages. " + doc +
			"A browser authenticates with `?ticket=` (POST /v1/runs/{id}/tickets, kind exec) instead of a header; a page of another origin than luxd's is refused (403 bad_origin). " +
			"Then StreamData both ways: `{\"data\": <base64>}` for bytes, `{\"eof\": true}` to close input, `{\"rows\", \"cols\"}` to resize. " +
			"The stream ends with one `{\"exitCode\": N}` (exec) or `{\"error\": \"...\"}`, or just the socket closing, and luxd closes it.\n\n" +
			"Without the upgrade the same URL answers 200 `{\"status\": \"ok\"}` if the stream could be opened, and the error it would get otherwise, so a client can check first.",
		Responses: map[string]*huma.Response{
			"101": {Description: "Switching to the WebSocket."},
			"200": {Description: "The stream can be opened (no Upgrade header).", Content: jsonContent(schemaRef[statusBody](api))},
		},
		Errors:      []int{http.StatusForbidden, http.StatusNotFound, http.StatusConflict, http.StatusServiceUnavailable},
		Extensions:  map[string]any{"x-websocket": ws},
		Middlewares: huma.Middlewares{s.streamAuth},
	}
}

func jsonContent(schema *huma.Schema) map[string]*huma.MediaType {
	return map[string]*huma.MediaType{"application/json": {Schema: schema}}
}

type ImageResolution = proto.ImageResolution

// runColumns: Tenant is the owning tenant's name; Host and HostID are the
// current placement's host.
// Select runColumns FROM runsFrom.
const runColumns = `r.id, rt.name, r.name, r.labels, r.state, r.state_reason, r.activity, r.exit_code, r.current_epoch,
	r.session_id, r.snapshot_id, r.spec, r.image_resolved, r.secrets, r.created_at, r.first_scheduled_at, r.first_started_at, r.finished_at,
	coalesce(rh.name, ''), coalesce(rp.host_id, ''), coalesce(rpool.name, ''), coalesce(r.pool_id, ''), rr.seconds, rr.since,
	rpt.wait, rpt.start, rpt.placing, r.requested_resources, r.resolved_size, ` + runRaiseColumns + `, CASE WHEN r.resolved_size IS NOT NULL THEN rpool.shape END, ` + timeoutRemainingSQL + `, ` + resumableSQL + `, ` + runOwnerSQL + `, ` + runRegistryColumns + `, ` + stageColumns

// runRegistryColumns: the Run's recorded registry grant (096).
const runRegistryColumns = `r.registry_access, r.registry_access_revision, coalesce(r.registry_service_account_id, '')`

// runOwnerSQL: the Run r's owner, as an Owner (JSON), or NULL.
const runOwnerSQL = `coalesce(
	(SELECT jsonb_build_object('kind', 'user', 'id', u.id, 'name', coalesce(nullif(u.name, ''), u.email), 'email', u.email) FROM users u WHERE u.id = r.owner_user_id),
	CASE WHEN r.owner_user_id IS NOT NULL THEN jsonb_build_object('kind', 'user', 'id', r.owner_user_id, 'name', r.owner_user_id) END,
	(SELECT jsonb_build_object('kind', 'serviceAccount', 'id', sa.id, 'name', sa.name) FROM service_accounts sa WHERE sa.id = r.owner_sa_id))`

// timeoutRemainingSQL: the seconds Run r's timeout leaves it, by the reaper's
// count (rr.timed, timedRuntimeSQL's); NULL without a timeout.
const timeoutRemainingSQL = `CASE WHEN coalesce(r.spec->>'timeout', '') NOT IN ('', '0s')
	THEN greatest(0, extract(epoch FROM (r.spec->>'timeout')::interval - rr.timed))::float8 END`

// runRaiseColumns: a Run's raise (from, for), "" unless it raised to the
// Run's current resolved_size; a luxd without size_raised_to rewrites
// resolved_size and leaves the raise behind.
const runRaiseColumns = `coalesce(CASE WHEN r.size_raised_to = r.resolved_size THEN r.size_raised_from END, ''),
	coalesce(CASE WHEN r.size_raised_to = r.resolved_size THEN r.size_raised_for END, '')`

// runsFrom: a Run with its tenant, its current placement's host, and its
// runtime (rr). Runtime is the sum over its placements of started_at
// (reached running) to ended_at (exited or lost), or to now() for one still
// live (stopping included); a placement that never reached running adds 0,
// and so does a terminal one missing ended_at, rather than growing forever.
// since is when the live one started. Per Run, one scan of placements
// (run_id, epoch).
var runsFrom = runsFromAt("now()")

// runsFromAt is runsFrom with its clock (what live runtimes and placement
// times count to) at now: a paged list sorts by the clock its first page
// was read at.
func runsFromAt(now string) string {
	return `runs r ` + runTenantJoin + runHostJoin + runPoolJoin + runRuntimeJoin(now) + runPlacementJoin(now)
}

// The joins of runsFrom, one per alias, so a paged list's keys read only
// what their sort value needs (runSortKeys' from).
const (
	runTenantJoin = ` JOIN tenants rt ON rt.id = r.tenant_id`
	runHostJoin   = ` LEFT JOIN placements rp ON rp.run_id = r.id AND rp.epoch = r.current_epoch
	LEFT JOIN hosts rh ON rh.id = rp.host_id`
	runPoolJoin = ` LEFT JOIN pools rpool ON rpool.id = r.pool_id`
)

func runRuntimeJoin(now string) string {
	return ` CROSS JOIN LATERAL (SELECT
			coalesce(sum(greatest(0, extract(epoch FROM coalesce(p.ended_at, CASE WHEN p.state IN ` + livePlacementStates + ` THEN ` + now + ` ELSE p.started_at END) - p.started_at))), 0)::float8 AS seconds,
			max(p.started_at) FILTER (WHERE p.ended_at IS NULL AND p.state IN ` + livePlacementStates + `) AS since,
			coalesce(sum(coalesce(p.ended_at, now()) - p.started_at), interval '0') AS timed
		FROM placements p WHERE p.run_id = r.id AND p.started_at IS NOT NULL) rr`
}

func runPlacementJoin(now string) string {
	return ` CROSS JOIN LATERAL (` + placementTimeSQL(now) + `) rpt`
}

// placementTimeSQL is a lateral over the Run r's placements (one scan of
// (run_id, epoch)): wait, the seconds each spent needing a host (from its
// needed_since, else the previous placement's end, else the Run's
// creation, until assigned) plus, while the Run is queued now, the wait
// since it last needed one; start, the seconds from assignment until its
// workload started, else until luxd saw it running (started_at: runners
// that never report the workload's start), else until it ended; one still
// starting counts to now. placing: either is still counting. last_ended:
// the latest placement end (the Run's stage). now is the clock (a
// cursor's, when a page sorts by it).
func placementTimeSQL(now string) string {
	return `SELECT
			coalesce(sum(greatest(0, extract(epoch FROM x.created_at - x.req))), 0)::float8
				+ CASE WHEN r.state IN ` + queuedRunStates + ` THEN greatest(0, extract(epoch FROM ` + now + ` - coalesce(r.needs_host_since, max(x.ended_at), r.created_at)))::float8 ELSE 0 END AS wait,
			coalesce(sum(greatest(0, extract(epoch FROM coalesce(x.workload_started_at, x.started_at, x.ended_at,
				CASE WHEN x.state IN ` + livePlacementStates + ` THEN ` + now + ` ELSE x.created_at END) - x.created_at))), 0)::float8 AS start,
			r.state IN ` + queuedRunStates + ` OR coalesce(bool_or(x.workload_started_at IS NULL AND x.started_at IS NULL AND x.ended_at IS NULL AND x.state IN ` + livePlacementStates + `), false) AS placing,
			max(x.ended_at) AS last_ended
		FROM (SELECT p.created_at, p.ended_at, p.workload_started_at, p.started_at, p.state,
				coalesce(p.needed_since, lag(p.ended_at) OVER (ORDER BY p.epoch), r.created_at) AS req
			FROM placements p WHERE p.run_id = r.id) x`
}

func scanRun(row pgx.Row) (*Run, error) {
	var r Run
	var stage stageInputs
	var requested *SizeRequest
	var size *string
	var raisedFrom, raisedFor string
	var shape *PoolShape
	var registry *spec.RegistryAccess
	var registryRev int
	var registrySA string
	err := row.Scan(append([]any{&r.ID, &r.Tenant, &r.Name, &r.Labels, &r.State, &r.StateReason, &r.Activity, &r.ExitCode, &r.Epoch,
		&r.SessionID, &r.SnapshotID, &r.Spec, &r.Image, &r.Secrets, &r.CreatedAt, &r.ScheduledAt, &r.StartedAt, &r.FinishedAt, &r.Host, &r.HostID,
		&r.Pool, &r.PoolID, &r.RuntimeSeconds, &r.RuntimeSince, &r.PlacementWaitSeconds, &r.PlacementStartSeconds, &r.Placing,
		&requested, &size, &raisedFrom, &raisedFor, &shape, &r.TimeoutRemainingSeconds, &r.Resumable, &r.Owner,
		&registry, &registryRev, &registrySA},
		stage.scanTargets()...)...)
	// resolved_size is shown only while it names a size of the pool's
	// current ladder with the Run's resources: a removed or changed shape
	// leaves it stale until the next resume re-resolves or clears it.
	if size != nil && (shape == nil || !shapeHasSize(*shape, *size, r.Spec.Resources)) {
		size = nil
	}
	if requested != nil || size != nil {
		r.Sizing = &RunSizing{Requested: requested}
		if size != nil {
			res := r.Spec.Resources
			r.Sizing.Resolved = &SizeResolved{Size: *size, CPUs: res.CPUs, Memory: res.Memory, Disk: res.Disk}
			r.Sizing.RaisedFrom, r.Sizing.RaisedFor = raisedFrom, raisedFor
		}
	}
	if registry != nil {
		r.Registry = &RunRegistry{Read: nonNilList(registry.Read), Push: nonNilList(registry.Push), Revision: registryRev, ServiceAccountID: registrySA}
	}
	r.PlacementSeconds = r.PlacementWaitSeconds + r.PlacementStartSeconds
	if r.Spec.Timeout.Duration > 0 {
		r.Timeout = r.Spec.Timeout.String()
	}
	stage.State, stage.CreatedAt = r.State, r.CreatedAt
	st := deriveStage(stage)
	r.Stage, r.StageSince, r.StageReason = st.Stage, st.Since, st.Reason
	if info, ok := spec.Adapters[r.Spec.Workload.Adapter]; ok && info.Steer.Lands != "" {
		st := info.Steer
		r.Steer = &st
	}
	return &r, err
}

type submitRunInput struct {
	ValidateOnly   bool   `query:"validateOnly" doc:"Validate without creating a Run. Reports advisory current admission, not a reservation or workload-success guarantee. Facts can change immediately."`
	IdempotencyKey string `header:"Idempotency-Key" doc:"Makes the submission safe to retry: another with the same key returns the first Run (200) instead of creating one."`
	Body           spec.RunSpec
}

type submitRunOutput struct {
	Status int
	Body   *SubmitAnswer
}

func (s *Server) submitRun(ctx context.Context, in *submitRunInput) (*submitRunOutput, error) {
	p := principal(ctx)
	sp := in.Body
	if sp.Git != nil {
		if len(sp.Git.DroppedCredentials) > 0 {
			return nil, invalidSpec(&spec.ValidationError{Problems: []string{
				"git.droppedCredentials is set by luxd, never submitted"}})
		}
		for i, r := range sp.Git.Repositories {
			if r.AddedBy != "" {
				// Only luxd sets it: it marks a repository a resume added.
				return nil, invalidSpec(&spec.ValidationError{Problems: []string{
					fmt.Sprintf("git.repositories[%d].addedBy is set by luxd, never submitted", i)}})
			}
		}
	}
	if sp.Placement.Pool != "" && sp.Placement.PoolID != "" {
		// Checked here, not in Normalize: the stored spec carries both.
		return nil, invalidSpec(&spec.ValidationError{Problems: []string{
			"placement: name the pool by pool or poolId, not both"}})
	}
	// Refused with the codes /input uses, before Normalize (which defaults
	// the adapter to generic).
	if len(sp.Workload.Attachments) > 0 {
		if _, err := checkAttachments("workload.attachments", sp.Workload.Attachments); err != nil {
			return nil, err
		}
		if !takesAttachments(sp.Workload.Adapter) {
			return nil, errAttachmentsUnsupported(cmp.Or(sp.Workload.Adapter, "generic"))
		}
	}
	// The resources as asked, before Normalize fills luxd's defaults: a
	// shaped pool resolves these, never the defaults.
	raw := sp.Resources
	// The name is checked here, not in Normalize, which also runs on
	// stored specs (resume) whose names predate the rule.
	if err := withNameProblem(sp.Name, sp.Normalize(s.cfg.Defaults)); err != nil {
		return nil, invalidSpec(err)
	}
	if err := s.checkMCPNotControlPlane(ctx, sp); err != nil {
		return nil, err
	}
	// The grant is the Run's, not its spec's: kept out of the spec the
	// runner gets, recorded with the principal it was checked against.
	registry, err := s.checkRegistryAccess(p, sp)
	if err != nil {
		return nil, err
	}
	sp.Registry = nil
	stored, refs, values := sp.SplitSecrets()
	if in.ValidateOnly {
		// Values are never required for a validation: only names and
		// references (Normalize checked them), as for resume validateOnly.
		return s.validateSubmit(ctx, p, stored, raw, registry != nil)
	}
	if err := requireSecrets(refs, values); err != nil {
		return nil, err
	}
	idem := in.IdempotencyKey

	run := &Run{}
	created := false
	id := ids.New(ids.Run)
	var registryTenant, registrySA string
	if registry != nil {
		registryTenant, registrySA = p.TenantID, p.ServiceAccountID
	}
	err = s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		if p.ServiceAccountID != "" {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(hashtext('lux_keys:' || $1 || ':' || $2))`, p.TenantID, p.ServiceAccountID); err != nil {
				return err
			}
			var err error
			p, err = revalidateAccountCaller(ctx, tx, p)
			if err != nil {
				return err
			}
			if !p.atLeast("member") {
				return errf(http.StatusForbidden, "forbidden", "this key lacks the run scope")
			}
		}
		if idem != "" {
			existing, err := runByIdempotencyKey(ctx, tx, idem)
			if err == nil {
				run = existing
				if err := checkRegistryReplay(existing, registry); err != nil {
					return err
				}
				return checkReplay(existing, raw)
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		if err := checkRunQuota(ctx, tx, p.TenantID); err != nil {
			return err
		}
		var idemArg *string
		if idem != "" {
			idemArg = &idem
		}
		// The Run is bound to its pool's id: every later placement stays
		// in that pool whatever the default becomes or the pool is called.
		// The spec keeps the name as resolved now.
		rp, err := resolveSubmitPool(ctx, tx, p.TenantID, &stored)
		if err != nil {
			return err
		}
		stored.Placement.Pool = rp.Name
		requested, size, err := resolveSubmitSize(ctx, tx, rp, raw, &stored.Resources)
		if err != nil {
			return err
		}
		if err := resolveCheckpointSources(ctx, tx, p.TenantID, &stored); err != nil {
			return err
		}
		var prompt []spec.Attachment
		stored, prompt = splitPromptAttachments(stored)
		_, err = tx.Exec(ctx, `INSERT INTO runs (id, tenant_id, name, labels, spec, secrets, state, idempotency_key, pool_id, needs_host_since, prompt_attachments,
				submitted_by_key, submitted_by_email, requested_resources, resolved_size, owner_user_id, owner_sa_id,
				registry_access, registry_tenant_id, registry_service_account_id)
			VALUES ($1, $2, $3, $4, $5, $6, 'submitted', $7, $8, now(), $9, nullif($10, ''), nullif($11, ''), $12, $13, nullif($14, ''), nullif($15, ''),
				$16, nullif($17, ''), nullif($18, ''))`,
			id, p.TenantID, sp.Name, nonNilMap(sp.Labels), stored, refs, idemArg, rp.ID, prompt, p.KeyID, p.Email, requested, size, p.UserID, p.ServiceAccountID,
			registry, registryTenant, registrySA)
		if err != nil {
			return err
		}
		if err := pinCheckpointSources(ctx, tx, p.TenantID, id, stored); err != nil {
			return err
		}
		ev := map[string]any{"by": p.Actor(), "pool": rp.Name, "poolFrom": rp.From}
		if o := rp.ownerLabel(); o != "" {
			ev["poolOwner"] = o
		}
		if size != nil {
			ev["size"] = *size
		}
		if err := addEvent(ctx, tx, p.TenantID, id, 0, "submitted", ev); err != nil {
			return err
		}
		if err := noteStage(ctx, tx, id); err != nil {
			return err
		}
		if err := insertSpecServers(ctx, tx, p.TenantID, id, p.Actor(), sp); err != nil {
			return err
		}
		created = true
		// Cached before commit, so the scheduler never sees the Run
		// without its values.
		if len(values) > 0 {
			s.secrets.put(id, values)
		}
		run, err = scanRun(tx.QueryRow(ctx, `SELECT `+runColumns+` FROM `+runsFrom+` WHERE r.id = $1`, id))
		return err
	})
	if err != nil {
		s.secrets.drop(id)
		if !isUniqueViolation(err, runsIdempotencyKey) {
			return nil, err
		}
		// A concurrent submit with the same key committed between the
		// SELECT and the INSERT: its Run is the answer.
		var winner *Run
		if err := s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
			r, err := runByIdempotencyKey(ctx, tx, idem)
			winner = r
			if err != nil {
				return err
			}
			if err := checkRegistryReplay(r, registry); err != nil {
				return err
			}
			return checkReplay(r, raw)
		}); err != nil {
			return nil, err
		}
		return &submitRunOutput{http.StatusOK, &SubmitAnswer{Run: winner}}, nil
	}
	if created {
		s.Kick()
		return &submitRunOutput{http.StatusCreated, &SubmitAnswer{Run: run}}, nil
	}
	return &submitRunOutput{http.StatusOK, &SubmitAnswer{Run: run}}, nil
}

// runByIdempotencyKey reads the Run submitted with key, in the tenant the
// transaction is scoped to.
func runByIdempotencyKey(ctx context.Context, tx pgx.Tx, key string) (*Run, error) {
	return scanRun(tx.QueryRow(ctx, `SELECT `+runColumns+` FROM `+runsFrom+` WHERE r.idempotency_key = $1`, key))
}

// runsIdempotencyKey is the name Postgres gave UNIQUE (tenant_id,
// idempotency_key) on runs (migration 001).
const runsIdempotencyKey = "runs_tenant_id_idempotency_key_key"

// isUniqueViolation reports whether err is a unique violation (23505) of
// the named constraint.
func isUniqueViolation(err error, constraint string) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23505" && pe.ConstraintName == constraint
}

// invalidSpec is a 422 invalid_spec for a spec Normalize refused, with
// every problem in details.
func invalidSpec(err error) error {
	var ve *spec.ValidationError
	if errors.As(err, &ve) {
		he := errf(http.StatusUnprocessableEntity, "invalid_spec", "%s", err.Error())
		he.Details = ve.Problems
		return he
	}
	return err
}

// requireRun is 404 unless the Run exists in the transaction's tenant.
func requireRun(ctx context.Context, tx pgx.Tx, runID string) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1)`, runID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return errNotFound
	}
	return nil
}

// inactiveRunStates, for SQL: Runs that hold no host and count against no
// concurrency quota. It must stay the union of endedRunStates and
// resumableRunStates.
const inactiveRunStates = "('succeeded', 'failed', 'terminated', 'stopped', 'lost')"

// checkRunQuota enforces a tenant's limits on concurrent Runs and on
// stored bytes (snapshots, output and artifacts not yet deleted by
// retention). Checked when a Run is submitted or resumed. Each count runs
// only when its limit is set.
func checkRunQuota(ctx context.Context, tx pgx.Tx, tenantID string) error {
	var maxRuns *int
	var maxBytes *int64
	var n int
	var stored int64
	if err := tx.QueryRow(ctx, `SELECT max_concurrent_runs, max_storage_bytes,
			CASE WHEN max_concurrent_runs IS NULL THEN 0 ELSE
				(SELECT count(*) FROM runs WHERE tenant_id = $1 AND state NOT IN `+inactiveRunStates+`) END,
			CASE WHEN max_storage_bytes IS NULL THEN 0 ELSE
				(SELECT coalesce(sum(size), 0) FROM blobs WHERE tenant_id = $1 AND location <> 'deleted') END
		FROM tenants WHERE id = $1`, tenantID).Scan(&maxRuns, &maxBytes, &n, &stored); err != nil {
		return err
	}
	if maxRuns != nil && n >= *maxRuns {
		return errf(http.StatusTooManyRequests, "quota_exceeded", "quota: tenant has %d active runs (limit %d)", n, *maxRuns)
	}
	if maxBytes != nil && stored >= *maxBytes {
		return errf(http.StatusTooManyRequests, "quota_exceeded", "quota: tenant stores %d bytes (limit %d); terminate Runs or wait for retention", stored, *maxBytes)
	}
	return nil
}

func nonNilList(l []string) []string {
	if l == nil {
		return []string{}
	}
	return l
}

func nonNilMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

type listRunsInput struct {
	TenantQuery
	PageQuery
	State     string   `query:"state" doc:"Only Runs in these states (comma-separated)." example:"running,stopped"`
	Resumable bool     `query:"resumable" doc:"Only Runs resume accepts: stopped, lost, failed or succeeded, except one whose only snapshot report was refused or whose resumePolicy is never."`
	Host      string   `query:"host" doc:"Only Runs with a placement (any epoch) on this host, by id or name."`
	Label     []string `query:"label,explode" doc:"Only Runs with this label (key=value); repeat to require several."`
	Before    string   `query:"before" doc:"Only Runs created before this time (RFC 3339): the next page after a list's last Run. Unpaged lists only: with sort or a cursor it is a 400."`
	Limit     string   `query:"limit" doc:"Unpaged lists: at most this many Runs, newest first, 1 to 1000 (default 100; a value out of range is ignored). Paged lists (sort or a cursor): Runs per page, 1 to 200 (default 50; out of range is a 400). limit alone does not page." example:"100"`
	Owner     string   `query:"owner" doc:"Only Runs these owners own (comma-separated, any of them): user:<id> or sa:<id> exactly, or a person's id or email, or a service account's id or name."`
	Mine      bool     `query:"mine" doc:"Only the caller's Runs: a person's own and those of the service accounts they own; a service account's key, the account's."`
}

// Resolve reads every label as given: huma drops them all when the first
// is empty.
func (in *listRunsInput) Resolve(ctx huma.Context) []error {
	u := ctx.URL()
	in.Label = u.Query()["label"]
	return nil
}

type listRunsOutput struct {
	Body listRunsBody `nameHint:"RunList"`
}

// runSortKeys: GET /v1/runs' sort keys. cost is the total in the first of
// its currencies (as totals list them), a Run with no cost reported yet
// last, read once per Run by one grouped read of cost_lines; runtime is
// missing for a Run that never ran.
var runSortKeys = map[string]sortKey{
	"created":    {expr: `r.created_at`, cast: "timestamptz", first: "desc", notNull: true},
	"id":         {expr: `r.id`, cast: "text", first: "asc", notNull: true},
	"name":       {expr: `coalesce(nullif(r.name, ''), r.id)`, cast: "text", first: "asc", notNull: true},
	"tenant":     {expr: `rt.name`, cast: "text", first: "asc", notNull: true, from: runTenantJoin},
	"state":      {expr: `array_position(ARRAY['submitted', 'scheduled', 'provisioning', 'starting', 'running', 'stopping', 'stopped', 'resuming', 'succeeded', 'failed', 'terminated', 'lost'], r.state)`, cast: "bigint", first: "asc"},
	"host":       {expr: `rh.name`, cast: "text", first: "asc", from: runHostJoin},
	"pool":       {expr: `rpool.name`, cast: "text", first: "asc", from: runPoolJoin},
	"adapter":    {expr: `r.spec->'workload'->>'adapter'`, cast: "text", first: "asc"},
	"runtime":    {expr: `CASE WHEN rr.seconds > 0 OR rr.since IS NOT NULL THEN rr.seconds END`, cast: "float8", first: "desc", from: runRuntimeJoin("{now}")},
	"placements": {expr: `r.current_epoch`, cast: "bigint", first: "desc", notNull: true},
	"placement":  {expr: `rpt.wait + rpt.start`, cast: "float8", first: "desc", notNull: true, from: runPlacementJoin("{now}")},
	"cost": {expr: `rc.amount`, cast: "numeric", first: "desc", from: ` LEFT JOIN (SELECT DISTINCT ON (cl.run_id) cl.run_id, sum(cl.amount) AS amount
		FROM cost_lines cl GROUP BY cl.run_id, cl.currency ORDER BY cl.run_id, cl.currency) rc ON rc.run_id = r.id`},
}

// listRuns lists the Runs the caller sees (an operator: every tenant's,
// unless narrowed with ?tenant=), newest first.
func (s *Server) listRuns(ctx context.Context, in *listRunsInput) (*listRunsOutput, error) {
	p := principal(ctx)
	where := []string{"true"}
	args := []any{}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if st := in.State; st != "" {
		where = append(where, "r.state = ANY("+arg(strings.Split(st, ","))+")")
	}
	if in.Resumable {
		where = append(where, resumableSQL)
	}
	if in.Host != "" {
		// By id, or by the name of a host not terminated (names are reused).
		n := arg(in.Host)
		where = append(where, `r.id IN (SELECT p.run_id FROM placements p JOIN hosts h ON h.id = p.host_id
			WHERE h.id = `+n+` OR (h.name = `+n+` AND h.state <> 'terminated'))`)
	}
	for _, l := range in.Label {
		k, v, _ := strings.Cut(l, "=")
		where = append(where, "r.labels @> "+arg(map[string]string{k: v}))
	}
	if in.Owner != "" || in.Mine {
		// Names resolve to ids first (one query, in the caller's scope),
		// so the filter is the owner columns against ids, as runs_owner_*
		// index them: a name subquery ORed in would scan every Run.
		users, sas, err := s.resolveRunOwners(ctx, p, in.Owner, in.Mine)
		if err != nil {
			return nil, err
		}
		if in.Owner != "" {
			where = append(where, ownerPredicate(users.owner, sas.owner, arg))
		}
		if in.Mine {
			where = append(where, ownerPredicate(users.mine, sas.mine, arg))
		}
	}
	pg, paged, err := resolvePaging(in.PageQuery, runSortKeys, "created", in.Limit, 50, 200)
	if err != nil {
		return nil, err
	}
	if paged {
		if in.Before != "" {
			return nil, errf(http.StatusBadRequest, "bad_request", "before does not go with sort and cursors")
		}
		return s.listRunsPage(ctx, p, pg, where, args)
	}
	if in.Before != "" {
		t, err := time.Parse(time.RFC3339Nano, in.Before)
		if err != nil {
			return nil, errf(http.StatusBadRequest, "bad_request", "before: %v", err)
		}
		where = append(where, "r.created_at < "+arg(t))
	}
	limit := 100
	if n, err := strconv.Atoi(in.Limit); err == nil && n > 0 && n <= 1000 {
		limit = n
	}
	runs := []*Run{}
	err = s.db.Tx(ctx, p.scope(), func(tx pgx.Tx) error {
		// The page is chosen first, so runsFrom's joins and runtime
		// aggregate run for its rows only, not for every Run matched.
		rows, err := tx.Query(ctx, `SELECT `+runColumns+` FROM `+runsFrom+` WHERE r.id IN (SELECT r.id FROM runs r WHERE `+
			strings.Join(where, " AND ")+` ORDER BY r.created_at DESC, r.id DESC LIMIT `+strconv.Itoa(limit)+`) ORDER BY r.created_at DESC, r.id DESC`, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			run, err := scanRun(rows)
			if err != nil {
				return err
			}
			runs = append(runs, run)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		return s.listRunCosts(ctx, tx, runs)
	})
	if err != nil {
		return nil, err
	}
	out := &listRunsOutput{}
	out.Body.Runs = runs
	return out, nil
}

// ownerIDs: the person and service account ids an owner= list, and mine,
// resolve to.
type ownerIDs struct{ owner, mine []string }

// resolveRunOwners resolves owner= (several, comma-separated: any of them;
// user:<id> and sa:<id> exactly, as cost rows key them; a bare value a
// person's id or email, or a service account's id or name) and mine (a
// person: them and the accounts they own; an account's key: the account)
// to ids, in one query in the caller's scope. users is the system's; the
// tenant's view shows its members and its Runs' owners.
func (s *Server) resolveRunOwners(ctx context.Context, p Principal, owner string, mine bool) (users, sas ownerIDs, err error) {
	bare := []string{}
	for _, v := range strings.Split(owner, ",") {
		v = strings.TrimSpace(v)
		switch {
		case v == "":
		case strings.HasPrefix(v, "user:"):
			users.owner = append(users.owner, strings.TrimPrefix(v, "user:"))
		case strings.HasPrefix(v, "sa:"):
			sas.owner = append(sas.owner, strings.TrimPrefix(v, "sa:"))
		default:
			bare = append(bare, v)
		}
	}
	me := ""
	if mine {
		switch {
		case p.UserID != "":
			me = p.UserID
			users.mine = []string{p.UserID}
		case p.ServiceAccountID != "":
			sas.mine = []string{p.ServiceAccountID}
		}
	}
	if len(bare) == 0 && me == "" {
		return users, sas, nil
	}
	var bu, bs, ms []string
	err = s.db.Tx(ctx, p.scope(), func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT
			ARRAY(SELECT u.id FROM users u WHERE cardinality($1::text[]) > 0 AND (u.id = ANY($1) OR lower(u.email) = ANY(SELECT lower(x) FROM unnest($1::text[]) x))),
			ARRAY(SELECT sa.id FROM service_accounts sa WHERE cardinality($1::text[]) > 0 AND (sa.id = ANY($1) OR sa.name = ANY($1))),
			ARRAY(SELECT sa.id FROM service_accounts sa WHERE $2 <> '' AND sa.owner_user_id = $2)`, bare, me).Scan(&bu, &bs, &ms)
	})
	users.owner = append(users.owner, bu...)
	sas.owner = append(sas.owner, bs...)
	sas.mine = append(sas.mine, ms...)
	return users, sas, err
}

// ownerPredicate: Runs owned by one of these people or accounts; none of
// either, no Run. Empty alternatives are left out.
func ownerPredicate(users, sas []string, arg func(any) string) string {
	var or []string
	if len(users) > 0 {
		or = append(or, "r.owner_user_id = ANY("+arg(users)+")")
	}
	if len(sas) > 0 {
		or = append(or, "r.owner_sa_id = ANY("+arg(sas)+")")
	}
	if len(or) == 0 {
		return "false"
	}
	return "(" + strings.Join(or, " OR ") + ")"
}

// listRunsPage is a page of GET /v1/runs in any sort key's order, keyed by
// (value, id). The page's ids and sort values are read first, at the
// cursor's clock; then its rows, at now, for display.
func (s *Server) listRunsPage(ctx context.Context, p Principal, pg *paging, where []string, base []any) (*listRunsOutput, error) {
	out := &listRunsOutput{}
	out.Body.Runs = []*Run{}
	err := s.db.Tx(ctx, p.scope(), func(tx pgx.Tx) error {
		stamp, err := pageClock(ctx, tx, pg)
		if err != nil {
			return err
		}
		filter := strings.Join(where, " AND ")
		// keys reads the page's keys, one past its end; with ahead, whether
		// any row precedes ahead, existence only: an order there can lead the
		// planner away from the predicate's own plan.
		keys := func(ahead *keyRow) ([]keyRow, error) {
			q, from, expr := pg.keySource(`runs r`, stamp, base)
			cond, limit := filter, pg.limit+1
			if ahead != nil {
				cond += " AND " + pg.beforeWhere(expr, "r.id", *ahead, q.arg)
				limit = 1
			} else {
				if pg.cursor != nil {
					cond += " AND " + pg.where(expr, "r.id", q.arg)
				}
				cond += " ORDER BY " + pg.order(expr, "r.id", pg.mode == "before")
			}
			rows, err := tx.Query(ctx, `SELECT r.id AS key_id, `+expr+`::text AS key_value FROM `+from+` WHERE `+cond+` LIMIT `+strconv.Itoa(limit), q.list...)
			if err != nil {
				return nil, err
			}
			return pgx.CollectRows(rows, pgx.RowToStructByPos[keyRow])
		}
		found, err := keys(nil)
		if err != nil {
			return err
		}
		page, next, prev, self, err := pg.pageLinks(found, stamp, func(first keyRow) (bool, error) {
			if pg.cursor == nil {
				return false, nil
			}
			ahead, err := keys(&first)
			return len(ahead) > 0, err
		})
		if err != nil {
			return err
		}
		out.Body.Next, out.Body.Prev, out.Body.Page = next, prev, self
		ids := pageIDs(page)
		rows, err := tx.Query(ctx, `SELECT `+runColumns+` FROM `+runsFrom+` WHERE r.id = ANY($1)`, ids)
		if err != nil {
			return err
		}
		loaded, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Run, error) { return scanRun(row) })
		if err != nil {
			return err
		}
		out.Body.Runs = inPageOrder(ids, loaded, func(r *Run) string { return r.ID })
		return s.listRunCosts(ctx, tx, out.Body.Runs)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// trailingCols scans a row's columns after the ones scanRun reads into dest.
type trailingCols struct {
	pgx.Row
	dest []any
}

func (t trailingCols) Scan(d ...any) error { return t.Row.Scan(append(d, t.dest...)...) }

func (s *Server) loadRun(ctx context.Context, tenantID, id string, detail bool) (*Run, error) {
	var run *Run
	err := s.db.Tx(ctx, store.Tenant(tenantID), func(tx pgx.Tx) error {
		var err error
		if !detail {
			run, err = scanRun(tx.QueryRow(ctx, `SELECT `+runColumns+` FROM `+runsFrom+` WHERE r.id = $1`, id))
			return err
		}
		// The submitter's key as this scope sees it: RLS shows a tenant its own keys only.
		var sub submitterRow
		run, err = scanRun(trailingCols{tx.QueryRow(ctx, `SELECT `+runColumns+`, r.submitted_by_key, r.submitted_by_email,
				sk.name, sk.tenant_id, coalesce(sk.revoked_at IS NOT NULL, false)
			FROM `+runsFrom+` LEFT JOIN api_keys sk ON sk.id = r.submitted_by_key WHERE r.id = $1`, id),
			[]any{&sub.key, &sub.email, &sub.name, &sub.keyTenant, &sub.revoked}})
		if err != nil {
			return err
		}
		if run.SubmittedBy, err = s.submitter(ctx, tx, principal(ctx), sub); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT p.epoch, p.host_id, h.name, p.state, p.exit_code, p.exit_reason, p.stop_reason,
				p.created_at, p.accepted_at, p.image_ready_at, p.volumes_restored_at, p.repos_ready_at, p.container_started_at, p.workload_started_at,
				p.stop_requested_at, p.exited_at, p.snapshot_done_at, p.uploaded_at,
				p.peak_memory_bytes, p.peak_disk_bytes, p.peak_pids, p.cpu_seconds, p.net_rx_bytes, p.net_tx_bytes, p.snapshot_bytes, p.memory_limit,
				p.peak_cpu_cores, p.cpu_stall_seconds, p.memory_stall_seconds, p.memory_full_stall_seconds, p.io_stall_seconds, p.io_full_stall_seconds,
				p.image_platforms, p.net_classes
			FROM placements p JOIN hosts h ON h.id = p.host_id WHERE p.run_id = $1 ORDER BY p.epoch`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		u := &RunUsage{}
		for rows.Next() {
			var pl Placement
			if err := rows.Scan(&pl.Epoch, &pl.Host, &pl.HostName, &pl.State, &pl.ExitCode, &pl.ExitReason, &pl.StopReason,
				&pl.AssignedAt, &pl.AcceptedAt, &pl.ImageReadyAt, &pl.VolumesRestoredAt, &pl.ReposReadyAt, &pl.ContainerStartedAt, &pl.WorkloadStartedAt,
				&pl.StopRequestedAt, &pl.ExitedAt, &pl.SnapshotDoneAt, &pl.UploadedAt,
				&pl.PeakMemoryBytes, &pl.PeakDiskBytes, &pl.PeakPids, &pl.CPUSeconds, &pl.NetRxBytes, &pl.NetTxBytes, &pl.SnapshotBytes, &pl.MemoryLimit,
				&pl.PeakCPUCores, &pl.CPUStallSeconds, &pl.MemoryStallSeconds, &pl.MemoryFullStallSeconds, &pl.IOStallSeconds, &pl.IOFullStallSeconds,
				&pl.ImagePlatforms, &pl.NetClasses); err != nil {
				return err
			}
			run.Placements = append(run.Placements, pl)
			u.Placements++
			u.PeakCPUCores = maxOf(u.PeakCPUCores, pl.PeakCPUCores)
			u.CPUStallSeconds = sumOf(u.CPUStallSeconds, pl.CPUStallSeconds)
			u.MemoryStallSeconds = sumOf(u.MemoryStallSeconds, pl.MemoryStallSeconds)
			u.MemoryFullStallSeconds = sumOf(u.MemoryFullStallSeconds, pl.MemoryFullStallSeconds)
			u.IOStallSeconds = sumOf(u.IOStallSeconds, pl.IOStallSeconds)
			u.IOFullStallSeconds = sumOf(u.IOFullStallSeconds, pl.IOFullStallSeconds)
			if pl.PeakMemoryBytes != nil {
				u.PeakMemoryBytes = max(u.PeakMemoryBytes, *pl.PeakMemoryBytes)
			}
			if pl.PeakDiskBytes != nil {
				u.PeakDiskBytes = max(u.PeakDiskBytes, *pl.PeakDiskBytes)
			}
			if pl.PeakPids != nil {
				u.PeakPids = max(u.PeakPids, *pl.PeakPids)
			}
			if pl.CPUSeconds != nil {
				u.CPUSeconds += *pl.CPUSeconds
			}
			if pl.NetRxBytes != nil {
				u.NetRxBytes += *pl.NetRxBytes
			}
			if pl.NetTxBytes != nil {
				u.NetTxBytes += *pl.NetTxBytes
			}
			u.NetClasses = addNet(u.NetClasses, pl.NetClasses)
		}
		if len(run.Placements) > 0 && run.Placements[0].WorkloadStartedAt != nil {
			q := run.Placements[0].WorkloadStartedAt.Sub(run.CreatedAt).Seconds()
			u.QueueSeconds = &q
		}
		run.Usage = u
		if err := rows.Err(); err != nil {
			return err
		}
		servers, err := s.listServersTx(ctx, tx, id)
		run.Servers = nonNil(servers)
		return err
	})
	return run, err
}

// maxOf and sumOf fold a placement's optional figure into a Run's: nil
// stays nil until some placement has one.
func maxOf(acc, v *float64) *float64 {
	if v == nil || (acc != nil && *acc >= *v) {
		return acc
	}
	x := *v
	return &x
}

func sumOf(acc, v *float64) *float64 {
	if v == nil {
		return acc
	}
	x := *v
	if acc != nil {
		x += *acc
	}
	return &x
}

// addNet sums per-class bytes; nil when both are empty, so the field is
// omitted for Runs whose runners predate it.
func addNet(acc, v map[string]proto.NetBytes) map[string]proto.NetBytes {
	if len(v) == 0 {
		return acc
	}
	if acc == nil {
		acc = map[string]proto.NetBytes{}
	}
	for k, b := range v {
		a := acc[k]
		acc[k] = proto.NetBytes{Rx: a.Rx + b.Rx, Tx: a.Tx + b.Tx, RxDelivered: a.RxDelivered + b.RxDelivered}
	}
	return acc
}

// RunPath names a Run. Exported: huma only sees the path parameter of an
// embedded struct that is.
type RunPath struct {
	ID string `path:"id" doc:"The Run's id."`
}

type runOutput struct {
	Body *Run
}

type submitterRow struct {
	key, email, name, keyTenant *string
	revoked                     bool
}

// keyName is an API key's name, and whether it is revoked, as p may see
// them: operators see every key, a tenant its own keys only. Both the
// Run's submittedBy and the costs summary's keys use it.
func keyName(p Principal, keyTenant *string, name string, revoked bool) (string, bool) {
	if p.Operator || p.TenantID != "" && keyTenant != nil && *keyTenant == p.TenantID {
		return name, revoked
	}
	return "", false
}

// submitter is who submitted a Run the caller already sees. An operator
// narrowed to a tenant reads under that tenant's RLS, which hides platform
// keys: their name is read as the system in the same transaction, which an
// operator may always do.
func (s *Server) submitter(ctx context.Context, tx pgx.Tx, p Principal, r submitterRow) (*RunSubmitter, error) {
	if r.key == nil && r.email == nil {
		return nil, nil
	}
	if r.key != nil && r.name == nil && p.Operator && p.TenantID != "" {
		if _, err := tx.Exec(ctx, `SELECT set_config('lux.system', 'on', true)`); err != nil {
			return nil, err
		}
		err := tx.QueryRow(ctx, `SELECT name, tenant_id, revoked_at IS NOT NULL FROM api_keys WHERE id = $1`, *r.key).Scan(&r.name, &r.keyTenant, &r.revoked)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('lux.system', '', true)`); err != nil {
			return nil, err
		}
	}
	sub := &RunSubmitter{}
	if r.key != nil {
		sub.KeyID = *r.key
	}
	if r.email != nil {
		sub.Email = *r.email
	}
	if r.name != nil {
		sub.KeyName, sub.Revoked = keyName(p, r.keyTenant, *r.name, r.revoked)
	}
	return sub, nil
}

func (s *Server) getRun(ctx context.Context, in *RunPath) (*runOutput, error) {
	run, err := s.loadRun(ctx, principal(ctx).TenantID, in.ID, true)
	if err != nil {
		return nil, err
	}
	if resumable(run.State) {
		if run.Resume, err = s.resumability(ctx, principal(ctx).TenantID, run); err != nil {
			return nil, err
		}
	}
	checkpoints, err := s.listCheckpoints(ctx, in)
	if err != nil {
		return nil, err
	}
	run.Checkpoints = checkpoints.Body.Checkpoints
	return &runOutput{run}, nil
}

// resumability is what resuming a Run would take, as far as luxd can tell
// without trying: its snapshot, secrets and quota. (Whether a host fits is
// the scheduler's to find out; a resumed Run says why it waits.)
func (s *Server) resumability(ctx context.Context, tenantID string, run *Run) (*Resumability, error) {
	rs := &Resumability{Snapshot: run.SnapshotID}
	if spec.RefusesResume(run.Spec.ResumePolicy) {
		rs.Blockers = append(rs.Blockers, neverResumableReason(run.Spec.ResumePolicy))
	}
	for _, ref := range run.Secrets {
		rs.Secrets = append(rs.Secrets, ref.Name)
	}
	if len(rs.Secrets) > 0 {
		_, rs.SecretsHeld = s.secrets.get(run.ID)
	}
	if run.SnapshotID != nil {
		var available bool
		var host *string
		err := s.db.Tx(ctx, store.Tenant(tenantID), func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT s.available, s.uploaded, CASE WHEN s.host_copy THEN h.name END
				FROM snapshots s LEFT JOIN hosts h ON h.id = s.host_id WHERE s.id = $1 AND s.run_id = $2`, *run.SnapshotID, run.ID).
				Scan(&available, &rs.Uploaded, &host)
		})
		if err != nil {
			return nil, err
		}
		if host != nil {
			rs.OnHosts = append(rs.OnHosts, *host)
		}
		if !available {
			rs.Blockers = append(rs.Blockers, "its snapshot is no longer available: resume --from-snapshot an older one if lux snapshots lists one available")
		} else if !rs.Uploaded && host == nil {
			rs.Blockers = append(rs.Blockers, "its snapshot was never uploaded and no host holds it")
		}
	}
	err := s.db.Tx(ctx, store.Tenant(tenantID), func(tx pgx.Tx) error {
		var noSnapshot bool
		if err := tx.QueryRow(ctx, `SELECT `+refusedWithoutSnapshot+` FROM runs r WHERE r.id = $1`, run.ID).Scan(&noSnapshot); err != nil {
			return err
		}
		if noSnapshot {
			rs.Blockers = append(rs.Blockers, noSnapshotReason)
		}
		if err := checkRunQuota(ctx, tx, tenantID); err != nil {
			rs.Blockers = append(rs.Blockers, err.Error())
		}
		return nil
	})
	return rs, err
}

type listEventsInput struct {
	RunPath
	After string `query:"after" doc:"Only events after this id (up to 1000 at a time)." example:"0"`
}

type listEventsOutput struct {
	Body EventList `nameHint:"EventList"`
}

func (s *Server) listEvents(ctx context.Context, in *listEventsInput) (*listEventsOutput, error) {
	p := principal(ctx)
	after, _ := strconv.ParseInt(in.After, 10, 64)
	events, err := s.events(ctx, p.TenantID, in.ID, after)
	if err != nil {
		return nil, err
	}
	out := &listEventsOutput{}
	out.Body.Events = events
	return out, nil
}

func (s *Server) events(ctx context.Context, tenantID, runID string, after int64) ([]Event, error) {
	events := []Event{}
	err := s.db.Tx(ctx, store.Tenant(tenantID), func(tx pgx.Tx) error {
		if err := requireRun(ctx, tx, runID); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id, coalesce(server_id, ''), epoch, type, data, created_at FROM run_events
			WHERE run_id = $1 AND id > $2 ORDER BY id LIMIT 1000`, runID, after)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e Event
			if err := rows.Scan(&e.ID, &e.ServerID, &e.Epoch, &e.Type, &e.Data, &e.Time); err != nil {
				return err
			}
			s.eventDetail(&e)
			events = append(events, e)
		}
		return rows.Err()
	})
	return events, err
}

type inputRequest struct {
	Text        string            `json:"text,omitempty" doc:"A message: agents get it as a prompt, generic workloads on stdin. May be empty when attachments are given."`
	Raw         []byte            `json:"raw,omitempty" doc:"Raw bytes for a generic workload's stdin."`
	Attachments []spec.Attachment `json:"attachments,omitempty" doc:"Images, one message with text (before it): at most 10, each at most 5 MiB decoded; the whole body stays under 8 MiB. Each is also written to $LUX_INPUTS/<requestId>/ in the container. Agent adapters only (400 attachments_unsupported for generic); a bad one is 400 invalid_attachment."`
	Interrupt   bool              `json:"interrupt,omitempty" doc:"Stop the current turn first."`
	RequestID   string            `json:"requestId,omitempty" doc:"Makes retries safe: the runner delivers each id once. Generated if absent."`
}

type postInputInput struct {
	RunPath
	Body inputRequest
}

// requestIDOutput acknowledges an accepted request.
type requestIDOutput struct {
	Status int
	Body   struct {
		RequestID string `json:"requestId"`
	} `nameHint:"RequestAccepted"`
}

func accepted(requestID string) *requestIDOutput {
	out := &requestIDOutput{Status: http.StatusAccepted}
	out.Body.RequestID = requestID
	return out
}

// postInput steers a live Run. The request id makes retries safe: the
// runner delivers each id once.
func (s *Server) postInput(ctx context.Context, req *postInputInput) (*requestIDOutput, error) {
	p := principal(ctx)
	in := req.Body
	if in.Text == "" && len(in.Raw) == 0 && !in.Interrupt && len(in.Attachments) == 0 {
		return nil, errf(http.StatusBadRequest, "bad_request", "text, raw, attachments or interrupt is required")
	}
	meta, err := checkAttachments("attachments", in.Attachments)
	if err != nil {
		return nil, err
	}
	if in.RequestID == "" {
		in.RequestID = ids.New("in")
	}
	id := req.ID
	var hostID string
	err = s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		var state, adapter string
		var epoch int
		if err := tx.QueryRow(ctx, `SELECT state, current_epoch, coalesce(spec->'workload'->>'adapter', '') FROM runs WHERE id = $1 FOR UPDATE`, id).Scan(&state, &epoch, &adapter); err != nil {
			return err
		}
		if len(in.Attachments) > 0 && !takesAttachments(adapter) {
			return errAttachmentsUnsupported(adapter)
		}
		switch {
		case resumable(state):
			return errf(http.StatusConflict, "not_running", "run is %s: use resume, which accepts an input", state)
		case terminal(state):
			return errf(http.StatusConflict, "not_running", "run is %s", state)
		case !live(state):
			return errf(http.StatusConflict, "not_running", "run is %s: not started yet", state)
		}
		if err := tx.QueryRow(ctx, `SELECT host_id FROM placements WHERE run_id = $1 AND epoch = $2`, id, epoch).Scan(&hostID); err != nil {
			return err
		}
		msg := proto.Input{RequestID: in.RequestID, Text: in.Text, Raw: in.Raw, Interrupt: in.Interrupt, Attachments: in.Attachments}
		typ := proto.MsgInput
		if in.Interrupt && in.Text == "" && len(in.Raw) == 0 && len(in.Attachments) == 0 {
			typ = proto.MsgInterrupt
		}
		if err := s.systemEnqueue(ctx, hostID, id, epoch, typ, msg); err != nil {
			return err
		}
		ev := map[string]any{"requestId": in.RequestID, "by": p.Actor(), "interrupt": in.Interrupt, "text": in.Text, "rawBytes": len(in.Raw)}
		if meta != nil {
			ev["attachments"] = meta
		}
		return addEvent(ctx, tx, p.TenantID, id, epoch, "input", ev)
	})
	if err != nil {
		return nil, err
	}
	s.hub.Notify(hostID)
	return accepted(in.RequestID), nil
}

// systemEnqueue writes a host message in its own system-scoped transaction:
// host_messages is not visible to tenant scopes.
func (s *Server) systemEnqueue(ctx context.Context, hostID, runID string, epoch int, typ string, payload any) error {
	return s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		return enqueue(ctx, tx, hostID, runID, epoch, typ, payload)
	})
}

// acceptedRun is a Run whose request was accepted.
type acceptedRun struct {
	Status int
	Body   *Run
}

func (s *Server) stopRun(ctx context.Context, in *RunPath) (*acceptedRun, error) {
	return s.stopOrTerminate(ctx, in.ID, "stop")
}

// terminateRun serves POST /v1/runs/{id}/terminate and its deprecated
// alias /cancel.
func (s *Server) terminateRun(ctx context.Context, in *RunPath) (*acceptedRun, error) {
	return s.stopOrTerminate(ctx, in.ID, stopTerminate)
}

func (s *Server) stopOrTerminate(ctx context.Context, id, reason string) (*acceptedRun, error) {
	p := principal(ctx)
	var hostID string
	err := s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		var state string
		if err := tx.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1 FOR UPDATE`, id).Scan(&state); err != nil {
			return err
		}
		// Idempotent: a terminated Run takes nothing, and an ended one
		// (succeeded, failed) has nothing to stop.
		if terminal(state) || (reason == "stop" && ended(state)) {
			return nil
		}
		if reason == stopTerminate {
			if _, err := tx.Exec(ctx, `UPDATE runs SET terminate_requested = true WHERE id = $1`, id); err != nil {
				return err
			}
		}
		if err := addEvent(ctx, tx, p.TenantID, id, 0, reason+".requested", map[string]any{"by": p.Actor()}); err != nil {
			return err
		}
		switch state {
		case StateSubmitted, StateResuming, StateProvisioning, StateStopped, StateLost, StateSucceeded, StateFailed:
			// Nothing running: settle it here.
			next, why := StateStopped, reason
			if reason == stopTerminate {
				next, why = StateTerminated, "terminated"
			}
			if state == next {
				return nil
			}
			if state == StateLost && reason == "stop" {
				return nil
			}
			policy, err := runResumePolicy(ctx, tx, id)
			if err != nil {
				return err
			}
			_, err = s.endRun(ctx, tx, runEnd{tenantID: p.TenantID, runID: id, policy: policy, state: next, reason: why})
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Live placement: ask its runner, in a system scope (placements are
	// tenant rows, host messages are not).
	err = s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		var tenant, state string
		if err := tx.QueryRow(ctx, `SELECT tenant_id, state FROM runs WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, id, p.TenantID).Scan(&tenant, &state); err != nil {
			return err
		}
		if !live(state) {
			return nil
		}
		var err error
		hostID, err = s.requestStop(ctx, tx, tenant, id, reason)
		return err
	})
	if err != nil {
		return nil, err
	}
	if hostID != "" {
		s.hub.Notify(hostID)
	}
	run, err := s.loadRun(ctx, p.TenantID, id, false)
	if err != nil {
		return nil, err
	}
	return &acceptedRun{http.StatusAccepted, run}, nil
}

type resumeRequest struct {
	RequestID     string        `json:"requestId,omitempty" doc:"Names this resume: in its resume.requested event, in the addedBy of the repositories it adds and in their git.clone events. Generated if absent."`
	Secrets       []spec.Secret `json:"secrets,omitempty" doc:"A value for every one of the Run's secrets (a new value rotates it), and for the credentials of repositories it adds: luxd never keeps them. A name the Run does not have, and no added repository's credential, declares a new secret, checked as a submit's (as: env, file or none; env by default): the Run has it from this resume on, and every later resume must supply it. Except a name in the spec's git.droppedCredentials: ignored without as, 422 invalid_spec with as env or file. On a Run already resuming, the first resume's secrets stand."`
	RemoveSecrets []string      `json:"removeSecrets,omitempty" doc:"Names of the Run's secrets to remove: from this resume on the workload no longer has them and resumes no longer need them. Refused (422 invalid_spec, nothing changed): a name the Run does not have, a git or registry credential, an MCP server's or service's header secret, or a name also in secrets or the credential of a repository this resume adds."`
	Git           *resumeGit    `json:"git,omitempty" doc:"Repositories to add. The runner clones them before the Run starts again; one whose clone fails is dropped and the Run goes on without it (a git.clone event says so). Its credential is dropped from the Run's secrets with it when nothing else uses it (the event's droppedSecret names it): later resumes need no value for it, and one still sent is ignored, never declared as a secret the workload sees (with as env or file: 422 invalid_spec)."`
	Input         *resumeInput  `json:"input,omitempty" doc:"A message for the workload once it is back."`
	// FromSnapshot resumes from an older snapshot (e.g. after lost).
	FromSnapshot string           `json:"fromSnapshot,omitempty" doc:"Resume from this snapshot instead of the latest (e.g. after lost). Older snapshots are deleted once the latest is uploaded: one deleted is 409 snapshot_unavailable."`
	To           string           `json:"to,omitempty" doc:"Operators: place it on this host (id or name), and nowhere else."`
	Resources    *resumeResources `json:"resources,omitempty" doc:"Change what the Run gets from now on (e.g. more disk after it went over). On a Run already resuming: the same as its resume asked for, 202 with that resume's resize; absent or empty, 202; other values, 409 not_resumable."`
	Placement    *resumeTarget    `json:"placement,omitempty" doc:"Move the Run to another pool (poolId) from this resume on, with its saved state, as on any host change."`
	ValidateOnly bool             `json:"validateOnly,omitempty" doc:"Run every check this resume would run and change nothing: 200 with valid: true (and the resize and placement it would apply), or the error it would meet. Secret values may be left out: only the names sent are checked. A live Run (scheduled, starting, running, stopping) is judged as if it were stopped, its state given in stateUnchecked."`
	Timeout      *spec.Duration   `json:"timeout,omitempty" doc:"The Run's timeout from this resume on: its total running time over all its placements, the time already run included (\"4h\"); \"0s\": no timeout. Absent: unchanged. It must leave at least a minute past the time already run (422 timeout_too_short); negative: 422 invalid_spec. Written into spec.timeout with a timeout.changed event. A Run failed on its timeout has used its time up: without a longer timeout it is stopped again as soon as it runs. On a Run already resuming: its timeout now, 202; other values, 409 not_resumable (POST /v1/runs/{id}/timeout changes it)."`
	Sync         []proto.SyncRef  `json:"sync,omitempty" doc:"Move these repositories' checkouts (repo: the spec's repository name; ref: a branch, tag or sha; mode: move, fast-forward or fetch) before init, through the host's mirror. Mode move (default): tracked files become the ref's, untracked and ignored ones are kept. fast-forward: only a checkout that loses nothing moves; fetch: none does. Each is a git.sync event; the Run goes on after a failed one, its checkout as it was (or, if a reset failed half-way, where git stopped, with refs/lux/pre-sync holding what was there)."`
}

type resumeGit struct {
	Repositories []spec.Repository `json:"repositories" doc:"As in the spec's git.repositories; names must be new. A credential the spec does not declare becomes a secret used only by the runner, and its value must be in secrets."`
}

type resumeResources struct {
	Size      string         `json:"size,omitempty" doc:"A size of the Run's pool (after placement.poolId, the new pool's): its cpus, memory and disk. Not with cpus, memory or disk (422 size_conflict); 422 unknown_size, or size_unsupported on an unshaped pool. In a shaped pool, cpus, memory and disk are rounded up to a size as at submit; a size with less disk than the Run has must hold its saved state with headroom, else it is raised to the smallest larger size that does (resize.raisedFrom, raisedFor), or refused with 422 size_below_saved_state when none does or the saved state has no final measurement."`
	CPUs      *float64       `json:"cpus,omitempty" doc:"A new CPU quota, larger or smaller (0.5 is half a CPU). Absent: unchanged; 0 or less: 422 invalid_spec."`
	Memory    *spec.Bytes    `json:"memory,omitempty" doc:"A new memory size, larger or smaller, in its host's terms as at submit. Absent: unchanged; 0 or less: 422 invalid_spec."`
	Disk      spec.Bytes     `json:"disk,omitempty" doc:"A new disk limit: its writable layer plus state volumes. Absent or 0: unchanged; negative: 422 invalid_spec. Larger: applied. Smaller: applied only if the placement that took the snapshot it resumes from reported its final disk use (it exited, was not lost) and the disk is at least its peak disk use plus max(25%, 1 GiB); otherwise the Run keeps its disk and still resumes, and resize.disk in the answer (and in the resume.requested event) says why."`
	DiskGrace *spec.Duration `json:"diskGrace,omitempty" doc:"A new disk grace (resources.diskGrace): how long the Run may stay over its disk before it is stopped, 0 to 1h. Absent: unchanged; 0: stopped on the first sample over; negative or over 1h: 422 invalid_spec. Every placement starts its grace from zero."`
}

// check refuses what submit would (422 invalid_spec) and returns the
// resources asked for, the others zero.
func (r resumeResources) check() (spec.Resources, error) {
	var req spec.Resources
	req.Size = r.Size
	var problems []string
	if r.CPUs != nil {
		req.CPUs = *r.CPUs
		if req.CPUs <= 0 {
			problems = append(problems, "resources.cpus must be greater than 0")
		}
	}
	if r.Memory != nil {
		req.Memory = *r.Memory
		if req.Memory <= 0 {
			problems = append(problems, "resources.memory must be greater than 0")
		}
	}
	req.Disk = r.Disk
	if r.DiskGrace != nil {
		req.DiskGrace = spec.SetDuration(r.DiskGrace.Duration)
	}
	if problems = append(problems, req.Problems()...); len(problems) > 0 {
		return req, invalidSpec(&spec.ValidationError{Problems: problems})
	}
	return req, nil
}

// Resize is what a resume asked to change in a Run's resources, and what
// its spec holds after it.
type Resize struct {
	Requested spec.Resources `json:"requested" doc:"The resources the resume asked for; the others are absent."`
	Applied   spec.Resources `json:"applied" doc:"The Run's resources from this resume on: what the scheduler reserves and its container gets."`
	Size      string         `json:"size,omitempty" doc:"In a shaped pool: the size applied resolves to (what was asked, rounded up; or, on a move that asked nothing, the Run's resources rounded up; or larger, see raisedFor). Absent in an unshaped pool."`
	Disk      *DiskKept      `json:"disk,omitempty" doc:"Present when a smaller disk was refused and the current one kept (unshaped pools only)."`
	// The raise fields are set together, only when the size was raised.
	RaisedFrom    string `json:"raisedFrom,omitempty" doc:"In a shaped pool, when size is larger than the request resolves to: the size it resolves to, whose disk could not hold the Run's saved state."`
	RaisedFor     string `json:"raisedFor,omitempty" enum:"saved state" doc:"Why size is larger than raisedFrom: saved state, the smallest size from raisedFrom up whose disk holds the Run's saved state (measuredBytes plus max(25%, 1 GiB): neededBytes). Absent when size is what the request resolves to."`
	MeasuredBytes *int64 `json:"measuredBytes,omitempty" doc:"With raisedFor: the peak disk use of the placement that took the snapshot the Run resumes from."`
	NeededBytes   int64  `json:"neededBytes,omitempty" doc:"With raisedFor: the least disk that holds the saved state (measuredBytes plus headroom)."`
}

// DiskKept says why a resume kept a Run's disk limit instead of shrinking it.
type DiskKept struct {
	Requested spec.Bytes `json:"requested" doc:"Bytes: the disk limit asked for."`
	Kept      spec.Bytes `json:"kept" doc:"Bytes: the disk limit the Run keeps."`
	Reason    string     `json:"reason" doc:"Why, in words."`
	Measured  *int64     `json:"measuredBytes,omitempty" doc:"Bytes: the peak disk use of the placement that took the snapshot it resumes from; absent when none was recorded."`
	Needed    int64      `json:"neededBytes,omitempty" doc:"Bytes: the smallest disk limit a shrink may set (measured plus headroom); absent without a measurement."`
}

type resumeInput struct {
	Text string `json:"text"`
}

type resumeRunInput struct {
	RunPath
	Body *resumeRequest
}

// resumeOutput is the resume's answer and the id of the request.
type resumeOutput struct {
	Status    int
	RequestID string `header:"Lux-Request-Id" doc:"The resume's request id (requestId, or the one generated)."`
	Body      *ResumeAnswer
}

// ResumeAnswer is the resumed Run (202), or a validateOnly resume's
// verdict (200: valid, without the Run), with what the resume changes.
type ResumeAnswer struct {
	Valid          bool             `json:"valid,omitempty" doc:"validateOnly: true, the resume would be accepted; the Run's fields are absent, and nothing changed."`
	StateUnchecked string           `json:"stateUnchecked,omitempty" doc:"validateOnly on a live Run (scheduled, starting, running, stopping): its state, which was not checked; the rest was checked as for a resume once it is stopped, but for the tenant's Run quota, which its own placement counts against until then."`
	Resize         *Resize          `json:"resize,omitempty" doc:"When it asked to change resources: what it asked for and what the Run has from now on."`
	Placement      *ResumePlacement `json:"placement,omitempty" doc:"When it named a pool (placement.poolId): the pool the Run is bound to from now on, the one it left, and whether its platform went unchecked."`
	*Run
}

// requireSecrets refuses a submit or resume that lacks a value (or has an
// empty one) for any of the Run's secrets, naming them all.
func requireSecrets(refs []spec.SecretRef, values map[string]string) error {
	var missing []string
	for _, ref := range refs {
		if values[ref.Name] == "" {
			missing = append(missing, ref.Name)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	he := errf(http.StatusUnprocessableEntity, "secrets_required", "secret values required: %s", strings.Join(missing, ", "))
	he.Details = missing
	return he
}

// resumeRun puts a stopped, lost, failed or succeeded Run back in the queue. Its
// secrets must be supplied again: luxd never kept them. An operator may
// resume without them while this luxd still holds them in memory (it has
// not restarted since they were last supplied), and may choose the host.
//
// Repositories added on resume join the stored spec, marked with the
// request id; the runner clones them into the restored workspace.
func (s *Server) resumeRun(ctx context.Context, in *resumeRunInput) (*resumeOutput, error) {
	p := principal(ctx)
	id := in.ID
	req := resumeRequest{}
	if in.Body != nil {
		req = *in.Body
	}
	req.RequestID = cmp.Or(req.RequestID, ids.New("resume"))
	if req.Timeout != nil && req.Timeout.Duration < 0 {
		return nil, invalidSpec(&spec.ValidationError{Problems: []string{"timeout must not be negative: \"0s\" removes it"}})
	}
	var adding []spec.Repository
	if req.Git != nil {
		adding = req.Git.Repositories
	}
	values := map[string]string{}
	for _, sec := range req.Secrets {
		values[sec.Name] = sec.Value
	}
	cached := false
	if p.Operator && len(req.Secrets) == 0 {
		if v, ok := s.secrets.get(id); ok {
			values, cached = v, true
		}
	}
	placeOn, placeOnPool, err := s.chooseHost(ctx, p, req.To)
	if err != nil {
		return nil, err
	}
	var target *poolFacts
	if req.Placement != nil {
		if req.Placement.PoolID == "" {
			return nil, invalidSpec(&spec.ValidationError{Problems: []string{"placement.poolId is required with placement"}})
		}
		// Read as the system (the instance-type catalog is no tenant's);
		// used only once the tenant's own transaction resolves the id.
		f, err := s.loadPoolFacts(ctx, req.Placement.PoolID, p.TenantID)
		if err != nil {
			return nil, err
		}
		target = &f
	}
	resumed := false
	var resize *Resize
	var moved *ResumePlacement
	// The live state a validateOnly resume did not check.
	var stateUnchecked string
	attempt := func(tx pgx.Tx) error {
		// Lock the destination and every checkpoint source in one deterministic
		// order. Otherwise reciprocal `from` resumes can deadlock while each
		// holds its destination and waits for the other's source.
		lockIDs := []string{id}
		for _, r := range adding {
			if r.From != nil && r.From.Run != "" && r.From.Run != id {
				lockIDs = append(lockIDs, r.From.Run)
			}
		}
		if len(lockIDs) > 1 {
			if _, err := tx.Exec(ctx, `SELECT id FROM runs WHERE id = ANY($1) ORDER BY id FOR UPDATE`, lockIDs); err != nil {
				return err
			}
		}
		var state string
		var refs []spec.SecretRef
		var sp spec.RunSpec
		var noSnapshot bool
		var curPool BoundPool
		var resolvedSize string
		if err := tx.QueryRow(ctx, `SELECT r.state, r.secrets, r.spec, `+refusedWithoutSnapshot+`, coalesce(r.pool_id, ''), coalesce(rpool.name, ''), coalesce(r.resolved_size, '')
			FROM runs r`+runPoolJoin+` WHERE r.id = $1 FOR UPDATE OF r`, id).
			Scan(&state, &refs, &sp, &noSnapshot, &curPool.ID, &curPool.Name, &resolvedSize); err != nil {
			return err
		}
		// Before anything else: whatever its state, such a Run is never
		// placed again on request.
		if sp.Spot || spec.RefusesResume(sp.ResumePolicy) {
			return errNeverResumable(sp.ResumePolicy)
		}
		var to *resolvedPool
		if req.Placement != nil {
			rp, err := resolvePool(ctx, tx, p.TenantID, "", req.Placement.PoolID)
			if err != nil {
				return err
			}
			// A chosen host bypasses the pool scope (hostFit): it would run
			// this placement outside the pool the Run is bound to.
			if placeOn != nil && placeOnPool.ID != *rp.ID {
				return errf(http.StatusUnprocessableEntity, "invalid_spec", "the chosen host is in pool %s, not %s", cmp.Or(placeOnPool.Name, "(none)"), rp.Name)
			}
			if sp.NonPreemptible() {
				if err := requireNonPreemptiblePool(ctx, tx, rp); err != nil {
					return err
				}
			}
			to = &rp
		}
		if err := checkChosenHost(ctx, tx, id, &sp, placeOn); err != nil {
			return err
		}
		switch {
		case resumable(state):
			// Resuming would start from scratch, not from the refused state.
			if noSnapshot && req.FromSnapshot == "" {
				return errf(http.StatusConflict, "no_snapshot", "run cannot be resumed: %s", noSnapshotReason)
			}
		case state == StateResuming:
			if len(adding) > 0 {
				return errf(http.StatusConflict, "not_resumable", "run is resuming already: repositories can only be added to a Run resume accepts")
			}
			if to != nil {
				if *to.ID != curPool.ID {
					return errf(http.StatusConflict, "not_resumable", "run is resuming already in pool %s: its pool can only change before it is resumed", curPool.Name)
				}
				first, err := pendingPool(ctx, tx, id)
				if err != nil {
					return err
				}
				moved = cmp.Or(first, &ResumePlacement{Pool: curPool.Name, PoolID: curPool.ID})
			}
			if req.Resources != nil {
				asked, err := req.Resources.check()
				if err != nil {
					return err
				}
				if asked != (spec.Resources{}) {
					first, err := pendingResize(ctx, tx, id)
					if err != nil {
						return err
					}
					var firstAsked spec.Resources
					if first != nil {
						firstAsked = first.Requested
					}
					if asked != firstAsked {
						return errf(http.StatusConflict, "not_resumable", "run is resuming already with other resources: they can only change before it is resumed")
					}
					resize = first
				}
			}
			if req.Timeout != nil && req.Timeout.Duration != sp.Timeout.Duration {
				return errf(http.StatusConflict, "not_resumable", "run is resuming already with timeout %s: change it with POST /v1/runs/{id}/timeout", cmp.Or(durationText(sp.Timeout.Duration), "none"))
			}
			return nil // idempotent: the first resume's secrets stand
		case terminal(state):
			return errf(http.StatusConflict, "not_resumable", "run is %s", state)
		case req.ValidateOnly && live(state):
			// Asked before stopping it: would a resume be accepted once
			// it is stopped. Everything else is checked as for that resume.
			stateUnchecked = state
		default:
			return errf(http.StatusConflict, "not_resumable", "run is %s: stop it first", state)
		}
		if !req.ValidateOnly && p.Operator && len(req.Secrets) == 0 && requireSecrets(refs, values) != nil {
			return errf(http.StatusUnprocessableEntity, "secrets_required",
				"luxd no longer holds this Run's secrets: only the tenant can resume it, supplying them")
		}
		specChanged := false
		if len(adding) > 0 {
			addedSpec := spec.RunSpec{Git: &spec.Git{Repositories: adding}}
			if err := resolveCheckpointSources(ctx, tx, p.TenantID, &addedSpec); err != nil {
				return err
			}
			adding = addedSpec.Git.Repositories
			added, err := addRepositories(&sp, refs, adding, req.RequestID, s.cfg.Defaults)
			if err != nil {
				return err
			}
			// A new credential's value comes with the resume, like the
			// others' (held values cover only the secrets the Run had).
			refs = append(refs, added...)
			specChanged = true
		}
		declared, err := sp.ResumeSecrets(req.Secrets, req.RemoveSecrets, adding, s.cfg.Defaults)
		if err != nil {
			return invalidSpec(err)
		}
		for _, n := range declared {
			refs = append(refs, spec.SecretRef{Name: n})
		}
		if len(req.RemoveSecrets) > 0 {
			refs = slices.DeleteFunc(refs, func(r spec.SecretRef) bool { return slices.Contains(req.RemoveSecrets, r.Name) })
		}
		// Only the Run's secrets' values are held: a removed one's goes
		// nowhere, not even to redaction, nor does one under a dropped
		// credential's name (ResumeSecrets declares none).
		kept := make(map[string]string, len(refs))
		for _, r := range refs {
			if v, ok := values[r.Name]; ok {
				kept[r.Name] = v
			}
		}
		values = kept
		if specChanged = specChanged || len(declared) > 0 || len(req.RemoveSecrets) > 0; specChanged {
			stored, _, _ := sp.SplitSecrets()
			if err := pinCheckpointSources(ctx, tx, p.TenantID, id, stored); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE runs SET spec = $2 WHERE id = $1`, id, stored); err != nil {
				return err
			}
		}
		// A dry run may leave values out: only the names it sends are checked.
		if !req.ValidateOnly {
			if err := requireSecrets(refs, values); err != nil {
				return err
			}
		}
		// Rotation is allowed: record the new fingerprints.
		newRefs := make([]spec.SecretRef, 0, len(refs))
		for _, ref := range refs {
			newRefs = append(newRefs, spec.SecretRef{Name: ref.Name, Fingerprint: spec.Fingerprint(ref.Name, values[ref.Name])})
		}
		slices.SortFunc(newRefs, func(a, b spec.SecretRef) int { return cmp.Compare(a.Name, b.Name) })
		// place_on is this resume's alone: a migration's that never took
		// effect (its host died first) does not steer it.
		if _, err := tx.Exec(ctx, `UPDATE runs SET secrets = $2, terminate_requested = false, place_on = $3, avoid_host = NULL, pending_input = NULL WHERE id = $1`,
			id, newRefs, placeOn); err != nil {
			return err
		}
		if err := checkSync(sp, req.Sync); err != nil {
			return err
		}
		if len(req.Sync) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE runs SET pending_sync = $2 WHERE id = $1`, id, req.Sync); err != nil {
				return err
			}
		}
		if req.FromSnapshot != "" {
			var ok bool
			if err := tx.QueryRow(ctx, `SELECT available FROM snapshots WHERE id = $1 AND run_id = $2`, req.FromSnapshot, id).Scan(&ok); err != nil {
				return errf(http.StatusNotFound, "not_found", "no snapshot %s for this run", req.FromSnapshot)
			}
			if !ok {
				return errf(http.StatusConflict, "snapshot_unavailable", "snapshot %s is no longer available", req.FromSnapshot)
			}
			if _, err := tx.Exec(ctx, `UPDATE runs SET snapshot_id = $2,
					snapshots_superseded = snapshots_superseded OR snapshot_id IS DISTINCT FROM $2 WHERE id = $1`, id, req.FromSnapshot); err != nil {
				return err
			}
		}
		// Sized against the pool the Run is in from now on: a move into or
		// out of a shaped pool re-resolves there.
		dest := curPool
		if to != nil {
			dest = BoundPool{Name: to.Name, ID: *to.ID}
		}
		sh, err := poolShape(ctx, tx, &dest.ID)
		if err != nil {
			return err
		}
		z := resumeSizing{runID: id, from: curPool, dest: dest, shape: sh, resolved: resolvedSize, cur: sp.Resources}
		if rz, err := resumeSize(ctx, tx, z, req.Resources); err != nil {
			return err
		} else if rz != nil {
			resize = rz
			sp.Resources = rz.Applied
		}
		if to != nil {
			if moved, err = rebindPool(ctx, tx, id, sp, curPool, *to, *target); err != nil {
				return err
			}
		}
		var in *proto.Input
		if req.Input != nil && req.Input.Text != "" {
			in = &proto.Input{RequestID: ids.New("in"), Text: req.Input.Text}
		}
		if req.Timeout != nil {
			if err := changeTimeout(ctx, tx, p, id, sp.Timeout.Duration, req.Timeout.Duration); err != nil {
				return err
			}
			sp.Timeout = *req.Timeout
		}
		// A live Run's own placement counts against the quota until it
		// stops, so a dry run on it cannot judge the quota a resume meets.
		if stateUnchecked == "" {
			if err := checkRunQuota(ctx, tx, p.TenantID); err != nil {
				return err
			}
		}
		// A dry run stops before it caches secrets or writes events; its
		// writes so far are rolled back below.
		if req.ValidateOnly {
			return nil
		}
		resumed = true
		// Cached before commit, so the scheduler never sees the Run
		// resuming without its values.
		s.secrets.put(id, values)
		why := "resume requested"
		if p.Operator {
			why = "resumed by an operator"
		}
		names := make([]string, 0, len(adding))
		for _, r := range adding {
			names = append(names, r.Name)
		}
		ev := map[string]any{"requestId": req.RequestID, "by": p.Actor(), "addedRepositories": names}
		if len(req.Sync) > 0 {
			ev["sync"] = req.Sync
		}
		if len(declared) > 0 {
			ev["addedSecrets"] = declared
		}
		if len(req.RemoveSecrets) > 0 {
			ev["removedSecrets"] = req.RemoveSecrets
		}
		if resize != nil {
			ev["resources"] = resize
		}
		if moved != nil && moved.From != nil {
			pe := map[string]any{"from": moved.From, "to": BoundPool{Name: moved.Pool, ID: moved.PoolID}}
			if moved.PlatformUnchecked {
				pe["platformUnchecked"] = true
			}
			ev["pool"] = pe
		}
		if err := addEvent(ctx, tx, p.TenantID, id, 0, "resume.requested", ev); err != nil {
			return err
		}
		return s.requestResume(ctx, tx, p.TenantID, id, in, why)
	}
	err = s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		err := attempt(tx)
		// A dry run never commits: errValidated rolls back whatever its
		// checks wrote.
		if req.ValidateOnly && err == nil {
			return errValidated
		}
		return err
	})
	if req.ValidateOnly {
		if err != nil && !errors.Is(err, errValidated) {
			return nil, err
		}
		return &resumeOutput{http.StatusOK, req.RequestID, &ResumeAnswer{Valid: true, StateUnchecked: stateUnchecked, Resize: resize, Placement: moved}}, nil
	}
	if err != nil {
		if resumed && !cached {
			s.secrets.drop(id)
		}
		return nil, err
	}
	s.Kick()
	run, err := s.loadRun(ctx, p.TenantID, id, false)
	if err != nil {
		return nil, err
	}
	return &resumeOutput{http.StatusAccepted, req.RequestID, &ResumeAnswer{Resize: resize, Placement: moved, Run: run}}, nil
}

// errValidated rolls back a validateOnly resume whose checks all passed.
var errValidated = errors.New("validated: rolled back")

// Disk headroom a shrink must leave above the measured use: a quarter of
// it, and at least 1 GiB, so a Run is not stopped for its disk (checkDisk
// in the runner) by the writes of its first minutes back.
const (
	diskShrinkHeadroomDivisor       = 4
	diskShrinkMinHeadroom     int64 = 1 << 30
)

// diskShrinkFloor is the smallest disk limit a Run measured at used bytes
// may be given.
func diskShrinkFloor(used int64) int64 {
	return used + max(used/diskShrinkHeadroomDivisor, diskShrinkMinHeadroom)
}

// pendingResize is the resize of the resume a resuming Run is waiting on:
// that of the latest resume.requested event since the Run last entered a
// state other than resuming. nil when that resume asked for none, or lux
// resumed the Run itself (a move).
func pendingResize(ctx context.Context, tx pgx.Tx, runID string) (*Resize, error) {
	var rz *Resize
	if err := pendingResumeData(ctx, tx, runID, "resources", &rz); err != nil {
		return nil, err
	}
	return rz, nil
}

// pendingResumeData scans field key of the latest resume.requested event
// since the Run last entered a state other than resuming into dest; dest
// is left as it was when there is none.
func pendingResumeData(ctx context.Context, tx pgx.Tx, runID, key string, dest any) error {
	err := tx.QueryRow(ctx, `SELECT data->$2::text FROM run_events
		WHERE run_id = $1 AND type = 'resume.requested'
		  AND id > coalesce((SELECT max(id) FROM run_events WHERE run_id = $1 AND type = 'state' AND data->>'state' <> 'resuming'), 0)
		ORDER BY id DESC LIMIT 1`, runID, key).Scan(dest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	return err
}

// resizeRun writes a resume's resources into the Run's stored spec (cur
// is what it holds). cpus and memory are applied, larger or smaller; disk
// when larger, and when smaller only down to diskShrinkFloor of the peak
// disk use of the placement that took the snapshot the Run resumes from
// (runs.snapshot_id, already moved to fromSnapshot). Without that
// measurement, a smaller disk is not applied. A disk kept is no error:
// Resize.Disk says why. req is resumeResources.check's, already checked as
// submit checks resources.
func resizeRun(ctx context.Context, tx pgx.Tx, runID string, cur spec.Resources, req spec.Resources) (*Resize, error) {
	rz := &Resize{Requested: req, Applied: cur}
	if req.CPUs != 0 {
		rz.Applied.CPUs = req.CPUs
	}
	if req.Memory != 0 {
		rz.Applied.Memory = req.Memory
	}
	if req.Disk != 0 {
		rz.Applied.Disk = req.Disk
	}
	if req.DiskGrace.Set {
		rz.Applied.DiskGrace = req.DiskGrace
	}
	if req.Disk > 0 && req.Disk < cur.Disk {
		reason, peak, err := diskShrinkRefusal(ctx, tx, runID, req.Disk)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			kept := DiskKept{Requested: req.Disk, Kept: cur.Disk, Reason: reason + ": a smaller disk is not applied"}
			if peak != nil {
				kept.Measured, kept.Needed = peak, diskShrinkFloor(*peak)
			}
			rz.Disk, rz.Applied.Disk = &kept, cur.Disk
		}
	}
	if rz.Applied != cur {
		set := map[string]any{"cpus": rz.Applied.CPUs, "memory": rz.Applied.Memory, "disk": rz.Applied.Disk}
		if rz.Applied.DiskGrace.Set {
			set["diskGrace"] = rz.Applied.DiskGrace
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET spec = jsonb_set(spec, '{resources}', coalesce(spec->'resources', '{}') || $2::jsonb) WHERE id = $1`,
			runID, set); err != nil {
			return nil, err
		}
	}
	return rz, nil
}

// addRepositories merges repositories added on resume into a Run's stored
// spec (see spec.AddRepositories) and returns refs for the credentials it
// declared, whose values the resume must carry. A spec that no longer
// validates is a 422 invalid_spec, as at submit.
func addRepositories(sp *spec.RunSpec, refs []spec.SecretRef, repos []spec.Repository, requestID string, d spec.Defaults) ([]spec.SecretRef, error) {
	names, err := sp.AddRepositories(repos, requestID, d)
	if err != nil {
		return nil, invalidSpec(err)
	}
	var added []spec.SecretRef
	for _, n := range names {
		// A secret the Run already has a ref for (declared but unused) needs
		// no new one.
		if !slices.ContainsFunc(refs, func(r spec.SecretRef) bool { return r.Name == n }) {
			added = append(added, spec.SecretRef{Name: n})
		}
	}
	return added, nil
}

// pushRun asks the Run's runner to push its repositories to the spec's
// push branch, with the runner's credentials. The outcome arrives as one
// git.push event carrying the request id and every repository's result.
type pushRequest struct {
	RequestID string `json:"requestId,omitempty" doc:"Names the push in its git.push event. Generated if absent."`
	// Expect is, per repository name, the commit the push branch is
	// expected to be at.
	Expect      map[string]string `json:"expect,omitempty" doc:"Per repository name, the commit (full id) the push branch must be at for the push to go ahead."`
	Credentials map[string]string `json:"credentials,omitempty" doc:"Per repository name, a git credential to use in place of the repository's credential secret: for this push and, kept by the runner in memory, for every later fetch and push of that repository by this placement. luxd never stores it. Each name must be a repository with a credential, each value non-empty: else 422 invalid_request."`
}

type pushRunInput struct {
	RunPath
	Body *pushRequest
}

func (s *Server) pushRun(ctx context.Context, in *pushRunInput) (*requestIDOutput, error) {
	p := principal(ctx)
	id := in.ID
	req := pushRequest{}
	if in.Body != nil {
		req = *in.Body
	}
	msg := proto.Push{RequestID: cmp.Or(req.RequestID, ids.New("push"))}
	var hostID string
	var epoch int
	err := s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		var state string
		var sp spec.RunSpec
		if err := tx.QueryRow(ctx, `SELECT state, current_epoch, spec, pushed FROM runs WHERE id = $1`, id).
			Scan(&state, &epoch, &sp, &msg.Leases); err != nil {
			return err
		}
		if sp.Git == nil || sp.Git.Push == nil {
			return errf(http.StatusConflict, "no_push", "the run's spec has no git.push branch")
		}
		// An expected commit replaces the lease: a compare-and-swap.
		for repo, sha := range req.Expect {
			i := slices.IndexFunc(sp.Git.Repositories, func(r spec.Repository) bool { return r.Name == repo })
			if i < 0 {
				return errf(http.StatusUnprocessableEntity, "invalid_request", "expect: the run has no repository %q", repo)
			}
			if !sp.Git.Repositories[i].Pushed() {
				return errf(http.StatusUnprocessableEntity, "invalid_request", "expect: repository %q is not pushed (push: false)", repo)
			}
			if !isCommitID(sha) {
				return errf(http.StatusUnprocessableEntity, "invalid_request", "expect[%s]: not a full commit id", repo)
			}
			if msg.Leases == nil {
				msg.Leases = map[string]string{}
			}
			msg.Leases[repo] = sha
		}
		var err error
		if msg.CredentialRepos, err = checkCredentials(sp, req.Credentials); err != nil {
			return err
		}
		if state != StateRunning {
			return errf(http.StatusConflict, "not_running", "run is %s: pushing needs a live placement", state)
		}
		var caps []string
		if hostID, caps, err = placementHost(ctx, tx, id, epoch); err != nil {
			return err
		}
		if len(req.Credentials) > 0 && !slices.Contains(caps, proto.CapGitCredentials) {
			return errf(http.StatusConflict, "git_credentials_unsupported",
				"the Run's host runs a lux-runner that does not take credentials on a push: push without them, or upgrade the host")
		}
		if err := s.deliverableHere(hostID, req.Credentials); err != nil {
			return err
		}
		data := map[string]any{"requestId": msg.RequestID}
		if len(req.Expect) > 0 {
			data["expect"] = req.Expect
		}
		if len(msg.CredentialRepos) > 0 {
			data["credentials"] = msg.CredentialRepos
		}
		return addEvent(ctx, tx, p.TenantID, id, epoch, "push.requested", data)
	})
	if err != nil {
		return nil, err
	}
	if err := s.enqueueWithCredentials(ctx, hostID, id, epoch, proto.MsgPush, msg, req.Credentials); err != nil {
		return nil, err
	}
	s.hub.Notify(hostID)
	return accepted(msg.RequestID), nil
}

// checkCredentials: every name one of the spec's repositories with a
// credential, every value non-empty. It returns the names, sorted: what
// luxd keeps of them. Errors never carry a value.
func checkCredentials(sp spec.RunSpec, creds map[string]string) ([]string, error) {
	var names []string
	for repo, v := range creds {
		var r *spec.Repository
		if sp.Git != nil {
			if i := slices.IndexFunc(sp.Git.Repositories, func(r spec.Repository) bool { return r.Name == repo }); i >= 0 {
				r = &sp.Git.Repositories[i]
			}
		}
		switch {
		case r == nil:
			return nil, errf(http.StatusUnprocessableEntity, "invalid_request", "credentials: the run has no repository %q", repo)
		case r.Credential == "":
			return nil, errf(http.StatusUnprocessableEntity, "invalid_request", "credentials: repository %q has no credential in its spec", repo)
		case v == "":
			return nil, errf(http.StatusUnprocessableEntity, "invalid_request", "credentials[%s]: empty", repo)
		}
		names = append(names, repo)
	}
	slices.Sort(names)
	return names, nil
}

// placementHost is the host of a Run's placement at epoch, and the
// capabilities its runner last registered with.
func placementHost(ctx context.Context, tx pgx.Tx, runID string, epoch int) (string, []string, error) {
	var hostID string
	var caps []string
	err := tx.QueryRow(ctx, `SELECT p.host_id, coalesce(h.capabilities, '{}') FROM placements p LEFT JOIN hosts h ON h.id = p.host_id
		WHERE p.run_id = $1 AND p.epoch = $2`, runID, epoch).Scan(&hostID, &caps)
	return hostID, caps, err
}

// deliverableHere refuses credentials for a host whose runner does not talk
// to this luxd: they are held only in this process, so another luxd could
// not deliver them.
func (s *Server) deliverableHere(hostID string, creds map[string]string) error {
	if len(creds) > 0 && !s.hub.Reachable(hostID) {
		return errf(http.StatusServiceUnavailable, "host_unreachable", "the Run's host has no live connection to this luxd")
	}
	return nil
}

// enqueueWithCredentials queues a push or sync whose credentials luxd
// holds in memory only, by the message's id, until the message is acked
// (pendingMessages attaches them). They are held before the message
// commits, so no delivery sees it without them.
func (s *Server) enqueueWithCredentials(ctx context.Context, hostID, runID string, epoch int, typ string, payload any, creds map[string]string) error {
	var id int64
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		var err error
		if id, err = enqueueID(ctx, tx, hostID, runID, epoch, typ, payload); err != nil || len(creds) == 0 {
			return err
		}
		s.secrets.putMsg(id, runID, maps.Clone(creds))
		return nil
	})
	if err != nil && id != 0 {
		s.secrets.dropMsg(id)
	}
	return err
}

// checkSync: every repo a spec's repository, every ref given, each repo
// once, every mode known.
func checkSync(sp spec.RunSpec, refs []proto.SyncRef) error {
	seen := map[string]bool{}
	for _, r := range refs {
		known := sp.Git != nil && slices.ContainsFunc(sp.Git.Repositories, func(x spec.Repository) bool { return x.Name == r.Repo })
		switch {
		case !known:
			return errf(http.StatusUnprocessableEntity, "invalid_request", "sync: the run has no repository %q", r.Repo)
		case r.Ref == "" || strings.HasPrefix(r.Ref, "-") || strings.ContainsAny(r.Ref, " \x00\n"):
			return errf(http.StatusUnprocessableEntity, "invalid_request", "sync[%s]: a branch, tag or sha", r.Repo)
		case seen[r.Repo]:
			return errf(http.StatusUnprocessableEntity, "invalid_request", "sync: %q twice", r.Repo)
		case r.Mode != "" && !slices.Contains(proto.SyncModes, r.Mode):
			return errf(http.StatusUnprocessableEntity, "invalid_request", "sync[%s]: unknown mode %q (one of %s)", r.Repo, r.Mode, strings.Join(proto.SyncModes, ", "))
		}
		seen[r.Repo] = true
	}
	return nil
}

type syncRunInput struct {
	RunPath
	Body struct {
		RequestID   string            `json:"requestId,omitempty"`
		Sync        []proto.SyncRef   `json:"sync" doc:"Repositories to move: repo (the spec's name), ref (branch, tag or sha) and mode (move, fast-forward or fetch; default move)."`
		Credentials map[string]string `json:"credentials,omitempty" doc:"Per repository name, a git credential to fetch with in place of the repository's credential secret: for this sync and, kept by the runner in memory, for every later fetch and push of that repository by this placement. luxd never stores it. Each name must be a repository with a credential, each value non-empty: else 422 invalid_request."`
	}
}

// syncRun is POST /v1/runs/{id}/sync: a running Run's checkouts move to
// new commits, as on a resume's sync. Once one has moved, its servers
// with afterSync run it and restart; the others keep running.
func (s *Server) syncRun(ctx context.Context, in *syncRunInput) (*requestIDOutput, error) {
	p := principal(ctx)
	msg := proto.Sync{RequestID: cmp.Or(in.Body.RequestID, ids.New("sync")), Repos: in.Body.Sync}
	if len(msg.Repos) == 0 {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_request", "sync: at least one {repo, ref}")
	}
	var hostID string
	var epoch int
	err := s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		var state string
		var sp spec.RunSpec
		if err := tx.QueryRow(ctx, `SELECT state, current_epoch, spec FROM runs WHERE id = $1`, in.ID).Scan(&state, &epoch, &sp); err != nil {
			return err
		}
		if err := checkSync(sp, msg.Repos); err != nil {
			return err
		}
		var err error
		if msg.CredentialRepos, err = checkCredentials(sp, in.Body.Credentials); err != nil {
			return err
		}
		if state != StateRunning {
			return errf(http.StatusConflict, "not_running", "run is %s: sync a running Run, or resume it with sync", state)
		}
		var caps []string
		if hostID, caps, err = placementHost(ctx, tx, in.ID, epoch); err != nil {
			return err
		}
		// An older runner drops the mode, and runs the sync as move.
		if proto.SafeSyncModes(msg.Repos) && !slices.Contains(caps, proto.CapSyncModes) {
			return errf(http.StatusConflict, "sync_modes_unsupported",
				"the Run's host runs a lux-runner without sync modes, which would move the checkout: sync with mode move, or upgrade the host")
		}
		// An older runner drops the credentials, and fetches with the old one.
		if len(in.Body.Credentials) > 0 && !slices.Contains(caps, proto.CapGitCredentials) {
			return errf(http.StatusConflict, "git_credentials_unsupported",
				"the Run's host runs a lux-runner that does not take credentials on a sync: sync without them, or upgrade the host")
		}
		if err := s.deliverableHere(hostID, in.Body.Credentials); err != nil {
			return err
		}
		ev := map[string]any{"requestId": msg.RequestID, "by": p.Actor(), "sync": msg.Repos}
		if len(msg.CredentialRepos) > 0 {
			ev["credentials"] = msg.CredentialRepos
		}
		return addEvent(ctx, tx, p.TenantID, in.ID, epoch, "sync.requested", ev)
	})
	if err != nil {
		return nil, err
	}
	if err := s.enqueueWithCredentials(ctx, hostID, in.ID, epoch, proto.MsgSync, msg, in.Body.Credentials); err != nil {
		return nil, err
	}
	s.hub.Notify(hostID)
	return accepted(msg.RequestID), nil
}

// isCommitID is a full SHA-1 or SHA-256 commit id, lowercase hex.
func isCommitID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

type Snapshot struct {
	ID        string         `json:"id"`
	Epoch     int            `json:"epoch"`
	Manifest  proto.Manifest `json:"manifest"`
	Available bool           `json:"available"`
	OnHost    string         `json:"onHost,omitempty"`
	Uploaded  bool           `json:"uploaded"`
	Live      bool           `json:"live,omitempty" doc:"Taken while the Run was running (a live snapshot), not when its placement stopped: a restore point if its host is lost before the stop's snapshot is uploaded."`
	CreatedAt time.Time      `json:"createdAt"`
}

type listSnapshotsOutput struct {
	Body struct {
		Snapshots []Snapshot `json:"snapshots"`
	} `nameHint:"SnapshotList"`
}

func (s *Server) listSnapshots(ctx context.Context, in *RunPath) (*listSnapshotsOutput, error) {
	p := principal(ctx)
	out := []Snapshot{}
	err := s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		if err := requireRun(ctx, tx, in.ID); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT s.id, s.epoch, s.manifest, s.available,
				CASE WHEN s.host_copy THEN coalesce(h.name, '') ELSE '' END, s.uploaded, s.live, s.created_at
			FROM snapshots s LEFT JOIN hosts h ON h.id = s.host_id WHERE s.run_id = $1 ORDER BY s.epoch, s.created_at`, in.ID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var sn Snapshot
			if err := rows.Scan(&sn.ID, &sn.Epoch, &sn.Manifest, &sn.Available, &sn.OnHost, &sn.Uploaded, &sn.Live, &sn.CreatedAt); err != nil {
				return err
			}
			out = append(out, sn)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	res := &listSnapshotsOutput{}
	res.Body.Snapshots = out
	return res, nil
}

type Host struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Tenant      string            `json:"tenant,omitempty" doc:"The owning tenant's name; empty for a platform host."`
	Pool        string            `json:"pool" doc:"Its pool's current name."`
	PoolID      string            `json:"poolId,omitempty" doc:"Its pool's id."`
	State       string            `json:"state"`
	StateReason string            `json:"stateReason,omitempty"`
	Draining    bool              `json:"draining"`
	Labels      map[string]string `json:"labels"`
	Capacity    proto.Capacity    `json:"capacity"`
	// Allocated and LiveRuns: what its live placements asked for. A tenant
	// sees only its own placements' share of a platform host.
	Allocated      spec.Resources            `json:"allocated"`
	Versions       map[string]any            `json:"versions"`
	Platform       bool                      `json:"platform"`
	LiveRuns       int                       `json:"liveRuns"`
	ProviderID     *string                   `json:"providerId,omitempty"`
	InstanceType   *string                   `json:"instanceType,omitempty" doc:"The instance type the provider launched; absent for a host that registered itself."`
	Zone           *string                   `json:"zone,omitempty" doc:"The availability zone the provider launched it in."`
	Market         *string                   `json:"market,omitempty" enum:"on-demand,spot" doc:"on-demand or spot, as the provider launched it."`
	Volumes        *[]HostVolume             `json:"volumes,omitempty" doc:"The block-storage volumes deleted with it, as the provider reported them (assumed: supplied by an operator for a host from before luxd recorded them); absent while not known, and for a host that registered itself."`
	Network        *HostNetwork              `json:"network,omitempty" doc:"Its network placement as the provider reports it: its own subnets and zone, every subnet of its network with its zone, and its billable public IPv4 addresses. Refreshed on each provider check; absent while not known, and for a host that registered itself."`
	NetClasses     map[string]proto.NetBytes `json:"netClasses,omitempty" doc:"The host's own network transfer (outside any Run), cumulative bytes per billing class and direction: local, zone, region-service, region-public, provider:<region>, provider-global-free, provider-global, internet, unknown. rxDelivered: inbound ahead of every filter, what transfer is priced by. unknown is traffic off the host's subnets with no provider catalog to classify it: not priced. Absent from runners that predate it."`
	StaticNetwork  *StaticNetwork            `json:"staticNetwork,omitempty" doc:"A static host's network catalog, as its operator set it (PUT /v1/hosts/{id}/network). Absent for a tenant viewing a platform host."`
	TransferPrices *DataTransferPrices       `json:"transferPrices,omitempty" doc:"A static host's network transfer prices and public IPv4 charge, as its operator set them or its pool's default when it registered. Absent for a tenant viewing a platform host."`
	LastHeartbeat  *time.Time                `json:"lastHeartbeat,omitempty"`
	Times          map[string]*time.Time     `json:"times" doc:"Its lifecycle. A host whose launch failed has no terminateRequested or terminated: no instance ever ran."`
	Launch         *HostLaunch               `json:"launch,omitempty" doc:"How luxd's launch of it went; absent for a host that registered itself, or one from before launches were recorded."`
	DiskPressure   *proto.DiskPressure       `json:"diskPressure,omitempty" doc:"Present while its runner's low-free-space guard reports disk pressure (lux-runner --disk-low-free): the host takes no new Run until free disk is back at the recovery mark. Absent otherwise, and from runners without the guard."`
	// Placements: on GET /v1/hosts/{id} only, its live placements (the
	// caller's; every tenant's for an operator).
	Placements []HostPlacement `json:"placements,omitempty"`
}

// HostLaunch is a provisioned host's launch, apart from its state: a host
// the provider refused is operationally terminated, with outcome failed.
type HostLaunch struct {
	Outcome     string     `json:"outcome" enum:"requested,launched,failed,abandoned" doc:"requested: asked, no answer yet; launched: an instance started (it may since have ended, never registered or disappeared: see the host's state and reason); failed: the provider refused, no instance ever existed; abandoned: no answer was ever recorded and the row was written off."`
	RequestedAt *time.Time `json:"requestedAt,omitempty"`
	FinishedAt  *time.Time `json:"finishedAt,omitempty" doc:"When the provider answered (launched or failed)."`
	Error       string     `json:"error,omitempty" doc:"The provider's error, for a failed launch."`
}

// HostPlacement is a live placement, seen from its host.
type HostPlacement struct {
	RunID     string         `json:"runId"`
	RunName   string         `json:"runName,omitempty"`
	Tenant    string         `json:"tenant"`
	Epoch     int            `json:"epoch"`
	State     string         `json:"state"`
	Resources spec.Resources `json:"resources"`
	Since     time.Time      `json:"since"`
}

// TenantQuery narrows an operator's request to one tenant (requireKey
// reads it; it is here to be documented). Tenant keys ignore it.
type TenantQuery struct {
	Tenant string `query:"tenant" doc:"Operator keys: only this tenant (id or name). Tenant keys ignore it."`
}

// visibleHosts, for SQL on hosts h with the principal's tenant id as $1:
// tenants see their own hosts and platform hosts; an operator sees every
// host, or, narrowed to a tenant, what that tenant sees.
const visibleHosts = "($1 = '' OR h.tenant_id = $1 OR h.tenant_id IS NULL)"

// visiblePlacements, for SQL on placements pl with $1 as above: a tenant's
// own, or every tenant's for an operator.
const visiblePlacements = "($1 = '' OR pl.tenant_id = $1)"

// Select hostColumns FROM hostsFrom ($1: the principal's tenant id, for
// which of its placements count).
// A platform host's own traffic, catalog and prices are its operator's:
// a tenant that sees the host does not see them.
const hostColumns = `h.id, h.name, coalesce(ht.name, ''), coalesce(hp.name, ''), coalesce(h.pool_id, ''), h.state, ` + hostStateReason + `,
	h.draining, h.labels, h.capacity, h.versions, h.tenant_id IS NULL,
	hl.n, jsonb_build_object('cpus', hl.cpus, 'memory', hl.mem, 'disk', hl.disk),
	h.provider_id, h.instance_type, h.zone, h.market, h.last_heartbeat,
	h.provision_requested_at, h.provisioned_at, h.registered_at, h.first_placement_at, h.last_placement_ended_at,
	h.drain_requested_at, h.terminate_requested_at, h.terminated_at, h.lost_at, h.created_at,
	h.launch_outcome, h.launch_finished_at, ` + hostLaunchError + `, h.volumes, h.disk_pressure, h.network, CASE WHEN $1 = '' OR h.tenant_id = $1 THEN h.host_net_classes END,
	CASE WHEN $1 = '' OR h.tenant_id = $1 THEN h.network_static END, CASE WHEN $1 = '' OR h.tenant_id = $1 THEN h.transfer_prices END`

// hostSeesProviderError, for SQL on hosts h with $1 as visibleHosts: a
// platform host's provider error (account ids, role ARNs) is only for a
// principal that sees platform events ($1 empty: an operator not narrowed to
// a tenant), as for its pool.launch_failed events.
const hostSeesProviderError = `(h.tenant_id IS NOT NULL OR $1 = '')`

const hostLaunchError = `CASE WHEN ` + hostSeesProviderError + ` THEN coalesce(h.launch_error, '') ELSE '' END`

// hostStateReason: the provisioner writes "launch failed: <provider error>"
// as a failed launch's reason, so it is redacted under the same rule.
const hostStateReason = `CASE WHEN h.launch_outcome = 'failed' AND NOT ` + hostSeesProviderError + ` THEN 'launch failed' ELSE h.state_reason END`

const hostsFrom = `hosts h` + hostTenantJoin + hostPoolJoin + hostLoadJoin

// The joins of hostsFrom, so a paged list's keys and counts read only what
// their sort value and filter need (hostSortKeys' from). hl is only read for
// ready and draining hosts' sort values.
const (
	hostTenantJoin = ` LEFT JOIN tenants ht ON ht.id = h.tenant_id`
	hostPoolJoin   = ` LEFT JOIN pools hp ON hp.id = h.pool_id`
	hostLoadJoin   = ` CROSS JOIN LATERAL (SELECT count(*) AS n, coalesce(sum((pl.resources->>'cpus')::float8), 0) AS cpus,
		coalesce(sum((pl.resources->>'memory')::int8), 0) AS mem, coalesce(sum((pl.resources->>'disk')::int8), 0) AS disk
		FROM placements pl WHERE pl.host_id = h.id AND pl.state IN ` + livePlacementStates + ` AND ` + visiblePlacements + `) hl`
	// The same for a sort value, which is NULL unless ready or draining:
	// a one-time filter skips the scan for every other host.
	hostLoadSortJoin = ` CROSS JOIN LATERAL (SELECT count(*) AS n, coalesce(sum((pl.resources->>'cpus')::float8), 0) AS cpus,
		coalesce(sum((pl.resources->>'memory')::int8), 0) AS mem
		FROM placements pl WHERE h.state IN ('ready', 'draining') AND pl.host_id = h.id AND pl.state IN ` + livePlacementStates + ` AND ` + visiblePlacements + `) hl`
)

func scanHost(row pgx.Row) (Host, error) {
	var h Host
	d := hostScanDest(&h)
	if err := row.Scan(d.fields...); err != nil {
		return h, err
	}
	d.finish()
	return h, nil
}

// hostDest is where a row of hostColumns is scanned, and finish fills in
// what is derived from it.
type hostDest struct {
	fields []any
	finish func()
}

func hostScanDest(h *Host) hostDest {
	var t [10]*time.Time
	var outcome *string
	var launched *time.Time
	var launchErr string
	fields := []any{&h.ID, &h.Name, &h.Tenant, &h.Pool, &h.PoolID, &h.State, &h.StateReason, &h.Draining, &h.Labels, &h.Capacity, &h.Versions,
		&h.Platform, &h.LiveRuns, &h.Allocated, &h.ProviderID, &h.InstanceType, &h.Zone, &h.Market, &h.LastHeartbeat,
		&t[0], &t[1], &t[2], &t[3], &t[4], &t[5], &t[6], &t[7], &t[8], &t[9], &outcome, &launched, &launchErr, &h.Volumes, &h.DiskPressure, &h.Network, &h.NetClasses,
		&h.StaticNetwork, &h.TransferPrices}
	return hostDest{fields, func() {
		h.Times = map[string]*time.Time{
			"provisionRequested": t[0], "provisioned": t[1], "registered": t[2], "firstPlacement": t[3],
			"lastPlacementEnded": t[4], "drainRequested": t[5], "terminateRequested": t[6], "terminated": t[7],
			"lost": t[8], "created": t[9],
		}
		if outcome != nil {
			h.Launch = &HostLaunch{Outcome: *outcome, RequestedAt: t[0], FinishedAt: launched, Error: launchErr}
			if *outcome == launchFailed && h.State == "terminated" {
				// Its row was closed, but no instance ever ran to terminate.
				h.Times["terminateRequested"], h.Times["terminated"] = nil, nil
			}
		}
	}}
}

type listHostsInput struct {
	TenantQuery
	PageQuery
	All       string `query:"all" doc:"true to include terminated hosts." example:"true"`
	Pool      string `query:"pool" doc:"Only this pool's hosts."`
	PoolID    string `query:"poolId" doc:"Only the hosts of the pool with this id (names repeat across owners)."`
	State     string `query:"state" doc:"Only hosts in this state: provisioning, ready, draining, lost or terminated; or launch_failed, the terminated hosts whose launch the provider refused (terminated then means the others)."`
	Lifecycle string `query:"lifecycle" enum:"live,ended," doc:"live: hosts not terminated; ended: terminated ones (launch failures included). Implies all."`
	Limit     string `query:"limit" doc:"Hosts per page, 1 to 500 (default 25). limit alone (or offset alone) pages the list too, newest first (sort=created)."`
	Offset    string `query:"offset" doc:"Paged lists: skip this many hosts (a numbered page), instead of a cursor; with next, prev or at it is a 400."`
}

type listHostsOutput struct {
	Body struct {
		Hosts  []Host `json:"hosts"`
		Total  *int   `json:"total,omitempty" doc:"Paged lists: how many hosts match."`
		Offset *int   `json:"offset,omitempty" doc:"Paged lists: how many matching hosts come before this page's first, in its order."`
		Next   string `json:"next,omitempty" doc:"Paged lists: the next page's cursor (?next=)."`
		Prev   string `json:"prev,omitempty" doc:"Paged lists: the previous page's cursor (?prev=)."`
		Page   string `json:"page,omitempty" doc:"Paged lists: this page's own cursor (?at=), to read it again in place."`
	} `nameHint:"HostList"`
}

// launchFailed is hosts.launch_outcome of a launch the provider refused.
const launchFailed = "failed"

// hostFailedSQL: the host row h is a launch the provider refused.
const hostFailedSQL = `(h.state = 'terminated' AND h.launch_outcome IS NOT DISTINCT FROM 'failed')`

// hostSortKeys: GET /v1/hosts' sort keys. A launch-failed host has no
// terminated time and no uptime (no instance ran): they sort last.
var hostSortKeys = map[string]sortKey{
	"name":       {expr: `h.name`, cast: "text", first: "asc", notNull: true},
	"id":         {expr: `h.id`, cast: "text", first: "asc", notNull: true},
	"tenant":     {expr: `ht.name`, cast: "text", first: "asc", from: hostTenantJoin},
	"pool":       {expr: `hp.name`, cast: "text", first: "asc", from: hostPoolJoin},
	"state":      {expr: `CASE WHEN ` + hostFailedSQL + ` THEN 6 ELSE array_position(ARRAY['provisioning', 'ready', 'draining', 'lost', 'terminated'], h.state) END`, cast: "bigint", first: "asc"},
	"runs":       {expr: `CASE WHEN h.state IN ('ready', 'draining') THEN hl.n END`, cast: "bigint", first: "desc", from: hostLoadSortJoin},
	"cpu":        {expr: `CASE WHEN h.state IN ('ready', 'draining') AND (h.capacity->>'cpus')::float8 > 0 THEN hl.cpus / (h.capacity->>'cpus')::float8 END`, cast: "float8", first: "desc", from: hostLoadSortJoin},
	"memory":     {expr: `CASE WHEN h.state IN ('ready', 'draining') AND (h.capacity->>'memory')::float8 > 0 THEN hl.mem / (h.capacity->>'memory')::float8 END`, cast: "float8", first: "desc", from: hostLoadSortJoin},
	"created":    {expr: `h.created_at`, cast: "timestamptz", first: "desc", notNull: true},
	"terminated": {expr: `CASE WHEN NOT ` + hostFailedSQL + ` THEN h.terminated_at END`, cast: "timestamptz", first: "desc"},
	"uptime":     {expr: `CASE WHEN NOT ` + hostFailedSQL + ` THEN extract(epoch FROM coalesce(h.terminated_at, {now}) - h.created_at) END`, cast: "float8", first: "desc"},
	"heartbeat":  {expr: `h.last_heartbeat`, cast: "timestamptz", first: "desc"},
}

// listHosts lists hosts by name: a tenant's own and the platform's, or
// every host for an operator. With sort, a cursor or limit it is paged
// (listHostsPage); without, it is the whole list, as it always was.
func (s *Server) listHosts(ctx context.Context, in *listHostsInput) (*listHostsOutput, error) {
	p := principal(ctx)
	out := &listHostsOutput{}
	out.Body.Hosts = []Host{}
	args := []any{p.TenantID}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := []string{visibleHosts}
	switch in.Lifecycle {
	case "live":
		where = append(where, "h.state <> 'terminated'")
	case "ended":
		where = append(where, "h.state = 'terminated'")
	case "":
		if in.All != "true" && in.State != "terminated" && in.State != "launch_failed" {
			where = append(where, "h.state <> 'terminated'")
		}
	default:
		return nil, errf(http.StatusBadRequest, "bad_request", "lifecycle: live or ended")
	}
	if in.Pool != "" {
		// Not hp.name: a filter on hosts h alone, so a page's count
		// reads hosts only.
		where = append(where, "h.pool_id IN (SELECT id FROM pools WHERE name = "+arg(in.Pool)+")")
	}
	if in.PoolID != "" {
		where = append(where, "h.pool_id = "+arg(in.PoolID))
	}
	switch in.State {
	case "":
	case "launch_failed":
		where = append(where, hostFailedSQL)
	case "terminated":
		where = append(where, "h.state = 'terminated' AND NOT "+hostFailedSQL)
	default:
		where = append(where, "h.state = "+arg(in.State))
	}
	pq := in.PageQuery
	if pq == (PageQuery{Dir: pq.Dir}) && (in.Limit != "" || in.Offset != "") {
		// limit or offset alone pages too, newest first (a dir alone is ignored).
		pq = PageQuery{Sort: "created"}
	}
	pg, paged, err := resolvePaging(pq, hostSortKeys, "created", in.Limit, 25, 500)
	if err != nil {
		return nil, err
	}
	if in.Offset != "" && paged && pg.cursor != nil {
		return nil, errf(http.StatusBadRequest, "bad_request", "offset does not go with next, prev or at")
	}
	err = s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		if !paged {
			rows, err := tx.Query(ctx, `SELECT `+hostColumns+` FROM `+hostsFrom+` WHERE `+strings.Join(where, " AND ")+` ORDER BY h.name, h.id`, args...)
			if err != nil {
				return err
			}
			out.Body.Hosts, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Host, error) { return scanHost(row) })
			return err
		}
		return listHostsPage(ctx, tx, pg, in.Offset, p.TenantID, where, args, out)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// listHostsPage reads one page of hosts, the count of all that match and
// how many precede the page, in one transaction. base holds the filter's
// placeholders; the filter reads hosts h alone. As listRunsPage, the page's
// ids and sort values come first, from hosts h and only the joins the sort
// key needs; then its rows, by id. tenant is the principal's tenant id
// (visibleHosts' $1), which the rows' placements are read under.
func listHostsPage(ctx context.Context, tx pgx.Tx, pg *paging, offset, tenant string, where []string, base []any, out *listHostsOutput) error {
	stamp, err := pageClock(ctx, tx, pg)
	if err != nil {
		return err
	}
	filter := strings.Join(where, " AND ")
	var total int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM hosts h WHERE `+filter, base...).Scan(&total); err != nil {
		return err
	}
	skip := 0
	if offset != "" && pg.cursor == nil {
		n, err := strconv.Atoi(offset)
		if err != nil || n < 0 {
			return errf(http.StatusBadRequest, "bad_request", "offset: a count of hosts")
		}
		skip = n
	}
	q, from, expr := pg.keySource(`hosts h`, stamp, base)
	keyed := filter
	if pg.cursor != nil {
		keyed += " AND " + pg.where(expr, "h.id", q.arg)
	}
	rows, err := tx.Query(ctx, `SELECT h.id AS key_id, `+expr+`::text AS key_value FROM `+from+` WHERE `+keyed+
		` ORDER BY `+pg.order(expr, "h.id", pg.mode == "before")+` LIMIT `+strconv.Itoa(pg.limit+1)+` OFFSET `+strconv.Itoa(skip), q.list...)
	if err != nil {
		return err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[keyRow])
	if err != nil {
		return err
	}
	// How many matching hosts come before the page's first, in its order:
	// its offset, and whether there is a previous page.
	before := skip
	countBefore := func(first keyRow) error {
		c, from, expr := pg.keySource(`hosts h`, stamp, base)
		return tx.QueryRow(ctx, `SELECT count(*) FROM `+from+` WHERE `+filter+` AND `+pg.beforeWhere(expr, "h.id", first, c.arg), c.list...).Scan(&before)
	}
	page, next, prev, self, err := pg.pageLinks(keys, stamp, func(first keyRow) (bool, error) {
		if pg.cursor == nil {
			return skip > 0, nil
		}
		err := countBefore(first)
		return before > 0, err
	})
	if err != nil {
		return err
	}
	if pg.mode == "before" && len(page) > 0 {
		if err := countBefore(page[0]); err != nil {
			return err
		}
	}
	ids := pageIDs(page)
	rows, err = tx.Query(ctx, `SELECT `+hostColumns+` FROM `+hostsFrom+` WHERE h.id = ANY($2)`, tenant, ids)
	if err != nil {
		return err
	}
	loaded, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Host, error) { return scanHost(row) })
	if err != nil {
		return err
	}
	hosts := inPageOrder(ids, loaded, func(h Host) string { return h.ID })
	out.Body.Hosts, out.Body.Total, out.Body.Offset, out.Body.Next, out.Body.Prev, out.Body.Page = hosts, &total, &before, next, prev, self
	return nil
}

type HostResources struct {
	CPUs   float64 `json:"cpus"`
	Memory int64   `json:"memory"`
}

type hostSummaryOutput struct {
	Body struct {
		Live      int           `json:"live" doc:"Hosts not terminated."`
		Capacity  HostResources `json:"capacity" doc:"Of the ready and draining hosts."`
		Allocated HostResources `json:"allocated" doc:"What live placements on the ready and draining hosts hold (a tenant: its own)."`
	} `nameHint:"HostSummary"`
}

// hostSummary is the totals of the hosts GET /v1/hosts lists unfiltered,
// as a sum over its rows' allocated and capacity would give them, in one
// grouped read instead of the whole list.
func (s *Server) hostSummary(ctx context.Context, _ *TenantQuery) (*hostSummaryOutput, error) {
	p := principal(ctx)
	out := &hostSummaryOutput{}
	b := &out.Body
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		const up = `FILTER (WHERE h.state IN ('ready', 'draining'))`
		return tx.QueryRow(ctx, `SELECT count(*),
				coalesce(sum((h.capacity->>'cpus')::float8) `+up+`, 0), coalesce(sum((h.capacity->>'memory')::int8) `+up+`, 0)::bigint,
				coalesce(sum(hl.cpus), 0), coalesce(sum(hl.mem), 0)::bigint
			FROM hosts h`+hostLoadSortJoin+` WHERE `+visibleHosts+` AND h.state <> 'terminated'`, p.TenantID).
			Scan(&b.Live, &b.Capacity.CPUs, &b.Capacity.Memory, &b.Allocated.CPUs, &b.Allocated.Memory)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// HostPath names a host, by id or name.
type HostPath struct {
	ID string `path:"id" doc:"The host's id or name (a name of a host that is not terminated)."`
}

type getHostInput struct {
	HostPath
	TenantQuery
}

type hostOutput struct {
	Body Host
}

// getHost is one host with its live placements.
func (s *Server) getHost(ctx context.Context, in *getHostInput) (*hostOutput, error) {
	p := principal(ctx)
	var h Host
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		id, err := s.resolveHost(ctx, tx, p, in.ID, true)
		if err != nil {
			return err
		}
		if h, err = scanHost(tx.QueryRow(ctx, `SELECT `+hostColumns+` FROM `+hostsFrom+` WHERE h.id = $2`, p.TenantID, id)); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT r.id, r.name, t.name, pl.epoch, pl.state, pl.resources, pl.created_at
			FROM placements pl JOIN runs r ON r.id = pl.run_id JOIN tenants t ON t.id = pl.tenant_id
			WHERE pl.host_id = $2 AND pl.state IN `+livePlacementStates+` AND `+visiblePlacements+`
			ORDER BY pl.created_at`, p.TenantID, id)
		if err != nil {
			return err
		}
		h.Placements, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (HostPlacement, error) {
			var hp HostPlacement
			err := row.Scan(&hp.RunID, &hp.RunName, &hp.Tenant, &hp.Epoch, &hp.State, &hp.Resources, &hp.Since)
			return hp, err
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	return &hostOutput{h}, nil
}

// resolveHost finds a host the principal sees, by id or by name. A name
// names a host that is not terminated (names are reused); with
// terminated, a terminated host is found by id. A name that two visible
// hosts share (an operator's view spans tenants) is ambiguous.
func (s *Server) resolveHost(ctx context.Context, tx pgx.Tx, p Principal, ref string, terminated bool) (string, error) {
	rows, err := tx.Query(ctx, `SELECT h.id FROM hosts h WHERE `+visibleHosts+`
		AND ((h.id = $2 AND ($3 OR h.state <> 'terminated')) OR (h.name = $2 AND h.state <> 'terminated')) LIMIT 2`, p.TenantID, ref, terminated)
	if err != nil {
		return "", err
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	switch {
	case err != nil:
		return "", err
	case len(found) == 0:
		return "", errNotFound
	case len(found) > 1:
		return "", errf(http.StatusConflict, "ambiguous", "more than one host is named %s: use its id, or ?tenant=", ref)
	}
	return found[0], nil
}

type drainHostRequest struct {
	ForceEvict bool `json:"forceEvict,omitempty" doc:"Also stop this host's live Runs so they resume elsewhere. Without it, they finish where they are; only new placements are refused."`
}

type drainHostInput struct {
	HostPath
	TenantQuery
	Body *drainHostRequest
}

type drainHostOutput struct {
	Status int
	Body   struct {
		Draining bool   `json:"draining"`
		Host     string `json:"host" doc:"The host's id."`
	} `nameHint:"HostDrain"`
}

// drainHost stops new placements on a host; with forceEvict, it also
// stops its live Runs so they resume elsewhere, even on a host already
// draining. A tenant drains only its own hosts; an operator, any host.
func (s *Server) drainHost(ctx context.Context, in *drainHostInput) (*drainHostOutput, error) {
	p := principal(ctx)
	stopReason := evictReason(in.Body != nil && in.Body.ForceEvict)
	var hosts []string
	err := retryHostPlacements(ctx, func() error {
		return s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
			id, err := s.resolveHost(ctx, tx, p, in.ID, false)
			if err != nil {
				return err
			}
			// drainHosts writes its events last: lock nothing after it here.
			hosts, err = s.drainHosts(ctx, tx, "drain requested", causeManual, stopReason, "id = $1 AND (tenant_id = $2 OR $3)", id, p.TenantID, p.Operator)
			if err == nil && len(hosts) == 0 {
				return errNotFound
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	s.notifyAll(hosts)
	out := &drainHostOutput{Status: http.StatusAccepted}
	out.Body.Draining, out.Body.Host = true, hosts[0]
	return out, nil
}

// Drain causes, tracked independently in hosts.drain_causes so several can
// coexist. The reaper, the undrain check and the per-pool cap key off
// these; state_reason is display text any path may overwrite.
const (
	causeOutdated  = "outdated"
	causeManual    = "manual" // drainHost, deletePool
	causeScaleDown = "scale-down"
	causePreempt   = "preempt"

	poolRemovedReason = "pool removed"
)

// drainHosts takes hosts out of service (no new placements), adds cause to
// their drain_causes, sets state_reason to reason, and, unless stopReason
// is "" (cordon only), asks their live placements to stop with it (drain
// or preempt: both resume elsewhere, or end a Run whose resumePolicy is
// manual (failed) or never (terminated)), including on hosts already draining;
// where selects them (placeholders from $1). A cordoned host's Runs finish
// where they are: the reaper (static hosts) or the pool's replace path
// (provisioned) takes it once idle. Returns their ids, to notify once the
// transaction commits.
func (s *Server) drainHosts(ctx context.Context, tx pgx.Tx, reason, cause, stopReason, where string, args ...any) ([]string, error) {
	var later laterEvents
	hosts, err := s.drainHostsLater(ctx, tx, &later, reason, cause, stopReason, where, args...)
	if err != nil {
		return nil, err
	}
	return hosts, later.write()
}

// drainHostsLater is drainHosts leaving its events in later, for a caller
// that locks more rows after it.
func (s *Server) drainHostsLater(ctx context.Context, tx pgx.Tx, later *laterEvents, reason, cause, stopReason, where string, args ...any) ([]string, error) {
	var candidates []string
	if stopReason != "" {
		rows, err := tx.Query(ctx, `SELECT id FROM hosts WHERE state <> 'terminated' AND `+where+` ORDER BY id`, args...)
		if err != nil {
			return nil, err
		}
		candidates, err = pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		live, err := livePlacements(ctx, tx, "p.host_id = ANY($1)", candidates)
		if err != nil {
			return nil, err
		}
		runs := make([]string, 0, len(live))
		for _, p := range live {
			runs = append(runs, p.RunID)
		}
		if err := lockReaperRuns(ctx, tx, runs); err != nil {
			return nil, err
		}
		rows, err = tx.Query(ctx, `SELECT host_id FROM (
			SELECT unnest($1::text[]) AS host_id
			UNION SELECT host_id FROM placements WHERE run_id = ANY($2)
		) all_hosts ORDER BY host_id`, candidates, runs)
		if err != nil {
			return nil, err
		}
		allHosts, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		for _, host := range allHosts {
			if err := lockCostHost(ctx, tx, host); err != nil {
				return nil, err
			}
		}
		rows, err = tx.Query(ctx, `SELECT id FROM hosts WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE`, candidates)
		if err != nil {
			return nil, err
		}
		if _, err := pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return nil, err
		}
		// Check membership after the host rows are locked. A host that joins
		// the pool during discovery has no advisory lock in this transaction.
		rows, err = tx.Query(ctx, `SELECT id FROM hosts WHERE state <> 'terminated' AND `+where+` ORDER BY id`, args...)
		if err != nil {
			return nil, err
		}
		eligible, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		candidateSet := make(map[string]bool, len(candidates))
		for _, host := range candidates {
			candidateSet[host] = true
		}
		for _, host := range eligible {
			if !candidateSet[host] {
				return nil, errHostPlacementsChanged
			}
		}
		current, err := livePlacements(ctx, tx, "p.host_id = ANY($1)", candidates)
		if err != nil {
			return nil, err
		}
		locked := make(map[string]bool, len(runs))
		for _, run := range runs {
			locked[run] = true
		}
		for _, p := range current {
			if !locked[p.RunID] {
				return nil, errHostPlacementsChanged
			}
		}
	}
	updateWhere := where
	updateArgs := args
	if stopReason != "" {
		updateWhere = where + fmt.Sprintf(" AND id = ANY($%d)", len(args)+1)
		updateArgs = append(append([]any{}, args...), candidates)
	}
	// fresh: the hosts this cause is new on (locked in id order first, so
	// two drains for one cause cannot both see it new).
	n := len(updateArgs)
	rows, err := tx.Query(ctx, fmt.Sprintf(`WITH old AS (
			SELECT id, $%d = ANY(drain_causes) AS had FROM hosts
			WHERE state <> 'terminated' AND %s ORDER BY id FOR NO KEY UPDATE)
		UPDATE hosts SET draining = true,
			state = CASE WHEN state = 'ready' THEN 'draining' ELSE state END,
			state_reason = $%d,
			drain_causes = CASE WHEN old.had THEN drain_causes ELSE array_append(drain_causes, $%d) END,
			drain_requested_at = coalesce(drain_requested_at, now())
		FROM old WHERE hosts.id = old.id
		RETURNING hosts.id, NOT old.had`, n+2, updateWhere, n+1, n+2), append(updateArgs, reason, cause)...)
	if err != nil {
		return nil, err
	}
	type drained struct {
		ID    string
		Fresh bool
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[drained])
	if err != nil {
		return nil, err
	}
	hosts := make([]string, 0, len(got))
	for _, h := range got {
		hosts = append(hosts, h.ID)
	}
	// An eviction is news where it stops a placement not already stopping.
	evicting := map[string]bool{}
	if stopReason != "" && len(hosts) > 0 {
		rows, err := tx.Query(ctx, `SELECT DISTINCT host_id FROM placements
			WHERE host_id = ANY($1) AND state IN `+livePlacementStates+` AND stop_requested_at IS NULL`, hosts)
		if err != nil {
			return nil, err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			evicting[id] = true
		}
	}
	// One event per new cause or new eviction: draining a drained host
	// again for the same cause says nothing new. Left to later, after the
	// stops, which lock placements: event streams come last (infraevents.go).
	if len(hosts) > 0 && stopReason != "" {
		live, err := livePlacements(ctx, tx, "p.host_id = ANY($1)", hosts)
		if err != nil {
			return nil, err
		}
		for _, p := range live {
			if _, err := s.requestStop(ctx, tx, p.TenantID, p.RunID, stopReason); err != nil {
				return nil, err
			}
		}
	}
	for _, h := range got {
		if !h.Fresh && !evicting[h.ID] {
			continue
		}
		d := map[string]any{"cause": cause, "reason": reason}
		if evicting[h.ID] {
			d["evict"] = true
		}
		later.host(ctx, tx, h.ID, evDrainRequested, d)
	}
	return hosts, nil
}

// scaleDownSeconds is a pool's scale_down_after_s: nil for luxd's default
// (zero), whole seconds otherwise (nil too when under one).
func scaleDownSeconds(d time.Duration) *int {
	if n := int(d / time.Second); n > 0 {
		return &n
	}
	return nil
}

func (s *Server) notifyAll(hosts []string) {
	for _, h := range hosts {
		s.hub.Notify(h)
	}
}

// evictReason is the placements' stop reason for a drain: "drain" with
// forceEvict, or "" for cordon-only (drainHosts then leaves them running).
func evictReason(force bool) string {
	if force {
		return "drain"
	}
	return ""
}

// Pool.HostSizeFrom values.
const (
	HostSizeFromRunning = "running"
	HostSizeFromHistory = "history"
)

// poolReadOnly are the Pool fields luxd reports and a request cannot set.
var poolReadOnly = []string{"platform", "hostSize", "hostSizeFrom", "instanceType", "platforms", "capabilities", "sizes"}

// withHostSizes sets each of pools' host size, from one query.
func withHostSizes(ctx context.Context, tx pgx.Tx, pools []Pool) error {
	ids := make([]string, len(pools))
	for i, pl := range pools {
		ids[i] = pl.ID
	}
	sizes, err := poolHostSizes(ctx, tx, ids)
	if err != nil {
		return err
	}
	for i := range pools {
		if s, ok := sizes[pools[i].ID]; ok {
			pools[i].HostSize, pools[i].HostSizeFrom, pools[i].InstanceType = &s.Size, s.From, s.InstanceType
		}
	}
	return nil
}

// poolInput is putPool's body: a Pool (its schema too, newAPI), decoded
// with unknown fields refused.
type poolInput Pool

func (pl *poolInput) UnmarshalJSON(b []byte) error {
	type plain Pool
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	return dec.Decode((*plain)(pl))
}

// markerOnly: a body with no provider and an isDefault moves only the
// mark. Its other fields must be zero, as a full Pool with only name and
// isDefault set serializes (earlier CLIs sent that); the non-zero ones are
// returned for the refusal. The decoded values are checked, not the keys:
// the decoder matches keys case-insensitively, and absent and zero decode
// alike. platform is checked by putPool against the caller.
func poolMarkerOnly(pl *Pool) (bool, []string) {
	if pl.Provider != "" || pl.IsDefault == nil {
		return false, nil
	}
	var extra []string
	v := reflect.ValueOf(*pl)
	for i, f := range reflect.VisibleFields(v.Type()) {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "name" || name == "isDefault" || slices.Contains(poolReadOnly, name) {
			continue
		}
		fv := v.Field(i)
		if !fv.IsZero() && !(fv.Kind() == reflect.Map && fv.Len() == 0) {
			extra = append(extra, name)
		}
	}
	return true, extra
}

type listPoolsOutput struct {
	Body PoolList `nameHint:"PoolList"`
}

// poolColumns: Select poolColumns FROM pools p LEFT JOIN tenants t ON t.id = p.tenant_id,
// with $1 the reader's tenant ("" for an operator): a platform pool's
// default transfer prices are operator-only, as its hosts' are (hostColumns).
const poolColumns = `p.id, p.name, coalesce(t.name, ''), p.provider, p.template, p.min_hosts, p.max_hosts, p.warm_hosts,
	coalesce(p.scale_down_after_s, 0), p.warm_while_active,
	p.shared, p.tenant_id IS NULL, coalesce(trim_scale(p.hourly_price)::text, ''), coalesce(p.price_currency, ''), p.is_default, p.shape,
	coalesce(p.placement, ''), CASE WHEN $1 = '' OR p.tenant_id = $1 THEN p.transfer_prices END, p.preemptible`

func scanPool(row pgx.Row) (Pool, error) {
	var pl Pool
	var sda int
	var isDefault bool
	err := row.Scan(&pl.ID, &pl.Name, &pl.Tenant, &pl.Provider, &pl.Template, &pl.MinHosts, &pl.MaxHosts, &pl.WarmHosts,
		&sda, &pl.WarmWhileActive, &pl.Shared, &pl.Platform, &pl.HourlyPrice, &pl.Currency, &isDefault, &pl.Shape, &pl.Placement, &pl.TransferPrices,
		&pl.Preemptible)
	pl.ScaleDownAfter.Duration = time.Duration(sda) * time.Second
	pl.IsDefault = &isDefault
	if pl.Shape != nil {
		pl.Sizes = shapeSizes(*pl.Shape)
	}
	return pl, err
}

func (s *Server) listPools(ctx context.Context, _ *TenantQuery) (*listPoolsOutput, error) {
	p := principal(ctx)
	pools := []Pool{}
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+poolColumns+`
			FROM pools p LEFT JOIN tenants t ON t.id = p.tenant_id
			WHERE ($1 = '' OR p.tenant_id = $1 OR p.tenant_id IS NULL) AND NOT p.retired ORDER BY p.name, t.name NULLS FIRST`, p.TenantID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			pl, err := scanPool(rows)
			if err != nil {
				return err
			}
			pools = append(pools, pl)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if err := withHostSizes(ctx, tx, pools); err != nil {
			return err
		}
		return s.withPoolFacts(ctx, tx, pools, p.TenantID)
	})
	if err != nil {
		return nil, err
	}
	out := &listPoolsOutput{}
	out.Body.Pools = pools
	return out, nil
}

// deletePool removes one of the tenant's pools. Its provisioned hosts are
// cordoned and terminated by the provisioner once idle (their provider is
// known from the pool row, kept as `retired`); forceEvict also stops their
// live Runs. Its Runs wait for a pool of that name again.
type deletePoolInput struct {
	TenantQuery
	Name       string `path:"name" doc:"The pool's name."`
	ForceEvict bool   `query:"forceEvict" doc:"Also stop this pool's live Runs so they resume elsewhere, instead of finishing where they are."`
}

func (s *Server) deletePool(ctx context.Context, in *deletePoolInput) (*struct{}, error) {
	p := principal(ctx)
	name := in.Name
	stopReason := evictReason(in.ForceEvict)
	var hosts []string
	err := retryHostPlacements(ctx, func() error {
		return s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
			// The owner's default lock, then (ChangePool) the pool-name lock
			// and the pool row, then its Runs and hosts (drainHosts), and its
			// pool.retired event last, after the drain: the lock order of
			// infraevents.go puts event streams after every row lock.
			if err := lockDefaultPool(ctx, tx, p.TenantID); err != nil {
				return err
			}
			return ChangePool(ctx, tx, &p.TenantID, name, func() error {
				tag, err := tx.Exec(ctx, `UPDATE pools SET retired = true, min_hosts = 0, warm_hosts = 0, max_hosts = 0, is_default = false
					WHERE tenant_id = $1 AND name = $2 AND NOT retired`, p.TenantID, name)
				if err != nil {
					return err
				}
				if tag.RowsAffected() == 0 {
					return errNotFound
				}
				// Provisioned hosts, including those whose launch is in
				// flight (no provider id yet): cordoned now, a launch
				// that completes later lands on a draining host.
				hosts, err = s.drainHosts(ctx, tx, poolRemovedReason, causeManual, stopReason,
					"tenant_id = $1 AND pool_id = (SELECT id FROM pools WHERE tenant_id = $1 AND name = $2) AND (provider_id IS NOT NULL OR provision_requested_at IS NOT NULL)", p.TenantID, name)
				return err
			})
		})
	})
	if err != nil {
		return nil, err
	}
	s.notifyAll(hosts)
	return &struct{}{}, nil
}

// Where a Run's pool came from, in its submitted event's poolFrom.
const (
	poolFromSpec     = "spec"             // the spec named it
	poolFromTenant   = "tenant-default"   // the tenant's default pool
	poolFromPlatform = "platform-default" // the platform's default pool (set by lux_default_pool, in SQL)
	poolFromFallback = "fallback"         // neither is marked: the pool named "default"
)

// resolvedPool is the pool a Run was submitted to. ID is runs.pool_id:
// nil when no active pool has the name (the scheduler binds the Run once
// one does).
type resolvedPool struct {
	Name, From string
	ID         *string
	Platform   bool
}

// ownerLabel is the owner as the submitted event's poolOwner says it.
func (rp resolvedPool) ownerLabel() string {
	switch {
	case rp.ID == nil:
		return ""
	case rp.Platform:
		return "platform"
	default:
		return "tenant"
	}
}

// resolvePool is the pool of a Run whose spec names pool ("" for none), in
// the submitting tenant's scope: the named one, else the tenant's default,
// else the platform's, else "default". A default is that pool row; a name
// is the tenant's pool of that name, else the platform's, as hosts and
// provisioning have always preferred. A poolID is the tenant's active pool
// with that id, else the platform's; none is a 422 unknown_pool, since a
// Run bound to no pool would wait for one forever.
func resolvePool(ctx context.Context, tx pgx.Tx, tenantID, pool, poolID string) (resolvedPool, error) {
	rp := resolvedPool{Name: pool, From: poolFromSpec}
	if poolID != "" {
		err := tx.QueryRow(ctx, `SELECT name, tenant_id IS NULL FROM pools
			WHERE id = $1 AND NOT retired AND (tenant_id = $2 OR tenant_id IS NULL)`, poolID, tenantID).Scan(&rp.Name, &rp.Platform)
		if errors.Is(err, pgx.ErrNoRows) {
			return rp, errf(http.StatusUnprocessableEntity, "unknown_pool", "no pool has id %s", poolID)
		}
		rp.ID = &poolID
		return rp, err
	}
	if pool == "" {
		var id, name, from *string
		if err := tx.QueryRow(ctx, `SELECT pool_id, pool, pool_from FROM lux_default_pool()`).Scan(&id, &name, &from); err != nil {
			return rp, err
		}
		if id != nil {
			return resolvedPool{Name: *name, From: *from, ID: id, Platform: *from == poolFromPlatform}, nil
		}
		rp = resolvedPool{Name: "default", From: poolFromFallback}
	}
	var platform *bool
	if err := tx.QueryRow(ctx, `SELECT pool_id, platform FROM lux_pool_id($1)`, rp.Name).Scan(&rp.ID, &platform); err != nil {
		return rp, err
	}
	rp.Platform = platform != nil && *platform
	return rp, nil
}

// checkTemplateTags refuses an EC2 template's tags that are not a string
// map (null included), or that set a lux:* key: lux tags every instance itself (lux:pool,
// lux:host, …) and finds a pool's instances by those tags.
func checkTemplateTags(raw any) error {
	tags, isMap := raw.(map[string]any)
	if !isMap {
		return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.tags must be an object of strings, got %T", raw)
	}
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		if _, isString := tags[k].(string); !isString {
			return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.tags.%s must be a string, got %T", k, tags[k])
		}
		if strings.HasPrefix(strings.ToLower(k), "lux:") {
			return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.tags.%s: lux:* tags are set by lux", k)
		}
	}
	return nil
}

// maxFallbackInstanceTypes bounds a launch's RunInstances attempts to
// (1 + this) × the pool's subnets.
const maxFallbackInstanceTypes = 4

// checkFallbackInstanceTypes refuses an EC2 template's fallbackInstanceTypes
// unless it is an array of at most maxFallbackInstanceTypes distinct,
// non-empty strings, none of them the template's instanceType, which must be
// set: the fallbacks are tried after it.
func checkFallbackInstanceTypes(raw, primary any) error {
	list, isList := raw.([]any)
	if !isList {
		return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes must be an array of strings, got %T", raw)
	}
	if len(list) == 0 {
		return nil
	}
	instanceType, _ := primary.(string)
	if instanceType == "" {
		return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes needs template.instanceType: the fallbacks are tried after it")
	}
	if len(list) > maxFallbackInstanceTypes {
		return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes has %d entries; at most %d", len(list), maxFallbackInstanceTypes)
	}
	seen := map[string]bool{}
	for i, v := range list {
		s, isString := v.(string)
		if !isString || s == "" {
			return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes[%d] must be a non-empty string, got %#v", i, v)
		}
		if s == instanceType {
			return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes[%d] %q is the instanceType", i, s)
		}
		if seen[s] {
			return errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes[%d] %q is listed twice", i, s)
		}
		seen[s] = true
	}
	return nil
}

// putPool creates or updates one of the tenant's pools.
type poolBody struct {
	TenantQuery
	Body poolInput
}

func (s *Server) putPool(ctx context.Context, in *poolBody) (*poolBody, error) {
	p := principal(ctx)
	pl := Pool(in.Body)
	// platform is read-only, but a round-tripped Pool carries it: accept
	// it when it says what the caller's pool is. false and absent decode
	// alike, so only a platform claim from a tenant's scope is refused.
	if pl.Platform && p.TenantID != "" {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "platform: true, but this pool is the tenant's; platform pools are an operator's without a tenant")
	}
	if marker, extra := poolMarkerOnly(&pl); marker && pl.Name != "" && (p.TenantID != "" || p.Operator) {
		if len(extra) > 0 {
			return nil, errf(http.StatusUnprocessableEntity, "invalid_pool",
				"without provider, a body only marks the default: name and isDefault, other fields absent or zero (got also %s); to change the pool's settings, give provider and all of them",
				strings.Join(extra, ", "))
		}
		return s.markDefaultPool(ctx, p.TenantID, pl.Name, *pl.IsDefault)
	}
	if p.TenantID == "" {
		return nil, errf(http.StatusBadRequest, "tenant_required", "an operator key must name a tenant: ?tenant=<id or name>")
	}
	if pl.Name == "" || (pl.Provider != "static" && pl.Provider != "ec2") {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "name and provider (static | ec2) are required")
	}
	if ValidPoolName(pl.Name) != nil {
		// A pool stored before the rule may keep its name.
		var owner *string
		if p.TenantID != "" {
			owner = &p.TenantID
		}
		if err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error { return CheckPoolName(ctx, tx, owner, pl.Name) }); err != nil {
			if pne := (*PoolNameError)(nil); errors.As(err, &pne) {
				return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "%s", err.Error())
			}
			return nil, err
		}
	}
	if pl.Shared {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "only platform pools can be shared (luxd admin create-pool --shared)")
	}
	if pl.Provider == "ec2" {
		if raw, present := pl.Template["tags"]; present {
			if err := checkTemplateTags(raw); err != nil {
				return nil, err
			}
		}
		if raw, present := pl.Template["userData"]; present {
			ud, isString := raw.(string)
			if !isString {
				return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "template.userData must be a string, got %T", raw)
			}
			if !hostboot.ValidUserData(ud) {
				return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "template.userData %q: want ignition, script or env", ud)
			}
		}
		// A JSON boolean only: "true" or 1 would read as false at launch and
		// leave nested Runs waiting on hosts that never offer it.
		if raw, present := pl.Template["nestedContainers"]; present {
			if _, isBool := raw.(bool); !isBool {
				return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "template.nestedContainers must be true or false, got %T", raw)
			}
		}
		if raw, present := pl.Template["fallbackInstanceTypes"]; present {
			if err := checkFallbackInstanceTypes(raw, pl.Template["instanceType"]); err != nil {
				return nil, err
			}
		}
	} else if _, present := pl.Template["nestedContainers"]; present {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool",
			"template.nestedContainers is for ec2 pools; a static host offers nested containers with lux-runner --nested")
	} else if _, present := pl.Template["fallbackInstanceTypes"]; present {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "template.fallbackInstanceTypes is for ec2 pools")
	}
	if err := ValidPoolPrice(pl.Provider, pl.HourlyPrice, pl.Currency); err != nil {
		return nil, err
	}
	if err := ValidPoolTransferPrices(pl.Provider, pl.TransferPrices); err != nil {
		return nil, err
	}
	if err := CheckPoolShape(ctx, s.db, pl.Provider, pl.Template, pl.Shape); err != nil {
		return nil, err
	}
	if err := ValidPlacement(pl.Placement); err != nil {
		return nil, err
	}
	if pl.Template == nil {
		pl.Template = map[string]any{}
	}
	sda := scaleDownSeconds(pl.ScaleDownAfter.Duration)
	if pl.ScaleDownAfter.Duration < 0 || pl.ScaleDownAfter.Duration > 0 && sda == nil {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "scaleDownAfter must be at least 1s")
	}
	// A pool this set creates gets newID, which its check's lux:pool-id
	// tag carries; an existing one keeps its own.
	newID := ids.New(ids.Pool)
	checkedID, err := CheckPoolTemplate(ctx, s.db, s.cfg.Providers, p.TenantID, pl.Name, newID, pl.Provider, pl.Template, pl.Preemptible)
	if err != nil {
		return nil, err
	}
	var out Pool
	err = s.db.Tx(ctx, store.Tenant(p.TenantID), func(tx pgx.Tx) error {
		err := SavePool(ctx, tx, p.TenantID, pl.Name, pl.IsDefault, func() error {
			preemptible, err := SavePoolPreemptible(ctx, tx, p.TenantID, pl.Name, pl.Provider, pl.Template, pl.Preemptible)
			if err != nil {
				return err
			}
			var storedID string
			err = tx.QueryRow(ctx, `INSERT INTO pools (id, tenant_id, name, provider, template, min_hosts, max_hosts, warm_hosts,
					scale_down_after_s, warm_while_active, hourly_price, price_currency, shape, placement, transfer_prices, preemptible)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, nullif($11, '')::numeric, nullif($12, ''), $13, nullif($14, ''), $15, $16)
				ON CONFLICT (coalesce(tenant_id, ''), name) DO UPDATE SET provider = EXCLUDED.provider, template = EXCLUDED.template,
					min_hosts = EXCLUDED.min_hosts, max_hosts = EXCLUDED.max_hosts, warm_hosts = EXCLUDED.warm_hosts,
					scale_down_after_s = EXCLUDED.scale_down_after_s, warm_while_active = EXCLUDED.warm_while_active,
					hourly_price = EXCLUDED.hourly_price, price_currency = EXCLUDED.price_currency, shape = EXCLUDED.shape,
					placement = EXCLUDED.placement, transfer_prices = EXCLUDED.transfer_prices, preemptible = EXCLUDED.preemptible,
					`+PoolRevive+` RETURNING id`,
				newID, p.TenantID, pl.Name, pl.Provider, pl.Template, pl.MinHosts, pl.MaxHosts, pl.WarmHosts,
				sda, pl.WarmWhileActive, pl.HourlyPrice, pl.Currency, pl.Shape, pl.Placement, pl.TransferPrices, preemptible).Scan(&storedID)
			if err != nil {
				return err
			}
			return ConfirmCheckedPool(pl.Name, storedID, checkedID)
		})
		if err != nil {
			return err
		}
		out, err = readPool(ctx, tx, p.TenantID, pl.Name)
		return err
	})
	if err != nil {
		return nil, err
	}
	s.Kick()
	return &poolBody{Body: poolInput(out)}, nil
}

// markDefaultPool marks (or clears) one of the tenant's pools as its
// default, or, tenantID "" (an operator), a platform pool as the
// platform's, and changes nothing else about it.
func (s *Server) markDefaultPool(ctx context.Context, tenantID, name string, mark bool) (*poolBody, error) {
	var out Pool
	scope := store.Tenant(tenantID)
	if tenantID == "" {
		scope = store.System()
	}
	err := s.db.Tx(ctx, scope, func(tx pgx.Tx) error {
		if err := SetDefaultPool(ctx, tx, tenantID, name, mark); err != nil {
			return err
		}
		var err error
		out, err = readPool(ctx, tx, tenantID, name)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &poolBody{Body: poolInput(out)}, nil
}

// lockDefaultPool serializes changes to an owner's default mark (tenantID
// "" for the platform's), taken before any pool row is touched: a second
// mark then reads the first one's result, and moves the mark rather than
// failing on pools_one_default.
func lockDefaultPool(ctx context.Context, tx pgx.Tx, tenantID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('default-pool:' || $1, 0))`, tenantID)
	return err
}

// PoolRevive ends a pool upsert's DO UPDATE SET: re-creating a retired
// pool brings it back without the default mark it had.
const PoolRevive = `is_default = pools.is_default AND NOT pools.retired, retired = false`

// SavePool runs upsert, which creates or replaces the pool name of
// tenantID's ("" a platform pool), and then sets its default mark unless
// mark is nil, in ChangePool, so the pool's event records both. A mark
// taken off another pool is that pool's config_changed event. Lock order:
// the owner's default lock (only with a mark) before ChangePool's
// pool-name lock and row, as in deletePool; then the other pool's row,
// in the marking statement; event streams last.
func SavePool(ctx context.Context, tx pgx.Tx, tenantID, name string, mark *bool, upsert func() error) error {
	if mark != nil {
		if err := lockDefaultPool(ctx, tx, tenantID); err != nil {
			return err
		}
	}
	var owner *string
	if tenantID != "" {
		owner = &tenantID
	}
	var unmarked []string
	err := ChangePool(ctx, tx, owner, name, func() error {
		if err := upsert(); err != nil || mark == nil {
			return err
		}
		var err error
		unmarked, err = markPools(ctx, tx, tenantID, name, *mark)
		return err
	})
	if err != nil {
		return err
	}
	for _, id := range unmarked {
		if err := poolEvent(ctx, tx, id, evConfigChanged, map[string]any{"created": false,
			"changes": map[string]any{"isDefault": map[string]any{"old": true, "new": false}}}); err != nil {
			return err
		}
	}
	return nil
}

// SetDefaultPool marks the pool name as its owner's default (tenantID ""
// for the platform's), or clears it, changing nothing else: SavePool with
// no upsert.
func SetDefaultPool(ctx context.Context, tx pgx.Tx, tenantID, name string, mark bool) error {
	return SavePool(ctx, tx, tenantID, name, &mark, func() error { return nil })
}

// markPools sets name's mark, clearing the previous one in the same
// statement (pools_one_default is checked at its end), and returns the ids
// of the other pools it took a mark off. A retired pool, or none of that
// name, is a 404. The caller holds the owner's default lock.
func markPools(ctx context.Context, tx pgx.Tx, tenantID, name string, mark bool) ([]string, error) {
	const owner = `tenant_id IS NOT DISTINCT FROM nullif($1, '')`
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pools WHERE `+owner+` AND name = $2 AND NOT retired)`,
		tenantID, name).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, errf(http.StatusNotFound, "not_found", "no pool %q", name)
	}
	if !mark {
		_, err := tx.Exec(ctx, `UPDATE pools SET is_default = false WHERE `+owner+` AND name = $2`, tenantID, name)
		return nil, err
	}
	// A retired pool is never marked, and loses a mark it kept (a removal
	// that raced a mark before both took the lock), which would otherwise
	// hold pools_one_default against every later mark.
	rows, err := tx.Query(ctx, `UPDATE pools SET is_default = (name = $2 AND NOT retired)
		WHERE `+owner+` AND (name = $2 OR is_default)
		RETURNING id, name <> $2 AND NOT is_default`, tenantID, name)
	if err != nil {
		return nil, err
	}
	var unmarked []string
	var id string
	var cleared bool
	_, err = pgx.ForEachRow(rows, []any{&id, &cleared}, func() error {
		if cleared {
			unmarked = append(unmarked, id)
		}
		return nil
	})
	return unmarked, err
}

func readPool(ctx context.Context, tx pgx.Tx, tenantID, name string) (Pool, error) {
	return scanPool(tx.QueryRow(ctx, `SELECT `+poolColumns+` FROM pools p LEFT JOIN tenants t ON t.id = p.tenant_id
		WHERE p.tenant_id IS NOT DISTINCT FROM nullif($1, '') AND p.name = $2`, tenantID, name))
}

type renamePoolInput struct {
	TenantQuery
	Name  string `path:"name" doc:"The pool's current name."`
	Owner string `query:"owner" enum:"platform" doc:"platform: the platform's pool of that name (operators)."`
	Body  struct {
		Name string `json:"name" doc:"The new name."`
	}
}

// renamePool is UPDATE pools SET name for one pool id; nothing refers to
// a pool by name, so nothing else changes.
func (s *Server) renamePool(ctx context.Context, in *renamePoolInput) (*poolBody, error) {
	p := principal(ctx)
	tenantID := p.TenantID
	if in.Owner == "platform" {
		if !p.Operator {
			return nil, errf(http.StatusForbidden, "forbidden", "platform pools are the operators'")
		}
		tenantID = ""
	}
	to := in.Body.Name
	if err := ValidPoolName(to); err != nil {
		return nil, errf(http.StatusUnprocessableEntity, "invalid_pool", "%s", err.Error())
	}
	var out Pool
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		// ChangePool's pool-name locks, both names in one order.
		for _, n := range slices.Sorted(slices.Values([]string{in.Name, to})) {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('pool-name:' || $1 || '/' || $2, 0))`, tenantID, n); err != nil {
				return err
			}
		}
		var id string
		err := tx.QueryRow(ctx, `UPDATE pools SET name = $3
			WHERE coalesce(tenant_id, '') = $1 AND name = $2 AND NOT retired RETURNING id`, tenantID, in.Name, to).Scan(&id)
		var pe *pgconn.PgError
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return errNotFound
		case errors.As(err, &pe) && pe.Code == "23505":
			return errf(http.StatusConflict, "pool_exists", "a pool named %s exists", to)
		case err != nil:
			return err
		}
		if err := poolEvent(ctx, tx, id, evRenamed, map[string]any{"from": in.Name, "to": to}); err != nil {
			return err
		}
		out, err = readPool(ctx, tx, tenantID, to)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &poolBody{Body: poolInput(out)}, nil
}
