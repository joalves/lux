package runner

import (
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// runState is what the runner keeps on disk per Run, so a restarted runner
// knows what its containers and volumes are. Never holds secrets.
type runState struct {
	RunID    string `json:"runId"`
	TenantID string `json:"tenantId"`
	Epoch    int    `json:"epoch"`
	// Phase of the current placement: assigned | started | exited | reported
	Phase string      `json:"phase"`
	Net   netBaseline `json:"net,omitempty"`
	// The snapshot the local state volumes currently hold (after an exit),
	// and its epoch. A resume from that snapshot here moves nothing.
	VolumesSnapshot string `json:"volumesSnapshot,omitempty"`
	VolumesEpoch    int    `json:"volumesEpoch,omitempty"`
	// The Run's volumes as of the current placement.
	Volumes []volumeRef `json:"volumes"`
	// EngineVolumes are the runner's own, for nested engines' stores
	// (nested.go): mounted and sized like Volumes, never snapshotted, never
	// artifact sources.
	EngineVolumes []volumeRef `json:"engineVolumes,omitempty"`
	Image         string      `json:"image"`
	// Container is the id of the container this placement created.
	Container string `json:"container,omitempty"`
	// Cpuset: the CPUs this placement's container is pinned to (cpu-list
	// form), with --cpuset. A restarted runner counts it as held.
	Cpuset string `json:"cpuset,omitempty"`
	// Times, unix ms, for status reports.
	Times map[string]int64 `json:"times,omitempty"`
	// Exit, once known.
	Exit *exitRecord `json:"exit,omitempty"`
	// StopReason from luxd, if any.
	StopReason string `json:"stopReason,omitempty"`
	// ReclaimKillAt: unix ms when a spot reclamation's SIGKILL is due, set
	// at the first notice's receipt and never moved.
	ReclaimKillAt int64 `json:"reclaimKillAt,omitempty"`
	// ReleasePending: a spot placement's snapshot (output, artifacts) is
	// reported, and its container and workload volumes must be removed
	// before its end is: luxd frees its disk at that report.
	ReleasePending bool `json:"releasePending,omitempty"`
	// Stale: luxd fenced this placement off; do not report or upload.
	Stale bool `json:"stale,omitempty"`
	// Egress, as applied: re-applied when a restarted runner re-adopts a
	// running container (the nftables table starts empty). Unrestricted
	// Runs have none.
	Egress *egressState `json:"egress,omitempty"`
	// Spec is the Run's spec, without secret values: what a placement
	// re-adopted after a runner restart (which has no assignment) goes by.
	Spec *spec.RunSpec `json:"spec,omitempty"`
	// User is who the workload runs as ("uid:gid"), and GitBases each
	// repository's clone or last synced commit: a live diff's, after a
	// runner restart too.
	User     string            `json:"user,omitempty"`
	GitBases map[string]string `json:"gitBases,omitempty"`
	// SyncBases: each repository's last commit fetched into its checkout
	// (a clone, or any sync that did not fail): the next sync's bundle
	// leaves out its history. Never a live diff's base.
	SyncBases map[string]string `json:"syncBases,omitempty"`
	// ShimSyncModes: the lux-shim this placement's container started with
	// applies a sync's mode. Absent (false) in a state an older runner
	// wrote: its container's shim is then not known to.
	ShimSyncModes bool `json:"shimSyncModes,omitempty"`
	// Registry is where the placement's registry proxy leads, nil without
	// one. Never its scope, which has a token.
	Registry *proto.AssignRegistry `json:"registry,omitempty"`
	// LastExitAt, unix ms, for host-local TTL.
	LastExitAt int64 `json:"lastExitAt,omitempty"`
	// LiveSnapshotSec: the assignment's (live snapshots), kept for a
	// placement re-adopted after a runner restart.
	LiveSnapshotSec int64 `json:"liveSnapshotSec,omitempty"`
	// OOMKillsReported: the highest memory.oom_kill count of this
	// placement luxd has acked, so a re-read output file reports no more.
	OOMKillsReported int64 `json:"oomKillsReported,omitempty"`
}

type volumeRef struct {
	Name   string `json:"name"`   // spec name
	Volume string `json:"volume"` // podman volume
	Path   string `json:"path"`
	Kind   string `json:"kind"`
}

type exitRecord struct {
	Code      int    `json:"code"`
	Reason    string `json:"reason"`
	Message   string `json:"message,omitempty"`
	OutputSeq int64  `json:"outputSeq"`
	Failed    bool   `json:"failed,omitempty"`
	// From the shim's exit file, for ranOutOfMemory only.
	shimReported bool
	signal       string
	memoryOOM    *int64
}

func readRunState(dir string) (*runState, error) {
	b, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err != nil {
		return nil, err
	}
	var s runState
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func writeRunState(dir string, s *runState) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, "state.json"), b, 0o600)
}

// writeFileAtomic replaces path with b: readers see the old or the new
// contents, never a partial file.
func writeFileAtomic(path string, b []byte, perm os.FileMode) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, perm); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// pendingUpload is a blob waiting to be uploaded, persisted beside it.
type pendingUpload struct {
	BlobID string `json:"blobId"`
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	Done   bool   `json:"done"`
}

// snapshotRecord is a placement's snapshot's blobs (named by the snapshot
// id), or one published artifact's (named by the artifact id).
type snapshotRecord struct {
	// MoveStop is the snapshot manifest's runner decision; the disk guard reads it.
	MoveStop string          `json:"moveStop,omitempty"`
	RunID    string          `json:"runId"`
	Epoch    int             `json:"epoch"`
	Uploads  []pendingUpload `json:"uploads"`
	// Discard: its Run's local copy was removed; delete the files once the
	// last uploads finish.
	Discard bool  `json:"discard,omitempty"`
	Created int64 `json:"created"`
	// Reported: luxd has the snapshot.done that lists these blobs. Before
	// that, luxd answers an upload with 404 (it does not know the blob
	// yet), which must not count as done.
	Reported bool `json:"reported,omitempty"`
	// Published, on a published artifact's record (named by its artifact
	// id): the report, once its one blob is written.
	Published  *proto.ArtifactPublished `json:"published,omitempty"`
	Checkpoint *proto.CheckpointReady   `json:"checkpoint,omitempty"`
	// Live, on a live snapshot's record (livesnapshot.go): its manifest,
	// for the report sent again after a runner restart. Never the
	// placement's final state; its files go once uploaded (Discard).
	Live *proto.Manifest `json:"live,omitempty"`
}

type egressState struct {
	Unrestricted bool              `json:"unrestricted,omitempty"`
	Interface    string            `json:"interface"`
	Gateway      string            `json:"gateway"`
	Rules        []spec.EgressRule `json:"rules"`
	// HTTPS: hosts the registry proxy dials, allowed on TCP port 443 only.
	HTTPS []string `json:"https,omitempty"`
}
