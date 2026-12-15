package runner

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/marcioapm/lux/internal/gitws"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/shim"
)

// coldResumeFixture is a syncFixture whose Run was cloned on another host
// (its checkout on the restored workspace volume) and is now resumed on
// this one, which has no mirror of the repository; main has moved on.
func coldResumeFixture(t *testing.T) (f *syncFixture, checkout, base, tip string) {
	t.Helper()
	f = newSyncFixture(t, `true`)
	ws := filepath.Join(t.TempDir(), "ws")
	checkout = filepath.Join(ws, "app")
	base = gitOut(t, f.bare, "rev-parse", "main")
	if _, err := gitws.New(t.TempDir()).Materialize(context.Background(), gitws.Repo{Tenant: "t1", Name: "app", URL: f.bare, Ref: "main"}, checkout); err != nil {
		t.Fatal(err)
	}
	tree := gitOut(t, f.bare, "rev-parse", "main^{tree}")
	tip = gitOut(t, f.bare, "-c", "user.name=t", "-c", "user.email=t@t", "commit-tree", tree, "-p", base, "-m", "two")
	gitOut(t, f.bare, "update-ref", "refs/heads/main", tip)
	f.p.r.mounts.Store(volumeName("run_x", "w"), ws)
	f.p.state.Volumes = []volumeRef{{Name: "w", Volume: volumeName("run_x", "w"), Path: "/w", Kind: "state"}}
	f.p.state.GitBases = map[string]string{"app": base}
	return f, checkout, base, tip
}

func mirrorsIn(t *testing.T, f *syncFixture) []string {
	t.Helper()
	entries, _ := os.ReadDir(filepath.Join(f.p.r.cfg.DataDir, "data", "mirrors"))
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A resume's sync on a host with no mirror is bundled from the restored
// checkout: no mirror is cloned, and lux-shim sync then moves the checkout
// as it would have from a mirror's bundle, a dirty one reset with its
// tracked change in refs/lux/pre-sync and its untracked file kept.
func TestColdResumeSyncUsesTheRestoredCheckout(t *testing.T) {
	f, checkout, base, tip := coldResumeFixture(t)
	ctx := context.Background()
	os.WriteFile(filepath.Join(checkout, "a.txt"), []byte("mine\n"), 0o644)
	os.WriteFile(filepath.Join(checkout, "notes"), []byte("untracked\n"), 0o644)
	args, failed := f.p.prepareResumeSync(ctx, f.sp, []proto.SyncRef{{Repo: "app", Ref: "main"}})
	if args == nil || len(failed) != 0 {
		t.Fatalf("%+v %+v", args, failed)
	}
	a := args.Repos[0]
	if a.Commit != tip || a.Branch != "main" || a.Base != base || a.Path != "/w/app" {
		t.Fatalf("sync args: %+v", a)
	}
	if m := mirrorsIn(t, f); len(m) != 0 {
		t.Fatalf("a mirror was made: %v", m)
	}
	// (What the bundle and its fetch carry: gitws's
	// TestColdResumeSyncFetchesOnlyWhatTheCheckoutLacks; a.Base == base
	// above is its prerequisite.)
	// lux-shim sync, as in the container: the paths are the host's here.
	a.Path = checkout
	a.Bundle = filepath.Join(f.p.r.cfg.DataDir, "rt", strings.TrimPrefix(a.Bundle, proto.ShimRunDir+"/"))
	res := shim.SyncRepos(ctx, proto.SyncArgs{Repos: []proto.SyncRepo{a}})[0]
	if res.Status != "reset" || !res.Dirty || res.From != base || res.To != tip || res.Saved != "refs/lux/pre-sync" {
		t.Fatalf("sync: %+v", res)
	}
	if b, _ := os.ReadFile(filepath.Join(checkout, "notes")); string(b) != "untracked\n" {
		t.Fatalf("untracked file: %q", b)
	}
	if saved := gitOut(t, checkout, "show", "refs/lux/pre-sync:a.txt"); saved != "mine" {
		t.Fatalf("saved: %q", saved)
	}
}

// A sync of a running Run never reads its checkout (the workload may be
// changing it): it goes through the mirror, as before. So does a resume's
// whose checkout cannot be resolved inside its volume.
func TestOnlyAResumeSyncUsesTheCheckout(t *testing.T) {
	t.Run("running", func(t *testing.T) {
		f, _, _, tip := coldResumeFixture(t)
		args, failed := f.p.prepareSync(context.Background(), f.sp, []proto.SyncRef{{Repo: "app", Ref: "main"}}, "s1", false)
		if args == nil || len(failed) != 0 || args.Repos[0].Commit != tip {
			t.Fatalf("%+v %+v", args, failed)
		}
		if m := mirrorsIn(t, f); len(m) != 1 {
			t.Fatalf("mirrors: %v", m)
		}
	})
	t.Run("checkout a symlink", func(t *testing.T) {
		f, checkout, _, tip := coldResumeFixture(t)
		moved := filepath.Join(t.TempDir(), "elsewhere")
		os.Rename(checkout, moved)
		os.Symlink(moved, checkout)
		args, failed := f.p.prepareResumeSync(context.Background(), f.sp, []proto.SyncRef{{Repo: "app", Ref: "main"}})
		if args == nil || len(failed) != 0 || args.Repos[0].Commit != tip {
			t.Fatalf("%+v %+v", args, failed)
		}
		if m := mirrorsIn(t, f); len(m) != 1 {
			t.Fatalf("mirrors: %v", m)
		}
	})
}
