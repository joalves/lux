package gitws

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/shim"
)

// coldResume is a Run's checkout cloned on one host (through that host's
// mirror), and the remote moved on since: what a resume on another host,
// with no mirror, finds in its restored volume.
func coldResume(t *testing.T) (bare, dir, base string, cold *Manager) {
	t.Helper()
	bare, base = remote(t)
	dir = filepath.Join(t.TempDir(), "repos", "r")
	if _, err := New(t.TempDir()).Materialize(context.Background(), Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, dir); err != nil {
		t.Fatal(err)
	}
	return bare, dir, base, New(t.TempDir())
}

// noMirror: the cold host still has no mirror, nor anything left of the
// seeded scratch repositories.
func noMirror(t *testing.T, m *Manager) {
	t.Helper()
	if got := m.Mirrors(); len(got) != 0 {
		t.Fatalf("mirrors: %v", got)
	}
	entries, _ := os.ReadDir(m.mirrors)
	if len(entries) != 0 {
		t.Fatalf("left in the mirrors directory: %v", entries)
	}
}

func syncWith(t *testing.T, dir, ref string, tg Target, bundle string) proto.SyncResult {
	t.Helper()
	return shim.SyncRepos(context.Background(), proto.SyncArgs{Repos: []proto.SyncRepo{{Name: "r", Path: dir, Ref: ref,
		Commit: tg.Commit, Branch: tg.Branch, Bundle: bundle, Base: tg.Base}}})[0]
}

// A resume's sync on a host with no mirror bundles from the restored
// checkout: no mirror is cloned, the bundle is what one through a mirror
// would be (commit, branch, prerequisite), and lux-shim sync applies it
// with today's rule: tracked changes saved as refs/lux/pre-sync and reset,
// untracked files kept; diverged history reset with the local commit saved.
func TestColdResumeSyncBundlesFromTheCheckout(t *testing.T) {
	bare, dir, base, cold := coldResume(t)
	ctx := context.Background()
	r := Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}
	c2 := pushCommit(t, bare, "a.txt", "two\n")
	read := func(p string) string { b, _ := os.ReadFile(filepath.Join(dir, p)); return string(b) }

	// Dirty: a tracked change and an untracked file.
	os.WriteFile(filepath.Join(dir, "a.txt"), []byte("mine\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("untracked\n"), 0o644)
	bundle := filepath.Join(t.TempDir(), "r.bundle")
	tg, err := cold.SyncBundleFrom(ctx, r, base, dir, bundle)
	if err != nil || !tg.Seeded || tg.Commit != c2 || tg.Branch != "main" || tg.Base != base {
		t.Fatalf("seeded: %+v %v", tg, err)
	}
	noMirror(t, cold)
	// What a mirror would have bundled.
	warm := New(t.TempDir())
	want, err := warm.SyncBundle(ctx, r, base, filepath.Join(t.TempDir(), "w.bundle"))
	if err != nil || want.Commit != tg.Commit || want.Branch != tg.Branch || want.Base != tg.Base || want.Seeded {
		t.Fatalf("through a mirror: %+v %v, seeded %+v", want, err, tg)
	}
	if heads := gitRun(t, dir, "bundle", "list-heads", bundle); heads != c2+" refs/lux/sync" {
		t.Fatalf("heads: %q", heads)
	}
	res := syncWith(t, dir, "main", tg, bundle)
	if res.Status != "reset" || !res.Dirty || res.Diverged || res.From != base || res.To != c2 || res.Saved != "refs/lux/pre-sync" {
		t.Fatalf("dirty: %+v", res)
	}
	if saved := gitRun(t, dir, "show", "refs/lux/pre-sync:a.txt"); saved != "mine" || read("a.txt") != "two\n" || read("notes.txt") != "untracked\n" {
		t.Fatalf("after reset: saved %q, a.txt %q, notes.txt %q", saved, read("a.txt"), read("notes.txt"))
	}

	// Diverged: a local commit the remote lacks, the remote moved on. The
	// base luxd knows is the last sync's.
	os.WriteFile(filepath.Join(dir, "c.txt"), []byte("local\n"), 0o644)
	gitRun(t, dir, "add", "c.txt")
	gitRun(t, dir, "commit", "-qm", "local")
	local := gitRun(t, dir, "rev-parse", "HEAD")
	c3 := pushCommit(t, bare, "b.txt", "bee\n")
	bundle = filepath.Join(t.TempDir(), "r2.bundle")
	if tg, err = cold.SyncBundleFrom(ctx, r, c2, dir, bundle); err != nil || !tg.Seeded || tg.Commit != c3 || tg.Base != c2 {
		t.Fatalf("seeded, diverged: %+v %v", tg, err)
	}
	res = syncWith(t, dir, "main", tg, bundle)
	if res.Status != "reset" || res.Dirty || !res.Diverged || res.From != local || res.To != c3 ||
		gitRun(t, dir, "rev-parse", "refs/lux/pre-sync") != local || read("notes.txt") != "untracked\n" {
		t.Fatalf("diverged: %+v", res)
	}

	// Already at the commit: up to date, a valid bundle of the commit alone.
	bundle = filepath.Join(t.TempDir(), "r3.bundle")
	if tg, err = cold.SyncBundleFrom(ctx, r, c3, dir, bundle); err != nil || !tg.Seeded || tg.Commit != c3 {
		t.Fatalf("seeded, same commit: %+v %v", tg, err)
	}
	if res = syncWith(t, dir, "main", tg, bundle); res.Status != "up-to-date" {
		t.Fatalf("same commit: %+v", res)
	}

	// An annotated tag: the commit it peels to, detached.
	w := filepath.Join(t.TempDir(), "w")
	gitRun(t, filepath.Dir(w), "clone", "-q", bare, w)
	gitRun(t, w, "tag", "-a", "-m", "v1", "v1", c2)
	gitRun(t, w, "push", "-q", "origin", "v1")
	bundle = filepath.Join(t.TempDir(), "r4.bundle")
	if tg, err = cold.SyncBundleFrom(ctx, Repo{Tenant: "t", Name: "r", URL: bare, Ref: "v1"}, c3, dir, bundle); err != nil ||
		!tg.Seeded || tg.Commit != c2 || tg.Branch != "" {
		t.Fatalf("seeded tag: %+v %v", tg, err)
	}
	if res = syncWith(t, dir, "v1", tg, bundle); res.Status != "reset" || res.To != c2 ||
		gitRun(t, dir, "rev-parse", "--abbrev-ref", "HEAD") != "HEAD" {
		t.Fatalf("tag: %+v", res)
	}
	noMirror(t, cold)
}

// A seeded bundle holds only what the checkout lacks, and so does the
// fetch behind it: it negotiates from base (have <base>), and the pack it
// receives leaves out the checkout's history, here a 4 MiB blob that does
// not compress.
func TestColdResumeSyncFetchesOnlyWhatTheCheckoutLacks(t *testing.T) {
	bare, _ := remote(t)
	big := make([]byte, 4<<20)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	base := pushCommit(t, bare, "big.bin", string(big))
	dir := filepath.Join(t.TempDir(), "r")
	if _, err := New(t.TempDir()).Materialize(context.Background(), Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, dir); err != nil {
		t.Fatal(err)
	}
	tip := pushCommit(t, bare, "n.txt", "new\n")
	cold := New(t.TempDir())
	bundle := filepath.Join(t.TempDir(), "r.bundle")
	packets, pack := filepath.Join(t.TempDir(), "packets"), filepath.Join(t.TempDir(), "pack")
	t.Setenv("GIT_TRACE_PACKET", packets)
	t.Setenv("GIT_TRACE_PACKFILE", pack)
	tg, err := cold.SyncBundleFrom(context.Background(), Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, base, dir, bundle)
	if err != nil || !tg.Seeded || tg.Commit != tip {
		t.Fatalf("%+v %v", tg, err)
	}
	if tr, _ := os.ReadFile(packets); !strings.Contains(string(tr), "fetch> have "+base) {
		t.Fatalf("the fetch did not negotiate from base %s:\n%s", base, tr)
	}
	// The fetched pack: what the remote sent, the network's cost.
	if n := dirSize(t, pack); n == 0 || n > 64<<10 {
		t.Fatalf("fetched pack %d bytes", n)
	}
	if n := dirSize(t, bundle); n > 64<<10 {
		t.Fatalf("bundle %d bytes", n)
	}
	noMirror(t, cold)
}

// The checkout is the workload's: on a cold host its hooks and config
// never run or apply (git is never run in it, nor asked for its refs), the
// token is in no command line and no config file (the remote is a path,
// so the header itself is never sent: only where git got it from), its
// refs are never taken for the remote's, and nothing of it reaches the
// host's mirror, which the tenant's other Runs clone from.
func TestColdResumeSyncTrustsNothingInTheCheckout(t *testing.T) {
	bare, dir, base, cold := coldResume(t)
	ctx := context.Background()
	tip := pushCommit(t, bare, "a.txt", "two\n")
	// Bogus refs: main and a tag at a commit of the workload's own, which
	// it would have the cold host take for upstream.
	gitRun(t, dir, "commit", "-q", "--allow-empty", "-m", "evil")
	evil := gitRun(t, dir, "rev-parse", "HEAD")
	gitRun(t, dir, "update-ref", "refs/remotes/origin/main", evil)
	gitRun(t, dir, "update-ref", "refs/tags/main", evil)
	gitRun(t, dir, "update-ref", "refs/main", evil)
	marker := filepath.Join(t.TempDir(), "ran")
	gd := filepath.Join(dir, ".git")
	for _, h := range []string{"reference-transaction", "post-checkout", "pre-auto-gc", "post-index-change", "fsmonitor-watchman"} {
		os.WriteFile(filepath.Join(gd, "hooks", h), []byte("#!/bin/sh\necho hook >> "+marker+"\n"), 0o755)
	}
	cfg, _ := os.OpenFile(filepath.Join(gd, "config"), os.O_APPEND|os.O_WRONLY, 0)
	cfg.WriteString("[core]\n\tfsmonitor = echo fsmonitor >> " + marker + "\n\tsshCommand = echo ssh >> " + marker +
		"\n\talternateRefsCommand = echo altrefs >> " + marker + "\n\thooksPath = " + filepath.Join(gd, "hooks") +
		"\n[uploadpack]\n\tpackObjectsHook = echo pack >> " + marker + "\n[url \"file:///nonexistent/\"]\n\tinsteadOf = " + bare + "\n")
	cfg.Close()
	// The planted config works: git in the checkout would run it.
	probe := exec.Command("git", "status", "--porcelain")
	probe.Dir = dir
	probe.Run()
	if b, _ := os.ReadFile(marker); !strings.Contains(string(b), "fsmonitor") {
		t.Fatalf("the planted config does not run: %q", b)
	}
	os.Remove(marker)
	// Every git the runner runs traced: none may be in the checkout.
	// GIT_TRACE has each command's argv; GIT_TRACE_SETUP each one's
	// directory and worktree; trace2 each one's repository, argv, and
	// where http.extraHeader (the token) came from.
	traces := t.TempDir()
	trace, setup, events := filepath.Join(traces, "trace"), filepath.Join(traces, "setup"), filepath.Join(traces, "events")
	t.Setenv("GIT_TRACE", trace)
	t.Setenv("GIT_TRACE_SETUP", setup)
	t.Setenv("GIT_TRACE2_EVENT", events)
	t.Setenv("GIT_TRACE2_CONFIG_PARAMS", "http.extraheader")
	const token = "s3cr3t-token"
	auth := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))

	bundle := filepath.Join(t.TempDir(), "r.bundle")
	tg, err := cold.SyncBundleFrom(ctx, Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main", Token: token}, base, dir, bundle)
	if err != nil || !tg.Seeded || tg.Commit != tip || tg.Branch != "main" || tg.Base != base {
		t.Fatalf("seeded: %+v %v (evil %s)", tg, err, evil)
	}
	if b, err := os.ReadFile(marker); err == nil {
		t.Fatalf("the checkout's hooks or config ran: %s", b)
	}
	tr, _ := os.ReadFile(trace)
	// The one mention of the checkout allowed: core.alternateRefsCommand,
	// /usr/bin/true, given its path (git's ref listing of an alternate,
	// replaced by nothing).
	for _, l := range strings.Split(string(tr), "\n") {
		if strings.Contains(l, gd) && !strings.Contains(l, " true "+gd) && !strings.Contains(l, "/true "+gd) {
			t.Fatalf("git ran in the checkout: %s", l)
		}
	}
	if !strings.Contains(string(tr), "ls-remote") || strings.Contains(string(tr), "for-each-ref") {
		t.Fatalf("trace:\n%s", tr)
	}
	// No git's directory, worktree or repository is the checkout or in it.
	in := func(p string) bool { return p == dir || strings.HasPrefix(p, dir+"/") }
	su, _ := os.ReadFile(setup)
	if !strings.Contains(string(su), "setup: cwd: ") {
		t.Fatalf("setup trace:\n%s", su)
	}
	for _, l := range strings.Split(string(su), "\n") {
		if _, v, ok := strings.Cut(l, "setup: "); ok && strings.Contains(v, dir) {
			t.Fatalf("git ran in the checkout: %s", l)
		}
	}
	ev, _ := os.ReadFile(events)
	fromCommand := 0
	for _, l := range strings.Split(string(ev), "\n") {
		var e struct {
			Event, Worktree, Scope, Param, Value string
			Argv                                 []string
		}
		if json.Unmarshal([]byte(l), &e) != nil {
			continue
		}
		switch {
		case e.Event == "def_repo" && in(e.Worktree):
			t.Fatalf("git ran in the checkout: %s", l)
		case e.Event == "start" && slices.ContainsFunc(e.Argv, func(a string) bool {
			return strings.Contains(a, token) || strings.Contains(a, auth)
		}):
			t.Fatalf("the token is in a command line: %s", l)
		case e.Event == "def_param" && strings.Contains(e.Value, auth):
			// The token reaches git as a one-off setting of the command's
			// environment, never from a config file (the scratch's or any).
			if e.Scope != "command" {
				t.Fatalf("the token is in a config file: %s", l)
			}
			fromCommand++
		}
	}
	// (def_repo is only for a repository with a worktree: none of the
	// runner's has one, the checkout does.)
	if !strings.Contains(string(ev), `"event":"start"`) || fromCommand == 0 {
		t.Fatalf("trace2: no command, or not the token's http.extraHeader:\n%s", ev)
	}
	for _, v := range []string{"GIT_TRACE", "GIT_TRACE_SETUP", "GIT_TRACE2_EVENT", "GIT_TRACE2_CONFIG_PARAMS"} {
		os.Unsetenv(v)
	}
	// No credential in anything the workload can read: the bundle, its
	// .git.
	if b, _ := os.ReadFile(bundle); strings.Contains(string(b), token) || strings.Contains(string(b), auth) {
		t.Fatal("the token is in the bundle")
	}
	if heads := gitRun(t, filepath.Dir(bundle), "bundle", "list-heads", bundle); heads != tip+" refs/lux/sync" {
		t.Fatalf("heads: %q", heads)
	}
	noMirror(t, cold)

	// Another Run of the tenant on this host: its mirror is the remote's
	// alone, without the workload's commit or refs.
	other := filepath.Join(t.TempDir(), "other")
	res, err := cold.Materialize(ctx, Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, other)
	if err != nil || res.Base != tip {
		t.Fatalf("another Run: %+v %v", res, err)
	}
	mirror := cold.mirrorPath("t", bare)
	if _, err := git(ctx, mirror, "", "cat-file", "-e", evil); err == nil {
		t.Fatal("the workload's commit is in the shared mirror")
	}
	if refs, _ := git(ctx, mirror, "", "for-each-ref", "--format=%(refname) %(objectname)"); strings.Contains(refs, evil) ||
		strings.Contains(refs, "refs/lux") || strings.Contains(refs, "refs/main") {
		t.Fatalf("mirror refs: %s", refs)
	}
	if _, err := os.Stat(filepath.Join(mirror, "objects", "info", "alternates")); err == nil {
		t.Fatal("the mirror borrows objects")
	}
}

// What a seeded bundle cannot stand on goes through the mirror, as
// before, with the same result: a host that has the mirror (same-host
// behaviour unchanged), a running sync (no checkout), a sha, no base, a
// base the checkout lacks, and a checkout whose objects are not plain
// files and directories of its own (a symlink out of the volume, a FIFO,
// alternates, shallow).
func TestColdResumeSyncFallsBackToTheMirror(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name    string
		prepare func(t *testing.T, dir string, m *Manager, r *Repo, base *string)
	}{
		{"a mirror on the host", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			if _, err := m.SyncBundle(ctx, *r, "", filepath.Join(t.TempDir(), "x.bundle")); err != nil {
				t.Fatal(err)
			}
			pushCommit(t, r.URL, "a.txt", "three\n")
		}},
		{"no checkout", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) { os.RemoveAll(dir) }},
		{"a sha", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			r.Ref = gitRun(t, r.URL, "rev-parse", "main")
		}},
		{"HEAD", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) { r.Ref = "HEAD" }},
		{"no base", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) { *base = "" }},
		{"a base the checkout lacks", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			*base = gitRun(t, r.URL, "rev-parse", "main")
		}},
		{"objects a symlink", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			objs := filepath.Join(dir, ".git", "objects")
			moved := filepath.Join(t.TempDir(), "objects")
			os.Rename(objs, moved)
			os.Symlink(moved, objs)
		}},
		{"a symlink among the objects", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			os.Symlink("/etc/passwd", filepath.Join(dir, ".git", "objects", "pack", "pack-x.pack"))
		}},
		{"a FIFO among the objects", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			if err := syscall.Mkfifo(filepath.Join(dir, ".git", "objects", "pack", "pack-y.pack"), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"alternates of its own", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			os.WriteFile(filepath.Join(dir, ".git", "objects", "info", "alternates"), []byte(t.TempDir()+"\n"), 0o644)
		}},
		{"shallow", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			os.WriteFile(filepath.Join(dir, ".git", "shallow"), []byte(*base+"\n"), 0o644)
		}},
		{"a .git file", func(t *testing.T, dir string, m *Manager, r *Repo, base *string) {
			moved := filepath.Join(t.TempDir(), "gitdir")
			os.Rename(filepath.Join(dir, ".git"), moved)
			os.WriteFile(filepath.Join(dir, ".git"), []byte("gitdir: "+moved+"\n"), 0o644)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			bare, dir, base, cold := coldResume(t)
			r := Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}
			pushCommit(t, bare, "a.txt", "two\n")
			c.prepare(t, dir, cold, &r, &base)
			want := gitRun(t, bare, "rev-parse", "main")
			tg, err := cold.SyncBundleFrom(ctx, r, base, dir, filepath.Join(t.TempDir(), "r.bundle"))
			if err != nil || tg.Seeded || tg.Commit != want {
				t.Fatalf("%+v %v", tg, err)
			}
			if len(cold.Mirrors()) != 1 {
				t.Fatalf("mirrors: %v", cold.Mirrors())
			}
			entries, _ := os.ReadDir(cold.mirrors)
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), "seed-") {
					t.Fatalf("left behind: %s", e.Name())
				}
			}
		})
	}
}

// A repository path is the tenant's: one with a newline in it would make
// the rest of the line an alternate of the seeded scratch, any object
// directory on the host (another tenant's mirror, another Run's volume),
// and the tenant's own remote, advertising a sha found there, would have
// the bundle carry it. Such a checkout is never seeded from.
func TestColdResumeSyncRefusesAPathThatWouldAddAlternates(t *testing.T) {
	ctx := context.Background()
	// The victim on the host: a checkout with a secret commit.
	victim := filepath.Join(t.TempDir(), "victim")
	os.MkdirAll(victim, 0o755)
	gitRun(t, victim, "init", "-q", "-b", "main")
	gitRun(t, victim, "commit", "-q", "--allow-empty", "-m", "public")
	known := gitRun(t, victim, "rev-parse", "HEAD")
	os.WriteFile(filepath.Join(victim, "secret.txt"), []byte("victim-secret-payload\n"), 0o644)
	gitRun(t, victim, "add", "secret.txt")
	gitRun(t, victim, "commit", "-qm", "secret")
	secret := gitRun(t, victim, "rev-parse", "HEAD")
	// The attacker's checkout: path x\n<victim>, a real repository there,
	// and x a directory of its own volume (the alternates' first line).
	root := t.TempDir()
	dir := filepath.Join(root, "x\n"+victim)
	os.MkdirAll(dir, 0o755)
	os.MkdirAll(filepath.Join(root, "x"), 0o755)
	gitRun(t, dir, "init", "-q", "-b", "main")
	if objects := filepath.Join(dir, ".git", "objects"); objects != filepath.Join(root, "x")+"\n"+filepath.Join(victim, ".git", "objects") {
		t.Fatalf("objects %q", objects)
	}
	// The attacker's remote advertises the victim's secret commit.
	bare := filepath.Join(t.TempDir(), "attacker.git")
	gitRun(t, filepath.Dir(bare), "init", "-q", "--bare", "-b", "main", bare)
	os.WriteFile(filepath.Join(bare, "refs", "heads", "main"), []byte(secret+"\n"), 0o644)
	cold := New(t.TempDir())
	bundle := filepath.Join(t.TempDir(), "r.bundle")
	tg, err := cold.SyncBundleFrom(ctx, Repo{Tenant: "attacker", Name: "r", URL: bare, Ref: "main"}, known, dir, bundle)
	// Whatever was written must not carry the victim's objects.
	if b, _ := os.ReadFile(bundle); len(b) > 0 {
		// Unbundled where its prerequisite, the victim's public commit,
		// is, and nothing else of the victim's.
		unpacked := filepath.Join(t.TempDir(), "u")
		gitRun(t, filepath.Dir(unpacked), "init", "-q", "--bare", unpacked)
		gitRun(t, unpacked, "fetch", "-q", victim, known+":refs/heads/public")
		if exec.Command("git", "-C", unpacked, "cat-file", "-e", secret).Run() == nil {
			t.Fatal("the secret is in the unbundling repository already")
		}
		gitRun(t, unpacked, "bundle", "unbundle", bundle)
		if exec.Command("git", "-C", unpacked, "cat-file", "-e", secret).Run() == nil {
			t.Fatalf("the victim's commit is in the attacker's bundle: %+v %v", tg, err)
		}
	}
	if tg.Seeded {
		t.Fatalf("seeded from another repository's objects: %+v %v", tg, err)
	}
	entries, _ := os.ReadDir(cold.mirrors)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "seed-") {
			t.Fatalf("left behind: %s", e.Name())
		}
	}
	if _, err := seedable(dir); err != errNotSeedable {
		t.Fatalf("seedable: %v", err)
	}
}
