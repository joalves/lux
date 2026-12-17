package gitws

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// strict is a Manager as a runner has it: no local remotes, whatever the
// test binary allowed.
func strict(t *testing.T) *Manager {
	m := New(t.TempDir())
	m.local = localRemotes{}
	return m
}

// gitLog puts a git on PATH that records each command (its
// GIT_ALLOW_PROTOCOL, a tab, its arguments) to the file it returns, then
// runs the real git.
func gitLog(t *testing.T) string {
	t.Helper()
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "git.log")
	script := "#!/bin/sh\nprintf '%s\\t%s\\n' \"${GIT_ALLOW_PROTOCOL-unset}\" \"$*\" >> " + log + "\nexec " + real + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return log
}

// gitStub records the transport allow-list and exact arguments without
// executing Git, even if a validation check regresses.
func gitStub(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	log := filepath.Join(bin, "git.log")
	script := `#!/bin/sh
printf '%s\n' "${GIT_ALLOW_PROTOCOL-unset}" "$@" >> "$LUX_TEST_GIT_LOG"
`
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	t.Setenv("LUX_TEST_GIT_LOG", log)
	return log
}

func logLines(t *testing.T, log string) []string {
	b, err := os.ReadFile(log)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return strings.FieldsFunc(string(b), func(c rune) bool { return c == '\n' })
}

// A url that is not http(s) to another host (a repository on the host, a
// remote helper, the runner's own loopback or the metadata address) is
// refused by every entry point before git runs at all: a spec stored before
// Normalize refused them reaches the runner on a plain resume.
func TestARemoteNotHTTPToAnotherHostIsRefusedBeforeGit(t *testing.T) {
	bare, base := remote(t)
	checkout := filepath.Join(t.TempDir(), "repos", "r")
	if _, err := New(t.TempDir()).Materialize(context.Background(), Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, checkout); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "push.bundle")
	gitIn(t, checkout, "bundle", "create", "-q", bundle, "HEAD")
	log := gitStub(t)
	for _, u := range []string{bare, "file://" + bare, "../" + filepath.Base(bare), "ext::unused", "fd::3",
		"ssh://h/x", "git://h/x", "git@h:x", "http://127.0.0.1:1/x.git", "http://localhost/x.git", "http://[::1]/x.git",
		"http://169.254.169.254/x.git", "https:///nohost", "https://café.test/project.git"} {
		m := strict(t)
		r := Repo{Tenant: "t", Name: "r", URL: u, Ref: "main", Token: "tok-secret"}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		check := func(what string, err error) {
			t.Helper()
			if err == nil || !strings.HasPrefix(err.Error(), "repository r: remote URL refused: ") {
				t.Errorf("%s %q: want refused, got %v", what, u, err)
			}
		}
		_, err := m.Materialize(ctx, r, filepath.Join(t.TempDir(), "r"))
		check("materialize", err)
		_, err = m.SyncBundle(ctx, r, base, filepath.Join(t.TempDir(), "s.bundle"))
		check("sync", err)
		_, err = m.SyncBundleFrom(ctx, r, base, checkout, filepath.Join(t.TempDir(), "s.bundle"))
		check("seeded sync", err)
		res := m.Push(ctx, r, bundle, "lux/x", "")
		if res.Status != "failed" || !strings.Contains(res.Error, "refused") {
			t.Errorf("push %q: %+v", u, res)
		}
		if lines := logLines(t, log); len(lines) > 0 {
			t.Errorf("%q: git ran: %q", u, lines)
		}
		if entries, _ := os.ReadDir(m.mirrors); len(entries) > 0 {
			t.Errorf("%q: left in the mirrors directory: %v", u, entries)
		}
		os.Remove(log)
		cancel()
	}
}

// Every git command that talks to the repository's url (the mirror's
// clone and fetch, the seeded sync's ls-remote and fetch, the push) runs
// with GIT_ALLOW_PROTOCOL set to the remote protocols; the runner's own
// local commands (the checkout's clone of the mirror, scratch
// repositories, bundles) without it, or they could not run.
func TestOnlyRemoteCommandsRestrictProtocols(t *testing.T) {
	bare, base := remote(t)
	ctx := context.Background()
	checkout := filepath.Join(t.TempDir(), "repos", "r")
	if _, err := New(t.TempDir()).Materialize(ctx, Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, checkout); err != nil {
		t.Fatal(err)
	}
	pushCommit(t, bare, "a.txt", "two\n")
	bundle := filepath.Join(t.TempDir(), "push.bundle")
	gitIn(t, checkout, "bundle", "create", "-q", bundle, "HEAD")
	log := gitLog(t)

	m := New(t.TempDir()) // local remotes: GIT_ALLOW_PROTOCOL is http:https:file
	r := Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}
	if tg, err := m.SyncBundleFrom(ctx, r, base, checkout, filepath.Join(t.TempDir(), "seeded.bundle")); err != nil || !tg.Seeded {
		t.Fatalf("seeded sync: %+v %v", tg, err)
	}
	if _, err := m.Materialize(ctx, r, filepath.Join(t.TempDir(), "r")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.SyncBundle(ctx, r, base, filepath.Join(t.TempDir(), "s.bundle")); err != nil {
		t.Fatal(err)
	}
	if res := m.Push(ctx, r, bundle, "lux/x", ""); res.Status != "pushed" {
		t.Fatalf("push: %+v", res)
	}

	want := remoteProtocols + ":file"
	seen := map[string]bool{}
	for _, l := range logLines(t, log) {
		allow, args, _ := strings.Cut(l, "\t")
		remoteCmd := ""
		for _, c := range []string{"clone --mirror", "ls-remote", "fetch", "push"} {
			if strings.Contains(args, " "+c+" ") && strings.Contains(args, bare) {
				remoteCmd = c
			}
		}
		switch {
		case remoteCmd != "" && allow != want:
			t.Errorf("%s with GIT_ALLOW_PROTOCOL %q: %s", remoteCmd, allow, args)
		case remoteCmd == "" && allow != "unset":
			t.Errorf("a local command with GIT_ALLOW_PROTOCOL %q: %s", allow, args)
		}
		seen[remoteCmd] = true
	}
	for _, c := range []string{"clone --mirror", "ls-remote", "fetch", "push"} {
		if !seen[c] {
			t.Errorf("no %s ran", c)
		}
	}
}

// What git does with GIT_ALLOW_PROTOCOL=http:https when a url gets past
// checkRemote: the mirror's clone, the seeded sync's ls-remote and a push
// refuse the file transport, and a repository path is the file transport.
func TestRemoteProtocolsRefuseTheFileTransport(t *testing.T) {
	bare, base := remote(t)
	ctx := context.Background()
	checkout := filepath.Join(t.TempDir(), "repos", "r")
	warm := New(t.TempDir())
	if _, err := warm.Materialize(ctx, Repo{Tenant: "t", Name: "r", URL: bare, Ref: "main"}, checkout); err != nil {
		t.Fatal(err)
	}
	pushCommit(t, bare, "a.txt", "two\n")
	for _, u := range []string{bare, "file://" + bare} {
		m := New(t.TempDir())
		m.local.protocols = "" // checkRemote takes the url; git gets the runner's allow-list
		r := Repo{Tenant: "t", Name: "r", URL: u, Ref: "main"}
		refused := func(what string, err error) {
			t.Helper()
			if err == nil || !strings.Contains(err.Error(), "transport 'file' not allowed") {
				t.Errorf("%s %q: want git's \"transport 'file' not allowed\", got %v", what, u, err)
			}
		}
		_, err := m.Materialize(ctx, r, filepath.Join(t.TempDir(), "r"))
		refused("clone --mirror", err)
		_, err = m.seededBundle(ctx, r, base, checkout, filepath.Join(t.TempDir(), "s.bundle"))
		refused("ls-remote", err)
		// The push itself, from a scratch repository: what Push runs once
		// its mirror is up to date.
		work, err := m.scratch(ctx, warm.mirrorPath("t", bare), "push-")
		if err != nil {
			t.Fatal(err)
		}
		gitIn(t, work, "update-ref", "refs/lux/push", base)
		_, err = m.remoteGit(ctx, work, "", r.Name, u, "push", "--porcelain", u, "refs/lux/push:refs/heads/lux/x")
		refused("push", err)
		os.RemoveAll(work)
	}
	if out, err := exec.Command("git", "-C", bare, "rev-parse", "--verify", "-q", "refs/heads/lux/x").Output(); err == nil {
		t.Fatalf("pushed: %s", out)
	}
}

func TestRemoteRefusalOmitsStoredURL(t *testing.T) {
	m := strict(t)
	log := gitStub(t)
	for _, c := range []struct {
		name, url, reason string
	}{
		{"malformed", "https://user:dummy-password@repo.test:bad/project.git?token=dummy-query", "malformed HTTP(S) URL: invalid URL syntax"},
		{"missing host", "https:///dummy-path", "malformed HTTP(S) URL: missing host"},
		{"unsupported", "ssh://repo.test/dummy-path", "need an http or https URL (no local path, file://, ssh, git:// or ext::)"},
		{"credentials", "https://user:dummy-password@repo.test/project.git", "must not carry credentials: use credential: <secret name>"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := Repo{Tenant: "t", Name: "project", URL: c.url, Ref: "main", Token: "dummy-token"}
			_, err := m.Materialize(context.Background(), r, filepath.Join(t.TempDir(), "checkout"))
			if want := "repository project: remote URL refused: " + c.reason; err == nil || err.Error() != want {
				t.Errorf("want %q, got %v", want, err)
			}
		})
	}
	if lines := logLines(t, log); len(lines) != 0 {
		t.Fatalf("Git should not have been invoked: %q", lines)
	}
}

func TestOnlyRemoteCommandsDisableHTTPRedirects(t *testing.T) {
	m := strict(t)
	t.Setenv("GIT_ALLOW_PROTOCOL", "inherited")
	log := gitStub(t)
	ctx, dir := context.Background(), t.TempDir()
	const remote = "https://repo.test/project.git"
	for _, args := range [][]string{
		{"clone", "--mirror", "--quiet", remote, "mirror.git"},
		{"-c", "gc.auto=0", "-c", "maintenance.auto=false", "fetch", "--prune", remote},
		{"ls-remote", remote, "HEAD"},
		{"push", "--porcelain", remote, "refs/lux/push:refs/heads/work"},
	} {
		if _, err := m.remoteGit(ctx, dir, "dummy-token", "project", remote, args...); err != nil {
			t.Fatal(err)
		}
		want := append([]string{"http:https", "-c", "core.hooksPath=/dev/null", "-c", "http.followRedirects=false"}, args...)
		if got := logLines(t, log); !slices.Equal(got, want) {
			t.Fatalf("remote Git: got %q; want %q", got, want)
		}
		if err := os.Remove(log); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := git(ctx, dir, "", "clone", "mirror.git", "checkout"); err != nil {
		t.Fatal(err)
	}
	want := []string{"inherited", "-c", "core.hooksPath=/dev/null", "clone", "mirror.git", "checkout"}
	if got := logLines(t, log); !slices.Equal(got, want) {
		t.Fatalf("local Git: got %q; want %q", got, want)
	}
}
