package server

import (
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"

	"github.com/marcioapm/lux/internal/spec"
)

const testContainerRole = "arn:aws:iam::123456789012:role/lux-registry-container"

// A Run's mint assumes the container role under exactly the policy given,
// for STS's shortest session and with no tags; the token's expiry is
// ECR's, which the session's end does not cut.
func TestECRAccessMint(t *testing.T) {
	fake := &fakeECR{now: func() time.Time { return ecrNow }}
	src := &ECRAccessSource{api: fake}
	policy, err := CompileRegistryPolicy(RegistryPolicyTarget{Region: "eu-west-1", RepoPrefix: "lux-gha/acme", ContainerRoleARN: testContainerRole},
		spec.RegistryAccess{Read: []string{"base/*"}, Push: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	tok, err := src.MintAccess(context.Background(), "run_"+strings.Repeat("x", 80), testContainerRole, policy)
	if err != nil {
		t.Fatal(err)
	}
	if tok.User != "AWS" || tok.Password == "" || !tok.Expires.Equal(ecrNow.Add(12*time.Hour)) {
		t.Fatalf("user %q, expires %v: want AWS, ECR's 12h", tok.User, tok.Expires)
	}
	in := fake.assumed[0]
	if aws.ToString(in.RoleArn) != testContainerRole || aws.ToString(in.Policy) != string(policy) || aws.ToInt32(in.DurationSeconds) != 900 {
		t.Fatalf("AssumeRole of %s for %ds with policy %s", aws.ToString(in.RoleArn), aws.ToInt32(in.DurationSeconds), aws.ToString(in.Policy))
	}
	if len(in.Tags) != 0 || len(in.TransitiveTagKeys) != 0 {
		t.Fatalf("session tags %+v", in.Tags)
	}
	if n := aws.ToString(in.RoleSessionName); len(n) != 64 || !strings.HasPrefix(n, "luxd-run-run_") {
		t.Fatalf("session name %q", n)
	}
	// What ECR answered never shows in an error.
	fake.token = func() (*ecrtypes.AuthorizationData, error) {
		return &ecrtypes.AuthorizationData{AuthorizationToken: aws.String(base64.StdEncoding.EncodeToString([]byte("other:secret-value"))), ExpiresAt: &ecrNow}, nil
	}
	if _, err := src.MintAccess(context.Background(), "r", testContainerRole, policy); err == nil || strings.Contains(err.Error(), "secret-value") {
		t.Fatalf("error %v", err)
	}
}

// fakeAccessSource mints pw-1, pw-2, ..., each valid for ttl. While gate is
// set, a mint waits for it or its context.
type fakeAccessSource struct {
	mu       sync.Mutex
	ttl      time.Duration
	fail     error
	gate     chan struct{}
	policies []string
	roles    []string
	runs     []string
	during   func() // called by each mint, if set
	running  int
	most     int
}

func (f *fakeAccessSource) MintAccess(ctx context.Context, runID, role string, policy []byte) (RegistryToken, error) {
	f.mu.Lock()
	f.runs, f.policies = append(f.runs, runID), append(f.policies, string(policy))
	f.roles = append(f.roles, role)
	n, gate, fail := len(f.runs), f.gate, f.fail
	f.running++
	f.most = max(f.most, f.running)
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.running--; f.mu.Unlock() }()
	if f.during != nil {
		f.during()
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return RegistryToken{}, ctx.Err()
		}
	}
	if fail != nil {
		return RegistryToken{}, fail
	}
	return RegistryToken{User: "AWS", Password: "access-token-pw-" + string(rune('0'+n%10)), Expires: time.Now().Add(f.ttl)}, nil
}

func (f *fakeAccessSource) set(change func()) { f.mu.Lock(); change(); f.mu.Unlock() }

func (f *fakeAccessSource) mints() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.runs)
}

func tokenKey(run string, epoch, revision int) registryAccessKey {
	return registryAccessKey{runID: run, epoch: epoch, revision: revision}
}

// tokenTest runs f in a bubble (its clock moves only when all wait) with
// a minter on a fake source of 12-hour tokens.
func tokenTest(t *testing.T, f func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource)) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeAccessSource{ttl: 12 * time.Hour}
		m := newRegistryAccessMinter(src, time.Now)
		defer m.close()
		f(t, m, src)
	})
}

func mustToken(t *testing.T, m *registryAccessMinter, k registryAccessKey, refused bool) string {
	t.Helper()
	tok, err := m.token(t.Context(), k, refused, "role", []byte("policy"))
	if err != nil {
		t.Fatalf("%+v: %v", k, err)
	}
	return tok.Password
}

func TestRegistryTokenSingleFlight(t *testing.T) {
	tokenTest(t, func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource) {
		src.gate = make(chan struct{})
		got := make(chan string, 20)
		for range 20 {
			go func() { got <- mustToken(t, m, tokenKey("r1", 1, 0), false) }()
		}
		synctest.Wait()
		if n := src.mints(); n != 1 {
			t.Fatalf("%d mints for one key", n)
		}
		close(src.gate)
		first := <-got
		for range 19 {
			if pw := <-got; pw != first {
				t.Fatalf("got %s and %s", first, pw)
			}
		}
	})
}

func TestRegistryTokenReuse(t *testing.T) {
	tokenTest(t, func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource) {
		k := tokenKey("r1", 1, 0)
		first := mustToken(t, m, k, false)
		time.Sleep(11 * time.Hour)
		if pw := mustToken(t, m, k, false); pw != first {
			t.Fatal("not reused with an hour left")
		}
		time.Sleep(time.Second)
		if pw := mustToken(t, m, k, false); pw == first {
			t.Fatal("reused with less than an hour left")
		}
		// Another revision, then another placement: each its own token, and
		// a late ask for an earlier one gets none.
		if mustToken(t, m, tokenKey("r1", 1, 1), false); src.mints() != 3 {
			t.Fatalf("%d mints after a new revision, want 3", src.mints())
		}
		if mustToken(t, m, tokenKey("r1", 2, 1), false); src.mints() != 4 {
			t.Fatalf("%d mints after a new placement, want 4", src.mints())
		}
		if _, err := m.token(t.Context(), tokenKey("r1", 2, 0), false, "role", nil); !errors.Is(err, errRegistrySuperseded) {
			t.Fatalf("an older revision: %v", err)
		}
		m.drop(tokenKey("r1", 2, 0)) // not the entry's key
		if mustToken(t, m, tokenKey("r1", 2, 1), false); src.mints() != 4 {
			t.Fatal("dropped by an older key")
		}
		m.drop(tokenKey("r1", 2, 1))
		if mustToken(t, m, tokenKey("r1", 2, 1), false); src.mints() != 5 {
			t.Fatal("kept after its drop")
		}
	})
}

func TestRegistryTokenBackoff(t *testing.T) {
	tokenTest(t, func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource) {
		k := tokenKey("r1", 1, 0)
		src.fail = errors.New("AccessDenied")
		ask := func() error { _, err := m.token(t.Context(), k, false, "role", nil); return err }
		if err := ask(); err == nil || src.mints() != 1 {
			t.Fatalf("%v after %d mints", err, src.mints())
		}
		time.Sleep(registryRetry - time.Second)
		if err := ask(); !errors.Is(err, errRegistryBackoff) || !strings.Contains(err.Error(), "AccessDenied") || src.mints() != 1 {
			t.Fatalf("%v after %d mints, want a back-off naming the cause", err, src.mints())
		}
		src.fail = nil
		time.Sleep(time.Second)
		if err := ask(); err != nil || src.mints() != 2 {
			t.Fatalf("after the back-off: %v, %d mints", err, src.mints())
		}
		// A mint that hangs ends at its timeout.
		src.gate = make(chan struct{})
		start := time.Now()
		if _, err := m.token(t.Context(), tokenKey("r2", 1, 0), false, "role", nil); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != registryMintTimeout {
			t.Fatalf("%v after %v", err, time.Since(start))
		}
	})
}

// While minting fails or backs off, an ask gets the cached token until it
// expires; one that says the registry refused it never does.
func TestRegistryTokenMintFails(t *testing.T) {
	for _, joins := range []bool{false, true} {
		tokenTest(t, func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource) {
			k := tokenKey("r1", 1, 0)
			first := mustToken(t, m, k, false)
			time.Sleep(src.ttl - 50*time.Minute)
			src.fail = errors.New("AccessDenied")
			ask := func(refused bool, want string) {
				t.Helper()
				if tok, err := m.token(t.Context(), k, refused, "role", nil); err == nil || tok.Password != want {
					t.Fatalf("%q, %v with %d mints; want %q and the failure", tok.Password, err, src.mints(), want)
				}
			}
			ask(false, first) // the mint fails
			ask(false, first) // backs off
			if src.mints() != 2 {
				t.Fatalf("%d mints", src.mints())
			}
			if !joins {
				time.Sleep(50*time.Minute - time.Second)
				ask(false, first)
				time.Sleep(time.Second)
				ask(false, "")
				return
			}
			// A refusal that joins a mint under way discards it too.
			time.Sleep(registryRetry)
			src.gate = make(chan struct{})
			go func() { _, _ = m.token(t.Context(), k, false, "role", nil) }()
			synctest.Wait()
			go func() { synctest.Wait(); close(src.gate) }()
			ask(true, "")
			ask(false, "")
		})
	}
}

func TestRegistryTokenRefused(t *testing.T) {
	tokenTest(t, func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource) {
		k := tokenKey("r1", 1, 0)
		first := mustToken(t, m, k, false)
		second := mustToken(t, m, k, true)
		if second == first {
			t.Fatal("the refused token again")
		}
		for range 3 {
			if pw := mustToken(t, m, k, true); pw != second {
				t.Fatal("more than one forced mint in a minute")
			}
		}
		time.Sleep(registryAccessForce)
		if mustToken(t, m, k, true); src.mints() != 3 {
			t.Fatalf("%d mints a minute later, want 3", src.mints())
		}
		// The limit is the Run's: a new revision does not lift it.
		revised := tokenKey("r1", 1, 1)
		mustToken(t, m, revised, false)
		if mustToken(t, m, revised, true); src.mints() != 4 {
			t.Fatalf("%d mints after a new revision's, want 4", src.mints())
		}
	})
}

// Only registryAccessMints run at once, and the wait for a turn does not
// count against a mint's timeout. close ends those under way.
func TestRegistryTokenBoundAndClose(t *testing.T) {
	tokenTest(t, func(t *testing.T, m *registryAccessMinter, src *fakeAccessSource) {
		src.gate = make(chan struct{})
		const runs = 3 * registryAccessMints
		errs := make(chan error, runs)
		ask := func(run string) { _, err := m.token(t.Context(), tokenKey(run, 1, 0), false, "role", nil); errs <- err }
		for i := range runs {
			go ask("r" + string(rune('a'+i)))
		}
		synctest.Wait()
		if n := src.mints(); n != registryAccessMints {
			t.Fatalf("%d mints at once, want %d", n, registryAccessMints)
		}
		time.Sleep(registryMintTimeout - time.Second)
		close(src.gate)
		for range runs {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		if src.most != registryAccessMints {
			t.Fatalf("%d mints at once", src.most)
		}
		src.set(func() { src.gate = make(chan struct{}) })
		go ask("late")
		synctest.Wait()
		m.close()
		if err := <-errs; !errors.Is(err, context.Canceled) {
			t.Fatalf("a mint under way at close: %v", err)
		}
		if _, err := m.token(t.Context(), tokenKey("r1", 1, 0), false, "role", nil); !errors.Is(err, errRegistryClosed) {
			t.Fatalf("after close: %v", err)
		}
		if m.held() != nil || slices.Contains(src.runs, "r1") {
			t.Fatal("kept or minted after close")
		}
	})
}
