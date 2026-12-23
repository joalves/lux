package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/store"
)

// A RegistryAccessSource mints the token of one Run's registry grant, good
// for exactly what policy allows. RegistryTokenSource's rules on blocking
// and errors hold here too.
type RegistryAccessSource interface {
	MintAccess(ctx context.Context, runID, roleARN string, policy []byte) (RegistryToken, error)
}

const (
	// registryAccessReuse: a cached token is handed out while it has at
	// least this long left. Above the runner's renewal lead, so a renewal
	// always mints.
	registryAccessReuse = time.Hour
	// registryAccessForce: how often a Run's refused token is replaced.
	registryAccessForce = time.Minute
	// registryAccessMints bounds the mints in flight, for all Runs.
	registryAccessMints = 8
)

type registryAccessKey struct {
	runID           string
	epoch, revision int
}

// before: k is of an earlier placement or grant of its Run than o.
func (k registryAccessKey) before(o registryAccessKey) bool {
	return k.epoch < o.epoch || k.epoch == o.epoch && k.revision < o.revision
}

// registryAccessMinter holds one token per live placement with a registry
// grant, in memory only. As in registryMinter, mints run in goroutines of
// their own, one in flight per key, and end with the minter; callers wait
// for theirs.
type registryAccessMinter struct {
	src   RegistryAccessSource
	now   func() time.Time
	life  context.Context // over once closed
	end   context.CancelFunc
	wg    sync.WaitGroup
	slots chan struct{}
	mu    sync.Mutex
	runs  map[string]*registryAccessEntry // by run id
}

type registryAccessEntry struct {
	key      registryAccessKey
	life     context.Context // ends when the entry is dropped
	end      context.CancelFunc
	tok      RegistryToken
	flight   *registryAccessFlight // nil: no mint under way
	forced   time.Time             // when a refused token was last discarded
	failedAt time.Time
	lastErr  error
}

// registryAccessFlight is one mint; tok and err are set before done closes.
type registryAccessFlight struct {
	done chan struct{}
	tok  RegistryToken
	err  error
}

func newRegistryAccessMinter(src RegistryAccessSource, now func() time.Time) *registryAccessMinter {
	if src == nil {
		return nil
	}
	life, end := context.WithCancel(context.Background())
	return &registryAccessMinter{src: src, now: now, life: life, end: end,
		slots: make(chan struct{}, registryAccessMints), runs: map[string]*registryAccessEntry{}}
}

// close cancels every mint and waits for them; nothing is minted after it.
func (m *registryAccessMinter) close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.end()
	clear(m.runs)
	m.mu.Unlock()
	m.wg.Wait()
}

var (
	errRegistryClosed     = errors.New("luxd is shutting down")
	errRegistrySuperseded = errors.New("the Run has a newer placement or grant")
)

// token is k's token: the cached one, or a mint's under roleARN and
// policy, waited for until ctx ends. refused discards the cached one, at
// most once per registryAccessForce. When minting fails, the error comes
// with the cached token if that one is still valid.
func (m *registryAccessMinter) token(ctx context.Context, k registryAccessKey, refused bool, roleARN string, policy []byte) (RegistryToken, error) {
	m.mu.Lock()
	if m.life.Err() != nil {
		m.mu.Unlock()
		return RegistryToken{}, errRegistryClosed
	}
	e := m.runs[k.runID]
	if e != nil && k.before(e.key) {
		m.mu.Unlock()
		return RegistryToken{}, errRegistrySuperseded
	}
	if e == nil || e.key != k {
		n := &registryAccessEntry{key: k}
		n.life, n.end = context.WithCancel(m.life)
		if e != nil {
			e.end()
			n.forced = e.forced
		}
		e = n
		m.runs[k.runID] = e
	}
	now := m.now()
	if refused && e.flight == nil && now.Sub(e.forced) >= registryAccessForce {
		e.tok, e.forced = RegistryToken{}, now
	}
	if e.tok.Password != "" && e.tok.Expires.Sub(now) >= registryAccessReuse {
		defer m.mu.Unlock()
		return e.tok, nil
	}
	if refused {
		// Being replaced, forced or not: no answer if that fails.
		e.tok = RegistryToken{}
	}
	if e.flight == nil {
		if now.Sub(e.failedAt) < registryRetry {
			defer m.mu.Unlock()
			return e.valid(now), fmt.Errorf("%w: %w", errRegistryBackoff, e.lastErr)
		}
		m.startMint(e, roleARN, policy)
	}
	f := e.flight
	m.mu.Unlock()
	select {
	case <-f.done:
	case <-ctx.Done():
		return RegistryToken{}, ctx.Err()
	}
	if f.err == nil {
		return f.tok, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return e.valid(m.now()), f.err
}

// valid is e's token unless it has expired. Call with the minter's mu held.
func (e *registryAccessEntry) valid(now time.Time) RegistryToken {
	if !e.tok.Expires.After(now) {
		return RegistryToken{}
	}
	return e.tok
}

// startMint mints e's token in its own goroutine. Call with m.mu held.
func (m *registryAccessMinter) startMint(e *registryAccessEntry, roleARN string, policy []byte) {
	f := &registryAccessFlight{done: make(chan struct{})}
	e.flight = f
	m.wg.Go(func() {
		defer close(f.done)
		f.tok, f.err = m.mint(e.life, e.key.runID, roleARN, policy)
		m.mu.Lock()
		defer m.mu.Unlock()
		e.flight = nil
		if f.err != nil {
			e.failedAt, e.lastErr = m.now(), f.err
		} else {
			e.tok, e.failedAt, e.lastErr = f.tok, time.Time{}, nil
		}
	})
}

func (m *registryAccessMinter) mint(ctx context.Context, runID, roleARN string, policy []byte) (RegistryToken, error) {
	select {
	case m.slots <- struct{}{}:
		defer func() { <-m.slots }()
	case <-ctx.Done():
		return RegistryToken{}, ctx.Err()
	}
	// Only now: the wait for a slot does not count.
	ctx, cancel := context.WithTimeout(ctx, registryMintTimeout)
	defer cancel()
	tok, err := m.src.MintAccess(ctx, runID, roleARN, policy)
	switch {
	case err != nil:
		return RegistryToken{}, redactPassword(err, tok.Password)
	case tok.Password == "" || tok.Expires.IsZero():
		return RegistryToken{}, errRegistryNoToken
	}
	return tok, nil
}

func (m *registryAccessMinter) held() []registryAccessKey {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []registryAccessKey
	for _, e := range m.runs {
		keys = append(keys, e.key)
	}
	return keys
}

// drop forgets k's token and ends its mint. The Run may have a newer
// entry by now, which stays.
func (m *registryAccessMinter) drop(k registryAccessKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.runs[k.runID]; e != nil && e.key == k {
		e.end()
		delete(m.runs, k.runID)
	}
}

// dropRegistryTokens is a reaper of the tokens whose placement has ended,
// whichever luxd ended it, or whose grant has a new revision.
func (s *Server) dropRegistryTokens(ctx context.Context) error {
	held := s.access.held()
	if len(held) == 0 {
		return nil
	}
	ids := make([]string, len(held))
	for i, k := range held {
		ids[i] = k.runID
	}
	live := map[registryAccessKey]bool{}
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT r.id, r.current_epoch, r.registry_access_revision
			FROM runs r JOIN placements p ON p.run_id = r.id AND p.epoch = r.current_epoch
			WHERE r.id = ANY($1) AND p.state IN `+livePlacementStates, ids)
		if err != nil {
			return err
		}
		var k registryAccessKey
		_, err = pgx.ForEachRow(rows, []any{&k.runID, &k.epoch, &k.revision}, func() error {
			live[k] = true
			return nil
		})
		return err
	})
	if err != nil {
		return err
	}
	for _, k := range held {
		if !live[k] {
			s.access.drop(k)
		}
	}
	return nil
}
