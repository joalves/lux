package runner

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// The scope of a placement's registry proxy: the runner asks luxd for it
// (proto.MsgRegistryAsk) and hands luxd's answer to the shim. It has a live
// token, so it is only ever in memory: never in the run state, a report or
// a log line. Nothing waits for it: until it arrives the proxy answers 503.

const (
	// registryRenewLead: a renewal is asked for this long before the
	// token's expiry, and up to registryRenewSpread earlier. Together they
	// stay below luxd's registryAccessReuse, so luxd mints for it.
	registryRenewLead   = 30 * time.Minute
	registryRenewSpread = 10 * time.Minute
	registryAskMin      = 2 * time.Second // the first pause; each next doubles
	registryAskMax      = 5 * time.Minute
	// registryRenewMin: no renewal sooner, however short the token's life.
	registryRenewMin = time.Minute
)

// scopeKeeper holds a placement's scope and decides when to ask for one.
type scopeKeeper struct {
	send func(reason string)              // asks luxd
	give func(*proto.RegistryScope) error // hands a scope to the shim
	wake chan struct{}                    // want or scope changed

	mu      sync.Mutex
	want    string // the reason of the ask under way, "" for none
	scope   *proto.RegistryScope
	givenAt time.Time
	renewAt time.Time // zero: never
}

func newScopeKeeper(reason string, send func(string), give func(*proto.RegistryScope) error) *scopeKeeper {
	return &scopeKeeper{want: reason, send: send, give: give, wake: make(chan struct{}, 1)}
}

func (k *scopeKeeper) nudge() {
	select {
	case k.wake <- struct{}{}:
	default:
	}
}

// run sends the ask under way, again after growing pauses until it is
// answered, and one for each renewal due, until ctx ends.
func (k *scopeKeeper) run(ctx context.Context) {
	pause := registryAskMin
	for {
		reason, idle := k.next(time.Now())
		var due <-chan time.Time
		if reason != "" {
			k.send(reason)
			due = time.After(time.Duration(float64(pause) * (0.8 + 0.4*rand.Float64())))
			pause = min(2*pause, registryAskMax)
		} else if idle > 0 {
			due = time.After(idle)
		}
		select {
		case <-ctx.Done():
			return
		case <-k.wake:
			pause = registryAskMin
		case <-due:
		}
	}
}

// next is the reason to ask for now, or how long until a renewal is due
// (0: never).
func (k *scopeKeeper) next(now time.Time) (reason string, idle time.Duration) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.want == "" && !k.renewAt.IsZero() {
		if idle = k.renewAt.Sub(now); idle <= 0 {
			k.want = proto.AskRenew
		}
	}
	return k.want, idle
}

// repeat asks again at once if an ask is under way: the connection it went
// out on may be gone.
func (k *scopeKeeper) repeat() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.want != "" {
		k.nudge()
	}
}

// refused: the registry refused revision's token at (unix ms). A record
// from before the scope held was given is about an earlier token: a
// restarted runner reads them all again.
func (k *scopeKeeper) refused(revision int, at int64) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.scope == nil || k.scope.Revision != revision || at < k.givenAt.UnixMilli() {
		return
	}
	k.want = proto.AskRefused
	k.nudge()
}

// take hands s to the shim unless the scope held is as new or newer: the
// refused token again must not end the ask for its replacement.
func (k *scopeKeeper) take(s *proto.RegistryScope) (taken bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if h := k.scope; h != nil && (s.Revision < h.Revision ||
		s.Revision == h.Revision && (s.Token == h.Token || s.ExpiresAt.Before(h.ExpiresAt))) {
		return false, nil
	}
	now := time.Now()
	if err := k.give(s); err != nil {
		return false, err
	}
	k.scope, k.givenAt, k.want, k.renewAt = s, now, "", time.Time{}
	if s.Token != "" {
		k.renewAt = s.ExpiresAt.Add(-registryRenewLead - rand.N(registryRenewSpread))
		if soonest := now.Add(registryRenewMin); k.renewAt.Before(soonest) {
			k.renewAt = soonest
		}
	}
	k.nudge()
	return true, nil
}

// registryProxy is the registry this placement's shim proxies to; nil when
// it serves no proxy.
func (p *placement) registryProxy() *proto.AssignRegistry {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == nil {
		return nil
	}
	return p.state.Registry
}

func (p *placement) registryScope() *scopeKeeper {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.registry
}

// askRegistryScope makes supervise ask for the proxy's scope, if there is a
// proxy. Call once the shim is connected.
func (p *placement) askRegistryScope(reason string) {
	if p.registryProxy() == nil {
		return
	}
	k := newScopeKeeper(reason, func(reason string) {
		// Unsent (no WebSocket now) is as unanswered: run asks again. Not
		// under a context that ends with the placement: ending one mid-write
		// closes the connection.
		_ = p.r.conn.Send(context.Background(), proto.Frame{Type: proto.MsgRegistryAsk, RunID: p.runID, Epoch: p.epoch,
			Data: proto.Marshal(proto.RegistryAsk{Reason: reason})})
	}, func(s *proto.RegistryScope) error {
		return p.sendShim(proto.ShimMsg{Type: proto.ShimRegistry, Registry: s})
	})
	p.mu.Lock()
	p.registry = k
	p.mu.Unlock()
}

func (p *placement) keepRegistryScope(ctx context.Context) {
	k := p.registryScope()
	if k == nil {
		return
	}
	k.run(ctx)
	p.mu.Lock()
	p.registry = nil
	p.mu.Unlock()
}

func (p *placement) onRegistryRecord(at int64, data json.RawMessage) {
	var d struct {
		Phase    string `json:"phase"`
		Revision int    `json:"revision"`
	}
	if json.Unmarshal(data, &d) != nil || d.Phase != "refused" {
		return
	}
	if k := p.registryScope(); k != nil {
		k.refused(d.Revision, at)
	}
}

func (r *Runner) repeatRegistryAsks() {
	for _, p := range r.livePlacements() {
		if k := p.registryScope(); k != nil {
			k.repeat()
		}
	}
}

// handleRegistryScope hands luxd's answer to its placement. The frame is
// never logged: it has the token.
func (r *Runner) handleRegistryScope(f proto.Frame) {
	log := r.log.With("run", f.RunID, "epoch", f.Epoch)
	var k *scopeKeeper
	if p := r.placement(f.RunID, f.Epoch); p != nil && f.Epoch != 0 {
		k = p.registryScope()
	}
	if k == nil {
		log.Info("registry scope dropped: no such placement with a registry proxy")
		return
	}
	var s proto.RegistryScope
	if json.Unmarshal(f.Data, &s) != nil {
		// Not the error: it can quote what it failed on.
		log.Warn("registry scope dropped: malformed")
		return
	}
	taken, err := k.take(&s)
	switch {
	case err != nil:
		log.Warn("registry scope not given to the shim", "revision", s.Revision, "err", err)
	case taken:
		log.Info("registry scope given to the shim", "revision", s.Revision, "expires", s.ExpiresAt)
	}
}
