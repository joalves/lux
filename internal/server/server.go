// Package server is luxd: the REST API, the runner hub, the scheduler and
// the reapers.
package server

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/marcioapm/lux/console"
	"github.com/marcioapm/lux/internal/blob"
	"github.com/marcioapm/lux/internal/hoststat"
	"github.com/marcioapm/lux/internal/spec"
	"github.com/marcioapm/lux/internal/store"
)

// Provisioning defaults (luxd's LUX_SCALE_DOWN_AFTER, LUX_LAUNCH_TIMEOUT).
const (
	DefaultScaleDownAfter = 10 * time.Minute
	DefaultLaunchTimeout  = 10 * time.Minute
	// How often each pool's instances are listed with the provider, how
	// long a lost provisioned host keeps its instance, and how long after a
	// launch the listings may still miss it.
	DefaultProviderCheckEvery = time.Minute
	DefaultLostGrace          = 5 * time.Minute
	DefaultListingLag         = time.Minute
	// DefaultOutdatedDrainPercent: 10% of a pool's hosts (at least 1) may
	// drain for outdated binaries at once.
	DefaultOutdatedDrainPercent = 10
)

type Config struct {
	CheckpointBytes int64
	Listen          string
	PublicURL       string
	// RunnerURL is the URL runners use to reach luxd (LUX_URL in their
	// env), which may be a private address clients can't reach. Empty:
	// PublicURL.
	RunnerURL string
	// RunnerBinDir holds runner binaries luxd serves and hashes at
	// startup for self-update: <dir>/linux-{arm64,amd64}/{lux-runner,lux-shim}.
	// Empty: luxd offers none, and never drains a host for being outdated.
	RunnerBinDir string
	// ControlPlanePorts: TCP ports on this host's addresses that Runs may
	// reach, sent in every Welcome. luxd's own ports are refused at
	// startup (cmd/luxd).
	ControlPlanePorts []int
	// LeaseDuration is how long a host may go without a heartbeat before it
	// and its live Runs are lost.
	LeaseDuration time.Duration
	// Tick is the scheduler and reaper interval.
	Tick time.Duration
	// Provisioners by pool provider (ec2).
	Providers map[string]Provider
	// ScaleDownAfter is how long a provisioned host stays idle before it
	// is drained and terminated (beyond the pool's minimum and warm hosts).
	ScaleDownAfter time.Duration
	// LaunchTimeout is how long a launched host may take to register.
	LaunchTimeout time.Duration
	// ProviderCheckEvery is how often the provisioner lists each pool's
	// instances with the provider (orphans, vanished hosts; API limits).
	ProviderCheckEvery time.Duration
	// ListingLag is how long after a launch the provider's listings may still
	// miss the instance (EC2's are eventually consistent): until then, a host
	// missing from them is not taken for gone.
	ListingLag time.Duration
	// LostGrace is how long a lost provisioned host keeps its instance
	// before it is terminated (a restart or network blip is not a loss).
	LostGrace time.Duration
	// LaunchBackoff and LaunchBackoffMax: how long a pool waits after its
	// first failed launch, doubling per consecutive failure up to the max
	// (0: launchBackoffInitial, launchBackoffMax).
	LaunchBackoff, LaunchBackoffMax time.Duration
	// OutdatedDrainPercent caps how many of a pool's hosts may be
	// draining for outdated binaries at once, as a percentage of its live
	// hosts (at least 1 regardless). 0: DefaultOutdatedDrainPercent.
	// Every luxd instance must serve identical runner binaries before a
	// rolling deploy: otherwise which one a host's next heartbeat reaches
	// decides whether it is "outdated" (docs/operations.md).
	OutdatedDrainPercent int
	// Defaults are a Run's resources where its spec leaves them unset
	// (zero: spec.BuiltinDefaults).
	Defaults spec.Defaults
	// ConsoleAuth: how requests without an API key authenticate (access.go).
	ConsoleAuth ConsoleAuth
	// SampleEvery is how often the system is sampled for history.
	SampleEvery time.Duration
	// How long history is kept: raw samples, minute and hour rollups.
	HistoryRaw, HistoryMinutes, HistoryHours time.Duration
	// DiskPaths are the directories whose filesystems the control host's
	// history tracks. Nil: DefaultDiskPaths; empty: none.
	DiskPaths []string
	// Costs: the cost tick and drainer (costqueue.go). Zero durations and
	// batch: the defaults.
	Costs CostsConfig
	// AllowedOrigins: origins besides public_url's and the request's own
	// whose pages may open interactive streams (console.allowed_origins).
	AllowedOrigins []string
	// Preview: the preview listener (preview.go).
	Preview PreviewConfig
	// Market: candidate instance types' prices and spot placement scores
	// (market.go).
	Market MarketConfig
	// Registry: pull credentials minted for the operator's registry
	// (registry.go); Host "" is off.
	Registry RegistryConfig
	// LiveSnapshotEvery is how often a running placement's state volumes
	// are snapshotted and uploaded (livesnapshot.go); 0 is never.
	LiveSnapshotEvery time.Duration
	// LiveSnapshotHosts: which placements take live snapshots,
	// LiveSnapshotsOnSpot ("" too) or LiveSnapshotsOnAll.
	LiveSnapshotHosts string
}

// PreviewConfig is the preview listener's ([preview]).
type PreviewConfig struct {
	// Domain: previews are <server host>.<Domain>; "" is off.
	Domain string
	// Scheme of preview URLs: https, or http for a local demo domain
	// (localhost); "" is https. PublicPort: the port in preview URLs
	// (0: the scheme's).
	Scheme     string
	PublicPort int
	// ActivityEvery bounds how often a server's lastRequestAt is written
	// (0: 30s), and so how precisely idle is measured. IdleCheck: how
	// often luxd looks for idle and expired servers (0: 5s).
	ActivityEvery, IdleCheck time.Duration
	// Listen is the preview listener's own address.
	Listen string
	// Auth: cloudflare-access or ticket ("": as the console's).
	Auth string
	// HoldFor: how long a request to a starting server waits.
	HoldFor time.Duration
	// CFAud: the preview Access application's AUD tag.
	CFAud string
}

type Server struct {
	cfg   Config
	db    *store.Store
	blobs *blob.Store
	log   *slog.Logger
	hub   *Hub
	// secrets holds submitted secret values in memory, by run id, until
	// the placement that needs them has been assigned. Never persisted.
	secrets *secretCache
	// registry mints registry pull tokens; nil when [registry]
	// is not configured.
	registry *registryMinter
	// access mints Runs' registry.access tokens; nil without integrations.
	access *registryAccessMinter
	// registryPlanFails, if set, fails planRegistryCredentials' reads with
	// its error (tests).
	registryPlanFails func() error
	// afterRegistryPlan, if set, runs once between a delivery pass's
	// registry plan and its UPDATE, then clears itself (tests).
	afterRegistryPlan atomic.Pointer[func()]
	// cfAccess verifies Cloudflare Access tokens, when that is the console
	// auth (access.go).
	cfAccess *cfAccess
	// cfTenantID is bound at startup, never re-resolved by name on requests.
	cfTenantID string
	// preview is the preview listener's state (preview.go), nil when off.
	preview *previews
	// wakeups wake followers of Run events (wakeups.go).
	wakeups *wakeups
	kick    chan struct{}
	// lastAliveCheck: when the provisioner last asked providers which
	// hosts still exist.
	lastAliveCheck time.Time
	// decisionCursor: per pool id, the last host whose capacity decision
	// the provisioner recorded (recordHostDecisions); provisioner goroutine only.
	decisionCursor map[string]string
	// decided: per pool id, the hosts whose latest capacity decision this
	// process recorded as not idle, which a pass that no longer considers
	// them retracts (idleDecisions). swept: pools whose hosts' decisions
	// were read from the database once since this process last took the
	// provisioner lease. Provisioner goroutine only.
	decided   map[string]map[string]bool
	swept     map[string]bool
	leaseHeld bool
	// launchBackoff: per pool id, its consecutive failed launches and when
	// it may launch again (launchBackoffFor); provisioner goroutine only.
	launchBackoff map[string]*poolBackoff
	// netTried: per host id, when the narrow network pass last asked the
	// provider for it (recordNetwork); provisioner goroutine only.
	netTried map[string]time.Time
	// now is the provisioner's clock for launch backoff (time.Now; tests
	// replace it).
	now func() time.Time
	// supersededCursor: the last flagged Run id reapSuperseded inspected
	// ("" to start over); reaper goroutine only.
	supersededCursor string
	// deployment identifies this lux database in provider tags, so two
	// deployments sharing a cloud account never take each other's
	// instances for orphans (read by the provisioner).
	deployment string
	// bins: the runner binaries (runner_bin_dir), by arch then name
	// (lux-runner, lux-shim), read into memory and hashed once at
	// startup. Served from these bytes, never reopened, so an in-place
	// file swap can never make luxd serve bytes that don't match the
	// sha256 it advertises.
	bins map[string]map[string]runnerBin
	// id names this luxd process (instanceID; tests run two): in cost
	// claims, and as the key of its control samples, so no two processes
	// (on one machine or several) share them. hostname is its machine,
	// shown with them.
	id, hostname string
	// readPostgres is postgresFigures (replaced in tests). pgFailing and
	// diskFailing record what failed on the last read, so each failure is
	// logged once (control.go).
	readPostgres func(context.Context) (int64, int, error)
	pgFailing    atomic.Bool
	diskMu       sync.Mutex
	diskFailing  map[string]bool
	// proc reads luxd's own process for its control samples.
	proc        hoststat.ProcessSampler
	wg          sync.WaitGroup
	pluginsOnce sync.Once
	plugins     []*costPlugin
	// marketTried: when this process last sampled each (provider, region,
	// instance type), whatever came of it (market.go).
	marketMu    sync.Mutex
	marketTried map[[3]string]time.Time
	// hostTransferBaselineLogged: hosts whose unpriced transfer hour
	// (writeHostTransferHour) this process has logged, so each logs once.
	hostTransferBaselineLogged sync.Map
}

func New(cfg Config, db *store.Store, blobs *blob.Store, log *slog.Logger) *Server {
	if cfg.LeaseDuration == 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.Tick == 0 {
		cfg.Tick = time.Second
	}
	if cfg.ProviderCheckEvery == 0 {
		cfg.ProviderCheckEvery = DefaultProviderCheckEvery
	}
	if cfg.LostGrace == 0 {
		cfg.LostGrace = DefaultLostGrace
	}
	if cfg.ListingLag == 0 {
		cfg.ListingLag = DefaultListingLag
	}
	if cfg.ScaleDownAfter == 0 {
		cfg.ScaleDownAfter = DefaultScaleDownAfter
	}
	if cfg.LaunchTimeout == 0 {
		cfg.LaunchTimeout = DefaultLaunchTimeout
	}
	cfg.LaunchBackoff = cmp.Or(cfg.LaunchBackoff, launchBackoffInitial)
	cfg.LaunchBackoffMax = cmp.Or(cfg.LaunchBackoffMax, launchBackoffMax)
	if cfg.OutdatedDrainPercent == 0 {
		cfg.OutdatedDrainPercent = DefaultOutdatedDrainPercent
	}
	if cfg.Defaults == (spec.Defaults{}) {
		cfg.Defaults = spec.BuiltinDefaults
	}
	cfg.RunnerURL = cmp.Or(cfg.RunnerURL, cfg.PublicURL)
	cfg.SampleEvery = cmp.Or(cfg.SampleEvery, 10*time.Second)
	cfg.HistoryRaw = cmp.Or(cfg.HistoryRaw, DefaultHistoryRaw)
	cfg.HistoryMinutes = cmp.Or(cfg.HistoryMinutes, DefaultHistoryMinutes)
	cfg.HistoryHours = cmp.Or(cfg.HistoryHours, DefaultHistoryHours)
	if cfg.DiskPaths == nil {
		cfg.DiskPaths = DefaultDiskPaths
	}
	cfg.Costs.Every = cmp.Or(cfg.Costs.Every, DefaultCostsEvery)
	cfg.Costs.Hourly = cmp.Or(cfg.Costs.Hourly, 400*24*time.Hour)
	cfg.Costs.DrainEvery = cmp.Or(cfg.Costs.DrainEvery, DefaultCostsDrainEvery)
	cfg.Costs.Batch = cmp.Or(cfg.Costs.Batch, DefaultCostsBatch)
	cfg.Costs.PricesRefresh = cmp.Or(cfg.Costs.PricesRefresh, DefaultPricesRefresh)
	cfg.Costs.Backoff = cmp.Or(cfg.Costs.Backoff, 10*time.Second)
	cfg.Costs.BackoffMax = cmp.Or(cfg.Costs.BackoffMax, 10*time.Minute)
	cfg.Costs.SettleGiveUp = cmp.Or(cfg.Costs.SettleGiveUp, 7*24*time.Hour)
	cfg.Costs.DescribeEvery = cmp.Or(cfg.Costs.DescribeEvery, time.Hour)
	if cfg.Costs.Settle == nil {
		cfg.Costs.Settle = []time.Duration{10 * time.Minute, time.Hour}
	}
	s := &Server{
		cfg:         cfg,
		db:          db,
		blobs:       blobs,
		log:         log,
		secrets:     newSecretCache(),
		wakeups:     newWakeups(),
		kick:        make(chan struct{}, 1),
		diskFailing: map[string]bool{},
		id:          instanceID,
		hostname:    hostname(),
		now:         time.Now,
	}
	s.registry = newRegistryMinter(cfg.Registry, time.Now)
	s.access = newRegistryAccessMinter(cfg.Registry.AccessSource, time.Now)
	s.readPostgres = s.postgresFigures
	if cfg.ConsoleAuth.Mode == "cloudflare-access" {
		s.cfAccess = newCFAccess(cfg.ConsoleAuth.CFTeam, cfg.ConsoleAuth.CFAud)
	}
	s.hub = newHub(s)
	if s.registry != nil {
		s.registry.ready = s.hub.Notify
	}
	s.loadRunnerBinaries()
	if cfg.Preview.Domain != "" {
		s.preview = newPreviews(s)
	}
	return s
}

// Kick asks the scheduler to run now rather than at the next tick.
func (s *Server) Kick() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.newAPI(mux)
	s.runnerRoutes(mux)
	// The console used to live under /console/: old links land on the same
	// page at the root.
	mux.HandleFunc("GET /console", redirectConsole)
	mux.HandleFunc("GET /console/{path...}", redirectConsole)
	// The operator console is the catch-all: static files; it calls the API
	// with the key its user gives it. /v1/ and /runner/ never reach it, so
	// an unknown API path keeps the mux's own 404 or 405.
	app := console.Handler()
	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
			p != "/v1" && !strings.HasPrefix(p, "/v1/") &&
			p != "/runner" && !strings.HasPrefix(p, "/runner/") {
			if _, pattern := mux.Handler(r); pattern == "" {
				app.ServeHTTP(w, r)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
	return logMiddleware(s.log, root)
}

func redirectConsole(w http.ResponseWriter, r *http.Request) {
	u := *r.URL
	u.Path = "/" + strings.TrimLeft(r.PathValue("path"), "/")
	u.RawPath = ""
	http.Redirect(w, r, u.RequestURI(), http.StatusMovedPermanently)
}

// Run starts the background loops and serves until ctx ends.
func (s *Server) Run(ctx context.Context) error {
	// Mints in flight and hold timers end with the server.
	defer s.registry.close()
	defer s.access.close()
	if err := s.initCFTenant(ctx); err != nil {
		return err
	}
	if err := s.syncPeople(ctx); err != nil {
		return err
	}
	srv := &http.Server{Addr: s.cfg.Listen, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	var psrv *http.Server
	errc := make(chan error, 2)
	if s.preview != nil {
		if err := s.preview.init(ctx); err != nil {
			return err
		}
		psrv = &http.Server{Addr: s.cfg.Preview.Listen, Handler: s.preview, ReadHeaderTimeout: 10 * time.Second}
		s.wg.Add(1)
		go func() { defer s.wg.Done(); s.preview.flushLoop(ctx) }()
		go func() { errc <- psrv.ListenAndServe() }()
		s.log.Info("previews listening", "addr", s.cfg.Preview.Listen, "domain", s.cfg.Preview.Domain)
	}
	s.wg.Add(12)
	go func() { defer s.wg.Done(); s.idleLoop(ctx) }()
	go func() { defer s.wg.Done(); s.aliveLoop(ctx) }()
	go func() { defer s.wg.Done(); s.ticketReaper(ctx) }()
	go func() { defer s.wg.Done(); s.schedulerLoop(ctx) }()
	go func() { defer s.wg.Done(); s.provisionerLoop(ctx) }()
	go func() { defer s.wg.Done(); s.reaperLoop(ctx) }()
	go func() { defer s.wg.Done(); s.hub.deliveryLoop(ctx) }()
	go func() { defer s.wg.Done(); s.historyLoop(ctx) }()
	go func() { defer s.wg.Done(); s.listenLoop(ctx) }()
	go func() { defer s.wg.Done(); s.costLoop(ctx) }()
	go func() { defer s.wg.Done(); s.priceLoop(ctx) }()
	go func() { defer s.wg.Done(); s.marketLoop(ctx) }()
	go func() { errc <- srv.ListenAndServe() }()
	s.log.Info("luxd listening", "addr", s.cfg.Listen)
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.hub.closeAll(shutdown)
		_ = srv.Shutdown(shutdown)
		if psrv != nil {
			_ = psrv.Shutdown(shutdown)
		}
		s.wg.Wait()
		return nil
	case err := <-errc:
		return err
	}
}

// priceLoop discovers newly launched hosts independently of cost ticks and drains.
// Each pass has a deadline so a slow provider cannot hold up later passes.
func (s *Server) priceLoop(ctx context.Context) {
	if !s.cfg.Costs.Enabled || !s.cfg.Costs.ComputeEC2 {
		return
	}
	const refreshTimeout = 30 * time.Second
	every := min(s.cfg.Costs.PricesRefresh, DefaultCostsEvery)
	for ctx.Err() == nil {
		refreshCtx, cancel := context.WithTimeout(ctx, refreshTimeout)
		s.refreshPrices(refreshCtx)
		cancel()
		// Its own budget: a compute refresh that uses up its 30 s must not
		// starve block storage on every pass.
		refreshCtx, cancel = context.WithTimeout(ctx, refreshTimeout)
		s.refreshBlockStorage(refreshCtx)
		cancel()
		refreshCtx, cancel = context.WithTimeout(ctx, refreshTimeout)
		s.refreshTransferPrices(refreshCtx)
		s.refreshPublicIP(refreshCtx)
		cancel()
		wait(ctx, nil, every)
	}
}

type secretCache struct {
	mu sync.Mutex
	m  map[string]map[string]string
	// msgs: by host message id, the git credentials a push or sync
	// carries (proto.Push.Credentials), attached at delivery, dropped at
	// its ack or refusal, or with its Run's secrets.
	msgs map[int64]heldCredentials
}

type heldCredentials struct {
	runID string
	creds map[string]string
}

func newSecretCache() *secretCache {
	return &secretCache{m: map[string]map[string]string{}, msgs: map[int64]heldCredentials{}}
}

func (c *secretCache) put(runID string, v map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[runID] = v
}

func (c *secretCache) get(runID string) (map[string]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.m[runID]
	return v, ok
}

func (c *secretCache) drop(runID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, runID)
	for id, h := range c.msgs {
		if h.runID == runID {
			delete(c.msgs, id)
		}
	}
}

func (c *secretCache) putMsg(id int64, runID string, creds map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.msgs[id] = heldCredentials{runID: runID, creds: creds}
}

func (c *secretCache) getMsg(id int64) (map[string]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h, ok := c.msgs[id]
	return h.creds, ok
}

func (c *secretCache) dropMsg(id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.msgs, id)
}
