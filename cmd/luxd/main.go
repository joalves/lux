// Command luxd is the lux control plane.
//
//	luxd migrate                                  apply migrations (as the database owner)
//	luxd admin create-tenant --name N             → {"tenantId", "apiKey"}
//	luxd admin create-key --tenant T [--scopes run,read]
//	luxd admin create-operator-key [--name N]    → {"apiKey"}: every tenant
//	luxd admin create-host-token [--tenant T] [--pool P] [--label k=v]  → {"token"}
//	luxd admin create-pool --name N --provider static|ec2 [--tenant T] [--shared] [--default] ...
//	luxd admin set-quota --tenant T [--max-runs N] [--max-hosts N] [--retention-days N] [--expire-after-days N]
//	luxd admin costs backfill-volumes --pool P [--tenant T] --volume type=gp3,size=100,... [--dry-run]
//	luxd serve                                    run the API, scheduler and reapers
//	luxd validate                                 check the configuration as serve would, connecting to nothing
//	luxd check-config                             the same as validate
//	luxd openapi                                  print the tenant API's OpenAPI spec (YAML)
//
// Configuration is a TOML file (--config, LUX_CONFIG, or /etc/lux/luxd.toml),
// overridden by environment variables; see docs/operations.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/blob"
	"github.com/marcioapm/lux/internal/ec2"
	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/server"
	"github.com/marcioapm/lux/internal/store"
	"github.com/marcioapm/lux/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	path, rest, err := configFlag(os.Args[1:])
	if err != nil || len(rest) == 0 {
		if err != nil {
			fmt.Fprintln(os.Stderr, "luxd:", err)
		}
		usage()
	}
	cmd, args := rest[0], rest[1:]
	var cfg config
	switch cmd {
	case "validate", "check-config":
		if len(args) > 0 {
			fmt.Fprintf(os.Stderr, "luxd: %s takes no arguments: %s\n", cmd, strings.Join(args, " "))
			usage()
		}
		err = validate(path, os.Stdout)
	case "serve":
		var plan servePlan
		if cfg, _, plan, err = loadServe(path); err != nil {
			break
		}
		if len(args) > 0 {
			err = fmt.Errorf("%s takes no arguments: %s", cmd, strings.Join(args, " "))
			break
		}
		err = serve(ctx, cfg, plan)
	case "migrate", "admin":
		if cfg, err = loadConfig(path); err != nil {
			break
		}
		if cmd != "admin" && len(args) > 0 {
			err = fmt.Errorf("%s takes no arguments: %s", cmd, strings.Join(args, " "))
			break
		}
		switch cmd {
		case "migrate":
			err = migrate(ctx, cfg)
		case "admin":
			err = admin(ctx, cfg, args)
		}
	case "openapi":
		var doc []byte
		if doc, err = server.OpenAPI(); err == nil {
			_, err = os.Stdout.Write(doc)
		}
	case "version", "--version":
		fmt.Println(version.Version)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "luxd:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: luxd [--config FILE] migrate | admin <command> | serve | validate | check-config | openapi | version

Configuration: FILE (TOML), else LUX_CONFIG, else /etc/lux/luxd.toml if it
exists; environment variables override it (docs/operations.md).

validate checks everything serve checks before it connects, and connects
to nothing; it prints "ok: FILE" (or "ok: no file"). check-config is an
alias of validate.

admin commands:
  create-tenant --name N [--max-runs N] [--max-hosts N] [--retention-days N] [--expire-after-days N]
  create-key --tenant T [--name N] [--scopes read,run,admin]
  create-operator-key [--name N]
  create-host-token [--tenant T] [--pool P] [--label k=v ...]
  create-pool --name N --provider static|ec2 [--tenant T] [--shared] [--default[=false]]
              [--min N] [--max N] [--warm N] [--template JSON]
              [--hourly-price D --currency C]   (static pools: hosts' default price)
              [--shape SHAPE] [--placement spread|pack]
  set-quota --tenant T [--max-runs N] [--max-hosts N] [--max-storage BYTES] [--retention-days N] [--expire-after-days N]
  costs backfill-volumes --pool P [--tenant T] --volume type=gp3,size=100,iops=3000,throughput=125 [--volume ...] [--dry-run]
              (hosts launched before luxd recorded volumes: their block storage, assumed)`)
	os.Exit(2)
}

func migrate(ctx context.Context, cfg config) error {
	dsn, err := require(cfg.Database.URL, "database.url", "LUX_DATABASE_URL")
	if err != nil {
		return err
	}
	applied, err := store.Migrate(ctx, dsn, cfg.Database.AppPassword)
	for _, v := range applied {
		fmt.Fprintln(os.Stderr, "applied", v)
	}
	return err
}

func serve(ctx context.Context, c config, plan servePlan) error {
	level := slog.LevelInfo
	if bool(c.Debug) {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	db, err := store.OpenConfig(ctx, plan.db)
	if err != nil {
		return err
	}
	defer db.Close()
	blobs, err := blob.New(ctx, plan.s3)
	if err != nil {
		return err
	}
	if err := blobs.Check(ctx); err != nil {
		return fmt.Errorf("blob store: %w", err)
	}
	plugins := make([]server.CostPluginConfig, 0, len(c.Costs.Plugin))
	for _, p := range c.Costs.Plugin {
		plugin := server.CostPluginConfig{Name: p.Name, URL: p.URL, TokenFile: p.TokenFile, TokenEnv: p.TokenEnv, Insecure: p.Insecure}
		if p.Timeout != nil {
			plugin.Timeout = p.Timeout.Duration
		}
		if p.MaxBatch != nil {
			plugin.MaxBatch = *p.MaxBatch
		}
		for _, d := range p.Settle {
			plugin.Settle = append(plugin.Settle, d.Duration)
		}
		plugins = append(plugins, plugin)
	}
	settle := make([]time.Duration, 0, len(c.Costs.Settle))
	for _, d := range c.Costs.Settle {
		settle = append(settle, d.Duration)
	}
	srv := server.New(server.Config{
		CheckpointBytes:      int64(c.CheckpointLimit.Bytes),
		Listen:               c.Listen,
		PublicURL:            c.PublicURL,
		RunnerURL:            c.RunnerURL,
		RunnerBinDir:         c.RunnerBinDir,
		ControlPlanePorts:    c.Runners.ControlPlanePorts,
		LeaseDuration:        c.Lease.Duration,
		Tick:                 c.Tick.Duration,
		ScaleDownAfter:       c.ScaleDownAfter.Duration,
		LaunchTimeout:        c.LaunchTimeout.Duration,
		ProviderCheckEvery:   c.ProviderCheckEvery.Duration,
		LostGrace:            c.LostGrace.Duration,
		ListingLag:           c.ListingLag.Duration,
		OutdatedDrainPercent: c.OutdatedDrainPercent,
		Defaults:             c.specDefaults(),
		SampleEvery:          c.History.SampleEvery.Duration,
		HistoryRaw:           c.History.Raw.Duration,
		HistoryMinutes:       c.History.Minutes.Duration,
		HistoryHours:         c.History.Hours.Duration,
		DiskPaths:            c.History.DiskPaths,
		Costs: server.CostsConfig{
			Enabled:       c.Costs.Enabled,
			Every:         c.Costs.Every.Duration,
			DrainEvery:    c.Costs.DrainEvery.Duration,
			Batch:         c.Costs.Batch,
			Plugins:       plugins,
			Settle:        settle,
			SettleGiveUp:  c.Costs.SettleGiveUp.Duration,
			Backoff:       c.Costs.Backoff.Duration,
			BackoffMax:    c.Costs.BackoffMax.Duration,
			DescribeEvery: c.Costs.DescribeEvery.Duration,
			Hourly:        c.Costs.Hourly.Duration,
			ComputeEC2:    c.Costs.Compute.EC2,
			PricesRefresh: c.Costs.Compute.PricesRefresh.Duration,
			Prices: map[string]server.PriceProvider{
				"ec2": ec2.NewPrices(c.Costs.Compute.PricingRegion, c.Costs.Compute.PricingEndpoint, c.EC2.Endpoint),
			},
		},
		Providers:         providers(c, log),
		Market:            server.MarketConfig{Every: c.Market.Every.Duration, Candidates: c.Market.Candidates},
		Registry:          c.registryConfig(),
		LiveSnapshotEvery: c.Snapshots.LiveEvery.Duration,
		LiveSnapshotHosts: c.Snapshots.LiveHosts,
		ConsoleAuth: server.ConsoleAuth{
			Mode:            c.Console.Auth,
			CFTeam:          c.Console.CloudflareAccess.Team,
			CFAud:           c.Console.CloudflareAccess.AUD,
			CFOperators:     c.Console.CloudflareAccess.Operators,
			CFDefaultTenant: c.Console.CloudflareAccess.DefaultTenant,
		},
		AllowedOrigins: c.Console.AllowedOrigins,
		Preview: server.PreviewConfig{
			Domain:        c.Preview.Domain,
			Listen:        c.Preview.Listen,
			Auth:          c.Preview.Auth,
			HoldFor:       c.Preview.HoldFor.Duration,
			CFAud:         c.Preview.CloudflareAccess.AUD,
			Scheme:        c.Preview.Scheme,
			PublicPort:    c.Preview.PublicPort,
			ActivityEvery: c.Preview.ActivityEvery.Duration,
			IdleCheck:     c.Preview.IdleCheck.Duration,
		},
	}, db, blobs, log)
	return srv.Run(ctx)
}

// optBool is a boolean flag that knows whether it was given.
type optBool struct{ v *bool }

func (b *optBool) String() string {
	if b.v == nil {
		return ""
	}
	return strconv.FormatBool(*b.v)
}
func (b *optBool) Set(s string) error {
	v, err := strconv.ParseBool(s)
	b.v = &v
	return err
}
func (b *optBool) IsBoolFlag() bool { return true }

type labelsFlag map[string]string

func (l labelsFlag) String() string { return "" }
func (l labelsFlag) Set(v string) error {
	k, val, ok := strings.Cut(v, "=")
	if !ok || k == "" {
		return errors.New("want key=value")
	}
	l[k] = val
	return nil
}

func admin(ctx context.Context, cfg config, args []string) error {
	if len(args) == 0 {
		usage()
	}
	dsn, err := require(cfg.Database.URL, "database.url", "LUX_DATABASE_URL")
	if err != nil {
		return err
	}
	db, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	out := json.NewEncoder(os.Stdout)
	fs := flag.NewFlagSet(args[0], flag.ExitOnError)
	sys := store.System()

	switch args[0] {
	case "create-tenant":
		name := fs.String("name", "", "tenant name")
		ownerEmail := fs.String("owner", "", "invite the first owner by email (Cloudflare Access mode)")
		maxRuns := fs.Int("max-runs", 0, "max concurrent runs (0: unlimited)")
		maxHosts := fs.Int("max-hosts", 0, "max hosts (0: unlimited)")
		retention := fs.Int("retention-days", 30, "days to keep a terminated Run's snapshots and output, from its terminate")
		expire := fs.Int("expire-after-days", 90, "days a stopped, lost, failed or succeeded Run may rest before it is terminated (0: never)")
		fs.Parse(args[1:])
		if *name == "" {
			return errors.New("--name is required")
		}
		if *expire < 0 {
			return errors.New("--expire-after-days must be 0 (never) or more")
		}
		if *ownerEmail != "" {
			if cfg.Console.Auth != "cloudflare-access" {
				return errors.New("invitations_unavailable: --owner requires cloudflare-access console auth")
			}
			if !server.ValidAccessOperatorEmail(*ownerEmail) {
				return errors.New("invalid owner email")
			}
		}
		invitationCode := ""
		tenantID := ids.New(ids.Tenant)
		key := ids.Secret("lux")
		err := db.Tx(ctx, sys, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO tenants (id, name, retention_days, max_concurrent_runs, max_hosts, expire_after_days)
				VALUES ($1, $2, $3, nullif($4, 0), nullif($5, 0), $6)`, tenantID, *name, *retention, *maxRuns, *maxHosts, *expire); err != nil {
				return err
			}
			if *ownerEmail != "" {
				invitationCode = ids.Secret("invite")
				if _, err := tx.Exec(ctx, `INSERT INTO invitations(id,tenant_id,code,email,role,expires_at) VALUES($1,$2,$3,$4,'owner',now()+interval '14 days')`, ids.New(ids.Invitation), tenantID, invitationCode, *ownerEmail); err != nil {
					return err
				}
			}
			_, err := tx.Exec(ctx, `INSERT INTO api_keys (id, tenant_id, name, key_hash, scopes) VALUES ($1, $2, 'bootstrap', $3, $4)`,
				ids.New(ids.APIKey), tenantID, ids.Hash(key), []string{"admin"})
			return err
		})
		if err != nil {
			return err
		}
		answer := map[string]string{"tenantId": tenantID, "apiKey": key}
		if invitationCode != "" {
			answer["invitationCode"] = invitationCode
			answer["invitationUrl"] = strings.TrimRight(cfg.PublicURL, "/") + "/invite/" + invitationCode
		}
		return out.Encode(answer)

	case "create-key":
		tenant := fs.String("tenant", "", "tenant id")
		name := fs.String("name", "key", "key name")
		scopes := fs.String("scopes", "run", "comma-separated: read, run, admin")
		fs.Parse(args[1:])
		if *tenant == "" {
			return errors.New("--tenant is required")
		}
		sc := strings.Split(*scopes, ",")
		for _, s := range sc {
			if s != "read" && s != "run" && s != "admin" {
				return fmt.Errorf("unknown scope %q", s)
			}
		}
		key := ids.Secret("lux")
		err := db.Tx(ctx, sys, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO api_keys (id, tenant_id, name, key_hash, scopes) VALUES ($1, $2, $3, $4, $5)`,
				ids.New(ids.APIKey), *tenant, *name, ids.Hash(key), sc)
			return err
		})
		if err != nil {
			return err
		}
		return out.Encode(map[string]string{"apiKey": key})

	case "create-operator-key":
		// An operator key belongs to no tenant: it reads and acts on every
		// tenant's Runs and hosts. Only ever made here, never over the API.
		name := fs.String("name", "operator", "key name")
		fs.Parse(args[1:])
		key := ids.Secret("lux")
		err := db.Tx(ctx, sys, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO api_keys (id, tenant_id, name, key_hash, scopes) VALUES ($1, NULL, $2, $3, $4)`,
				ids.New(ids.APIKey), *name, ids.Hash(key), []string{"operator"})
			return err
		})
		if err != nil {
			return err
		}
		return out.Encode(map[string]string{"apiKey": key})

	case "create-host-token":
		tenant := fs.String("tenant", "", "tenant id (empty: a platform host)")
		pool := fs.String("pool", "default", "pool the hosts join")
		labels := labelsFlag{}
		fs.Var(labels, "label", "host label key=value (repeatable)")
		fs.Parse(args[1:])
		token := ids.Secret("luxh")
		err := db.Tx(ctx, sys, func(tx pgx.Tx) error {
			if err := server.CheckPoolName(ctx, tx, optional(*tenant), *pool); err != nil {
				return err
			}
			// The token names its pool by id. A static pool used to exist as
			// a name on its tokens alone: one with no row gets one.
			poolID, err := server.EnsureStaticPool(ctx, tx, *tenant, *pool)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `INSERT INTO host_tokens (id, tenant_id, pool_id, labels, token_hash) VALUES ($1, nullif($2, ''), $3, $4, $5)`,
				ids.New(ids.HostToken), *tenant, poolID, map[string]string(labels), ids.Hash(token))
			return err
		})
		if err != nil {
			return err
		}
		return out.Encode(map[string]string{"token": token})

	case "create-pool":
		name := fs.String("name", "", "pool name")
		provider := fs.String("provider", "static", "static | ec2")
		tenant := fs.String("tenant", "", "tenant id (empty: a platform pool)")
		shared := fs.Bool("shared", false, "platform pool whose hosts may run several tenants' Runs")
		minH := fs.Int("min", 0, "minimum hosts")
		maxH := fs.Int("max", 0, "maximum hosts")
		warm := fs.Int("warm", 0, "idle hosts to keep ready")
		scaleDown := fs.Duration("scale-down-after", 0, "how long a host stays idle before it is released (default: scale_down_after)")
		warmActive := fs.Bool("warm-while-active", false, "keep --warm hosts only while the pool is in use")
		template := fs.String("template", "{}", "provider template (JSON)")
		price := fs.String("hourly-price", "", "static pools: default hourly price of hosts registering into it (a decimal; with --currency); replaces the pool's, like every flag here")
		currency := fs.String("currency", "", "the currency of --hourly-price (ISO 4217, e.g. USD)")
		shapeArg := fs.String("shape", "", "make it a shaped pool: family=m,arch=arm64,cpus=8,memory=32Gi,disk=160Gi,min-cpus=0.5,default-cpus=2 (every key), optionally disk-headroom=10Gi; replaces the pool's, like every flag here")
		placement := fs.String("placement", "", "spread (fewest Runs first) or pack (most allocated host first); omitted: pack for a shaped pool, spread otherwise; replaces the pool's, like every flag here")
		var isDefault optBool
		fs.Var(&isDefault, "default", "mark it its owner's default pool (the platform's, without --tenant); --default=false clears the mark; omitted leaves it")
		var preemptible optBool
		fs.Var(&preemptible, "preemptible", "false: lux never preempts its Runs (an ec2 pool launches on-demand instances); omitted: the template's spot if set, else true on create, unchanged on update")
		fs.Parse(args[1:])
		var tmpl map[string]any
		if err := json.Unmarshal([]byte(*template), &tmpl); err != nil {
			return fmt.Errorf("--template: %w", err)
		}
		if *shared && *tenant != "" {
			return errors.New("only platform pools (no --tenant) can be shared")
		}
		if err := server.ValidPoolPrice(*provider, *price, *currency); err != nil {
			return err
		}
		var shape *server.PoolShape
		if *shapeArg != "" {
			var err error
			if shape, err = server.ParseShape(*shapeArg); err != nil {
				return fmt.Errorf("--shape: %w", err)
			}
		}
		if err := server.CheckPoolShape(ctx, db, *provider, tmpl, shape); err != nil {
			return err
		}
		if err := server.ValidPlacement(*placement); err != nil {
			return err
		}
		log := slog.New(slog.NewTextHandler(os.Stderr, nil))
		id := ids.New(ids.Pool)
		checkedID, err := server.CheckPoolTemplate(ctx, db, providers(cfg, log), *tenant, *name, id, *provider, tmpl, preemptible.v)
		if err != nil {
			return err
		}
		err = db.Tx(ctx, sys, func(tx pgx.Tx) error {
			if err := server.CheckPoolName(ctx, tx, optional(*tenant), *name); err != nil {
				return err
			}
			// SavePool records the change and any mark it moves as pool events, in this transaction.
			return server.SavePool(ctx, tx, *tenant, *name, isDefault.v, func() error {
				pre, err := server.SavePoolPreemptible(ctx, tx, *tenant, *name, *provider, tmpl, preemptible.v)
				if err != nil {
					return err
				}
				var storedID string
				err = tx.QueryRow(ctx, `INSERT INTO pools (id, tenant_id, name, provider, template, min_hosts, max_hosts, warm_hosts, shared,
						scale_down_after_s, warm_while_active, hourly_price, price_currency, shape, placement, preemptible)
					VALUES ($1, nullif($2, ''), $3, $4, $5, $6, $7, $8, $9, nullif($10, 0), $11, nullif($12, '')::numeric, nullif($13, ''), $14, nullif($15, ''), $16)
					ON CONFLICT (coalesce(tenant_id, ''), name) DO UPDATE SET provider = EXCLUDED.provider, template = EXCLUDED.template,
						min_hosts = EXCLUDED.min_hosts, max_hosts = EXCLUDED.max_hosts, warm_hosts = EXCLUDED.warm_hosts, shared = EXCLUDED.shared,
						scale_down_after_s = EXCLUDED.scale_down_after_s, warm_while_active = EXCLUDED.warm_while_active,
						hourly_price = EXCLUDED.hourly_price, price_currency = EXCLUDED.price_currency, shape = EXCLUDED.shape,
						placement = EXCLUDED.placement, preemptible = EXCLUDED.preemptible,
						`+server.PoolRevive+` RETURNING id`,
					id, *tenant, *name, *provider, tmpl, *minH, *maxH, *warm, *shared, int(*scaleDown/time.Second), *warmActive, *price, *currency, shape,
					*placement, pre).Scan(&storedID)
				if err != nil {
					return err
				}
				return server.ConfirmCheckedPool(*name, storedID, checkedID)
			})
		})
		if err != nil {
			return err
		}
		return out.Encode(map[string]string{"pool": *name})

	case "costs":
		return adminCosts(ctx, cfg, db, args[1:])

	case "set-quota":
		tenant := fs.String("tenant", "", "tenant id")
		maxRuns := fs.Int("max-runs", -1, "max concurrent runs (0: unlimited)")
		maxHosts := fs.Int("max-hosts", -1, "max hosts (0: unlimited)")
		maxStorage := fs.Int64("max-storage", -1, "max stored bytes (0: unlimited)")
		retention := fs.Int("retention-days", -1, "days to keep a terminated Run's snapshots and output, from its terminate")
		expire := fs.Int("expire-after-days", -1, "days a stopped, lost, failed or succeeded Run may rest before it is terminated (0: never)")
		fs.Parse(args[1:])
		err := db.Tx(ctx, sys, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE tenants SET
					max_concurrent_runs = CASE WHEN $2 < 0 THEN max_concurrent_runs ELSE nullif($2, 0) END,
					max_hosts = CASE WHEN $3 < 0 THEN max_hosts ELSE nullif($3, 0) END,
					max_storage_bytes = CASE WHEN $4 < 0 THEN max_storage_bytes ELSE nullif($4, 0) END,
					retention_days = CASE WHEN $5 < 0 THEN retention_days ELSE $5 END,
					expire_after_days = CASE WHEN $6 < 0 THEN expire_after_days ELSE $6 END
				WHERE id = $1`, *tenant, *maxRuns, *maxHosts, *maxStorage, *retention, *expire)
			return err
		})
		if err != nil {
			return err
		}
		return out.Encode(map[string]bool{"ok": true})
	}
	usage()
	return nil
}

// adminCosts runs luxd admin costs <command>.
func adminCosts(ctx context.Context, cfg config, db *store.Store, args []string) error {
	if len(args) == 0 || args[0] != "backfill-volumes" {
		usage()
	}
	fs := flag.NewFlagSet("backfill-volumes", flag.ExitOnError)
	pool := fs.String("pool", "", "the pool whose hosts get the volumes")
	tenant := fs.String("tenant", "", "the pool's tenant (id or name; empty: a platform pool)")
	dryRun := fs.Bool("dry-run", false, "print what would be done, change nothing")
	var volumes []server.HostVolume
	fs.Func("volume", "a volume every host of the pool launched with: type=gp3,size=100,iops=3000,throughput=125 (repeatable)", func(s string) error {
		v, err := server.ParseVolume(s)
		if err == nil {
			volumes = append(volumes, v)
		}
		return err
	})
	fs.Parse(args[1:])
	if *pool == "" || len(volumes) == 0 {
		return errors.New("--pool and at least one --volume are required")
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	srv := server.New(server.Config{Costs: server.CostsConfig{
		Hourly:        cfg.Costs.Hourly.Duration,
		PricesRefresh: cfg.Costs.Compute.PricesRefresh.Duration,
		Prices: map[string]server.PriceProvider{
			"ec2": ec2.NewPrices(cfg.Costs.Compute.PricingRegion, cfg.Costs.Compute.PricingEndpoint, cfg.EC2.Endpoint),
		},
	}}, db, nil, log)
	rep, err := srv.BackfillVolumes(ctx, server.BackfillVolumes{Pool: *pool, Tenant: *tenant, Volumes: volumes, DryRun: *dryRun})
	if err != nil {
		return err
	}
	for _, sk := range rep.Skipped {
		log.Warn("backfill-volumes: Run not re-evaluated", "run", sk.Run, "host", sk.Host, "reason", sk.Reason)
	}
	return json.NewEncoder(os.Stdout).Encode(rep)
}

// optional is s, or nil when empty: a tenant flag left out means the platform.
func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
