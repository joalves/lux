package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"

	"github.com/marcioapm/lux/internal/ec2"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/server"
	"github.com/marcioapm/lux/internal/spec"
)

// config is luxd's configuration: a TOML file, then environment variables,
// which override it. Every setting has both: the TOML key (a table and a
// key: [s3] bucket) and the variable in its env tag. docs/operations.md
// lists them.
type config struct {
	CheckpointLimit size `toml:"checkpoint_limit" env:"LUX_CHECKPOINT_LIMIT"`
	Database        struct {
		URL         string `toml:"url" env:"LUX_DATABASE_URL"`
		AppPassword string `toml:"app_password" env:"LUX_APP_PASSWORD"`
	} `toml:"database"`
	Listen    string `toml:"listen" env:"LUX_LISTEN"`
	PublicURL string `toml:"public_url" env:"LUX_PUBLIC_URL"`
	// RunnerURL is what runners dial (LUX_URL in a provisioned host's
	// env); it may be a private address unreachable from clients. Empty:
	// PublicURL.
	RunnerURL string `toml:"runner_url" env:"LUX_RUNNER_URL"`
	// RunnerBinDir holds runner binaries luxd serves for self-update:
	// <dir>/linux-{arm64,amd64}/{lux-runner,lux-shim}.
	RunnerBinDir string `toml:"runner_bin_dir" env:"LUX_RUNNER_BIN_DIR"`
	Runners      struct {
		// ControlPlanePorts: TCP ports on the control plane's addresses
		// that Runs may reach; in the environment, comma-separated.
		ControlPlanePorts []int `toml:"control_plane_ports" env:"LUX_RUNNER_CONTROL_PLANE_PORTS"`
	} `toml:"runners"`
	Debug onFlag `toml:"debug" env:"LUX_DEBUG"`
	S3    struct {
		Bucket         string `toml:"bucket" env:"LUX_S3_BUCKET"`
		Endpoint       string `toml:"endpoint" env:"LUX_S3_ENDPOINT"`
		PublicEndpoint string `toml:"public_endpoint" env:"LUX_S3_PUBLIC_ENDPOINT"`
		Region         string `toml:"region" env:"LUX_S3_REGION"`
		AccessKey      string `toml:"access_key" env:"LUX_S3_ACCESS_KEY"`
		SecretKey      string `toml:"secret_key" env:"LUX_S3_SECRET_KEY"`
	} `toml:"s3"`
	Lease          duration `toml:"lease" env:"LUX_LEASE"`
	Tick           duration `toml:"tick" env:"LUX_TICK"`
	ScaleDownAfter duration `toml:"scale_down_after" env:"LUX_SCALE_DOWN_AFTER"`
	LaunchTimeout  duration `toml:"launch_timeout" env:"LUX_LAUNCH_TIMEOUT"`
	// How often each pool's instances are listed with the provider, how
	// long a lost provisioned host keeps its instance, and how long after a
	// launch the listings may still miss it.
	ProviderCheckEvery duration `toml:"provider_check_every" env:"LUX_PROVIDER_CHECK_EVERY"`
	LostGrace          duration `toml:"lost_grace" env:"LUX_LOST_GRACE"`
	ListingLag         duration `toml:"listing_lag" env:"LUX_LISTING_LAG"`
	// OutdatedDrainPercent caps concurrent outdated-binaries drains per
	// pool, as a percentage of its live hosts (at least 1). Default 10.
	OutdatedDrainPercent int `toml:"outdated_drain_percent" env:"LUX_OUTDATED_DRAIN_PERCENT"`
	Defaults             struct {
		CPUs      float64  `toml:"cpus" env:"LUX_DEFAULT_CPUS"`
		Memory    size     `toml:"memory" env:"LUX_DEFAULT_MEMORY"`
		Disk      size     `toml:"disk" env:"LUX_DEFAULT_DISK"`
		Pids      int      `toml:"pids" env:"LUX_DEFAULT_PIDS"`
		DiskGrace duration `toml:"disk_grace" env:"LUX_DEFAULT_DISK_GRACE"`
	} `toml:"defaults"`
	History struct {
		SampleEvery duration `toml:"sample_every" env:"LUX_SAMPLE_EVERY"`
		Raw         duration `toml:"raw" env:"LUX_HISTORY_RAW"`
		Minutes     duration `toml:"minutes" env:"LUX_HISTORY_MINUTES"`
		Hours       duration `toml:"hours" env:"LUX_HISTORY_HOURS"`
		// DiskPaths: directories whose filesystems the control host's
		// history tracks; in the environment, comma-separated. Empty
		// ([] or only commas): no disk samples.
		DiskPaths []string `toml:"disk_paths" env:"LUX_HISTORY_DISK_PATHS"`
	} `toml:"history"`
	// Costs: the cost tick and the drainer of the cost queue
	// (docs/costs.md, section 5). Off: neither runs.
	Costs struct {
		Enabled       bool               `toml:"enabled" env:"LUX_COSTS"`
		Every         duration           `toml:"every" env:"LUX_COSTS_EVERY"`
		DrainEvery    duration           `toml:"drain_every" env:"LUX_COSTS_DRAIN_EVERY"`
		Batch         int                `toml:"batch" env:"LUX_COSTS_BATCH"`
		Settle        []duration         `toml:"settle" env:"LUX_COSTS_SETTLE"`
		SettleGiveUp  duration           `toml:"settle_give_up" env:"LUX_COSTS_SETTLE_GIVE_UP"`
		Backoff       duration           `toml:"backoff" env:"LUX_COSTS_BACKOFF"`
		BackoffMax    duration           `toml:"backoff_max" env:"LUX_COSTS_BACKOFF_MAX"`
		DescribeEvery duration           `toml:"describe_every" env:"LUX_COSTS_DESCRIBE_EVERY"`
		Hourly        duration           `toml:"hourly" env:"LUX_COSTS_HOURLY"`
		Plugin        []costPluginConfig `toml:"plugin" env:"LUX_COSTS_PLUGINS"`
		Compute       struct {
			EC2             bool     `toml:"ec2" env:"LUX_COSTS_COMPUTE_EC2"`
			PricesRefresh   duration `toml:"prices_refresh" env:"LUX_COSTS_PRICES_REFRESH"`
			PricingRegion   string   `toml:"pricing_region" env:"LUX_COSTS_PRICING_REGION"`
			PricingEndpoint string   `toml:"pricing_endpoint" env:"LUX_PRICING_ENDPOINT"`
		} `toml:"compute"`
	} `toml:"costs"`
	// Market: candidate instance types' prices and spot placement scores,
	// sampled for a future pool advisor (docs/telemetry.md#market-data).
	Market struct {
		// Every: how often each candidate type is sampled; 0 is off.
		Every duration `toml:"every" env:"LUX_MARKET_EVERY"`
		// Candidates: instance types sampled for every pool besides its
		// template's; in the environment, comma-separated.
		Candidates []string `toml:"candidates" env:"LUX_MARKET_CANDIDATES"`
	} `toml:"market"`
	// Snapshots: live snapshots of running placements
	// (docs/concepts.md#live-snapshots).
	Snapshots struct {
		// LiveEvery: how often a running placement's state volumes are
		// snapshotted and uploaded; 0 is never.
		LiveEvery duration `toml:"live_every" env:"LUX_LIVE_SNAPSHOT_EVERY"`
		// LiveHosts: "spot" (placements on spot hosts) or "all".
		LiveHosts string `toml:"live_hosts" env:"LUX_LIVE_SNAPSHOT_HOSTS"`
	} `toml:"snapshots"`
	EC2 struct {
		Endpoint string `toml:"endpoint" env:"LUX_EC2_ENDPOINT"`
		// NoCapacityRetryAfter: how long a candidate (region, instance
		// type, launch template, subnet, market) EC2 had no capacity for
		// is skipped by later launches; 0 never skips.
		NoCapacityRetryAfter duration `toml:"no_capacity_retry_after" env:"LUX_EC2_NO_CAPACITY_RETRY_AFTER"`
	} `toml:"ec2"`
	Console struct {
		// Auth: "key" (paste an API key) or "cloudflare-access".
		Auth             string `toml:"auth" env:"LUX_CONSOLE_AUTH"`
		CloudflareAccess struct {
			Team          string   `toml:"team" env:"LUX_CF_ACCESS_TEAM"`
			AUD           string   `toml:"aud" env:"LUX_CF_ACCESS_AUD"`
			Operators     []string `toml:"operators" env:"LUX_CF_ACCESS_OPERATORS"`
			DefaultTenant string   `toml:"default_tenant" env:"LUX_CF_ACCESS_DEFAULT_TENANT"`
		} `toml:"cloudflare_access"`
		// AllowedOrigins: origins (besides public_url's and a request's
		// own) whose pages may open interactive streams.
		AllowedOrigins []string `toml:"allowed_origins" env:"LUX_CONSOLE_ALLOWED_ORIGINS"`
	} `toml:"console"`
	// Preview: the preview listener (docs/operators.md#previews).
	Preview struct {
		Domain           string   `toml:"domain" env:"LUX_PREVIEW_DOMAIN"`
		Listen           string   `toml:"listen" env:"LUX_PREVIEW_LISTEN"`
		Auth             string   `toml:"auth" env:"LUX_PREVIEW_AUTH"`
		HoldFor          duration `toml:"hold_for" env:"LUX_PREVIEW_HOLD_FOR"`
		Scheme           string   `toml:"scheme" env:"LUX_PREVIEW_SCHEME"`
		PublicPort       int      `toml:"public_port" env:"LUX_PREVIEW_PUBLIC_PORT"`
		ActivityEvery    duration `toml:"activity_every" env:"LUX_PREVIEW_ACTIVITY_EVERY"`
		IdleCheck        duration `toml:"idle_check" env:"LUX_PREVIEW_IDLE_CHECK"`
		CloudflareAccess struct {
			AUD string `toml:"aud" env:"LUX_PREVIEW_CF_ACCESS_AUD"`
		} `toml:"cloudflare_access"`
	} `toml:"preview"`
	// Registry: the registry luxd mints pull credentials for, and the
	// provider that mints them (docs/operations.md#registry-pull-credentials).
	// No host: off.
	Registry struct {
		Provider string `toml:"provider" env:"LUX_REGISTRY_PROVIDER"`
		Host     string `toml:"host" env:"LUX_REGISTRY_HOST"`
		// ECR: [registry.ecr], provider "ecr" only.
		ECR struct {
			Region      string `toml:"region" env:"LUX_REGISTRY_ECR_REGION"`
			PullRoleARN string `toml:"pull_role_arn" env:"LUX_REGISTRY_ECR_PULL_ROLE_ARN"`
		} `toml:"ecr"`
		// Grants: in the environment, a JSON array of {owner, tenants}.
		Grants []registryGrant `toml:"grants" env:"LUX_REGISTRY_GRANTS"`
		// Integrations: each integration's registry.access ceiling, by
		// name; in the environment, a JSON object of the same.
		Integrations map[string]registryIntegration `toml:"integrations" env:"LUX_REGISTRY_INTEGRATIONS"`
	} `toml:"registry"`
}

// registryIntegration is one [registry.integrations.<name>].
type registryIntegration struct {
	ServiceAccountID string   `toml:"service_account_id" json:"service_account_id"`
	RepoPrefix       string   `toml:"repo_prefix" json:"repo_prefix"`
	Read             []string `toml:"read" json:"read"`
	Push             []string `toml:"push" json:"push"`
	ContainerRoleARN string   `toml:"container_role_arn" json:"container_role_arn"`
}

// registryGrant is one [[registry.grants]]; nil tenants is every tenant.
type registryGrant struct {
	Owner   string   `toml:"owner" json:"owner"`
	Tenants []string `toml:"tenants" json:"tenants"`
}

// Nil timeout and max_batch use the transport defaults; explicit zero is invalid.
type costPluginConfig struct {
	Name      string     `toml:"name" json:"name"`
	URL       string     `toml:"url" json:"url"`
	TokenFile string     `toml:"token_file" json:"token_file"`
	TokenEnv  string     `toml:"token_env" json:"token_env"`
	Timeout   *duration  `toml:"timeout" json:"timeout"`
	MaxBatch  *int       `toml:"max_batch" json:"max_batch"`
	Settle    []duration `toml:"settle" json:"settle"`
	Insecure  bool       `toml:"insecure" json:"insecure"`
}

// onFlag is a bool the environment sets with any non-empty value
// (LUX_DEBUG=1, =yes), as it always has; in the file, true or false.
type onFlag bool

func (f *onFlag) UnmarshalText(b []byte) error {
	*f = onFlag(len(b) > 0 && string(b) != "false" && string(b) != "0")
	return nil
}

// duration is a time.Duration written as a Go duration string ("30s").
type duration struct{ time.Duration }

func (d *duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(string(b))
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	return d.UnmarshalText([]byte(s))
}

// size is a number of bytes written as a string: a size ("8Gi") or digits.
type size struct{ spec.Bytes }

// specDefaults is [defaults] as luxd fills them into a Run's spec.
func (c config) specDefaults() spec.Defaults {
	d := c.Defaults
	return spec.Defaults{CPUs: d.CPUs, Memory: d.Memory.Bytes, Disk: d.Disk.Bytes, Pids: d.Pids, DiskGrace: d.DiskGrace.Duration}
}

func (s *size) UnmarshalText(b []byte) error {
	return s.UnmarshalJSON(strconv.AppendQuote(nil, string(b)))
}

// configFlag takes --config FILE (or --config=FILE) out of luxd's
// arguments, wherever it is.
func configFlag(args []string) (path string, rest []string, err error) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--config":
			if i+1 == len(args) || strings.HasPrefix(args[i+1], "-") {
				return "", nil, errors.New("--config needs a file")
			}
			path = args[i+1]
			i++
		case strings.HasPrefix(a, "--config="):
			path = strings.TrimPrefix(a, "--config=")
		default:
			rest = append(rest, a)
			continue
		}
		if path == "" {
			return "", nil, errors.New("--config needs a file")
		}
	}
	return path, rest, nil
}

// defaultConfigPath is read when it exists and no other file is named.
const defaultConfigPath = "/etc/lux/luxd.toml"

func defaultConfig() config {
	var c config
	c.Database.AppPassword = "lux_app"
	c.Listen = "127.0.0.1:7070"
	c.S3.Region = "us-east-1"
	c.RunnerBinDir = "/usr/local/lib/lux/runner"
	c.Lease.Duration = 30 * time.Second
	c.Tick.Duration = time.Second
	c.ScaleDownAfter.Duration = server.DefaultScaleDownAfter
	c.LaunchTimeout.Duration = server.DefaultLaunchTimeout
	c.ProviderCheckEvery.Duration = server.DefaultProviderCheckEvery
	c.LostGrace.Duration = server.DefaultLostGrace
	c.ListingLag.Duration = server.DefaultListingLag
	c.OutdatedDrainPercent = server.DefaultOutdatedDrainPercent
	c.EC2.NoCapacityRetryAfter.Duration = ec2.DefaultNoCapacityRetryAfter
	c.Market.Every.Duration = server.DefaultMarketEvery
	c.Snapshots.LiveEvery.Duration = server.DefaultLiveSnapshotEvery
	c.Snapshots.LiveHosts = server.LiveSnapshotsOnSpot
	d := spec.BuiltinDefaults
	c.Defaults.CPUs, c.Defaults.Memory.Bytes, c.Defaults.Disk.Bytes, c.Defaults.Pids = d.CPUs, d.Memory, d.Disk, d.Pids
	c.Defaults.DiskGrace.Duration = d.DiskGrace
	c.History.SampleEvery.Duration = 10 * time.Second
	c.History.Raw.Duration = server.DefaultHistoryRaw
	c.History.Minutes.Duration = server.DefaultHistoryMinutes
	c.History.Hours.Duration = server.DefaultHistoryHours
	c.History.DiskPaths = slices.Clone(server.DefaultDiskPaths)
	c.Costs.Enabled = true
	c.Costs.Every.Duration = server.DefaultCostsEvery
	c.Costs.DrainEvery.Duration = server.DefaultCostsDrainEvery
	c.Costs.Batch = server.DefaultCostsBatch
	c.Costs.Settle = []duration{{10 * time.Minute}, {time.Hour}}
	c.Costs.SettleGiveUp.Duration = 168 * time.Hour
	c.Costs.Backoff.Duration = 10 * time.Second
	c.Costs.BackoffMax.Duration = 10 * time.Minute
	c.Costs.DescribeEvery.Duration = time.Hour
	c.Costs.Hourly.Duration = 400 * 24 * time.Hour
	c.Costs.Compute.EC2 = true
	c.Costs.Compute.PricesRefresh.Duration = server.DefaultPricesRefresh
	c.Costs.Compute.PricingRegion = "us-east-1"
	c.Console.Auth = "key"
	c.Preview.Listen = "127.0.0.1:7071"
	c.Preview.HoldFor.Duration = 20 * time.Second
	c.Preview.Scheme = "https"
	c.Preview.ActivityEvery.Duration = 30 * time.Second
	c.Preview.IdleCheck.Duration = 5 * time.Second
	return c
}

// loadConfig reads path (or LUX_CONFIG, or defaultConfigPath if it exists)
// over the defaults, then the environment over that, and checks the result.
func loadConfig(path string) (config, error) {
	c, _, err := loadConfigFile(path)
	return c, err
}

// loadConfigFile is loadConfig that also says which file it read: empty
// when none was (the default path absent, the environment alone).
func loadConfigFile(path string) (config, string, error) {
	c := defaultConfig()
	named := path != ""
	if !named {
		path, named = os.LookupEnv("LUX_CONFIG")
	}
	if !named {
		path = defaultConfigPath
	}
	read := ""
	b, err := os.ReadFile(path)
	switch {
	case err == nil:
		read = path
		warnReadable(path)
		if err := decodeConfig(b, &c); err != nil {
			return c, read, fmt.Errorf("%s: %s", path, tomlError(err))
		}
	case named || !errors.Is(err, fs.ErrNotExist):
		return c, read, err
	}
	for _, r := range retiredKeys {
		if r.env != "" && os.Getenv(r.env) != "" {
			warn("retired: %s; remove it", r.env)
		}
	}
	for _, m := range movedKeys {
		if os.Getenv(m.env) != "" {
			return c, read, fmt.Errorf("%s is not read: set %s instead", m.env, m.to)
		}
	}
	if err := applyEnv(reflect.ValueOf(&c).Elem()); err != nil {
		return c, read, err
	}
	c.Runners.ControlPlanePorts = dedupe(c.Runners.ControlPlanePorts)
	return c, read, c.check()
}

// dedupe keeps the first of each value, in order.
func dedupe(ports []int) []int {
	var out []int
	for _, p := range ports {
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// retiredKey is a setting a release removed. It is accepted, ignored and
// warned about for one more release, so a configuration written for the
// previous release still loads: then it leaves this list and becomes an
// unknown key.
type retiredKey struct {
	toml string // dotted: "s3.old_key"
	env  string // "LUX_S3_OLD_KEY"; empty if it had none
}

var retiredKeys = []retiredKey{}

// movedKey is a setting no release ever read under its old name: unlike a
// retired key it is refused, naming its new place, so a configuration
// written for it fails at startup instead of being silently ignored.
type movedKey struct {
	toml, env string
	to        string // the new TOML key and variable
}

var movedKeys = []movedKey{
	{"registry.region", "LUX_REGISTRY_REGION", "registry.ecr.region (LUX_REGISTRY_ECR_REGION)"},
	{"registry.pull_role_arn", "LUX_REGISTRY_PULL_ROLE_ARN", "registry.ecr.pull_role_arn (LUX_REGISTRY_ECR_PULL_ROLE_ARN)"},
}

// decodeConfig decodes b strictly, except for retired keys: when they are
// the only unknown keys, it warns about each and decodes again without
// them counting. A moved key is refused with its new place.
func decodeConfig(b []byte, c *config) error {
	fresh := *c
	dec := toml.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	err := dec.Decode(c)
	var strict *toml.StrictMissingError
	if !errors.As(err, &strict) {
		return err
	}
	var unknown []toml.DecodeError
	var retired, moved []string
	for _, e := range strict.Errors {
		key := strings.Join(e.Key(), ".")
		if i := slices.IndexFunc(movedKeys, func(m movedKey) bool { return m.toml == key }); i >= 0 {
			moved = append(moved, fmt.Sprintf("%s is not read: set %s instead", key, movedKeys[i].to))
		} else if slices.ContainsFunc(retiredKeys, func(r retiredKey) bool { return r.toml == key }) {
			retired = append(retired, key)
		} else {
			unknown = append(unknown, e)
		}
	}
	if len(moved) > 0 {
		if len(unknown) > 0 {
			moved = append(moved, tomlError(&toml.StrictMissingError{Errors: unknown}))
		}
		return errors.New(strings.Join(moved, "; "))
	}
	if len(unknown) > 0 {
		return &toml.StrictMissingError{Errors: unknown}
	}
	for _, key := range retired {
		warn("retired: %s; remove it", key)
	}
	*c = fresh
	return toml.NewDecoder(bytes.NewReader(b)).Decode(c)
}

// stderr is where warnings go.
var stderr io.Writer = os.Stderr

func warn(format string, args ...any) {
	fmt.Fprintf(stderr, "luxd: warning: "+format+"\n", args...)
}

// applyEnv sets every field whose env variable is set (and not empty).
func applyEnv(v reflect.Value) error {
	t := v.Type()
	for i := range t.NumField() {
		f, fv := t.Field(i), v.Field(i)
		name := f.Tag.Get("env")
		if name == "" {
			if fv.Kind() == reflect.Struct {
				if err := applyEnv(fv); err != nil {
					return err
				}
			}
			continue
		}
		s := os.Getenv(name)
		if s == "" {
			continue
		}
		if err := setField(fv, s); err != nil {
			return fmt.Errorf("%s: %q: %w", name, s, err)
		}
	}
	return nil
}

func setField(v reflect.Value, s string) error {
	if u, ok := v.Addr().Interface().(interface{ UnmarshalText([]byte) error }); ok {
		return u.UnmarshalText([]byte(s))
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(s)
	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		v.SetBool(b)
	case reflect.Int:
		n, err := strconv.Atoi(s)
		if err != nil {
			return err
		}
		v.SetInt(int64(n))
	case reflect.Slice:
		if v.Type() == reflect.TypeFor[[]duration]() || v.Type() == reflect.TypeFor[[]costPluginConfig]() || v.Type() == reflect.TypeFor[[]registryGrant]() {
			dec := json.NewDecoder(strings.NewReader(s))
			dec.DisallowUnknownFields()
			if err := dec.Decode(v.Addr().Interface()); err != nil {
				return err
			}
			var extra any
			if err := dec.Decode(&extra); err != io.EOF {
				return errors.New("expected one JSON array")
			}
			if v.IsNil() {
				return errors.New("expected a JSON array, not null")
			}
			return nil
		}
		if v.Type() == reflect.TypeFor[[]int]() {
			list := []int{}
			for _, e := range strings.Split(s, ",") {
				if e = strings.TrimSpace(e); e == "" {
					continue
				}
				n, err := strconv.Atoi(e)
				if err != nil {
					return err
				}
				list = append(list, n)
			}
			v.Set(reflect.ValueOf(list))
			return nil
		}
		if v.Type().Elem().Kind() != reflect.String {
			return fmt.Errorf("unsupported kind %s", v.Kind())
		}
		// Non-nil even when empty: only commas is an explicit empty list.
		list := []string{}
		for _, e := range strings.Split(s, ",") {
			if e = strings.TrimSpace(e); e != "" {
				list = append(list, e)
			}
		}
		v.Set(reflect.ValueOf(list))
	case reflect.Map:
		if v.Type() != reflect.TypeFor[map[string]registryIntegration]() {
			return fmt.Errorf("unsupported kind %s", v.Kind())
		}
		dec := json.NewDecoder(strings.NewReader(s))
		dec.DisallowUnknownFields()
		m := map[string]registryIntegration{}
		if err := dec.Decode(&m); err != nil {
			return err
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			return errors.New("expected one JSON object")
		}
		if m == nil {
			return errors.New("expected a JSON object, not null")
		}
		v.Set(reflect.ValueOf(m))
	case reflect.Float64:
		n, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		v.SetFloat(n)
	default:
		return fmt.Errorf("unsupported kind %s", v.Kind())
	}
	return nil
}

func (c config) check() error {
	var problems []string
	// Runners heartbeat every third of the lease, at least every second.
	if c.Lease.Duration < 3*time.Second {
		problems = append(problems, "lease (LUX_LEASE) must be at least 3s")
	}
	if !(c.Defaults.CPUs > 0) || math.IsInf(c.Defaults.CPUs, 0) {
		problems = append(problems, "defaults.cpus (LUX_DEFAULT_CPUS) must be a positive number")
	}
	if c.Defaults.Memory.Bytes <= 0 {
		problems = append(problems, "defaults.memory (LUX_DEFAULT_MEMORY) must be a positive size")
	}
	if c.Defaults.Disk.Bytes <= 0 {
		problems = append(problems, "defaults.disk (LUX_DEFAULT_DISK) must be a positive size")
	}
	if c.Defaults.Pids <= 0 {
		problems = append(problems, "defaults.pids (LUX_DEFAULT_PIDS) must be a positive number")
	}
	problems = append(problems, spec.DiskGraceProblems("defaults.disk_grace (LUX_DEFAULT_DISK_GRACE)", c.Defaults.DiskGrace.Duration)...)
	for _, p := range c.History.DiskPaths {
		if !filepath.IsAbs(p) {
			problems = append(problems, fmt.Sprintf("history.disk_paths (LUX_HISTORY_DISK_PATHS) %q: want an absolute path", p))
		}
	}
	if c.Costs.Every.Duration <= 0 {
		problems = append(problems, "costs.every (LUX_COSTS_EVERY) must be positive")
	}
	if c.Costs.DrainEvery.Duration <= 0 {
		problems = append(problems, "costs.drain_every (LUX_COSTS_DRAIN_EVERY) must be positive")
	}
	if c.Costs.Batch <= 0 {
		problems = append(problems, "costs.batch (LUX_COSTS_BATCH) must be a positive number")
	}
	for key, value := range map[string]time.Duration{
		"settle_give_up": c.Costs.SettleGiveUp.Duration,
		"backoff":        c.Costs.Backoff.Duration,
		"backoff_max":    c.Costs.BackoffMax.Duration,
		"describe_every": c.Costs.DescribeEvery.Duration,
		"hourly":         c.Costs.Hourly.Duration,
	} {
		if value <= 0 {
			problems = append(problems, "costs."+key+" must be positive")
		}
	}
	if c.Costs.BackoffMax.Duration < c.Costs.Backoff.Duration {
		problems = append(problems, "costs.backoff_max must be at least costs.backoff")
	}
	checkSettle := func(key string, settle []duration) {
		var previous time.Duration
		for _, d := range settle {
			if d.Duration <= previous {
				problems = append(problems, key+" must contain positive, increasing durations")
				break
			}
			previous = d.Duration
		}
	}
	checkSettle("costs.settle", c.Costs.Settle)
	names := map[string]bool{"compute": true}
	for i, p := range c.Costs.Plugin {
		key := fmt.Sprintf("costs.plugin[%d]", i)
		if p.Name == "" || strings.TrimSpace(p.Name) != p.Name || strings.ContainsAny(p.Name, " \t\r\n") || names[p.Name] {
			problems = append(problems, key+".name must be nonempty, unique and not compute")
		}
		names[p.Name] = true
		u, err := url.Parse(p.URL)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
			problems = append(problems, key+".url must be an http(s) base URL without credentials, query or fragment")
		} else if u.Scheme == "http" && !p.Insecure {
			ip, ipErr := netip.ParseAddr(u.Hostname())
			if u.Hostname() != "localhost" && (ipErr != nil || !ip.IsValid() || !(ip.IsPrivate() || ip.IsLoopback())) {
				problems = append(problems, key+".url plain HTTP requires a loopback/private IP or insecure = true")
			}
		}
		if p.TokenFile != "" && p.TokenEnv != "" {
			problems = append(problems, key+" token_file and token_env are mutually exclusive")
		}
		if p.TokenFile != "" && !filepath.IsAbs(p.TokenFile) {
			problems = append(problems, key+".token_file must be an absolute path")
		}
		if p.TokenEnv != "" {
			for j, r := range p.TokenEnv {
				if !(r == '_' || r >= 'A' && r <= 'Z' || j > 0 && r >= '0' && r <= '9') {
					problems = append(problems, key+".token_env must name an environment variable (A-Z, 0-9, _)")
					break
				}
			}
		}
		if p.Timeout != nil && p.Timeout.Duration <= 0 {
			problems = append(problems, key+".timeout must be positive")
		}
		if p.MaxBatch != nil && *p.MaxBatch <= 0 {
			problems = append(problems, key+".max_batch must be positive")
		}
		checkSettle(key+".settle", p.Settle)
	}
	if c.Costs.Compute.PricesRefresh.Duration <= 0 {
		problems = append(problems, "costs.compute.prices_refresh (LUX_COSTS_PRICES_REFRESH) must be positive")
	}
	if c.Costs.Compute.PricingRegion == "" {
		problems = append(problems, "costs.compute.pricing_region (LUX_COSTS_PRICING_REGION) is required")
	}
	if c.Market.Every.Duration < 0 {
		problems = append(problems, "market.every (LUX_MARKET_EVERY) must not be negative")
	}
	if d := c.Snapshots.LiveEvery.Duration; d < 0 || d > 0 && d < time.Second {
		problems = append(problems, "snapshots.live_every (LUX_LIVE_SNAPSHOT_EVERY) must be 0 (off) or at least 1s")
	}
	if h := c.Snapshots.LiveHosts; h != server.LiveSnapshotsOnSpot && h != server.LiveSnapshotsOnAll {
		problems = append(problems, fmt.Sprintf("snapshots.live_hosts (LUX_LIVE_SNAPSHOT_HOSTS) %q: want spot or all", h))
	}
	for _, it := range c.Market.Candidates {
		if !validInstanceType(it) {
			problems = append(problems, fmt.Sprintf("market.candidates (LUX_MARKET_CANDIDATES) %q: want an instance type such as m7i.large", it))
		}
	}
	if c.EC2.NoCapacityRetryAfter.Duration < 0 {
		problems = append(problems, "ec2.no_capacity_retry_after (LUX_EC2_NO_CAPACITY_RETRY_AFTER) must not be negative")
	}
	switch c.Console.Auth {
	case "key":
	case "cloudflare-access":
		cf := c.Console.CloudflareAccess
		if cf.Team == "" || cf.AUD == "" {
			problems = append(problems, "console.auth cloudflare-access needs console.cloudflare_access.team and .aud (LUX_CF_ACCESS_TEAM, LUX_CF_ACCESS_AUD)")
		}
		if cf.DefaultTenant == "" || cf.DefaultTenant != strings.TrimSpace(cf.DefaultTenant) {
			problems = append(problems, "console.cloudflare_access.default_tenant (LUX_CF_ACCESS_DEFAULT_TENANT) must name a tenant")
		}
		if len(cf.Operators) == 0 {
			problems = append(problems, "console.cloudflare_access.operators (LUX_CF_ACCESS_OPERATORS) needs at least one email")
		}
		seen := map[string]bool{}
		for _, email := range cf.Operators {
			if !server.ValidAccessOperatorEmail(email) || seen[strings.ToLower(email)] {
				problems = append(problems, "console.cloudflare_access.operators (LUX_CF_ACCESS_OPERATORS) must contain distinct plain email addresses")
				break
			}
			seen[strings.ToLower(email)] = true
		}
	default:
		problems = append(problems, fmt.Sprintf("console.auth (LUX_CONSOLE_AUTH) %q: want key or cloudflare-access", c.Console.Auth))
	}
	for _, o := range c.Console.AllowedOrigins {
		if u, err := url.Parse(o); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || strings.TrimRight(u.Path, "/") != "" || u.RawQuery != "" {
			problems = append(problems, fmt.Sprintf("console.allowed_origins (LUX_CONSOLE_ALLOWED_ORIGINS) %q: want an origin, scheme://host[:port]", o))
		}
	}
	if p := c.Preview; p.Domain != "" {
		if strings.HasPrefix(p.Domain, ".") || strings.HasPrefix(p.Domain, "*") || strings.Contains(p.Domain, "/") || !strings.Contains(p.Domain, ".") {
			problems = append(problems, fmt.Sprintf("preview.domain (LUX_PREVIEW_DOMAIN) %q: want a domain, e.g. lux.example.com", p.Domain))
		}
		if err := checkListen(p.Listen); err != nil {
			problems = append(problems, fmt.Sprintf("preview.listen (LUX_PREVIEW_LISTEN) %q: %v", p.Listen, err))
		}
		if p.Listen == c.Listen {
			problems = append(problems, "preview.listen must differ from listen: the preview listener only ever proxies")
		}
		auth := p.Auth
		if auth == "" {
			auth = map[string]string{"key": "ticket"}[c.Console.Auth]
			if auth == "" {
				auth = c.Console.Auth
			}
		}
		switch auth {
		case "ticket":
			if c.PublicURL == "" {
				problems = append(problems, "preview.auth ticket needs public_url (LUX_PUBLIC_URL): previews send people there to sign in")
			}
		case "cloudflare-access":
			if p.CloudflareAccess.AUD == "" || c.Console.CloudflareAccess.Team == "" {
				problems = append(problems, "preview.auth cloudflare-access needs preview.cloudflare_access.aud (LUX_PREVIEW_CF_ACCESS_AUD) and console.cloudflare_access.team")
			}
			if c.Console.Auth != "cloudflare-access" {
				problems = append(problems, "preview.auth cloudflare-access needs console.auth cloudflare-access (its operators and default tenant say who may read a Run)")
			}
		default:
			problems = append(problems, fmt.Sprintf("preview.auth (LUX_PREVIEW_AUTH) %q: want cloudflare-access or ticket", p.Auth))
		}
		if p.HoldFor.Duration < 0 {
			problems = append(problems, "preview.hold_for (LUX_PREVIEW_HOLD_FOR) must not be negative")
		}
		switch p.Scheme {
		case "https":
		case "http":
			// Only for a domain browsers keep on this machine: a preview's
			// cookie and content would otherwise cross a network in clear.
			if d := strings.ToLower(p.Domain); d != "localhost" && !strings.HasSuffix(d, ".localhost") {
				problems = append(problems, "preview.scheme (LUX_PREVIEW_SCHEME) http is only for a domain under localhost (a local demo)")
			}
		default:
			problems = append(problems, fmt.Sprintf("preview.scheme (LUX_PREVIEW_SCHEME) %q: want https or http", p.Scheme))
		}
		if p.PublicPort < 0 || p.PublicPort > 65535 {
			problems = append(problems, "preview.public_port (LUX_PREVIEW_PUBLIC_PORT): want 0-65535")
		}
		if p.ActivityEvery.Duration <= 0 || p.IdleCheck.Duration <= 0 {
			problems = append(problems, "preview.activity_every and preview.idle_check must be positive")
		}
	}
	problems = append(problems, c.controlPlanePortProblems()...)
	problems = append(problems, c.registryProblems()...)
	if len(problems) > 0 {
		return errors.New("configuration: " + strings.Join(problems, "; "))
	}
	return nil
}

// controlPlanePortProblems refuses a runners.control_plane_ports list that
// is out of range, longer than proto.MaxControlPlanePorts, or names one of
// luxd's own ports: those are never opened to Runs. loadConfigFile has
// collapsed duplicates already.
func (c config) controlPlanePortProblems() []string {
	const key = "runners.control_plane_ports (LUX_RUNNER_CONTROL_PLANE_PORTS)"
	var problems []string
	ports := c.Runners.ControlPlanePorts
	for _, p := range ports {
		if p < 1 || p > 65535 {
			problems = append(problems, fmt.Sprintf("%s %d: want 1-65535", key, p))
		}
	}
	if len(ports) > proto.MaxControlPlanePorts {
		problems = append(problems, fmt.Sprintf("%s: %d ports, at most %d", key, len(ports), proto.MaxControlPlanePorts))
	}
	if len(ports) == 0 {
		return problems
	}
	own := map[int][]string{}
	if p, ok := listenPort(c.Listen); ok {
		own[p] = append(own[p], "listen (LUX_LISTEN)")
	}
	// runner_url defaults to public_url (server.New), so both are checked.
	if p, ok := urlPort(cmp.Or(c.RunnerURL, c.PublicURL)); ok {
		own[p] = append(own[p], "runner_url (LUX_RUNNER_URL)")
	}
	if p, ok := urlPort(c.PublicURL); ok {
		own[p] = append(own[p], "public_url (LUX_PUBLIC_URL)")
	}
	if c.Preview.Domain != "" {
		if p, ok := listenPort(c.Preview.Listen); ok {
			own[p] = append(own[p], "preview.listen (LUX_PREVIEW_LISTEN)")
		}
		if p := c.Preview.PublicPort; p > 0 {
			own[p] = append(own[p], "preview.public_port (LUX_PREVIEW_PUBLIC_PORT)")
		}
	}
	for _, p := range ports {
		if what, ok := own[p]; ok {
			problems = append(problems, fmt.Sprintf("%s %d: luxd's own port (%s) is never opened to Runs", key, p, strings.Join(what, ", ")))
		}
	}
	return problems
}

// listenPort is a listen address's port; empty is net/http's ":http".
func listenPort(addr string) (int, bool) {
	if addr == "" {
		return 80, true
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return 0, false
	}
	n, err := strconv.Atoi(port)
	return n, err == nil && n > 0
}

// urlPort is a URL's explicit port, or its scheme's default.
func urlPort(raw string) (int, bool) {
	u, err := url.Parse(raw)
	if raw == "" || err != nil {
		return 0, false
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		return n, err == nil
	}
	switch u.Scheme {
	case "http", "ws":
		return 80, true
	case "https", "wss":
		return 443, true
	}
	return 0, false
}

// tomlError says which key a TOML error is about, where go-toml knows.
func tomlError(err error) string {
	var strict *toml.StrictMissingError
	if errors.As(err, &strict) {
		var keys []string
		for _, e := range strict.Errors {
			keys = append(keys, strings.Join(e.Key(), "."))
		}
		return "unknown keys: " + strings.Join(keys, ", ")
	}
	var de *toml.DecodeError
	if errors.As(err, &de) {
		row, col := de.Position()
		return fmt.Sprintf("line %d column %d: %s: %v", row, col, strings.Join(de.Key(), "."), de)
	}
	return err.Error()
}

// warnReadable warns when others may read the file: it may hold the
// database password or S3 secret (both better in the environment).
func warnReadable(path string) {
	if st, err := os.Stat(path); err == nil && st.Mode().Perm()&0o077 != 0 {
		warn("others can read %s (mode %v); if it holds secrets, chmod 600 it or set them in the environment", path, st.Mode().Perm())
	}
}

// require is the value, or an error naming its key and variable.
func require(v, key, env string) (string, error) {
	if v == "" {
		return "", fmt.Errorf("%s is required (%s in the config file, or %s)", key, key, env)
	}
	return v, nil
}

// validInstanceType: a provider instance type name (family.size), so a
// typo in market.candidates is refused at startup rather than sampled as
// failures forever.
func validInstanceType(s string) bool {
	family, size, ok := strings.Cut(s, ".")
	if !ok || family == "" || size == "" || len(s) > 64 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '.' || r == '-') {
			return false
		}
	}
	return true
}

// registryOwnerRe: an owner is one lowercase repository path segment, the
// <owner> of <host>/<owner>/... and of its auth.json key.
var registryOwnerRe = regexp.MustCompile(`^[a-z0-9._-]+$`)

// registryIntegrationNameRe is registryOwnerRe without '.': TOML reads
// [registry.integrations.a.b] as a nested table, not the name "a.b".
var registryIntegrationNameRe = regexp.MustCompile(`^[a-z0-9_-]+$`)

// registryProviders are the [registry] provider values luxd can mint with.
var registryProviders = []string{"ecr"}

// registryProblems checks [registry]: off when nothing in it is set;
// otherwise a known provider with its own section (and no other's), a
// registry host, and usable grants with unique owners. The provider
// checks what only it needs (ECR: host and region agree).
func (c config) registryProblems() []string {
	r := c.Registry
	ecrSet := r.ECR.Region != "" || r.ECR.PullRoleARN != ""
	if r.Provider == "" && r.Host == "" && !ecrSet && len(r.Grants) == 0 && r.Integrations == nil {
		return nil
	}
	var problems []string
	switch {
	case r.Provider == "":
		problems = append(problems, fmt.Sprintf("registry.provider (LUX_REGISTRY_PROVIDER) is required when any registry setting is set: want one of %s", strings.Join(registryProviders, ", ")))
	case !slices.Contains(registryProviders, r.Provider):
		problems = append(problems, fmt.Sprintf("registry.provider (LUX_REGISTRY_PROVIDER) %q: unknown; want one of %s", r.Provider, strings.Join(registryProviders, ", ")))
	}
	if r.Host == "" {
		problems = append(problems, "registry.host (LUX_REGISTRY_HOST) is required when any registry setting is set")
	} else if !spec.ValidRegistry(r.Host) {
		problems = append(problems, fmt.Sprintf("registry.host (LUX_REGISTRY_HOST) %q: want a registry host with an optional port, lowercase, no scheme or path", r.Host))
	}
	// Integrations alone (ceilings, no pull grants) leave pull credentials
	// off: no grant, and no pull role, is needed for them.
	ceilingsOnly := len(r.Grants) == 0 && r.Integrations != nil
	if len(r.Grants) == 0 && !ceilingsOnly {
		problems = append(problems, "registry.grants (LUX_REGISTRY_GRANTS): at least one grant is required")
	}
	owners := map[string]bool{}
	var ownerList []string
	for i, g := range r.Grants {
		key := fmt.Sprintf("registry.grants[%d]", i)
		if !registryOwnerRe.MatchString(g.Owner) {
			problems = append(problems, fmt.Sprintf("%s.owner %q: want lowercase letters, digits, '.', '_' or '-'", key, g.Owner))
		}
		if owners[g.Owner] {
			problems = append(problems, fmt.Sprintf("%s.owner %q: duplicate", key, g.Owner))
		}
		owners[g.Owner] = true
		ownerList = append(ownerList, g.Owner)
		if g.Tenants != nil && len(g.Tenants) == 0 {
			problems = append(problems, key+".tenants: empty; omit it, or [\"*\"], for every tenant")
		}
		for _, t := range g.Tenants {
			if t == "" || strings.TrimSpace(t) != t {
				problems = append(problems, fmt.Sprintf("%s.tenants %q: want a tenant id or \"*\"", key, t))
			}
		}
	}
	// Ceilings alone need no pull role; one set anyway is still checked.
	needRole := !ceilingsOnly || r.ECR.PullRoleARN != ""
	ecr := server.ECRConfig{Region: r.ECR.Region, PullRoleARN: r.ECR.PullRoleARN}
	switch {
	case r.Provider == "ecr" && !ecrSet && needRole:
		problems = append(problems, "registry.ecr is required for provider ecr: [registry.ecr] region and pull_role_arn (LUX_REGISTRY_ECR_REGION, LUX_REGISTRY_ECR_PULL_ROLE_ARN)")
	case r.Provider == "ecr" && !ecrSet:
		problems = append(problems, "registry.ecr is required for provider ecr: [registry.ecr] region (LUX_REGISTRY_ECR_REGION)")
	case r.Provider == "ecr" && r.Host != "" && needRole:
		problems = append(problems, ecr.Problems(r.Host, ownerList)...)
	case r.Provider == "ecr" && r.Host != "":
		problems = append(problems, ecr.HostProblems(r.Host)...)
	case r.Provider != "ecr" && ecrSet:
		problems = append(problems, fmt.Sprintf("registry.ecr (LUX_REGISTRY_ECR_*) is set, but registry.provider is %q: [registry.ecr] is only for provider ecr", r.Provider))
	}
	return append(problems, c.registryIntegrationProblems()...)
}

// registryIntegrationProblems checks [registry.integrations]: each a
// usable ceiling under provider ecr, one per service account, names that
// are TOML-safe keys.
func (c config) registryIntegrationProblems() []string {
	r := c.Registry
	if r.Integrations == nil {
		return nil
	}
	const key = "registry.integrations (LUX_REGISTRY_INTEGRATIONS)"
	var problems []string
	if len(r.Integrations) == 0 {
		problems = append(problems, key+": empty; remove it to turn registry access off")
	}
	if r.Provider != "ecr" {
		problems = append(problems, key+": needs registry.provider ecr")
	}
	// Compiled policies name arn:aws:... resources; China and GovCloud
	// hosts would get them wrong.
	if p := server.ECRPartition(r.Host); p != "" && p != "aws" {
		problems = append(problems, fmt.Sprintf("%s: registry.host %q is in the %s partition: integrations support the aws partition only", key, r.Host, p))
	}
	byAccount := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(r.Integrations)) {
		in := r.Integrations[name]
		k := "registry.integrations." + name
		if !registryIntegrationNameRe.MatchString(name) {
			problems = append(problems, fmt.Sprintf("%s: the name: want lowercase letters, digits, '_' or '-'", k))
		}
		if in.Read == nil {
			problems = append(problems, k+".read is required (it may be [])")
		}
		if in.Push == nil {
			problems = append(problems, k+".push is required (it may be [])")
		}
		if other, dup := byAccount[in.ServiceAccountID]; dup && in.ServiceAccountID != "" {
			problems = append(problems, fmt.Sprintf("%s.service_account_id %q: already registry.integrations.%s's; one ceiling per service account", k, in.ServiceAccountID, other))
		}
		byAccount[in.ServiceAccountID] = name
		problems = append(problems, c.serverIntegration(name, in).Problems(k, r.Host)...)
	}
	return problems
}

// serverIntegration is one integration as the server takes it, its
// ceiling canonical (the lists as written when they are not valid:
// Problems refuses those).
func (c config) serverIntegration(name string, in registryIntegration) server.RegistryIntegration {
	ceiling := spec.RegistryAccess{Read: slices.Clone(in.Read), Push: slices.Clone(in.Push)}
	if canon, problems := ceiling.Canonical("ceiling"); problems == nil {
		ceiling = canon
	}
	return server.RegistryIntegration{Name: name, ServiceAccountID: in.ServiceAccountID, RepoPrefix: in.RepoPrefix,
		ContainerRoleARN: in.ContainerRoleARN, Ceiling: ceiling}
}

// registryConfig is [registry] as the server takes it, with its provider's
// token source; tenants default to every tenant. Off: the zero value.
// Without grants, pull credentials stay off (no host, no source) and only
// the integrations' ceilings and region are set.
func (c config) registryConfig() server.RegistryConfig {
	r := c.Registry
	if r.Host == "" {
		return server.RegistryConfig{}
	}
	var out server.RegistryConfig
	if len(r.Grants) > 0 {
		out.Host = r.Host
		switch r.Provider {
		case "ecr":
			out.Source = server.NewECRSource(server.ECRConfig{Region: r.ECR.Region, PullRoleARN: r.ECR.PullRoleARN})
		}
	}
	for _, g := range r.Grants {
		tenants := g.Tenants
		if tenants == nil {
			tenants = []string{"*"}
		}
		out.Grants = append(out.Grants, server.RegistryGrant{Owner: g.Owner, Tenants: slices.Clone(tenants)})
	}
	if len(r.Integrations) > 0 {
		out.Region, out.IntegrationHost = r.ECR.Region, r.Host
		out.AccessSource = server.NewECRAccessSource(r.ECR.Region)
	}
	for _, name := range slices.Sorted(maps.Keys(r.Integrations)) {
		out.Integrations = append(out.Integrations, c.serverIntegration(name, r.Integrations[name]))
	}
	return out
}
