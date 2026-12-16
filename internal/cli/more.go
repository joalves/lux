package cli

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"

	"github.com/marcioapm/lux/internal/server"
	"github.com/marcioapm/lux/internal/spec"
)

func (a *app) pushCmd() *cobra.Command {
	var wait bool
	var expect, credentials []string
	cmd := &cobra.Command{
		Use:   "push <run>",
		Short: "Push the Run's repositories to its git.push branch",
		Long: `Push each repository's current commit to the spec's git.push branch,
with credentials only the runner holds. A branch that moved since this Run
last pushed it is not overwritten. --expect repo=sha instead pushes only if
the branch is at that commit (for pushing onto a branch someone else owns).
--credential repo=VALUE pushes that repository with VALUE (e.g. a fresh
installation token) instead of its credential secret; the runner keeps it
for that repository's later fetches and pushes, and luxd never stores it.
--wait prints each repository's outcome and fails unless every one was
pushed or already up to date.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body := map[string]any{}
			if len(expect) > 0 {
				ex := map[string]string{}
				for _, kv := range expect {
					repo, sha, ok := strings.Cut(kv, "=")
					repo, sha = strings.TrimSpace(repo), strings.ToLower(strings.TrimSpace(sha))
					if !ok || repo == "" || sha == "" {
						return fmt.Errorf("--expect %q: want repo=sha", kv)
					}
					if _, dup := ex[repo]; dup {
						return fmt.Errorf("--expect: %s given twice", repo)
					}
					ex[repo] = sha
				}
				body["expect"] = ex
			}
			creds, err := parseCredentials(credentials)
			if err != nil {
				return err
			}
			if creds != nil {
				body["credentials"] = creds
			}
			var resp map[string]string
			if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs/"+args[0]+"/push", body, &resp); err != nil {
				return err
			}
			if !wait {
				if a.output == "json" {
					return a.json(resp)
				}
				fmt.Fprintln(a.stdout, resp["requestId"])
				return nil
			}
			return a.waitPush(cmd, args[0], resp["requestId"])
		},
	}
	cmd.Flags().BoolVar(&wait, "wait", false, "wait for the outcome")
	cmd.Flags().StringArrayVar(&expect, "expect", nil, "repo=sha: push only if the branch is at that commit (repeatable)")
	cmd.Flags().StringArrayVar(&credentials, "credential", nil, credentialHelp)
	return cmd
}

// credentialHelp is lux push's and lux sync's --credential help.
const credentialHelp = "repo=VALUE: a git credential for the repository in place of its credential secret, " +
	"kept by the runner for later fetches and pushes; ${VAR} reads it from the environment, single-quoted so the shell leaves it: " +
	"--credential 'app=${GIT_TOKEN}' (repeatable)"

// parseCredentials reads --credential repo=VALUE arguments; a VALUE of
// ${VAR} is that environment variable's. Nil for none. Errors never carry
// a value.
func parseCredentials(args []string) (map[string]string, error) {
	if len(args) == 0 {
		return nil, nil
	}
	out := map[string]string{}
	for _, kv := range args {
		repo, v, ok := strings.Cut(kv, "=")
		repo = strings.TrimSpace(repo)
		if !ok || repo == "" {
			return nil, errors.New("--credential: want repo=VALUE")
		}
		if strings.HasPrefix(v, "${") && strings.HasSuffix(v, "}") {
			name := v[2 : len(v)-1]
			if v, ok = os.LookupEnv(name); !ok {
				return nil, fmt.Errorf("--credential %s: environment variable %s is not set", repo, name)
			}
		}
		if v == "" {
			return nil, fmt.Errorf("--credential %s: empty value", repo)
		}
		if _, dup := out[repo]; dup {
			return nil, fmt.Errorf("--credential: %s given twice", repo)
		}
		out[repo] = v
	}
	return out, nil
}

// waitPush waits for the push's git.push event (one per request, with
// every repository's result), reading events from a cursor.
func (a *app) waitPush(cmd *cobra.Command, runID, requestID string) error {
	ctx, cancel := context.WithTimeout(ctxOf(cmd), 15*time.Minute)
	defer cancel()
	var after int64
	for {
		var resp struct {
			Events []server.Event `json:"events"`
		}
		if err := a.c.Do(ctx, "GET", fmt.Sprintf("/v1/runs/%s/events?after=%d", runID, after), nil, &resp); err != nil {
			return err
		}
		for _, e := range resp.Events {
			after = e.ID
			if e.Type != "git.push" || e.Data["requestId"] != requestID {
				continue
			}
			results, _ := e.Data["results"].([]any)
			if a.output == "json" {
				_ = a.json(results)
			}
			failed := false
			for _, x := range results {
				r, _ := x.(map[string]any)
				if a.output != "json" {
					fmt.Fprintf(a.stdout, "%s → %s: %s %s\n", r["repo"], r["branch"], r["status"], r["error"])
				}
				if r["status"] != "pushed" && r["status"] != "up-to-date" && r["status"] != "skipped" {
					failed = true
				}
			}
			if failed {
				return exitCode(1)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("timed out waiting for the push (is the Run still running?)")
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (a *app) snapshotsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshots <run>",
		Short: "List a Run's snapshots and where each lives",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp struct {
				Snapshots []server.Snapshot `json:"snapshots"`
			}
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/runs/"+args[0]+"/snapshots", nil, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp.Snapshots)
			}
			var rows [][]string
			for _, s := range resp.Snapshots {
				var size int64
				for _, v := range s.Manifest.Volumes {
					size += v.Size
				}
				where := []string{}
				if s.OnHost != "" {
					where = append(where, "host "+s.OnHost)
				}
				if s.Uploaded {
					where = append(where, "s3")
				}
				if !s.Available {
					where = []string{"unavailable"}
				}
				if s.Live {
					where = append(where, "live")
				}
				rows = append(rows, []string{s.ID, fmt.Sprint(s.Epoch), spec.BytesText(size), strings.Join(where, ", "), ago(&s.CreatedAt)})
			}
			a.table("ID\tEPOCH\tSIZE\tWHERE\tCREATED", rows)
			return nil
		},
	}
	cmd.AddCommand(a.snapshotsDownloadCmd())
	return cmd
}

func (a *app) artifactsCmd() *cobra.Command {
	var dir string
	var del, allVersions bool
	cmd := &cobra.Command{
		Use:   "artifacts <run>",
		Short: "List (or download, or delete) the files a Run produced",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if del {
				var resp struct {
					Deleted int `json:"deleted"`
				}
				if err := a.c.Do(ctxOf(cmd), "DELETE", "/v1/runs/"+args[0]+"/artifacts", nil, &resp); err != nil {
					return err
				}
				if a.output == "json" {
					return a.json(resp)
				}
				fmt.Fprintf(a.stdout, "deleted %d artifacts\n", resp.Deleted)
				return nil
			}
			var resp struct {
				Artifacts []server.Artifact `json:"artifacts"`
			}
			path := "/v1/runs/" + args[0] + "/artifacts"
			if allVersions {
				path += "?versions=all"
			}
			if err := a.c.Do(ctxOf(cmd), "GET", path, nil, &resp); err != nil {
				return err
			}
			if dir != "" {
				// Every path checked before any download starts, so a
				// rejected one leaves nothing behind.
				dsts := make([]string, len(resp.Artifacts))
				for i, art := range resp.Artifacts {
					version := 0
					if allVersions {
						version = art.Version
					}
					dst, err := downloadPath(dir, art.Epoch, art.Path, version)
					if err != nil {
						return err
					}
					dsts[i] = dst
				}
				// A few at a time: each is a round trip through luxd. One
				// failing cancels the rest (their temp files are removed).
				g, ctx := errgroup.WithContext(ctxOf(cmd))
				g.SetLimit(4)
				var mu sync.Mutex
				for i, art := range resp.Artifacts {
					dst := dsts[i]
					g.Go(func() error {
						if err := a.download(ctx, art.ID, dst); err != nil {
							return fmt.Errorf("%s: %w", art.Path, err)
						}
						if a.output != "json" {
							mu.Lock()
							fmt.Fprintln(a.stdout, dst)
							mu.Unlock()
						}
						return nil
					})
				}
				if err := g.Wait(); err != nil {
					return err
				}
			}
			if a.output == "json" {
				return a.json(resp.Artifacts)
			}
			if dir == "" {
				var rows [][]string
				for _, art := range resp.Artifacts {
					rows = append(rows, []string{art.ID, fmt.Sprint(art.Epoch), art.Path, fmt.Sprint(art.Version), spec.BytesText(art.Size), art.ContentType,
						oneLine(art.Description)})
				}
				a.table("ID\tEPOCH\tPATH\tVERSION\tSIZE\tTYPE\tDESCRIPTION", rows)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&dir, "download", "", "download each path's latest version (with --all-versions, every version) into this directory")
	cmd.Flags().BoolVar(&allVersions, "all-versions", false, "every version of each path, not only the latest")
	cmd.Flags().BoolVar(&del, "delete", false, "delete every artifact of a terminated Run (retention never does)")
	cmd.MarkFlagsMutuallyExclusive("download", "delete")
	cmd.MarkFlagsMutuallyExclusive("all-versions", "delete")
	return cmd
}

// downloadPath is where an artifact goes under dir: <epoch>/<its path>,
// with ".v<version>" after its name when version is not 0 (every
// version is downloaded, and a path's may share an epoch). The path is
// the Run's to choose, so it must stay inside dir.
func downloadPath(dir string, epoch int, artPath string, version int) (string, error) {
	rel := filepath.FromSlash(strings.TrimPrefix(artPath, "/"))
	if !filepath.IsLocal(rel) {
		return "", fmt.Errorf("%s: path outside the download directory", artPath)
	}
	if version != 0 {
		rel += ".v" + fmt.Sprint(version)
	}
	return filepath.Join(dir, fmt.Sprint(epoch), rel), nil
}

// oneLine is s on one table line.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// download fetches an artifact (luxd streams it) into dst, atomically.
func (a *app) download(ctx context.Context, id, dst string) error {
	req, err := http.NewRequestWithContext(ctx, "GET", a.c.Base+"/v1/artifacts/"+id, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.c.Key)
	resp, err := a.c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s: %s", resp.Status, b)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(dst), ".lux-download-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), resp.Body)
	if err != nil {
		f.Close()
		return err
	}
	// Whole, and the file the Run wrote: or not written at all.
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		f.Close()
		return fmt.Errorf("download cut short: %d of %d bytes", n, resp.ContentLength)
	}
	if want := resp.Header.Get("X-Lux-SHA256"); want != "" && want != hex.EncodeToString(h.Sum(nil)) {
		f.Close()
		return errors.New("download does not match the artifact's sha256")
	}
	// Like os.Create would make it (CreateTemp's are private).
	if err := f.Chmod(0o666 &^ umask()); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), dst)
}

func (a *app) hostsCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "hosts", Short: "Hosts that run your workloads"}
	var all bool
	var pool, state string
	ls := &cobra.Command{
		Use:   "ls",
		Short: "List hosts",
		Long: `List hosts: your tenant's and the platform's. With an operator key,
every host, with a TENANT column (--tenant: what that tenant sees).`,
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp struct {
				Hosts []server.Host `json:"hosts"`
			}
			q := url.Values{}
			if all {
				q.Set("all", "true")
			}
			if pool != "" {
				q.Set("pool", pool)
			}
			if state != "" {
				q.Set("state", state)
			}
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/hosts?"+q.Encode(), nil, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp.Hosts)
			}
			tenants := false
			for _, h := range resp.Hosts {
				tenants = tenants || h.Tenant != ""
			}
			var rows [][]string
			for _, h := range resp.Hosts {
				row := []string{h.Name, h.Pool, hostState(h), fmt.Sprint(h.LiveRuns), fmt.Sprintf("%g/%g", h.Allocated.CPUs, h.Capacity.CPUs),
					spec.BytesText(int64(h.Allocated.Memory)) + "/" + spec.BytesText(h.Capacity.Memory), ago(h.LastHeartbeat)}
				if tenants {
					row = append([]string{h.Name, cmp.Or(h.Tenant, "(platform)")}, row[1:]...)
				}
				rows = append(rows, row)
			}
			header := "NAME\tPOOL\tSTATE\tRUNS\tCPUS\tMEMORY\tHEARTBEAT"
			if tenants {
				header = "NAME\tTENANT\tPOOL\tSTATE\tRUNS\tCPUS\tMEMORY\tHEARTBEAT"
			}
			a.table(header, rows)
			return nil
		},
	}
	ls.Flags().BoolVar(&all, "all", false, "include terminated hosts")
	ls.Flags().StringVar(&pool, "pool", "", "only this pool's hosts")
	ls.Flags().StringVar(&state, "state", "", "only hosts in this state (provisioning, ready, draining, lost, terminated, or launch_failed)")
	get := &cobra.Command{
		Use:   "get <host>",
		Short: "Show a host (by id or name), its lifecycle and its live Runs",
		Long:  "Show a host (by id or name), its lifecycle and its live Runs.\n\nA host named summary must be given by its id: /v1/hosts/summary is the hosts' totals.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var h server.Host
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/hosts/"+args[0], nil, &h); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(h)
			}
			w := a.stdout
			fmt.Fprintf(w, "id:        %s\n", h.ID)
			fmt.Fprintf(w, "name:      %s\n", h.Name)
			fmt.Fprintf(w, "tenant:    %s\n", cmp.Or(h.Tenant, "(platform)"))
			fmt.Fprintf(w, "pool:      %s\n", h.Pool)
			fmt.Fprintf(w, "state:     %s", hostState(h))
			if h.StateReason != "" {
				fmt.Fprintf(w, " (%s)", h.StateReason)
			}
			fmt.Fprintln(w)
			if h.ProviderID != nil {
				fmt.Fprintf(w, "provider:  %s\n", *h.ProviderID)
			}
			fmt.Fprintf(w, "capacity:  %g cpus, %s memory, %s disk, %d runs\n", h.Capacity.CPUs, spec.BytesText(h.Capacity.Memory), spec.BytesText(h.Capacity.Disk), h.Capacity.Runs)
			fmt.Fprintf(w, "allocated: %g cpus, %s memory\n", h.Allocated.CPUs, spec.BytesText(int64(h.Allocated.Memory)))
			fmt.Fprintf(w, "heartbeat: %s\n", ago(h.LastHeartbeat))
			if n := h.Network; n != nil {
				fmt.Fprintf(w, "network:   zone %s, subnets %s, %d public IPv4\n", orDash(n.Zone), orDash(strings.Join(n.SubnetCIDRs, " ")), n.PublicIPv4)
			}
			if n := h.StaticNetwork; n != nil {
				fmt.Fprintf(w, "network:   local %s, zone %s (operator's catalog)\n", orDash(strings.Join(n.Local, " ")), orDash(strings.Join(n.Zone, " ")))
			}
			if h.TransferPrices != nil {
				fmt.Fprintln(w, "transfer prices:")
				for _, l := range transferPriceLines(h.TransferPrices) {
					fmt.Fprintln(w, "  "+l)
				}
			}
			if len(h.NetClasses) > 0 {
				fmt.Fprintln(w, "host traffic:")
				writeNetClasses(w, h.NetClasses)
			}
			fmt.Fprintln(w, "lifecycle:")
			for _, k := range []string{"provisionRequested", "provisioned", "registered", "firstPlacement", "lastPlacementEnded",
				"drainRequested", "terminateRequested", "terminated", "lost"} {
				if t := h.Times[k]; t != nil {
					fmt.Fprintf(w, "  %-19s %s\n", k, t.Format(time.RFC3339))
				}
			}
			if len(h.Placements) > 0 {
				fmt.Fprintln(w, "runs:")
				for _, p := range h.Placements {
					fmt.Fprintf(w, "  %s  %-10s %-9s %s  %g cpus, %s  since %s\n", p.RunID, orDash(p.RunName), p.State, p.Tenant,
						p.Resources.CPUs, spec.BytesText(int64(p.Resources.Memory)), ago(&p.Since))
				}
			}
			return nil
		},
	}
	var forceEvict bool
	drain := &cobra.Command{
		Use:   "drain <host>",
		Short: "Stop placing new Runs on a host",
		Long: `Stop placing new Runs on a host. Its live Runs finish where they are;
--force-evict stops them too, so they resume elsewhere (a Run with
resumePolicy: manual or never fails instead).`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body := map[string]any{"forceEvict": forceEvict}
			return a.c.Do(ctxOf(cmd), "POST", "/v1/hosts/"+args[0]+"/drain", body, nil)
		},
	}
	drain.Flags().BoolVar(&forceEvict, "force-evict", false, "also stop the host's live Runs so they resume elsewhere")
	var price server.HostPrice
	var clearPrice bool
	priceCmd := &cobra.Command{
		Use:   "price <host> (--hourly-price D --currency C | --clear)",
		Short: "Set or clear a static host's hourly price",
		Long: `Set the flat hourly price a host that registered itself (a static pool's)
is costed at, from now on; --clear removes it, and its Runs get no compute
cost from then on. A host its pool's provider launched is priced by the
provider. Your own hosts; operators, any host.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "/v1/hosts/" + url.PathEscape(args[0]) + "/price"
			switch {
			case clearPrice && (price.HourlyPrice != "" || price.Currency != ""):
				return errors.New("--clear takes no --hourly-price or --currency")
			case clearPrice:
				return a.c.Do(ctxOf(cmd), "DELETE", path, nil, nil)
			case price.HourlyPrice == "" || price.Currency == "":
				return errors.New("--hourly-price and --currency, or --clear")
			}
			return a.c.Do(ctxOf(cmd), "PUT", path, price, nil)
		},
	}
	priceCmd.Flags().StringVar(&price.HourlyPrice, "hourly-price", "", "price per hour, a decimal (e.g. 0.40)")
	priceCmd.Flags().StringVar(&price.Currency, "currency", "", "ISO 4217 currency of --hourly-price (e.g. USD)")
	priceCmd.Flags().BoolVar(&clearPrice, "clear", false, "remove the host's price")
	var netLocal, netZone, priceTransfer, pricePublicIP, netCurrency string
	setCmd := &cobra.Command{
		Use:   "set <host>",
		Short: "Set a static host's network catalog and transfer prices",
		Long: `Set the network catalog and transfer prices of a host that registered
itself (a static pool's): no provider describes or prices its network.

--network-local and --network-zone list the CIDRs in the host's own zone
(free) and in its region's other zones. With either, traffic outside them
is internet; without, it is unknown and never priced.

--price-transfer prices classes per GB (10^9 bytes): internet=0.0010,
zone=0.01, region-public=0.01, provider:<region>=0.02. zone and
region-public price both directions, internet and provider outbound only;
class.rx= or class.tx= sets one direction. --price-public-ip is the host's
public IPv4 charge per hour (0 or omitted: none). Both need --currency.

Every flag replaces the host's setting: omitted ones are cleared. A host
its pool's provider launched is refused. Your own hosts; operators, any host.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var body server.HostNetworkSettings
			if netLocal != "" || netZone != "" {
				body.Network = &server.StaticNetwork{Local: splitCIDRs(netLocal), Zone: splitCIDRs(netZone)}
			}
			prices, err := parseTransferPrices(priceTransfer, pricePublicIP, netCurrency)
			if err != nil {
				return err
			}
			body.TransferPrices = prices
			return a.c.Do(ctxOf(cmd), "PUT", "/v1/hosts/"+url.PathEscape(args[0])+"/network", body, nil)
		},
	}
	setCmd.Flags().StringVar(&netLocal, "network-local", "", "CIDRs in the host's own zone, comma-separated")
	setCmd.Flags().StringVar(&netZone, "network-zone", "", "CIDRs in the region's other zones, comma-separated")
	setCmd.Flags().StringVar(&priceTransfer, "price-transfer", "", "per-GB prices, class=price[,…]: internet, zone, region-public, provider:<region> (class.rx= / class.tx= for one direction)")
	setCmd.Flags().StringVar(&pricePublicIP, "price-public-ip", "", "the host's public IPv4 charge per hour")
	setCmd.Flags().StringVar(&netCurrency, "currency", "", "ISO 4217 currency of the prices (e.g. USD)")
	events := a.infraEventsCmd("events <host>", "What happened to a host (by id or name), newest first", "/v1/hosts/", nil)
	cmd.AddCommand(ls, get, drain, priceCmd, setCmd, events)
	return cmd
}

func hostState(h server.Host) string {
	if h.State == "terminated" && h.Launch != nil && h.Launch.Outcome == "failed" {
		return "launch failed"
	}
	if h.Draining && h.State != "draining" {
		return h.State + " (draining)"
	}
	if h.DiskPressure != nil {
		return h.State + " (disk pressure)"
	}
	return h.State
}

func (a *app) tenantsCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "tenants", Short: "Tenants (operator keys only)"}
	ls := &cobra.Command{
		Use:   "ls",
		Short: "List tenants, their quotas and what they use",
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp struct {
				Tenants []server.Tenant `json:"tenants"`
			}
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/tenants", nil, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp.Tenants)
			}
			limit := func(n *int) string {
				if n == nil {
					return "-"
				}
				return fmt.Sprint(*n)
			}
			var rows [][]string
			for _, t := range resp.Tenants {
				stored := spec.BytesText(t.StoredBytes)
				if t.MaxStorageBytes != nil {
					stored += "/" + spec.BytesText(*t.MaxStorageBytes)
				}
				rows = append(rows, []string{t.Name, t.ID, fmt.Sprintf("%d/%s", t.ActiveRuns, limit(t.MaxConcurrentRuns)), fmt.Sprint(t.Runs),
					fmt.Sprintf("%d/%s", t.Hosts, limit(t.MaxHosts)), stored, fmt.Sprintf("%dd", t.RetentionDays), expiry(t.ExpireAfterDays)})
			}
			a.table("NAME\tID\tACTIVE\tRUNS\tHOSTS\tSTORED\tRETENTION\tEXPIRY", rows)
			return nil
		},
	}
	cmd.AddCommand(ls, a.tenantCreateCmd(), a.tenantSetOwnerCmd())
	return cmd
}

// expiry is a tenant's expireAfterDays for a table: 0 is never.
func expiry(days int) string {
	if days == 0 {
		return "never"
	}
	return fmt.Sprintf("%dd", days)
}

func (a *app) statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Runs, queue, hosts and capacity now",
		Long: `The state of what you can see now: Runs by state, the queue and how long
Runs waited to start, hosts by state, and capacity against what live
placements hold. With an operator key, the whole system (--tenant narrows it).`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			var st server.Status
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/status", nil, &st); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(st)
			}
			w := a.stdout
			fmt.Fprintf(w, "runs:      %s\n", counts(st.Runs))
			fmt.Fprintf(w, "running:   %d busy, %d waiting for input\n", st.Busy, st.Idle)
			fmt.Fprintf(w, "queued:    %d", st.Queued)
			if st.OldestQueuedAt != nil {
				fmt.Fprintf(w, " (oldest since %s)", ago(st.OldestQueuedAt))
			}
			fmt.Fprintln(w)
			if l := st.StartLatency; l.N > 0 {
				fmt.Fprintf(w, "to start:  p50 %.1fs, p95 %.1fs, max %.1fs (%d in the last hour)\n", *l.P50, *l.P95, *l.Max, l.N)
			}
			fmt.Fprintf(w, "hosts:     %s\n", counts(st.Hosts))
			c, u := st.Capacity, st.Allocated
			fmt.Fprintf(w, "allocated: %g/%g cpus, %s/%s memory, %d/%d runs\n", u.CPUs, c.CPUs,
				spec.BytesText(u.Memory), spec.BytesText(c.Memory), u.Runs, c.Runs)
			return nil
		},
	}
}

// counts prints "3 running, 1 stopped", largest first.
func counts(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if m[keys[i]] != m[keys[j]] {
			return m[keys[i]] > m[keys[j]]
		}
		return keys[i] < keys[j]
	})
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%d %s", m[k], k)
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ", ")
}

// poolFields are pools set's flags that replace a pool's settings: without
// any of them, --default only moves the mark.
var poolFields = []string{"provider", "min", "max", "warm", "scale-down-after", "warm-while-active", "template", "hourly-price", "currency", "shape", "placement",
	"price-transfer", "price-public-ip", "preemptible"}

func (a *app) poolsCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "pools", Short: "Host pools"}
	ls := &cobra.Command{
		Use:   "ls",
		Short: "List pools",
		Long: `List pools: your tenant's and the platform's. With an operator key and
no --tenant, every tenant's, with an OWNER column (platform or the tenant's
name): a tenant's pool and a platform pool may share a name.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			var resp struct {
				Pools []server.Pool `json:"pools"`
			}
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/pools", nil, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp.Pools)
			}
			var who server.Whoami
			if a.c.Tenant == "" {
				if err := a.c.Do(ctxOf(cmd), "GET", "/v1/whoami", nil, &who); err != nil {
					return err
				}
			}
			// A tenant-scoped listing can include a platform pool with the
			// same name as the tenant's. Show the owner when names collide.
			showOwner := who.Operator
			if !showOwner {
				seen := make(map[string]bool, len(resp.Pools))
				for _, p := range resp.Pools {
					if seen[p.Name] {
						showOwner = true
						break
					}
					seen[p.Name] = true
				}
			}
			var rows [][]string
			for _, p := range resp.Pools {
				def := ""
				if p.IsDefault != nil && *p.IsDefault {
					def = "*"
				}
				row := []string{p.Name}
				if showOwner {
					owner := p.Tenant
					if p.Platform {
						owner = "platform"
					}
					row = append(row, owner)
				}
				preemptible := "-"
				if p.Preemptible != nil {
					preemptible = fmt.Sprint(*p.Preemptible)
				}
				row = append(row, def, p.Provider, fmt.Sprintf("%d-%d", p.MinHosts, p.MaxHosts), fmt.Sprint(p.WarmHosts), fmt.Sprint(p.Shared), preemptible)
				rows = append(rows, row)
			}
			header := "NAME\tDEFAULT\tPROVIDER\tHOSTS\tWARM\tSHARED\tPREEMPTIBLE"
			if showOwner {
				header = "NAME\tOWNER\tDEFAULT\tPROVIDER\tHOSTS\tWARM\tSHARED\tPREEMPTIBLE"
			}
			a.table(header, rows)
			return nil
		},
	}
	var p server.Pool
	var template, shape, poolTransfer, poolPublicIP string
	var isDefault, replace, dryRun, preemptible bool
	set := &cobra.Command{
		Use:   "set <name>",
		Short: "Create or update a pool",
		Long: `Create or update a pool. Every flag but --default replaces the pool's
setting, omitted ones included.

Before writing, the pool as it is now is compared with what this set sends,
and each change is printed (maxHosts 4→10, template.nestedContainers
true→-). A set that would remove something (a template key, or a
--scale-down-after, --warm-while-active or price the pool has) is refused,
exit 4, naming what it would remove: --replace accepts the removals. A set
naming no pool of yours prints "creating pool <name>". --dry-run prints the
changes and writes nothing.

--shape makes the pool shaped (docs/concepts.md, Shaped pools):
family=m,arch=arm64,cpus=8,memory=32Gi,disk=160Gi,min-cpus=0.5,default-cpus=2,
every key required, and optionally disk-headroom=10Gi (the default): the
disk each host keeps from Runs. Its sizes halve the whole host down to min-cpus
(lux pools sizes <name> lists them). luxd checks it, and an ec2 pool's
instance types against it, before storing it. Omitted on a shaped pool, the
shape would be removed: refused without --replace, like a template key. A
pool without a placement packs while shaped and spreads otherwise, so
adding or removing a shape changes how it places.

--placement chooses how Runs are placed among the hosts they fit: spread
(the host with the fewest Runs) or pack (the most allocated host, so whole
hosts stay free for large sizes). Omitted: pack for a shaped pool, spread
otherwise; omitted on a pool that has one, it would be removed: refused
without --replace.

luxd checks an ec2 pool's template can launch before storing it (a dry-run
RunInstances; docs/operations.md, EC2 pools), unless it is unchanged.

--preemptible=false makes the pool non-preemptible: an ec2 pool launches
on-demand instances, and the pool takes Runs submitted with
placement.preemptible false (lux run --preemptible=false). Omitted, a new
pool follows its template's spot (else true) and an existing pool keeps
its own; a template spot contradicting it is refused. luxd refuses
--preemptible=true (409 pool_has_non_preemptible_runs) while the pool
holds a non-preemptible Run that is queued, live or resumable.

--default marks the pool as the tenant's default: Runs whose spec names no
pool go to it from now on (Runs already submitted keep theirs). It moves
the mark from the previous default. --default=false clears it. Given
alone, --default changes only the mark of an existing pool.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			p.Name = args[0]
			marker := false
			if cmd.Flags().Changed("default") {
				p.IsDefault = &isDefault
				marker = !slices.ContainsFunc(poolFields, cmd.Flags().Changed)
			}
			if cmd.Flags().Changed("preemptible") {
				p.Preemptible = &preemptible
			}
			if template != "" {
				if err := json.Unmarshal([]byte(template), &p.Template); err != nil {
					return fmt.Errorf("--template: %w", err)
				}
			}
			if shape != "" {
				sh, err := server.ParseShape(shape)
				if err != nil {
					return fmt.Errorf("--shape: %w", err)
				}
				p.Shape = sh
			}
			if err := server.ValidPlacement(p.Placement); err != nil {
				return fmt.Errorf("--placement %q: want spread or pack", p.Placement)
			}
			prices, err := parseTransferPrices(poolTransfer, poolPublicIP, p.Currency)
			if err != nil {
				return err
			}
			p.TransferPrices = prices
			if marker && !dryRun {
				// Exactly these two fields: server.Pool would send its
				// zero settings too, which luxd refuses without provider.
				return a.c.Do(ctxOf(cmd), "POST", "/v1/pools", map[string]any{"name": p.Name, "isDefault": isDefault}, nil)
			}
			current, owner, platform, err := a.poolTarget(cmd, p.Name)
			if err != nil {
				return err
			}
			if platform && !marker {
				if dryRun {
					return errors.New("pools set writes a tenant's pool: name one with --tenant, LUX_TENANT, or tenant in ~/.config/lux/config.toml")
				}
				// luxd refuses it (tenant_required), and main says how to
				// name a tenant.
				return a.c.Do(ctxOf(cmd), "POST", "/v1/pools", p, nil)
			}
			if current == nil {
				if marker {
					return fmt.Errorf("no pool %s to mark", p.Name)
				}
				fmt.Fprintf(a.stdout, "creating pool %s (no pool of that name for %s)\n", p.Name, owner)
				if dryRun {
					return nil
				}
				return a.c.Do(ctxOf(cmd), "POST", "/v1/pools", p, nil)
			}
			before, after := server.PoolSettings(*current), server.PoolSettings(p)
			// Without --preemptible the set leaves it: no change to show.
			if p.Preemptible == nil {
				delete(before, "preemptible")
			}
			// luxd stores a price without trailing zeros (0.40 lists as 0.4).
			after["hourlyPrice"] = trimDecimal(p.HourlyPrice)
			if marker {
				before, after = map[string]any{}, map[string]any{}
			}
			if p.IsDefault != nil {
				before["isDefault"], after["isDefault"] = current.IsDefault != nil && *current.IsDefault, *p.IsDefault
			}
			changes := changeLines(server.PoolChanges(before, after))
			if len(changes) == 0 {
				fmt.Fprintln(a.stdout, "no changes")
			}
			for _, c := range changes {
				fmt.Fprintln(a.stdout, c)
			}
			if dryRun {
				return nil
			}
			if removed := removals(before, after); len(removed) > 0 && !replace {
				fmt.Fprintf(a.stderr, "lux: pools set would remove %s from pool %s; nothing written. Pass --replace to remove them, or give them again.\n",
					strings.Join(removed, ", "), p.Name)
				return exitCode(4)
			}
			return a.c.Do(ctxOf(cmd), "POST", "/v1/pools", p, nil)
		},
	}
	var forceEvict bool
	rm := &cobra.Command{
		Use:   "rm <name>",
		Short: "Remove a pool (its provisioned hosts are cordoned and terminated once idle)",
		Long: `Remove a pool. Its provisioned hosts are cordoned (no new placements) and
terminated once idle; their live Runs finish where they are.
--force-evict stops those Runs too, so they resume elsewhere (a Run with
resumePolicy: manual or never fails instead).`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "/v1/pools/" + args[0]
			if forceEvict {
				q := url.Values{}
				q.Set("forceEvict", "true")
				path += "?" + q.Encode()
			}
			return a.c.Do(ctxOf(cmd), "DELETE", path, nil, nil)
		},
	}
	rm.Flags().BoolVar(&forceEvict, "force-evict", false, "also stop the pool's live Runs so they resume elsewhere")
	defer cmd.AddCommand(rm)
	var renamePlatform bool
	rename := &cobra.Command{
		Use:   "rename <name> <new-name>",
		Short: "Rename a pool; its hosts, Runs and instances stay with it",
		Long: `Rename a pool. A pool is its id: its hosts, host tokens, Runs and
instances refer to that, so only its name changes. A default pool stays
the default. The old name is free at once, and a Run naming it no longer
finds this pool. --platform renames the platform's pool of that name
(operators).`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "/v1/pools/" + url.PathEscape(args[0]) + "/rename"
			if renamePlatform {
				path += "?owner=platform"
			}
			var out server.Pool
			if err := a.c.Do(ctxOf(cmd), "POST", path, map[string]string{"name": args[1]}, &out); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(out)
			}
			fmt.Fprintf(a.stdout, "renamed %s to %s\n", args[0], out.Name)
			return nil
		},
	}
	rename.Flags().BoolVar(&renamePlatform, "platform", false, "operators: the platform's pool of that name")
	defer cmd.AddCommand(rename)
	set.Flags().StringVar(&p.Provider, "provider", "static", "static | ec2")
	set.Flags().IntVar(&p.MinHosts, "min", 0, "minimum hosts")
	set.Flags().IntVar(&p.MaxHosts, "max", 0, "maximum hosts")
	set.Flags().IntVar(&p.WarmHosts, "warm", 0, "idle hosts to keep ready")
	set.Flags().DurationVar(&p.ScaleDownAfter.Duration, "scale-down-after", 0, "how long a host stays idle before it is released (default: luxd's scale_down_after, 10m)")
	set.Flags().BoolVar(&p.WarmWhileActive, "warm-while-active", false, "keep --warm hosts only while the pool is in use; an idle pool scales down to --min")
	set.Flags().StringVar(&template, "template", "", "provider template (JSON)")
	set.Flags().StringVar(&shape, "shape", "", "make it a shaped pool: family=m,arch=arm64,cpus=8,memory=32Gi,disk=160Gi,min-cpus=0.5,default-cpus=2 (every key)")
	set.Flags().StringVar(&p.Placement, "placement", "", "spread or pack (default: pack for a shaped pool, spread otherwise)")
	set.Flags().StringVar(&p.HourlyPrice, "hourly-price", "", "static pools: default hourly price of hosts registering into it, a decimal (with --currency); existing hosts keep theirs. Like every flag here, it replaces the pool's: omitted, the pool has no default price")
	set.Flags().StringVar(&p.Currency, "currency", "", "ISO 4217 currency of --hourly-price, --price-transfer and --price-public-ip (e.g. USD)")
	set.Flags().StringVar(&poolTransfer, "price-transfer", "", "static pools: default per-GB transfer prices of hosts registering into it, class=price[,…] (as lux hosts set)")
	set.Flags().StringVar(&poolPublicIP, "price-public-ip", "", "static pools: default public IPv4 charge per hour of hosts registering into it")
	set.Flags().BoolVar(&preemptible, "preemptible", true, "false: lux never preempts the pool's Runs (an ec2 pool launches on-demand); omitted: the template's spot, else true, on create; unchanged on update")
	set.Flags().BoolVar(&isDefault, "default", false, "mark it the tenant's default pool, for Runs that name none (--default=false clears it; omitted: unchanged)")
	set.Flags().BoolVar(&replace, "replace", false, "write even when the set removes template keys, a shape, a placement, a scale-down time, warm-while-active or a price the pool has")
	set.Flags().BoolVar(&dryRun, "dry-run", false, "print what would change and write nothing")
	var sizesPlatform bool
	sizes := &cobra.Command{
		Use:   "sizes <pool>",
		Short: "List a shaped pool's sizes",
		Long: `List the sizes of a shaped pool, smallest first: each one's name (for
lux run --size and lux resume --size), CPUs, memory, disk and fraction of a
whole host; * marks the size a Run that asks for no resources gets. The
pool whose id it is, else the tenant's pool of that name, else the
platform's; --platform: the platform's. An operator's key without --tenant
sees every tenant's pools: a name more than one tenant uses is refused,
asking for --tenant.

An unshaped pool has no sizes: lux says so and exits non-zero, with -o json
too, so a script can tell it from a shaped one.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			found, err := a.poolOf(ctxOf(cmd), args[0], "", sizesPlatform)
			if err != nil {
				return err
			}
			if found.Shape == nil {
				return fmt.Errorf("pool %s has no shape, so no sizes: Runs there ask with --cpus, --memory and --disk", found.Name)
			}
			if a.output == "json" {
				// [] rather than null for a shape whose stored ladder luxd
				// no longer accepts (it lists no sizes).
				if found.Sizes == nil {
					found.Sizes = []server.PoolSize{}
				}
				return a.json(found.Sizes)
			}
			var rows [][]string
			for _, sz := range found.Sizes {
				def := ""
				if sz.Default {
					def = "*"
				}
				rows = append(rows, []string{sz.Name, def, strconv.FormatFloat(sz.CPUs, 'f', -1, 64), spec.BytesText(int64(sz.Memory)),
					spec.BytesText(int64(sz.Disk)), strconv.FormatFloat(sz.Fraction, 'f', -1, 64)})
			}
			a.table("SIZE\tDEFAULT\tCPUS\tMEMORY\tDISK\tFRACTION", rows)
			return nil
		},
	}
	sizes.Flags().BoolVar(&sizesPlatform, "platform", false, "the platform's pool of that name")
	cmd.AddCommand(ls, set, sizes, a.poolEventsCmd())
	return cmd
}

// poolIDOf is the id of poolOf's pool.
func (a *app) poolIDOf(ctx context.Context, ref, tenant string) (string, error) {
	pl, err := a.poolOf(ctx, ref, tenant, false)
	if err != nil {
		return "", err
	}
	return pl.ID, nil
}

// poolOf is the pool ref names, among those GET /v1/pools lists to tenant
// (the Run's; "" for the key's or --tenant's; an operator's key otherwise
// lists every tenant's): a pool whose id it is, else the tenant's pool of
// that name, else the platform's (resolvePool's preference at submit).
// platformOnly: only the platform's pool of that name or id. A name two
// tenants' pools share in an operator's listing is refused, not guessed.
func (a *app) poolOf(ctx context.Context, ref, tenant string, platformOnly bool) (*server.Pool, error) {
	var resp struct {
		Pools []server.Pool `json:"pools"`
	}
	path := "/v1/pools"
	// --tenant already narrows every request; a tenant key's is ignored.
	if tenant != "" && a.c.Tenant == "" {
		path += "?tenant=" + url.QueryEscape(tenant)
	}
	if err := a.c.Do(ctx, "GET", path, nil, &resp); err != nil {
		return nil, err
	}
	var own []*server.Pool
	var platform *server.Pool
	for i := range resp.Pools {
		pl := &resp.Pools[i]
		switch {
		case pl.ID == ref && (pl.Platform || !platformOnly):
			return pl, nil
		case pl.Name != ref:
		case pl.Platform:
			platform = pl
		default:
			own = append(own, pl)
		}
	}
	if len(own) > 1 && !platformOnly {
		var owners []string
		for _, pl := range own {
			owners = append(owners, pl.Tenant)
		}
		return nil, fmt.Errorf("pool %q: tenants %s each have one: name one with --tenant", ref, strings.Join(owners, ", "))
	}
	if len(own) == 1 && !platformOnly {
		return own[0], nil
	}
	if platform == nil {
		return nil, fmt.Errorf("no pool %q", ref)
	}
	return platform, nil
}

// poolTarget is the live pool name that pools set would write, nil when
// there is none; its owner as the operator knows it (the key's tenant,
// --tenant's, or the platform); and whether that is the platform, which an
// operator without --tenant targets (only --default may write there).
func (a *app) poolTarget(cmd *cobra.Command, name string) (*server.Pool, string, bool, error) {
	var who server.Whoami
	if err := a.c.Do(ctxOf(cmd), "GET", "/v1/whoami", nil, &who); err != nil {
		return nil, "", false, err
	}
	platform, owner := false, "tenant "+who.Tenant
	if who.Operator {
		platform, owner = a.c.Tenant == "", "tenant "+a.c.Tenant
		if platform {
			owner = "the platform"
		}
	}
	var resp struct {
		Pools []server.Pool `json:"pools"`
	}
	if err := a.c.Do(ctxOf(cmd), "GET", "/v1/pools", nil, &resp); err != nil {
		return nil, "", false, err
	}
	for _, pl := range resp.Pools {
		if pl.Name == name && pl.Platform == platform {
			return &pl, owner, platform, nil
		}
	}
	return nil, owner, platform, nil
}

// trimDecimal is a decimal string without trailing fractional zeros.
func trimDecimal(s string) string {
	if !strings.Contains(s, ".") {
		return s
	}
	return strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
}

// removals are the settings before has that after drops: template and
// shape keys and a placement (absent when unset), and a scale-down time,
// warm-while-active or price set before and unset after. A pools set
// replaces the pool, so these go silently otherwise.
func removals(before, after map[string]any) []string {
	var out []string
	for k := range before {
		if _, kept := after[k]; (strings.HasPrefix(k, "template.") || strings.HasPrefix(k, "shape.") || k == "placement") && !kept {
			out = append(out, k)
		}
	}
	for _, k := range []string{"scaleDownAfterSeconds", "warmWhileActive", "hourlyPrice", "currency"} {
		if v, ok := before[k]; ok && !reflect.ValueOf(v).IsZero() && reflect.ValueOf(after[k]).IsZero() {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// umask is the process's file-creation mask (read by setting it back).
func umask() os.FileMode {
	m := syscall.Umask(0)
	syscall.Umask(m)
	return os.FileMode(m)
}
