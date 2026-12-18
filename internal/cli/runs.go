package cli

import (
	"bufio"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"

	"github.com/marcioapm/lux/internal/client"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/server"
	"github.com/marcioapm/lux/internal/spec"
)

type Run = server.Run

func (a *app) runCmd() *cobra.Command {
	var file, idem, secretsFrom, pool, size string
	var follow, wait, spot, dryRun, preemptible bool
	var labels []string
	var idleTimeout time.Duration
	cmd := &cobra.Command{
		Use:   "run -f spec.yaml [-- command...]",
		Short: "Submit a Run",
		Long: `Submit a Run from a spec file (YAML or JSON), or a quick generic Run:

  lux run -f spec.yaml --follow
  lux run --image alpine -- echo hello
  lux run --image alpine --pool arm64 -- uname -m

Flags win over the spec file: --pool replaces placement.pool, as --image
and --name replace theirs, and --size sets resources.size. Without --pool
or placement.pool, the server picks the pool.

--size names a size of a shaped pool (lux pools sizes <pool>), which sets
the Run's cpus, memory and disk; it cannot be combined with resources.cpus,
memory or disk in the spec. On a shaped pool, those are rounded up to the
smallest size covering them; on an unshaped pool, --size is refused.

--preemptible=false sets placement.preemptible: false. lux then never takes
the Run away on its own initiative (docs/runspec.md, Non-preemptible Runs).
It needs a pool named by --pool or the spec, one with preemptible false.

The spec's resumePolicy says what a move (drain, preemption, migrate) and
the Run's end do (docs/runspec.md, Resume policy):
  auto       move: resumed from its snapshot; end: resumable
  restart    move: started again from scratch; end: resumable
  manual     move: ends failed; end: resumable
  never      move: ends terminated; end: terminated, no volume snapshot
  transient  move: resumed from its snapshot; end: terminated, no volume
             snapshot, its snapshots' volumes deleted at once

Secret values in the spec can be read from the environment with
value: ${NAME}, or from a .env file with --secrets-from.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			var sp spec.RunSpec
			if file != "" {
				b, err := readFileOrStdin(file)
				if err != nil {
					return err
				}
				if err := yaml.Unmarshal(b, &sp); err != nil {
					return fmt.Errorf("%s: %w", file, err)
				}
			}
			img, _ := cmd.Flags().GetString("image")
			if img != "" {
				sp.Image = spec.Image{Ref: img}
			}
			if len(args) > 0 {
				sp.Workload.Command = args
				if sp.Workload.Adapter == "" {
					sp.Workload.Adapter = "generic"
				}
			}
			if name, _ := cmd.Flags().GetString("name"); name != "" {
				sp.Name = name
			}
			if cmd.Flags().Changed("idle-timeout") {
				sp.Workload.IdleTimeout = spec.Duration{Duration: idleTimeout}
			}
			if pool != "" {
				sp.Placement.Pool = pool
			}
			if cmd.Flags().Changed("spot") {
				sp.Spot = spot
			}
			if cmd.Flags().Changed("preemptible") {
				sp.Placement.Preemptible = &preemptible
			}
			if size != "" {
				sp.Resources.Size = size
			}
			for _, l := range labels {
				k, v, _ := strings.Cut(l, "=")
				if sp.Labels == nil {
					sp.Labels = map[string]string{}
				}
				sp.Labels[k] = v
			}
			if dryRun {
				if follow || wait {
					return fmt.Errorf("--dry-run cannot be combined with --follow or --wait")
				}
				return a.validateRun(cmd, sp)
			}
			if err := fillSecrets(sp.Secrets, secretsFrom); err != nil {
				return err
			}
			var run Run
			var hdr []string
			if idem != "" {
				hdr = []string{"Idempotency-Key", idem}
			}
			if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs", sp, &run, hdr...); err != nil {
				return err
			}
			if !follow && !wait {
				if a.output == "json" {
					return a.json(run)
				}
				fmt.Fprintln(a.stdout, run.ID)
				return nil
			}
			fmt.Fprintln(a.stderr, run.ID)
			if follow {
				if _, err := a.followLogs(ctxOf(cmd), run.ID, "", logOpts{stderr: true}); err != nil {
					return err
				}
			}
			return a.waitExit(ctxOf(cmd), run.ID)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "spec file (YAML or JSON; - for stdin)")
	cmd.Flags().String("image", "", "image ref, for a quick generic Run")
	cmd.Flags().String("name", "", "a name for humans")
	cmd.Flags().DurationVar(&idleTimeout, "idle-timeout", 0, "stop an idle agent after D (1m to 24h; 0 disables; overrides workload.idleTimeout)")
	cmd.Flags().StringVar(&pool, "pool", "", "pool to place the Run in (overrides the spec's placement.pool)")
	cmd.Flags().StringVar(&size, "size", "", "a size of a shaped pool (lux pools sizes <pool>), e.g. m-2-arm64 (sets resources.size)")
	cmd.Flags().StringArrayVarP(&labels, "label", "l", nil, "label key=value (repeatable)")
	cmd.Flags().StringVar(&idem, "idempotency-key", "", "make the submission safe to retry")
	cmd.Flags().StringVar(&secretsFrom, "secrets-from", "", ".env file supplying secret values")
	cmd.Flags().BoolVar(&spot, "spot", false, "opt into opportunistic scheduling (requires resumePolicy never)")
	cmd.Flags().BoolVar(&preemptible, "preemptible", true, "--preemptible=false: lux never preempts the Run; needs a named pool with preemptible false (sets placement.preemptible)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "validate and check advisory live admission without creating a Run; not a reservation or workload-success guarantee")
	cmd.Flags().BoolVar(&follow, "follow", false, "stream output until the Run ends; exit with its code")
	cmd.Flags().BoolVar(&wait, "wait", false, "wait until the Run ends; exit with its code")
	return cmd
}

// validateRun is `lux run --dry-run`: submit's validateOnly answer, no Run.
func (a *app) validateRun(cmd *cobra.Command, sp spec.RunSpec) error {
	var answer server.SubmitAnswer
	if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs?validateOnly=true", sp, &answer); err != nil {
		return err
	}
	if a.output == "json" {
		return a.json(answer)
	}
	fmt.Fprintf(a.stdout, "Valid spec; effective pool %s, CPUs %g, memory %d bytes, disk %d bytes\n", answer.EffectivePool, answer.EffectiveResources.CPUs, answer.EffectiveResources.Memory, answer.EffectiveResources.Disk)
	if answer.WouldStartNow {
		fmt.Fprintf(a.stdout, "Would start now on %s (advisory; not a reservation or workload-success guarantee).\n", answer.EligibleHost)
		return nil
	}
	fmt.Fprintln(a.stdout, "Would not start now (advisory; no host launches or reclamation are promised):")
	for _, b := range answer.Blockers {
		fmt.Fprintf(a.stdout, "  %s", b.Code)
		if b.RemainingSeconds != nil {
			fmt.Fprintf(a.stdout, " (wait at least %ds if nothing changes)", *b.RemainingSeconds)
		}
		if b.Reason != "" {
			fmt.Fprintf(a.stdout, ": %s", b.Reason)
		}
		fmt.Fprintln(a.stdout)
	}
	return nil
}

func readFileOrStdin(path string) ([]byte, error) {
	if path == "-" {
		var b strings.Builder
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			b.WriteString(sc.Text() + "\n")
		}
		return []byte(b.String()), sc.Err()
	}
	return os.ReadFile(path)
}

// fillSecrets resolves secret values: ${NAME} from the environment, or
// from a .env file for secrets without a value.
func fillSecrets(secrets []spec.Secret, envFile string) error {
	fileVals := map[string]string{}
	if envFile != "" {
		b, err := os.ReadFile(envFile)
		if err != nil {
			return err
		}
		for _, l := range strings.Split(string(b), "\n") {
			l = strings.TrimSpace(l)
			if l == "" || strings.HasPrefix(l, "#") {
				continue
			}
			k, v, ok := strings.Cut(strings.TrimPrefix(l, "export "), "=")
			if ok {
				fileVals[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
			}
		}
	}
	for i := range secrets {
		s := &secrets[i]
		if strings.HasPrefix(s.Value, "${") && strings.HasSuffix(s.Value, "}") {
			name := s.Value[2 : len(s.Value)-1]
			v, ok := os.LookupEnv(name)
			if !ok {
				return fmt.Errorf("secret %s: environment variable %s is not set", s.Name, name)
			}
			s.Value = v
		}
		if s.Value == "" {
			if v, ok := fileVals[s.Name]; ok {
				s.Value = v
			} else if v, ok := os.LookupEnv(s.Name); ok {
				s.Value = v
			}
		}
	}
	return nil
}

func (a *app) lsCmd() *cobra.Command {
	var state, host, owner string
	var mine bool
	var labels []string
	var resumable bool
	var limit int
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List Runs",
		Long: `List Runs, newest first. With an operator key, every tenant's
(--tenant narrows it), with a TENANT column.

RUNTIME is the time the Run's placements have spent running, summed (a
placement still running counts up to now); - for a Run that never ran.

COST is the Run's list-price total when it has one currency, "multi" when
it has several (lux cost <run> shows them), and — while nothing has been
reported. A leading ~ marks a total that may still change: part of it is
an estimate, or a cost source has not answered yet.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			q := url.Values{}
			if owner != "" {
				q.Set("owner", owner)
			}
			if mine {
				q.Set("mine", "true")
			}
			if state != "" {
				q.Set("state", state)
			}
			if resumable {
				q.Set("resumable", "true")
			}
			if host != "" {
				q.Set("host", host)
			}
			if limit > 0 {
				q.Set("limit", fmt.Sprint(limit))
			}
			for _, l := range labels {
				q.Add("label", l)
			}
			var resp struct {
				Runs []Run `json:"runs"`
			}
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/runs?"+q.Encode(), nil, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp.Runs)
			}
			tenants := map[string]bool{}
			for _, r := range resp.Runs {
				tenants[r.Tenant] = true
			}
			var rows [][]string
			for _, r := range resp.Runs {
				state := r.State
				if r.Activity == "idle" && r.State == "running" {
					state += " (waiting for input)"
				}
				ownerName := "-"
				if r.Owner != nil {
					ownerName = r.Owner.Name
				}
				row := []string{r.ID, orDash(r.Name), ownerName, state, orDash(r.Host), orDash(r.Pool), r.Spec.Workload.Adapter, runtimeCell(r), runCostCell(r.Cost), ago(&r.CreatedAt)}
				if len(tenants) > 1 {
					row = append([]string{r.Tenant}, row...)
				}
				rows = append(rows, row)
			}
			header := "ID\tNAME\tOWNER\tSTATE\tHOST\tPOOL\tADAPTER\tRUNTIME\tCOST\tCREATED"
			if len(tenants) > 1 {
				header = "TENANT\t" + header
			}
			a.table(header, rows)
			return nil
		},
	}
	cmd.Flags().StringVar(&owner, "owner", "", "owner's id, email or service account name")
	cmd.Flags().BoolVar(&mine, "mine", false, "your Runs and those of service accounts you own")
	cmd.Flags().StringVar(&state, "state", "", "filter by state (comma-separated)")
	cmd.Flags().BoolVar(&resumable, "resumable", false, "only Runs resume accepts (stopped, lost, failed, succeeded; not resumePolicy never or transient, nor those whose only snapshot report was refused)")
	cmd.Flags().StringVar(&host, "host", "", "only Runs placed on this host (id or name), ever")
	cmd.Flags().IntVar(&limit, "limit", 0, "at most this many (default 100, max 1000)")
	cmd.Flags().StringArrayVarP(&labels, "label", "l", nil, "filter by label key=value")
	return cmd
}

// runtimeCell is the Runs list's RUNTIME column: runtimeSeconds in its two
// largest units ("45s", "3m20s", "2h5m", "1d3h"), "-" for a Run that never ran.
func runtimeCell(r Run) string {
	if r.RuntimeSince == nil && r.RuntimeSeconds == 0 {
		return "-"
	}
	return secondsText(int64(r.RuntimeSeconds))
}

// secondsText is s seconds in their two largest units ("45s", "3m20s", "2h5m", "1d3h").
func secondsText(s int64) string {
	units := []struct {
		name string
		size int64
	}{{"d", 86400}, {"h", 3600}, {"m", 60}, {"s", 1}}
	for i, u := range units[:3] {
		if s >= u.size {
			out := fmt.Sprintf("%d%s", s/u.size, u.name)
			if rest := s % u.size / units[i+1].size; rest > 0 {
				out += fmt.Sprintf("%d%s", rest, units[i+1].name)
			}
			return out
		}
	}
	return fmt.Sprintf("%ds", s)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func (a *app) getRun(ctx context.Context, id string) (*Run, error) {
	var run Run
	if err := a.c.Do(ctx, "GET", "/v1/runs/"+id, nil, &run); err != nil {
		return nil, err
	}
	return &run, nil
}

func (a *app) getCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <run>",
		Short: "Show a Run, its placements and resource usage",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			run, err := a.getRun(ctxOf(cmd), args[0])
			if err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(run)
			}
			w := a.stdout
			fmt.Fprintf(w, "id:        %s\n", run.ID)
			fmt.Fprintf(w, "tenant:    %s\n", run.Tenant)
			if run.Name != "" {
				fmt.Fprintf(w, "name:      %s\n", run.Name)
			}
			fmt.Fprintf(w, "state:     %s", run.State)
			if run.StateReason != "" {
				fmt.Fprintf(w, " (%s)", run.StateReason)
			}
			if run.Activity != "" {
				fmt.Fprintf(w, " [%s]", run.Activity)
			}
			fmt.Fprintln(w)
			if run.Stage != "" {
				fmt.Fprintf(w, "stage:     %s", run.Stage)
				if run.StageReason != "" {
					fmt.Fprintf(w, " (%s)", run.StageReason)
				}
				fmt.Fprintf(w, " since %s\n", run.StageSince.Local().Format(time.RFC3339))
			}
			if run.ExitCode != nil {
				fmt.Fprintf(w, "exit code: %d\n", *run.ExitCode)
			}
			fmt.Fprintf(w, "adapter:   %s\n", run.Spec.Workload.Adapter)
			if d := run.Spec.Workload.IdleTimeout.Duration; d > 0 {
				fmt.Fprintf(w, "idle stop: %s\n", d)
			}
			if run.Timeout != "" {
				fmt.Fprintf(w, "timeout:   %s\n", timeoutText(*run))
			}
			if run.Spec.Image.Ref != "" {
				fmt.Fprintf(w, "image:     %s\n", run.Spec.Image.Ref)
			} else if run.Image != nil {
				fmt.Fprintf(w, "image:     built %s\n", run.Image.ImageID)
				for _, l := range strings.Split(run.Image.Containerfile, "\n") {
					if f, ok := spec.ParseFrom(l); ok {
						fmt.Fprintf(w, "           %s\n", f.With(f.Image))
					}
				}
			} else {
				fmt.Fprintln(w, "image:     built (not yet)")
			}
			if run.SessionID != "" {
				fmt.Fprintf(w, "session:   %s\n", run.SessionID)
			}
			fmt.Fprintf(w, "created:   %s\n", run.CreatedAt.Format(time.RFC3339))
			if line := sizingLine(run.Sizing); line != "" {
				fmt.Fprintf(w, "size:      %s\n", line)
			}
			if len(run.Checkpoints) > 0 {
				fmt.Fprintln(w, "checkpoints:")
				for _, c := range run.Checkpoints {
					fmt.Fprintf(w, "  %s %s %s %d bytes\n", c.Repo, c.ID, c.Head, c.Size)
				}
			}
			if len(run.Placements) > 0 {
				fmt.Fprintln(w, "placements:")
				for _, p := range run.Placements {
					code := "-"
					if p.ExitCode != nil {
						code = fmt.Sprint(*p.ExitCode)
					}
					fmt.Fprintf(w, "  %d  %-12s %-8s exit=%s %s\n", p.Epoch, p.HostName, p.State, code, p.ExitReason)
				}
			}
			if len(run.Servers) > 0 {
				fmt.Fprintln(w, "servers:")
				for _, sv := range run.Servers {
					fmt.Fprintf(w, "  %-12s %-6d %-24s %s\n", sv.Name, sv.Port, serverState(sv), serverURL(sv))
				}
			}
			if u := run.Usage; u != nil && u.Placements > 0 {
				fmt.Fprintf(w, "usage:     peak memory %s, peak disk %s, cpu %.1fs\n",
					spec.BytesText(u.PeakMemoryBytes), spec.BytesText(u.PeakDiskBytes), u.CPUSeconds)
			}
			if u := run.Usage; u != nil && len(u.NetClasses) > 0 {
				fmt.Fprintln(w, "network:")
				writeNetClasses(w, u.NetClasses)
			}
			if rs := run.Resume; rs != nil {
				from := "from scratch"
				if rs.Snapshot != nil {
					from = "from " + *rs.Snapshot
					if len(rs.OnHosts) > 0 {
						from += " (on " + strings.Join(rs.OnHosts, ", ") + ")"
					}
					if !rs.Uploaded {
						from += ", not uploaded"
					}
				}
				fmt.Fprintf(w, "resume:    %s\n", from)
				if len(rs.Secrets) > 0 {
					held := "must be supplied again"
					if rs.SecretsHeld {
						held = "held by luxd (an operator may resume without them)"
					}
					fmt.Fprintf(w, "secrets:   %s: %s\n", strings.Join(rs.Secrets, ", "), held)
				}
				for _, b := range rs.Blockers {
					fmt.Fprintf(w, "blocked:   %s\n", b)
				}
			}
			return nil
		},
	}
}

// sizingLine is lux get's size line: the size a Run has and what its
// submit asked for; "" for a Run with no sizing (an unshaped pool).
func sizingLine(sz *server.RunSizing) string {
	if sz == nil {
		return ""
	}
	out := "-"
	if r := sz.Resolved; r != nil {
		out = fmt.Sprintf("%s (%s cpus, %s memory, %s disk)", r.Size, plainNumber(r.CPUs), spec.BytesText(int64(r.Memory)), spec.BytesText(int64(r.Disk)))
		if sz.RaisedFor != "" {
			out += fmt.Sprintf(", raised from %s for its %s", sz.RaisedFrom, sz.RaisedFor)
		}
	}
	if q := sz.Requested; q != nil {
		var asked []string
		if q.Size != "" {
			asked = append(asked, q.Size)
		}
		if q.CPUs != nil {
			asked = append(asked, plainNumber(*q.CPUs)+" cpus")
		}
		if q.Memory != nil {
			asked = append(asked, spec.BytesText(int64(*q.Memory))+" memory")
		}
		if q.Disk != nil {
			asked = append(asked, spec.BytesText(int64(*q.Disk))+" disk")
		}
		if len(asked) == 0 {
			asked = []string{"the pool's default"}
		}
		out += "; asked " + strings.Join(asked, ", ")
	}
	return out
}

type logOpts struct {
	stderr, events bool
	// server: only this server's output; servers: servers' output too.
	server  string
	servers bool
}

func (a *app) logsCmd() *cobra.Command {
	var follow bool
	var since string
	var o logOpts
	cmd := &cobra.Command{
		Use:   "logs <run>",
		Short: "Print a Run's output",
		Long:  "Print a Run's output, across every placement, from wherever it lives.\nWith -o json, prints one JSON record per line (cursor, channel, data).",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if follow {
				_, err := a.followLogs(ctxOf(cmd), args[0], since, o)
				return err
			}
			_, err := a.printLogs(ctxOf(cmd), args[0], since, false, o)
			return err
		},
	}
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "keep streaming until the Run stops or ends")
	cmd.Flags().StringVar(&since, "since", "", "resume from a cursor")
	cmd.Flags().BoolVar(&o.stderr, "stderr", true, "include stderr")
	cmd.Flags().BoolVar(&o.events, "events", false, "include structured events and lifecycle")
	cmd.Flags().StringVar(&o.server, "server", "", "only this server's output")
	cmd.Flags().BoolVar(&o.servers, "servers", false, "include the Run's servers' output (prefixed with their names)")
	return cmd
}

// followLogs streams until the Run stops or ends, reconnecting if the
// stream drops. Returns the last cursor.
func (a *app) followLogs(ctx context.Context, id, since string, o logOpts) (string, error) {
	cur := since
	for {
		c, err := a.printLogs(ctx, id, cur, true, o)
		if c != "" {
			cur = c
		}
		if err == nil || ctx.Err() != nil {
			return cur, err
		}
		var ae *client.APIError
		if errors.As(err, &ae) {
			return cur, err
		}
		time.Sleep(time.Second)
	}
}

func (a *app) printLogs(ctx context.Context, id, since string, follow bool, o logOpts) (string, error) {
	q := url.Values{}
	if since != "" {
		q.Set("since", since)
	}
	if follow {
		q.Set("follow", "true")
	}
	if o.events {
		q.Set("events", "true")
	}
	if o.server != "" {
		q.Set("server", o.server)
	}
	if o.servers {
		q.Set("servers", "true")
	}
	cur := since
	ended := false
	err := a.c.Stream(ctx, "/v1/runs/"+id+"/output", q, func(ev client.SSEEvent) error {
		switch ev.Event {
		case "record":
			var r server.OutputRecord
			if err := json.Unmarshal(ev.Data, &r); err != nil {
				return nil
			}
			cur = r.Cursor
			if a.output == "json" {
				if r.Ch == "event" && !o.events {
					return nil
				}
				return json.NewEncoder(a.stdout).Encode(r)
			}
			switch r.Ch {
			case "stdout":
				fmt.Fprint(a.stdout, r.Data)
			case "stderr":
				if o.stderr {
					fmt.Fprint(a.stderr, r.Data)
				}
			case "server":
				w := a.stdout
				if r.Stream == "stderr" {
					if !o.stderr {
						return nil
					}
					w = a.stderr
				}
				switch {
				case r.Data == "":
					if o.events {
						fmt.Fprintf(a.stderr, "· [%s] %s\n", r.Server, r.Event)
					}
				case o.server != "":
					fmt.Fprint(w, r.Data)
				default:
					for _, l := range strings.SplitAfter(r.Data, "\n") {
						if l != "" {
							fmt.Fprintf(w, "[%s] %s", r.Server, l)
						}
					}
				}
			case "event":
				if o.events {
					fmt.Fprintf(a.stderr, "· %s\n", r.Event)
				}
			}
		case "lux":
			if a.output == "json" {
				fmt.Fprintf(a.stdout, "{\"lux\":%s}\n", ev.Data)
			} else {
				var e server.Event
				_ = json.Unmarshal(ev.Data, &e)
				fmt.Fprintf(a.stderr, "── %s %v\n", e.Type, e.Data)
			}
		case "gap":
			var g map[string]any
			_ = json.Unmarshal(ev.Data, &g)
			fmt.Fprintf(a.stderr, "── output missing for placement %v: %v\n", g["epoch"], g["reason"])
		case "end":
			var e struct {
				Cursor string `json:"cursor"`
			}
			_ = json.Unmarshal(ev.Data, &e)
			if e.Cursor != "" {
				cur = e.Cursor
			}
			ended = true
		case "error":
			return fmt.Errorf("%s", ev.Data)
		}
		return nil
	})
	if err == nil && !ended {
		err = errors.New("output stream ended early")
	}
	return cur, err
}

func (a *app) eventsCmd() *cobra.Command {
	var all, follow bool
	var after int64
	var labels, types []string
	cmd := &cobra.Command{
		Use:   "events <run> | --all",
		Short: "Print a Run's lifecycle events, or every Run's",
		Long: `Print a Run's lifecycle events. With --all, the events of every Run you
can see (an operator: every tenant's; --tenant narrows it) as they happen,
from now or from --after an event id; --follow=false prints what there is.
--label and --type narrow --all to the events of Runs with those labels
and of those types.`,
		Args: func(cmd *cobra.Command, args []string) error {
			if all == (len(args) == 1) {
				return fmt.Errorf("give a run, or --all")
			}
			if !all && (cmd.Flags().Changed("label") || cmd.Flags().Changed("type")) {
				return fmt.Errorf("--label and --type go with --all")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if all {
				return a.feed(ctxOf(cmd), after, follow, labels, types)
			}
			var resp struct {
				Events []server.Event `json:"events"`
			}
			if err := a.c.Do(ctxOf(cmd), "GET", "/v1/runs/"+args[0]+"/events", nil, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp.Events)
			}
			for _, e := range resp.Events {
				d, _ := json.Marshal(e.Data)
				ep := "-"
				if e.Epoch != nil {
					ep = fmt.Sprint(*e.Epoch)
				}
				fmt.Fprintf(a.stdout, "%s  %-3s %-20s %s\n", e.Time.Format("15:04:05.000"), ep, e.Type, d)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&all, "all", false, "every Run's events")
	cmd.Flags().BoolVar(&follow, "follow", true, "with --all: keep streaming")
	cmd.Flags().Int64Var(&after, "after", -1, "with --all: from after this event id (default: from now)")
	cmd.Flags().StringArrayVarP(&labels, "label", "l", nil, "with --all: only events of Runs with label key=value (repeatable: all must match)")
	cmd.Flags().StringSliceVar(&types, "type", nil, "with --all: only events of these types (comma-separated or repeatable)")
	return cmd
}

// feed prints GET /v1/events: one line per event (JSON lines with -o json).
func (a *app) feed(ctx context.Context, after int64, follow bool, labels, types []string) error {
	q := url.Values{"follow": {fmt.Sprint(follow)}}
	if after >= 0 {
		q.Set("after", fmt.Sprint(after))
	}
	if len(labels) > 0 {
		q["label"] = labels
	}
	if len(types) > 0 {
		q.Set("type", strings.Join(types, ","))
	}
	return a.c.Stream(ctx, "/v1/events", q, func(ev client.SSEEvent) error {
		if ev.Event != "lux" {
			if ev.Event == "error" {
				return fmt.Errorf("event stream: %s", ev.Data)
			}
			return nil
		}
		if a.output == "json" {
			_, err := fmt.Fprintf(a.stdout, "%s\n", ev.Data)
			return err
		}
		var e server.FeedEvent
		if err := json.Unmarshal(ev.Data, &e); err != nil {
			return err
		}
		_, err := fmt.Fprintln(a.stdout, feedLine(e))
		return err
	})
}

// feedLine is one feed event as lux events --all prints it. A server's
// reads as what happened to which URL; a Run's as its type and data.
func feedLine(e server.FeedEvent) string {
	at := e.Time.Local().Format("15:04:05.000")
	run := "-"
	if e.RunID != nil {
		run = *e.RunID
	}
	if e.ServerID == "" {
		d, _ := json.Marshal(e.Data)
		return fmt.Sprintf("%s  %-10s %s  %-20s %s", at, e.Tenant, run, e.Type, d)
	}
	str := func(k string) string { v, _ := e.Data[k].(string); return v }
	where := cmp.Or(str("hostname"), str("name"))
	detail := ""
	switch e.Type {
	case "server.wake_requested":
		detail = fmt.Sprintf("by %s at %s", str("by"), cmp.Or(str("path"), "/"))
	case "server.idle":
		detail = "no request for " + str("idleAfter")
	case "server.state":
		detail = str("state")
		if r := str("stopReason"); r != "" {
			detail += " (" + r + ")"
		}
		if c, ok := e.Data["exitCode"].(float64); ok {
			detail += fmt.Sprintf(" exit %d", int(c))
		}
	case "server.attached", "server.created", "server.updated":
		detail = "by " + str("by")
	case "server.detached", "server.deleted", "server.expired", "server.removed":
		detail = str("reason")
	}
	return strings.TrimRight(fmt.Sprintf("%s  %-10s %s  %-22s %s %s  %s", at, e.Tenant, run, e.Type, e.ServerID, where, detail), " ")
}

func (a *app) migrateCmd() *cobra.Command {
	var to, input string
	var wait bool
	cmd := &cobra.Command{
		Use:   "migrate <run>",
		Short: "Move a running Run to another host (operators)",
		Long: `Stop a running Run, snapshotting its state, and resume it at once on
another host: the one --to names, or any but the one it is on. An agent
resumes its session where it was; --input is delivered once it is running
again (if it was mid-turn, that turn was interrupted: tell it to go on).
A Run with resumePolicy: restart starts again from scratch there; one with
manual or never is refused (409 not_movable).`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			req := map[string]any{}
			if to != "" {
				req["to"] = to
			}
			if input != "" {
				req["input"] = map[string]string{"text": input}
			}
			var run Run
			if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs/"+args[0]+"/migrate", req, &run); err != nil {
				return err
			}
			if wait {
				from := run.Epoch
				r, err := a.waitMoved(ctxOf(cmd), args[0], from)
				if err != nil {
					return err
				}
				run = *r
			}
			if a.output == "json" {
				return a.json(run)
			}
			fmt.Fprintf(a.stdout, "%s %s %s\n", run.ID, run.State, run.Host)
			return nil
		},
	}
	cmd.Flags().StringVar(&to, "to", "", "the host to move to (id or name); default: any other")
	cmd.Flags().StringVar(&input, "input", "", "message to deliver once it is running again")
	cmd.Flags().BoolVar(&wait, "wait", false, "wait until it is running on its new host")
	return cmd
}

// waitMoved waits for a Run to run again in a placement after epoch (or to
// end up somewhere it will not: stopped, lost, finished).
func (a *app) waitMoved(ctx context.Context, id string, epoch int) (*Run, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	return a.waitFor(ctx, id, func(run *Run) (bool, error) {
		switch {
		case run.State == server.StateRunning && run.Epoch > epoch:
			return true, nil
		case run.State == server.StateStopped && run.Epoch > epoch, run.State == server.StateLost, server.Ended(run.State):
			return true, fmt.Errorf("run is %s: %s", run.State, run.StateReason)
		}
		return false, nil
	})
}

func (a *app) steerCmd() *cobra.Command {
	var interrupt bool
	var reqID string
	var images []string
	cmd := &cobra.Command{
		Use:   "steer <run> [message]",
		Short: "Send a message to a running workload",
		Long: "Send input to a running Run. Agents get it as a message (queued until the\ncurrent turn ends if the agent cannot take it mid-turn); generic workloads\nget it on stdin. --interrupt stops the current turn first.\n\n" +
			"--image (repeatable) sends an image file with the message, as one message\n(the message may then be left out): PNG, JPEG, WebP or GIF, its type read\nfrom the file's bytes, at most 5 MiB each and 10 in all.",
		Args: cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 && len(images) == 0 {
				return fmt.Errorf("a message or --image is required")
			}
			var resp map[string]string
			in := map[string]any{"interrupt": interrupt}
			if len(args) == 2 {
				in["text"] = args[1]
			}
			if len(images) > 0 {
				atts, err := readImages(images)
				if err != nil {
					return err
				}
				in["attachments"] = atts
			}
			if reqID != "" {
				in["requestId"] = reqID
			}
			if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs/"+args[0]+"/input", in, &resp); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(resp)
			}
			fmt.Fprintln(a.stdout, resp["requestId"])
			return nil
		},
	}
	cmd.Flags().BoolVar(&interrupt, "interrupt", false, "stop the current turn first")
	cmd.Flags().StringVar(&reqID, "request-id", "", "id that makes a retry safe")
	cmd.Flags().StringArrayVar(&images, "image", nil, "an image file to send with the message (repeatable)")
	return cmd
}

// readImages reads image files as input attachments, each typed by its
// bytes' magic number; luxd checks the limits.
func readImages(paths []string) ([]spec.Attachment, error) {
	var out []spec.Attachment
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		typ := spec.SniffImage(b)
		if typ == "" {
			return nil, fmt.Errorf("%s: not an image lux takes (%s)", p, spec.ImageTypes())
		}
		out = append(out, spec.Attachment{Name: filepath.Base(p), ContentType: typ, Data: base64.StdEncoding.EncodeToString(b)})
	}
	return out, nil
}

func (a *app) interruptCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "interrupt <run>",
		Short: "Interrupt the workload's current turn",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.c.Do(ctxOf(cmd), "POST", "/v1/runs/"+args[0]+"/input", map[string]any{"interrupt": true}, nil)
		},
	}
}

func (a *app) lifecycle(use, short, path string, wantStates ...string) *cobra.Command {
	var wait bool
	cmd := &cobra.Command{
		Use:   use + " <run>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var run Run
			if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs/"+args[0]+"/"+path, nil, &run); err != nil {
				return err
			}
			if wait {
				r, err := a.waitState(ctxOf(cmd), args[0], wantStates...)
				if err != nil {
					return err
				}
				run = *r
			}
			if a.output == "json" {
				return a.json(run)
			}
			fmt.Fprintf(a.stdout, "%s %s\n", run.ID, run.State)
			return nil
		},
	}
	cmd.Flags().BoolVar(&wait, "wait", false, "wait until it has taken effect")
	return cmd
}

func (a *app) stopCmd() *cobra.Command {
	return a.lifecycle("stop", "Stop a Run gracefully (resumable)", "stop", "stopped", "succeeded", "failed", "terminated", "lost")
}

func (a *app) renameCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "rename <run> <name>",
		Short: "Rename a Run, in any state ('' clears its name)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			var run Run
			if err := a.c.Do(ctxOf(cmd), "PATCH", "/v1/runs/"+args[0], map[string]string{"name": args[1]}, &run); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(run)
			}
			fmt.Fprintf(a.stdout, "renamed %s to %s\n", run.ID, run.Name)
			return nil
		},
	}
}

// timeoutText is a Run's timeout and the running time it leaves.
func timeoutText(r Run) string {
	if r.Timeout == "" {
		return "none"
	}
	if r.TimeoutRemainingSeconds == nil {
		return r.Timeout
	}
	return fmt.Sprintf("%s (%s left)", r.Timeout, secondsText(int64(*r.TimeoutRemainingSeconds)))
}

func (a *app) extendCmd() *cobra.Command {
	var to string
	var unlimited bool
	cmd := &cobra.Command{
		Use:   "extend <run> [<duration>]",
		Short: "Give a Run more running time: add to its timeout, or --to a new total, or --unlimited",
		Long: `Change a Run's timeout, the running time it may have summed over all its
placements, while it runs or before it is resumed:

  lux extend <run> 1h          add an hour
  lux extend <run> --to 4h     a total of 4h
  lux extend <run> --unlimited no timeout

The new timeout counts at once. It must leave at least a minute past the
time the Run has already run (timeout_too_short says how long that is). A
Run already being stopped for its timeout cannot be extended: once it has
failed, resume it with lux resume --timeout.`,
		Args: cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			body := map[string]any{}
			if len(args) == 2 {
				body["add"] = args[1]
			}
			if to != "" {
				body["set"] = to
			}
			if unlimited {
				body["unlimited"] = true
			}
			if len(body) != 1 {
				return fmt.Errorf("give exactly one of <duration>, --to or --unlimited")
			}
			var run Run
			if err := a.c.Do(ctxOf(cmd), "POST", "/v1/runs/"+args[0]+"/timeout", body, &run); err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(run)
			}
			fmt.Fprintf(a.stdout, "%s timeout %s\n", run.ID, timeoutText(run))
			return nil
		},
	}
	cmd.Flags().StringVar(&to, "to", "", "the new timeout, a total over all placements (e.g. 4h)")
	cmd.Flags().BoolVar(&unlimited, "unlimited", false, "no timeout")
	return cmd
}

func (a *app) terminateCmd() *cobra.Command {
	// A terminate request ends terminated on every path (an ended Run at
	// once, a live one when its placement exits or is lost).
	return a.lifecycle("terminate", "Stop a Run and end it for good: terminated, never resumable", "terminate", "terminated")
}

// cancelCmd is terminate's old name, kept for scripts that use it: hidden,
// and cobra notes the deprecation on stderr (its own output, which only
// this command routes to a.stderr).
func (a *app) cancelCmd() *cobra.Command {
	cmd := a.terminateCmd()
	cmd.Use, cmd.Deprecated = "cancel <run>", "use lux terminate"
	cmd.SetOut(a.stderr)
	return cmd
}

// parseAddRepo reads --add-repo: name=url[@ref][,ref=REF][,credential=SECRET][,path=/abs][,push=false].
// An @ is a ref only after the URL's last / and : (git@github.com:o/r.git
// has none); ref= says it outright. A comma starts an option only before
// one of those keys, so the URL may hold other commas. Options are taken
// off the end, last first.
func parseAddRepo(v string) (spec.Repository, error) {
	var r spec.Repository
	name, rest, ok := strings.Cut(v, "=")
	if !ok || name == "" || rest == "" {
		return r, fmt.Errorf("--add-repo %q: want name=url[@ref][,ref=REF][,credential=SECRET][,path=/abs][,push=false]", v)
	}
	r.Name = name
	var opts []string
	for {
		i := -1
		for _, k := range []string{",ref=", ",credential=", ",path=", ",push="} {
			i = max(i, strings.LastIndex(rest, k))
		}
		if i < 0 {
			break
		}
		opts = append(opts, rest[i+1:])
		rest = rest[:i]
	}
	r.URL = rest
	if at := strings.LastIndex(rest, "@"); at > strings.LastIndex(rest, "/") && at > strings.LastIndex(rest, ":") {
		r.URL, r.Ref = rest[:at], rest[at+1:]
	}
	for _, o := range opts {
		k, val, _ := strings.Cut(o, "=")
		switch k {
		case "ref":
			if r.Ref != "" {
				return r, fmt.Errorf("--add-repo %s: the ref is given twice (@ and ref=)", name)
			}
			r.Ref = val
		case "credential":
			r.Credential = val
		case "path":
			r.Path = val
		case "push":
			b, err := strconv.ParseBool(val)
			if err != nil {
				return r, fmt.Errorf("--add-repo %s: push=%s: want true or false", name, val)
			}
			r.Push = &b
		}
	}
	if r.URL == "" {
		return r, fmt.Errorf("--add-repo %s: no url", name)
	}
	return r, nil
}

func (a *app) resumeCmd() *cobra.Command {
	var input, secretsFrom, fromSnapshot, to, disk, diskGrace, memory, reqID, syncMode, pool, size, timeout string
	var cpus float64
	var secretArgs, removeSecrets, addRepos, syncs []string
	var follow, wait, dryRun bool
	cmd := &cobra.Command{
		Use:   "resume <run>",
		Short: "Resume a stopped, lost, failed or succeeded Run on any host",
		Long: `Resume a Run. Its secrets must be supplied again (lux never stores them):
from the environment (by name), a .env file (--secrets-from), or --secret NAME=VALUE.

--secret NAME=VALUE for a name the Run does not have adds it as a new secret
(an environment variable): the Run has it from this resume on, and every
later resume must supply it. --remove-secret NAME (repeatable) removes one:
the workload no longer has it and resumes no longer need it. A git or
registry credential, or a secret valuing an MCP server's or service's
header, cannot be removed.

With an operator key, secrets may be left out while luxd still holds them
(it has not restarted since they were supplied), and --to chooses the host.

--add-repo adds a repository, cloned into the restored workspace before the
Run starts again (repeatable):

  --add-repo name=url[@ref][,ref=REF][,credential=SECRET][,path=/abs][,push=false]

An @ after the URL's last / names the ref (https://host/o/r.git@main); the
URL is http or https. ref=REF says it outright. A credential's value
is found like the other secrets'. If the clone fails the Run goes on
without it. The request id (--request-id, or generated) is printed on
stderr as "request <id>", and marks the repository's git.clone event.

--sync repo=ref moves a repository's checkout to ref (a branch, tag or sha)
before init, fetched through the host's mirror (repeatable). Tracked files
become the ref's; untracked and ignored ones are kept. Each is a git.sync
event; one that fails leaves its checkout as it was.

--cpus, --memory and --disk change what the Run gets from now on. cpus and
memory apply, larger or smaller. A smaller disk applies only if the Run's
saved state fits it with headroom; otherwise the Run keeps its disk, still
resumes, and lux says why on stderr ("disk kept: ...").
--disk-grace sets how long it may stay over its disk before it is stopped
from now on (0s to 1h; 0s stops it on the first sample over).

--size names a size of the Run's pool (with --pool, the new pool's) in
place of --cpus, --memory and --disk. In a shaped pool those are rounded up
to a size, as at submit, and moving into one rounds the Run's current
resources up to one of its sizes; "size: <name>" on stderr says which. A
size whose disk cannot hold the Run's saved state (its measured peak plus
headroom) is raised to the smallest that can, saying so ("size: <name>
(raised from <asked> ...)"); with no such size, or no final measurement of
the saved state, it is refused (size_below_saved_state).

--pool moves the Run to another pool (its name, the tenant's pool before the
platform's, or its id) from this resume on; its saved state follows, as on
any host change. lux refuses a pool the image's platform does not run on
(platform_mismatch) or that can never take the Run (pool_unfit: nested
containers, required labels, a size beyond its hosts), changing nothing.
"platform unchecked" on stderr: lux could not tell the platform.

--timeout sets the Run's timeout from this resume on: the total running
time over all its placements, the time already run included, so it must
be at least a minute more than that (0s: no timeout). A Run that failed on
its timeout has used its time up and needs it to run again.

--dry-run runs every check the resume would and changes nothing: "valid", or
the error the resume would meet. Secret values may be left out. A running
Run is checked as if it were stopped ("state unchecked" on stderr).`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := ctxOf(cmd)
			for _, kv := range secretArgs {
				if k, _, _ := strings.Cut(kv, "="); slices.Contains(removeSecrets, k) {
					return fmt.Errorf("secret %q is both supplied and removed", k)
				}
			}
			var repos []spec.Repository
			for _, v := range addRepos {
				r, err := parseAddRepo(v)
				if err != nil {
					return err
				}
				repos = append(repos, r)
			}
			run, err := a.getRun(ctx, args[0])
			if err != nil {
				return err
			}
			var secrets []spec.Secret
			for _, ref := range run.Secrets {
				secrets = append(secrets, spec.Secret{Name: ref.Name})
			}
			// Added repositories' credentials are looked for like the rest.
			for _, r := range repos {
				if c := r.Credential; c != "" && !slices.ContainsFunc(secrets, func(s spec.Secret) bool { return s.Name == c }) {
					secrets = append(secrets, spec.Secret{Name: c})
				}
			}
			for _, kv := range secretArgs {
				k, v, _ := strings.Cut(kv, "=")
				i := slices.IndexFunc(secrets, func(s spec.Secret) bool { return s.Name == k })
				if i < 0 {
					// A name the Run lacks: the resume declares it (env).
					secrets = append(secrets, spec.Secret{Name: k})
					i = len(secrets) - 1
				}
				secrets[i].Value = v
			}
			// A removed secret is not looked for, nor sent.
			secrets = slices.DeleteFunc(secrets, func(s spec.Secret) bool { return slices.Contains(removeSecrets, s.Name) })
			if err := fillSecrets(secrets, secretsFrom); err != nil {
				return err
			}
			// Only what was supplied: with none, an operator's resume uses
			// the values luxd still holds.
			secrets = slices.DeleteFunc(secrets, func(s spec.Secret) bool { return s.Value == "" })
			req := map[string]any{"secrets": secrets}
			if len(removeSecrets) > 0 {
				req["removeSecrets"] = removeSecrets
			}
			if input != "" {
				req["input"] = map[string]string{"text": input}
			}
			if fromSnapshot != "" {
				req["fromSnapshot"] = fromSnapshot
			}
			if to != "" {
				req["to"] = to
			}
			res := map[string]any{}
			if disk != "" {
				res["disk"] = disk
			}
			if cmd.Flags().Changed("disk-grace") {
				res["diskGrace"] = diskGrace
			}
			if memory != "" {
				res["memory"] = memory
			}
			if cmd.Flags().Changed("cpus") {
				res["cpus"] = cpus
			}
			if size != "" {
				res["size"] = size
			}
			if len(res) > 0 {
				req["resources"] = res
			}
			if timeout != "" {
				req["timeout"] = timeout
			}
			if reqID != "" {
				req["requestId"] = reqID
			}
			if len(repos) > 0 {
				req["git"] = map[string]any{"repositories": repos}
			}
			if len(syncs) > 0 {
				refs, err := parseSyncs(syncs, syncMode)
				if err != nil {
					return err
				}
				req["sync"] = refs
			} else if syncMode != "" {
				return fmt.Errorf("--sync-mode needs --sync")
			}
			if pool != "" {
				id, err := a.poolIDOf(ctx, pool, run.Tenant)
				if err != nil {
					return err
				}
				req["placement"] = map[string]string{"poolId": id}
			}
			if dryRun {
				req["validateOnly"] = true
			}
			var out server.ResumeAnswer
			hdr, err := a.c.DoHeader(ctx, "POST", "/v1/runs/"+args[0]+"/resume", req, &out)
			if err != nil {
				return err
			}
			if id := hdr.Get("Lux-Request-Id"); id != "" && !dryRun {
				fmt.Fprintln(a.stderr, "request", id)
			}
			if out.Resize != nil && out.Resize.Disk != nil {
				fmt.Fprintln(a.stderr, "disk kept:", out.Resize.Disk.Reason)
			}
			if rz := out.Resize; rz != nil && rz.Size != "" {
				if rz.RaisedFor != "" {
					fmt.Fprintf(a.stderr, "size: %s (raised from %s for its %s, which needs %s of disk)\n",
						rz.Size, rz.RaisedFrom, rz.RaisedFor, spec.BytesText(rz.NeededBytes))
				} else {
					fmt.Fprintln(a.stderr, "size:", rz.Size)
				}
			}
			if pl := out.Placement; pl != nil && pl.PlatformUnchecked {
				fmt.Fprintf(a.stderr, "platform unchecked: lux does not know whether pool %s runs this Run's image\n", pl.Pool)
			}
			if dryRun {
				if a.output == "json" {
					return a.json(out)
				}
				if out.StateUnchecked != "" {
					fmt.Fprintf(a.stderr, "state unchecked: the Run is %s; checked as if it were stopped\n", out.StateUnchecked)
				}
				fmt.Fprintln(a.stdout, "valid")
				return nil
			}
			if follow {
				if _, err := a.followLogs(ctx, args[0], "", logOpts{stderr: true}); err != nil {
					return err
				}
				return a.waitExit(ctx, args[0])
			}
			if wait {
				r, err := a.waitState(ctx, args[0], "running", "succeeded", "failed", "terminated", "stopped", "lost")
				if err != nil {
					return err
				}
				// GET has no resize nor placement: they are the resume's answer alone.
				out.Run = r
			}
			if a.output == "json" {
				return a.json(out)
			}
			fmt.Fprintf(a.stdout, "%s %s\n", out.ID, out.State)
			return nil
		},
	}
	cmd.Flags().StringVar(&input, "input", "", "message to deliver once it is running")
	cmd.Flags().StringVar(&secretsFrom, "secrets-from", "", ".env file supplying secret values")
	cmd.Flags().StringArrayVar(&secretArgs, "secret", nil, "NAME=VALUE (repeatable); a name the Run lacks adds it as an env secret")
	cmd.Flags().StringArrayVar(&removeSecrets, "remove-secret", nil, "NAME: remove one of the Run's secrets from now on (repeatable)")
	cmd.Flags().StringVar(&fromSnapshot, "from-snapshot", "", "resume from an older snapshot, while it is available (lux snapshots)")
	cmd.Flags().StringVar(&to, "to", "", "operators: resume on this host (id or name)")
	cmd.Flags().StringVar(&disk, "disk", "", "a new disk limit from now on (e.g. 40Gi); a smaller one only if its saved state fits with headroom")
	cmd.Flags().StringVar(&diskGrace, "disk-grace", "", "how long it may stay over its disk before it is stopped, from now on (e.g. 5m; 0s: at once)")
	cmd.Flags().StringVar(&memory, "memory", "", "new memory from now on, larger or smaller (e.g. 4Gi)")
	cmd.Flags().Float64Var(&cpus, "cpus", 0, "new CPUs from now on, larger or smaller (e.g. 0.5)")
	cmd.Flags().StringVar(&size, "size", "", "a size of the Run's pool (with --pool, the new pool's), e.g. m-2-arm64; not with --cpus, --memory or --disk")
	cmd.Flags().BoolVar(&follow, "follow", false, "stream output until it ends")
	cmd.Flags().BoolVar(&wait, "wait", false, "wait until it is running (or has ended)")
	cmd.Flags().StringArrayVar(&addRepos, "add-repo", nil, "add a repository: name=url[@ref][,ref=REF][,credential=SECRET][,path=/abs][,push=false] (repeatable)")
	cmd.Flags().StringVar(&reqID, "request-id", "", "names this resume (in its events and added repositories); generated if absent")
	cmd.Flags().StringArrayVar(&syncs, "sync", nil, "repo=ref: move the repository's checkout to ref before init (repeatable)")
	cmd.Flags().StringVar(&syncMode, "sync-mode", "", "with --sync: "+syncModeHelp)
	cmd.Flags().StringVar(&pool, "pool", "", "move the Run to this pool (name or id) from this resume on")
	cmd.Flags().StringVar(&timeout, "timeout", "", "the Run's timeout from now on, a total over all placements including time already run (e.g. 4h; 0s: none)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "check the resume and change nothing; a running Run is checked as if it were stopped")
	return cmd
}

// parseSyncs reads repo=ref arguments, each synced in mode ("": the
// server's default, move).
func parseSyncs(args []string, mode string) ([]proto.SyncRef, error) {
	var out []proto.SyncRef
	for _, a := range args {
		repo, ref, ok := strings.Cut(a, "=")
		if !ok || repo == "" || ref == "" {
			return nil, fmt.Errorf("%q: want repo=ref", a)
		}
		out = append(out, proto.SyncRef{Repo: repo, Ref: ref, Mode: mode})
	}
	return out, nil
}

// syncModeHelp is --mode's and --sync-mode's help.
const syncModeHelp = "how each checkout may move: move (default: becomes the ref's, local changes reset and saved as refs/lux/pre-sync), " +
	"fast-forward (only if nothing is lost; else kept as it is), fetch (never; the ref's commit is refs/remotes/lux/<branch>)"

func (a *app) syncCmd() *cobra.Command {
	var reqID, mode string
	var credentials []string
	var wait bool
	cmd := &cobra.Command{
		Use:   "sync <run> repo=ref...",
		Short: "Move a running Run's checkouts to new commits",
		Long: `Move a running Run's repositories' checkouts to refs (branches, tags or
shas), fetched through its host's mirror, as lux resume --sync does before
init. --mode fast-forward moves a checkout only when nothing in it can be
lost, and --mode fetch never moves one: both leave a branch's commit as
refs/remotes/lux/<branch> in the checkout. Servers with afterSync run it
and restart once a checkout moved; the others keep running. --credential
repo=VALUE fetches that repository with VALUE instead of its credential
secret, and the runner keeps it for later fetches and pushes. With --wait,
print each repository's git.sync outcome.`,
		Args: cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := ctxOf(cmd)
			refs, err := parseSyncs(args[1:], mode)
			if err != nil {
				return err
			}
			var out struct {
				RequestID string `json:"requestId"`
			}
			body := map[string]any{"sync": refs, "requestId": reqID}
			creds, err := parseCredentials(credentials)
			if err != nil {
				return err
			}
			if creds != nil {
				body["credentials"] = creds
			}
			if err := a.c.Do(ctx, "POST", "/v1/runs/"+args[0]+"/sync", body, &out); err != nil {
				return err
			}
			if !wait {
				if a.output == "json" {
					return a.json(out)
				}
				fmt.Fprintln(a.stdout, "request", out.RequestID)
				return nil
			}
			deadline := time.Now().Add(5 * time.Minute)
			for time.Now().Before(deadline) {
				var evs struct {
					Events []server.Event `json:"events"`
				}
				if err := a.c.Do(ctx, "GET", "/v1/runs/"+args[0]+"/events", nil, &evs); err != nil {
					return err
				}
				var results []map[string]any
				done := false
				for _, e := range evs.Events {
					if e.Data["requestId"] != out.RequestID {
						continue
					}
					switch e.Type {
					case proto.EvGitSync:
						results = append(results, e.Data)
					case proto.EvSyncDone:
						done = true
					}
				}
				if done {
					if a.output == "json" {
						return a.json(results)
					}
					failed := false
					for _, r := range results {
						line := fmt.Sprintf("%s %s %s → %s", r["repo"], r["status"], shortSHA(r["from"]), shortSHA(r["to"]))
						if ahead, ok := r["ahead"].(float64); ok {
							behind, _ := r["behind"].(float64)
							line += fmt.Sprintf(" (%d ahead, %d behind)", int(ahead), int(behind))
						}
						if op, _ := r["operation"].(string); op != "" {
							line += fmt.Sprintf(" [%s in progress]", op)
						}
						fmt.Fprintln(a.stdout, line)
						failed = failed || r["status"] == "failed"
					}
					if failed {
						return exitCode(1)
					}
					return nil
				}
				time.Sleep(time.Second)
			}
			return fmt.Errorf("no outcome for sync %s after 5 minutes", out.RequestID)
		},
	}
	cmd.Flags().StringVar(&reqID, "request-id", "", "names this sync (in its git.sync events); generated if absent")
	cmd.Flags().BoolVar(&wait, "wait", false, "wait for the outcome; exit 1 if a repository failed")
	cmd.Flags().StringVar(&mode, "mode", "", syncModeHelp)
	cmd.Flags().StringArrayVar(&credentials, "credential", nil, credentialHelp)
	return cmd
}

func shortSHA(v any) string {
	s, _ := v.(string)
	if len(s) > 12 {
		return s[:12]
	}
	return orDash(s)
}

func (a *app) waitCmd() *cobra.Command {
	var states []string
	var timeout time.Duration
	cmd := &cobra.Command{
		Use:   "wait <run>",
		Short: "Wait for a Run to reach a state (default: until it ends); exit with its code",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := ctxOf(cmd)
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			if len(states) == 0 {
				return a.waitExit(ctx, args[0])
			}
			run, err := a.waitState(ctx, args[0], states...)
			if err != nil {
				return err
			}
			if a.output == "json" {
				return a.json(run)
			}
			fmt.Fprintf(a.stdout, "%s %s\n", run.ID, run.State)
			return nil
		},
	}
	cmd.Flags().StringSliceVar(&states, "state", nil, "states to wait for (comma-separated)")
	cmd.Flags().DurationVar(&timeout, "timeout", 0, "give up after this long")
	return cmd
}

func (a *app) waitState(ctx context.Context, id string, states ...string) (*Run, error) {
	return a.waitFor(ctx, id, func(run *Run) (bool, error) { return slices.Contains(states, run.State), nil })
}

// waitFor polls a Run until done says so (or fails), or ctx ends.
func (a *app) waitFor(ctx context.Context, id string, done func(*Run) (bool, error)) (*Run, error) {
	for {
		run, err := a.getRun(ctx, id)
		if err != nil {
			return nil, err
		}
		if ok, err := done(run); ok || err != nil {
			return run, err
		}
		select {
		case <-ctx.Done():
			return run, fmt.Errorf("timed out waiting: run is %s", run.State)
		case <-time.After(300 * time.Millisecond):
		}
	}
}

// waitExit waits for a Run to stop or end and returns its exit code as the
// command's.
func (a *app) waitExit(ctx context.Context, id string) error {
	run, err := a.waitState(ctx, id, "succeeded", "failed", "terminated", "stopped", "lost")
	if err != nil {
		return err
	}
	if a.output == "json" {
		_ = a.json(run)
	} else if run.State != "succeeded" {
		msg := run.State
		if run.StateReason != "" {
			msg += ": " + run.StateReason
		}
		fmt.Fprintln(a.stderr, "lux:", id, msg)
	}
	switch {
	case run.State == "succeeded":
		return nil
	case run.ExitCode != nil && *run.ExitCode != 0:
		return exitCode(*run.ExitCode)
	}
	return exitCode(1)
}
