// Command tributary is the single binary for every role and operational task.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"tributary/internal/app"
	"tributary/internal/classify"
	"tributary/internal/config"
	"tributary/internal/eval"
	"tributary/internal/loadgen"
	"tributary/internal/obs"
	"tributary/internal/project"
	"tributary/internal/queue"
	"tributary/internal/synth"
	"tributary/internal/tenant"
)

const usage = `tributary — multi-tenant feedback ingestion & classification

Usage: tributary <command> [flags]

Run:
  serve        run roles (default: all) — HTTP API, apply workers, projector, classifier, janitor
  migrate      apply Postgres + ClickHouse migrations

Tenants:
  tenant create   --id ID --name NAME [--slack-secret S] [--api-key K]
  tenant taxonomy --id ID (--default | --file taxonomy.json)
  tenant attr     --id ID --name NAME --type string|number|bool
  tenant budget   --id ID --usd 50

Operations:
  reconcile   [--tenant ID]        compare Postgres (truth) with ClickHouse (view)
  rebuild     [--tenant ID]        re-project records to ClickHouse
  reclassify  --tenant ID --dry-run  estimate the cost of re-classifying a tenant
  dlq ls      [--tenant ID]        list dead letters
  dlq replay  [--tenant ID] [--ids 1,2]

Evidence:
  demo        --url URL --tenant ID --key KEY --slack-secret S   send realistic traffic through the API
  eval        --data FILE.csv [--provider baseline|claude]       accuracy / cost report on labelled data
  fairness    [--runs 5] [--seconds 60]                          noisy-neighbour experiment (FIFO vs DRR)
  bench-apply [--workers 1,2,4,8,16]                             apply throughput vs worker count

Configuration is read from TRIBUTARY_* environment variables (see README).
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cfg := config.FromEnv()
	log := obs.NewLogger(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx, cfg, args)
	case "migrate":
		var a *app.App
		if a, err = app.Open(ctx, cfg, log); err == nil {
			a.Close()
			fmt.Println("migrations applied")
		}
	case "tenant":
		err = tenantCmd(ctx, cfg, args)
	case "reconcile":
		err = reconcile(ctx, cfg, args)
	case "rebuild":
		err = rebuild(ctx, cfg, args)
	case "reclassify":
		err = reclassify(ctx, cfg, args)
	case "dlq":
		err = dlq(ctx, cfg, args)
	case "demo":
		err = loadgen.DemoCmd(ctx, args)
	case "eval":
		err = eval.Cmd(ctx, cfg, args)
	case "fairness":
		err = loadgen.FairnessCmd(ctx, cfg, args)
	case "bench-apply":
		err = loadgen.BenchApplyCmd(ctx, cfg, args)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func open(ctx context.Context, cfg config.Config) (*app.App, error) {
	return app.Open(ctx, cfg, obs.NewLogger(cfg.LogLevel))
}

func serve(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	roles := fs.String("roles", "all", "comma-separated: api,apply,project,classify,janitor or all")
	fs.Parse(args)
	r := app.AllRoles()
	if *roles != "all" {
		r = app.Roles{}
		for _, x := range strings.Split(*roles, ",") {
			switch strings.TrimSpace(x) {
			case "api":
				r.API = true
			case "apply":
				r.Apply = true
			case "project":
				r.Project = true
			case "classify":
				r.Classify = true
			case "janitor":
				r.Janitor = true
			default:
				return fmt.Errorf("unknown role %q", x)
			}
		}
	}
	a, err := open(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	return a.Run(ctx, r)
}

func tenantCmd(ctx context.Context, cfg config.Config, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("tenant: want create | taxonomy | attr | budget")
	}
	fs := flag.NewFlagSet("tenant "+args[0], flag.ExitOnError)
	id := fs.String("id", "", "tenant id")
	name := fs.String("name", "", "display name (create) or attribute name (attr)")
	slack := fs.String("slack-secret", "", "Slack signing secret")
	key := fs.String("api-key", "", "API key to use (default: generated)")
	file := fs.String("file", "", "taxonomy JSON: [{\"name\":...,\"description\":...}]")
	def := fs.Bool("default", false, "use the built-in demo taxonomy")
	typ := fs.String("type", "", "attribute type: string | number | bool")
	usd := fs.Float64("usd", 0, "monthly LLM budget in USD")
	fs.Parse(args[1:])
	if *id == "" {
		return fmt.Errorf("--id is required")
	}
	a, err := open(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	switch args[0] {
	case "create":
		if *name == "" {
			*name = *id
		}
		k, err := tenant.Create(ctx, a.Pool, tenant.CreateParams{ID: *id, Name: *name, SlackSigningSecret: *slack, APIKey: *key})
		if err != nil {
			return err
		}
		fmt.Printf("tenant %s created\nAPI key (shown once): %s\n", *id, k)
	case "taxonomy":
		cats := synth.Taxonomy
		if !*def {
			b, err := os.ReadFile(*file)
			if err != nil {
				return fmt.Errorf("--file or --default required: %w", err)
			}
			if err := json.Unmarshal(b, &cats); err != nil {
				return err
			}
		}
		v, err := tenant.SetTaxonomy(ctx, a.Pool, *id, cats)
		if err != nil {
			return err
		}
		fmt.Printf("taxonomy v%d set (%d categories); live records queued for re-classification\n", v, len(cats))
	case "attr":
		if *name == "" || *typ == "" {
			return fmt.Errorf("--name and --type are required")
		}
		return tenant.DeclareAttr(ctx, a.Pool, *id, *name, *typ)
	case "budget":
		if err := tenant.SetBudget(ctx, a.Pool, *id, *usd); err != nil {
			return err
		}
		fmt.Printf("budget for %s set to $%.2f/month\n", *id, *usd)
	default:
		return fmt.Errorf("unknown tenant subcommand %q", args[0])
	}
	return nil
}

func reconcile(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("reconcile", flag.ExitOnError)
	tn := fs.String("tenant", "", "tenant (default: all)")
	fs.Parse(args)
	a, err := open(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	if a.CH == nil {
		return fmt.Errorf("ClickHouse not configured")
	}
	rep, err := project.Reconcile(ctx, a.Pool, a.CH, *tn)
	if err != nil {
		return err
	}
	fmt.Printf("tenants=%d live_pg=%d live_ch=%d buckets=%d mismatched_buckets=%d in_flight=%d divergent=%d queue_counter_errors=%d\n",
		rep.Tenants, rep.LiveRecordsPG, rep.LiveRecordsCH, rep.BucketsChecked, rep.BucketsMismatch, rep.InFlight, len(rep.Divergent), rep.QueueCounterBad)
	for i, d := range rep.Divergent {
		if i == 20 {
			fmt.Printf("… %d more\n", len(rep.Divergent)-20)
			break
		}
		fmt.Printf("  %s/%s pg_rev=%d ch_rev=%d: %s\n", d.Tenant, d.Record, d.PGRev, d.CHRev, d.Reason)
	}
	if !rep.OK() {
		return fmt.Errorf("divergence found: run `tributary rebuild` to re-project")
	}
	fmt.Println("OK")
	return nil
}

func rebuild(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("rebuild", flag.ExitOnError)
	tn := fs.String("tenant", "", "tenant (default: all)")
	fs.Parse(args)
	a, err := open(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	n, err := project.Rebuild(ctx, a.Pool, *tn)
	if err != nil {
		return err
	}
	fmt.Printf("%d records marked for re-projection (the projector role will write them)\n", n)
	return nil
}

func reclassify(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("reclassify", flag.ExitOnError)
	tn := fs.String("tenant", "", "tenant")
	dry := fs.Bool("dry-run", true, "only estimate")
	fs.Parse(args)
	a, err := open(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	p, err := a.Provider()
	if err != nil || p == nil {
		return fmt.Errorf("no classifier provider configured: %v", err)
	}
	items, usd, err := classify.EstimateBackfill(ctx, a.Pool, p, *tn)
	if err != nil {
		return err
	}
	fmt.Printf("re-classifying %d live records of %s with %s/%s ≈ $%.4f (estimate; cache hits and batching lower it)\n",
		items, *tn, p.Name(), p.Model(), usd)
	if !*dry {
		_, err = a.Pool.Exec(ctx, `UPDATE record_sync s SET classify_state = 'pending', pending_since = now(), claimed_until = NULL
			FROM records r WHERE s.tenant_id = $1 AND r.tenant_id = s.tenant_id AND r.record_id = s.record_id AND NOT r.deleted`, *tn)
		if err == nil {
			fmt.Println("queued")
		}
	}
	return err
}

func dlq(ctx context.Context, cfg config.Config, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("dlq: want ls | replay")
	}
	fs := flag.NewFlagSet("dlq", flag.ExitOnError)
	tn := fs.String("tenant", "", "tenant")
	ids := fs.String("ids", "", "comma-separated dead letter ids (default: all)")
	fs.Parse(args[1:])
	a, err := open(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	switch args[0] {
	case "ls":
		dl, err := queue.ListDead(ctx, a.Pool, *tn, 100)
		if err != nil {
			return err
		}
		w := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tQUEUE\tTENANT\tATTEMPTS\tFAILED\tERROR")
		for _, d := range dl {
			fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%s\t%s\n", d.ID, d.Queue, d.TenantID, d.Attempts, d.FailedAt.Format(time.RFC3339), d.Error)
		}
		return w.Flush()
	case "replay":
		var list []int64
		for _, s := range strings.Split(*ids, ",") {
			if s = strings.TrimSpace(s); s != "" {
				n, err := strconv.ParseInt(s, 10, 64)
				if err != nil {
					return err
				}
				list = append(list, n)
			}
		}
		n, err := queue.ReplayDead(ctx, a.Pool, *tn, list)
		if err != nil {
			return err
		}
		fmt.Printf("%d messages replayed\n", n)
	}
	return nil
}
