package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"hector/internal/analysis"
	"hector/internal/bench"
	"hector/internal/cli"
	"hector/internal/cluster"
	"hector/internal/config"
	"hector/internal/report"
	"hector/internal/result"
	"hector/internal/s3"
)

// profileCluster runs the grid from several machines at once. The master
// does no I/O of its own: it coordinates, merges, and writes the report, so
// the numbers describe the nodes rather than whichever laptop started them.
func profileCluster(cfg *config.Config, creds cli.Credentials) int {
	nodes, err := clusterNodes(cfg)
	if err != nil {
		return fail(2, "%v", err)
	}

	// The master's own client probes the endpoint before any node is
	// launched, and sweeps up at the end. A cluster that cannot reach the
	// bucket should fail here rather than on eight machines at once.
	client, err := newClient(cfg, creds)
	if err != nil {
		return fail(2, "%v", err)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var ev bench.Events = &report.Text{W: os.Stdout, Cfg: cfg}
	if cfg.Quiet {
		ev = &report.Progress{W: os.Stderr, Cfg: cfg}
	}

	r := &result.Result{
		Schema: result.Schema, Tool: tool(), RunID: bench.NewRunID(), Label: cfg.Label,
		Started: time.Now(), Config: cfg, Pattern: cfg.Pattern.Describe(),
		Ops: cfg.Ops, Host: bench.HostFacts(),
	}
	warn := func(msg string) {
		r.Warnings = append(r.Warnings, msg)
		ev.Warn(msg)
	}

	info, err := client.Probe(ctx)
	r.Endpoint = info
	if err != nil {
		return fail(1, "%v", err)
	}
	for _, w := range cfg.Warnings {
		warn(w)
	}
	warn(fmt.Sprintf("cluster control connections are not encrypted and are authenticated only by a token sent in the clear; run this on a network you trust (%d nodes: %v)",
		len(nodes), cluster.Names(nodes)))

	m := &cluster.Master{
		Nodes: nodes, Cfg: cfg, Version: version,
		Launcher: cfg.Launcher, Bind: cfg.ClusterBind, Port: cfg.ClusterPort,
		Timeout: cfg.ClusterTimeout, NoLaunch: cfg.ClusterNoLaunch,
		Log: func(s string) { fmt.Fprintf(os.Stderr, "cluster: %s\n", s) },
	}
	if err := m.Listen(); err != nil {
		return fail(1, "%v", err)
	}
	defer m.Close()
	go func() { <-ctx.Done(); m.Close() }()

	if err := m.Start(); err != nil {
		if errors.Is(err, bench.ErrInterrupted) {
			return fail(1, "interrupted before the profile started")
		}
		return fail(1, "%v", err)
	}
	r.Nodes = m.NodeInfo()
	ev.Begin(r)

	start := time.Now()
	var runErr error
	seq := 0
	for _, pt := range cfg.Points() {
		seq++
		if ctx.Err() != nil {
			runErr = bench.ErrInterrupted
			break
		}
		cell, err := m.RunCell(seq, pt)
		if err != nil {
			runErr = err
			break
		}
		r.Cells = append(r.Cells, *cell)
		ev.Cell(&r.Cells[len(r.Cells)-1])
		if cfg.Rest > 0 {
			select {
			case <-time.After(cfg.Rest):
			case <-ctx.Done():
			}
		}
	}
	r.Finished = time.Now()
	r.Totals.WallNs = time.Since(start).Nanoseconds()
	r.Nodes = m.NodeInfo() // node facts arrive during the run
	bench.Total(r)

	if errors.Is(runErr, bench.ErrInterrupted) || ctx.Err() != nil {
		r.Interrupted = true
		if errors.Is(runErr, bench.ErrInterrupted) {
			runErr = nil
		}
	}
	// Agents tidy their own keyspace, but a node that died did not. One
	// sweep from here catches what is left, because leaving objects in
	// someone's bucket is the failure a profiler must not have.
	if !cfg.Keep {
		m.Close() // agents finish their own cleanup first
		sweep(context.WithoutCancel(ctx), client, warn)
	}
	r.Findings = analysis.Analyze(r)
	ev.End(r)

	code := 0
	if runErr != nil {
		code = fail(1, "%v", runErr)
	}
	if len(r.Cells) > 0 {
		if err := writeOutputs(cfg, r); err != nil {
			code = fail(1, "%v", err)
		}
	}
	return code
}

// clusterNodes reads the node list, from a file or from repeated flags.
func clusterNodes(cfg *config.Config) ([]cluster.Node, error) {
	switch {
	case cfg.ClusterFile != "" && len(cfg.ClusterHosts) > 0:
		return nil, fmt.Errorf("use either --cluster FILE or --cluster-host, not both")
	case cfg.ClusterFile != "":
		return cluster.ParseNodeFile(cfg.ClusterFile)
	case len(cfg.ClusterHosts) > 0:
		return cluster.ParseNodeList(cfg.ClusterHosts)
	}
	return nil, fmt.Errorf("cluster mode needs nodes: --cluster FILE or --cluster-host HOST (repeatable)")
}

// sweep deletes anything left under the run's prefix.
func sweep(ctx context.Context, client s3.Client, warn func(string)) {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	keys, err := client.ListAll(cctx, "")
	if err != nil || len(keys) == 0 {
		return
	}
	left := 0
	for _, k := range keys {
		if r := client.Delete(cctx, k); r.Err != nil {
			left++
		}
	}
	if left > 0 {
		warn(fmt.Sprintf("%d objects from this run could not be deleted", left))
	}
}

// cmdAgent is the node side: it takes no profile settings of its own, only
// where to find the master. Everything else arrives over the connection,
// which is how every node is guaranteed to run the same grid.
func cmdAgent(args []string) int {
	var master, token string
	idx := -1
	for i := 0; i < len(args); i++ {
		a := args[i]
		next := func() string {
			if i+1 < len(args) {
				i++
				return args[i]
			}
			return ""
		}
		switch a {
		case "-h", "--help":
			fmt.Print(cli.AgentUsage)
			return 0
		case "--master":
			master = next()
		case "--token":
			token = next()
		case "--node":
			v := next()
			if _, err := fmt.Sscanf(v, "%d", &idx); err != nil {
				return fail(2, "agent: --node wants a number, got %q", v)
			}
		default:
			return fail(2, "agent: unknown flag %q (it takes --master, --token and --node)", a)
		}
	}
	if master == "" || token == "" || idx < 0 {
		return fail(2, "agent: --master, --token and --node are all required; a master normally starts agents for you")
	}

	creds := cli.FromEnv()
	a := &cluster.Agent{
		Master: master, Token: token, Index: idx, Version: version,
		NewClient: func(cfg *config.Config) (s3.Client, error) {
			sc := cfg.S3Config()
			sc.AccessKey, sc.SecretKey, sc.Session = creds.AccessKey, creds.SecretKey, creds.Session
			sc.UserAgent = "hector/" + version
			if cfg.Client == "sdk" {
				return newSDKClient(sc)
			}
			return s3.NewRaw(sc)
		},
		Log: func(s string) { fmt.Fprintf(os.Stderr, "hector agent: %s\n", s) },
	}
	if err := a.Run(); err != nil {
		return fail(1, "agent: %v", err)
	}
	return 0
}
