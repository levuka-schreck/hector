// Command hector profiles an S3 endpoint: what each request costs, where
// the time goes, and what that says about the endpoint and the client.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"hector/internal/analysis"
	"hector/internal/bench"
	"hector/internal/cli"
	"hector/internal/config"
	"hector/internal/report"
	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/s3test"
)

// version is stamped at build time from the VERSION file.
var version = "dev"

func main() { os.Exit(run(os.Args[1:])) }

func fail(code int, format string, a ...any) int {
	fmt.Fprintf(os.Stderr, "hector: "+format+"\n", a...)
	return code
}

func tool() result.Tool {
	return result.Tool{Name: "hector", Version: version, GoVer: runtime.Version(), Platform: report.Platform()}
}

func versionLine() string {
	return fmt.Sprintf("hector %s, %s %s", version, runtime.Version(), report.Platform())
}

func run(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "report":
			return cmdReport(args[1:])
		case "compare":
			return cmdCompare(args[1:])
		case "endpoint":
			return cmdEndpoint(args[1:])
		case "selftest":
			return cmdSelftest(args[1:])
		case "agent":
			return cmdAgent(args[1:])
		case "version":
			fmt.Println(versionLine())
			return 0
		case "help":
			fmt.Print(cli.Usage)
			return 0
		case "run":
			args = args[1:]
		}
	}
	cfg, creds, err := cli.Parse(args)
	switch {
	case errors.Is(err, cli.ErrHelp):
		fmt.Print(cli.Usage)
		return 0
	case errors.Is(err, cli.ErrVersion):
		fmt.Println(versionLine())
		return 0
	case err != nil:
		return fail(2, "%v", err)
	}
	return runProfile(cfg, creds)
}

// runProfile picks the local or the clustered path. Both write the same
// report, so everything downstream of here is shared.
func runProfile(cfg *config.Config, creds cli.Credentials) int {
	if cfg.ClusterFile != "" || len(cfg.ClusterHosts) > 0 {
		return profileCluster(cfg, creds)
	}
	return profile(cfg, creds)
}

func profile(cfg *config.Config, creds cli.Credentials) int {
	client, err := newClient(cfg, creds)
	if err != nil {
		return fail(2, "%v", err)
	}
	defer client.Close()

	// The first interrupt stops after the operation in flight and still
	// writes the report; a second kills the process.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func() { <-ctx.Done(); stop() }()

	var ev bench.Events = &report.Text{W: os.Stdout, Cfg: cfg}
	if cfg.Quiet {
		ev = &report.Progress{W: os.Stderr, Cfg: cfg}
	}
	eng := &bench.Engine{Cfg: cfg, Client: client, Ev: ev, Tool: tool(), Analyze: analysis.Analyze}
	res, runErr := eng.Run(ctx)
	code := 0
	if runErr != nil {
		code = fail(1, "%v", runErr)
	}
	if res != nil && len(res.Cells) > 0 {
		if err := writeOutputs(cfg, res); err != nil {
			code = fail(1, "%v", err)
		}
	}
	return code
}

// newClient builds the backend the profile asked for.
func newClient(cfg *config.Config, creds cli.Credentials) (s3.Client, error) {
	sc := cfg.S3Config()
	sc.AccessKey, sc.SecretKey, sc.Session = creds.AccessKey, creds.SecretKey, creds.Session
	sc.UserAgent = "hector/" + version
	if cfg.Client == "sdk" {
		return newSDKClient(sc)
	}
	return s3.NewRaw(sc)
}

func writeOutputs(cfg *config.Config, r *result.Result) error {
	var wrote []string
	if cfg.JSONPath != "" {
		if err := r.Save(cfg.JSONPath); err != nil {
			return err
		}
		wrote = append(wrote, cfg.JSONPath)
	}
	if cfg.HTMLPath != "" {
		if err := report.WriteHTML(cfg.HTMLPath, r); err != nil {
			return err
		}
		wrote = append(wrote, cfg.HTMLPath)
	}
	if cfg.CSVPath != "" {
		if err := report.WriteCSV(cfg.CSVPath, r); err != nil {
			return err
		}
		wrote = append(wrote, cfg.CSVPath)
	}
	if len(wrote) > 0 {
		fmt.Printf("\nWrote %s\n", joinAnd(wrote))
	} else if !cfg.Quiet {
		fmt.Println("\nTip: add --out NAME to save NAME.json and an interactive report NAME.html")
	}
	return nil
}

func joinAnd(v []string) string {
	switch len(v) {
	case 1:
		return v[0]
	case 2:
		return v[0] + " and " + v[1]
	}
	return fmt.Sprintf("%s and %s", joinComma(v[:len(v)-1]), v[len(v)-1])
}

func joinComma(v []string) string {
	s := ""
	for i, x := range v {
		if i > 0 {
			s += ", "
		}
		s += x
	}
	return s
}

// cmdEndpoint probes without measuring: useful for checking credentials,
// addressing style and TLS before committing to a long profile.
func cmdEndpoint(args []string) int {
	cfg, creds, err := cli.Parse(args)
	if err != nil {
		if errors.Is(err, cli.ErrHelp) {
			fmt.Print(cli.Usage)
			return 0
		}
		return fail(2, "%v", err)
	}
	client, err := newClient(cfg, creds)
	if err != nil {
		return fail(2, "%v", err)
	}
	defer client.Close()
	info, err := client.Probe(context.Background())
	report.WriteEndpoint(os.Stdout, info, client.Describe())
	if err != nil {
		return fail(1, "%v", err)
	}
	return 0
}

// cmdSelftest profiles the built-in endpoint. It checks hector itself: the
// numbers describe the loopback and this machine, which is a known quantity,
// so anything strange is hector's fault rather than the storage's.
func cmdSelftest(args []string) int {
	srv := s3test.New("hector-selftest")
	defer srv.Close()
	fmt.Printf("Profiling the built-in endpoint at %s.\n"+
		"These numbers describe this machine's loopback, not storage; the point is that hector works.\n\n", srv.URL)

	// Agents take their credentials from their own environment, never from
	// the control connection, so a selftest that launches agents locally
	// has to put this run's throwaway keys where they will find them.
	os.Setenv("AWS_ACCESS_KEY_ID", srv.AccessKey)
	os.Setenv("AWS_SECRET_ACCESS_KEY", srv.SecretKey)

	full := append([]string{
		"--endpoint", srv.URL, "--bucket", srv.Bucket, "--path-style",
		"--access-key", srv.AccessKey, "--secret-key", srv.SecretKey,
		"--op", "all", "--size", "6m", "--concurrency", "4", "--objects", "8",
		// The loopback is far faster than any real endpoint, so the usual
		// "this cell was too short to trust" bar does not apply here.
		"--min-duration", "1ms",
	}, args...)
	cfg, creds, err := cli.Parse(full)
	if err != nil {
		if errors.Is(err, cli.ErrHelp) {
			fmt.Print(cli.Usage)
			return 0
		}
		return fail(2, "%v", err)
	}
	// Cluster flags work here too, so "does my cluster set-up work?" can be
	// answered without touching real storage. The agents profile this
	// process's endpoint, which means the nodes must be able to reach it.
	code := runProfile(cfg, creds)
	if n := srv.PendingUploads(); n != 0 {
		return fail(1, "selftest left %d multipart uploads pending", n)
	}
	if n := srv.ObjectCount(); n != 0 && !cfg.Keep {
		return fail(1, "selftest left %d objects behind", n)
	}
	return code
}
