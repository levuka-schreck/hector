package cluster_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"hector/internal/cluster"
	"hector/internal/config"
	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/s3test"
)

// These run a real cluster: a master on a real port, agents on real TCP
// connections, against the in-process S3 endpoint. The agents are in this
// process rather than started over ssh, which is the only part a test
// cannot reach -- everything else, including the wire protocol and the
// merge, is exercised as it would be in earnest.

func testConfig(t *testing.T, srv *s3test.Server, tune func(*config.Config)) *config.Config {
	t.Helper()
	c := config.Defaults()
	c.Endpoint, c.Bucket, c.Region = srv.URL, srv.Bucket, srv.Region
	c.PathStyle = true
	c.Ops = []string{s3.OpPut, s3.OpGet}
	c.ObjectSizes = []int64{64 << 10}
	c.Concurrency = []int{2}
	c.Objects = 4
	c.Warmup = 0
	c.MinReliable = time.Millisecond
	if tune != nil {
		tune(c)
	}
	if err := c.Finalize(); err != nil {
		t.Fatal(err)
	}
	return c
}

// runCluster starts a master with n in-process agents and returns the
// merged cells.
func runCluster(t *testing.T, srv *s3test.Server, n int, tune func(*config.Config)) (*cluster.Master, []result.Cell, error) {
	t.Helper()
	cfg := testConfig(t, srv, tune)

	nodes := make([]cluster.Node, n)
	for i := range nodes {
		nodes[i] = cluster.Node{Host: fmt.Sprintf("node%d", i), Exec: "hector"}
	}
	m := &cluster.Master{
		Nodes: nodes, Cfg: cfg, Version: "test",
		Bind: "127.0.0.1", Port: freePort(t), NoLaunch: true,
		Timeout: 30 * time.Second,
		Log:     func(s string) { t.Logf("master: %s", s) },
	}
	if err := m.Listen(); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			a := &cluster.Agent{
				Master: m.Addr(), Token: m.Token(), Index: i, Version: "test",
				NewClient: func(c *config.Config) (s3.Client, error) {
					sc := c.S3Config()
					sc.AccessKey, sc.SecretKey = srv.AccessKey, srv.SecretKey
					return s3.NewRaw(sc)
				},
				Log: func(s string) { t.Logf("agent %d: %s", i, s) },
			}
			if err := a.Run(); err != nil {
				t.Logf("agent %d stopped: %v", i, err)
			}
		}(i)
	}
	// Close first, then wait: agents stay up until the master lets them go,
	// which is the point of the protocol and would otherwise deadlock here.
	t.Cleanup(func() { m.Close(); wg.Wait() })

	if err := m.Start(); err != nil {
		return m, nil, err
	}
	var cells []result.Cell
	seq := 0
	for _, pt := range cfg.Points() {
		seq++
		cell, err := m.RunCell(seq, pt)
		if err != nil {
			return m, cells, err
		}
		cells = append(cells, *cell)
	}
	return m, cells, nil
}

func TestTwoNodeProfile(t *testing.T) {
	srv := s3test.New("hector-cluster")
	defer srv.Close()

	m, cells, err := runCluster(t, srv, 2, nil)
	if err != nil {
		t.Fatalf("cluster run: %v", err)
	}
	if len(cells) != 2 {
		t.Fatalf("got %d cells, want one per grid point (2)", len(cells))
	}
	for _, c := range cells {
		if c.Ops == 0 {
			t.Errorf("%s did no work", c.Op)
		}
		if c.Errors != 0 {
			t.Errorf("%s had %d errors: %v", c.Op, c.Errors, c.ErrorCodes)
		}
		if len(c.Nodes) != 2 {
			t.Errorf("%s kept %d per-node rows, want 2", c.Op, len(c.Nodes))
		}
		// The merged total must be the sum of the parts, or the headline
		// number is not describing the cluster.
		var sum int64
		for _, n := range c.Nodes {
			sum += n.Ops
		}
		if sum != c.Ops {
			t.Errorf("%s: nodes did %d operations but the cell says %d", c.Op, sum, c.Ops)
		}
		if c.Latency == nil || c.Latency.Count == 0 {
			t.Errorf("%s: latencies from both nodes did not survive the merge", c.Op)
		}
		// Every worker must be attributable to the machine it ran on.
		for _, w := range c.Workers {
			if w.Node == "" {
				t.Errorf("%s: a worker has no node name", c.Op)
				break
			}
		}
	}
	if nodes := m.NodeInfo(); len(nodes) != 2 {
		t.Fatalf("master recorded %d nodes, want 2", len(nodes))
	} else {
		for _, n := range nodes {
			if n.CPUs == 0 {
				t.Errorf("%s reported no CPU count; node facts did not reach the master", n.Name)
			}
			if n.Platform == "" {
				t.Errorf("%s reported no platform", n.Name)
			}
		}
	}
}

// Each node must own its own keys. If they shared, two nodes would race to
// write and read the same objects and the profile would measure that fight
// rather than the endpoint.
func TestNodesDoNotShareKeys(t *testing.T) {
	srv := s3test.New("hector-cluster")
	defer srv.Close()

	if _, _, err := runCluster(t, srv, 3, func(c *config.Config) {
		c.Keep = true // keep the objects so their names can be inspected
	}); err != nil {
		t.Fatalf("cluster run: %v", err)
	}
	keys := srv.Keys()
	if len(keys) == 0 {
		t.Fatal("the run left no objects to inspect")
	}
	perNode := map[string]int{}
	for _, k := range keys {
		i := strings.Index(k, "n0")
		if i < 0 || i+3 > len(k) {
			t.Fatalf("key %q is not under a per-node prefix", k)
		}
		perNode[k[i:i+3]]++
	}
	if len(perNode) != 3 {
		t.Errorf("objects landed under %d node prefixes, want 3: %v", len(perNode), perNode)
	}
}

// A node that cannot use the endpoint has to say so while the master is
// still waiting, not fail silently at the first cell.
func TestAgentRejectsAnUnusableEndpoint(t *testing.T) {
	srv := s3test.New("hector-cluster")
	defer srv.Close()
	cfg := testConfig(t, srv, func(c *config.Config) { c.Bucket = "no-such-bucket" })

	m := &cluster.Master{
		Nodes: []cluster.Node{{Host: "node0", Exec: "hector"}}, Cfg: cfg, Version: "test",
		Bind: "127.0.0.1", Port: freePort(t), NoLaunch: true, Timeout: 15 * time.Second,
	}
	if err := m.Listen(); err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	done := make(chan error, 1)
	go func() {
		a := &cluster.Agent{
			Master: m.Addr(), Token: m.Token(), Index: 0, Version: "test",
			NewClient: func(c *config.Config) (s3.Client, error) {
				sc := c.S3Config()
				sc.AccessKey, sc.SecretKey = srv.AccessKey, srv.SecretKey
				return s3.NewRaw(sc)
			},
		}
		done <- a.Run()
	}()

	err := m.Start()
	if err == nil {
		t.Fatal("a cluster whose nodes cannot reach the bucket started anyway")
	}
	if !strings.Contains(err.Error(), "endpoint") && !strings.Contains(err.Error(), "bucket") {
		t.Errorf("the error does not say what was wrong: %v", err)
	}
	<-done
}

// The token is the only thing standing between a master and anyone who can
// reach its port.
func TestWrongTokenIsRejected(t *testing.T) {
	srv := s3test.New("hector-cluster")
	defer srv.Close()
	cfg := testConfig(t, srv, nil)

	m := &cluster.Master{
		Nodes: []cluster.Node{{Host: "node0", Exec: "hector"}}, Cfg: cfg, Version: "test",
		Bind: "127.0.0.1", Port: freePort(t), NoLaunch: true, Timeout: 3 * time.Second,
	}
	if err := m.Listen(); err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	go func() {
		a := &cluster.Agent{
			Master: m.Addr(), Token: "not-the-token", Index: 0, Version: "test",
			NewClient: func(c *config.Config) (s3.Client, error) { return nil, nil },
		}
		_ = a.Run()
	}()

	if err := m.Start(); err == nil {
		t.Fatal("an agent with the wrong token was let in")
	}
}

func TestNodeFileParsing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nodes")
	body := `# the profiling cluster
prof1.internal
user@prof2.internal    exec=/opt/hector/bin/hector

prof3.internal  # trailing comment
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	nodes, err := cluster.ParseNodeFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 3 {
		t.Fatalf("parsed %d nodes, want 3", len(nodes))
	}
	if nodes[1].Host != "user@prof2.internal" || nodes[1].Name() != "prof2.internal" {
		t.Errorf("user@host handled wrong: %+v", nodes[1])
	}
	if nodes[1].Exec != "/opt/hector/bin/hector" {
		t.Errorf("exec= not read: %q", nodes[1].Exec)
	}
	if nodes[0].Exec != "hector" {
		t.Errorf("default exec is %q, want hector", nodes[0].Exec)
	}
}

func TestNodeFileRejectsMistakes(t *testing.T) {
	dir := t.TempDir()
	cases := map[string]string{
		"a host listed twice":  "host1\nhost1\n",
		"a setting for a host": "workers=4\n",
		"an unknown setting":   "host1 shoes=red\n",
		"a bare word":          "host1 nonsense\n",
		"nothing at all":       "# just a comment\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(name, " ", "_"))
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := cluster.ParseNodeFile(path); err == nil {
				t.Errorf("accepted %q", body)
			}
		})
	}
}

// A master must let go promptly: the usual cluster complaint is agents left
// running after the thing that started them has gone.
func TestCloseIsPrompt(t *testing.T) {
	srv := s3test.New("hector-cluster")
	defer srv.Close()
	cfg := testConfig(t, srv, nil)

	m := &cluster.Master{
		Nodes: []cluster.Node{{Host: "node0", Exec: "hector"}}, Cfg: cfg, Version: "test",
		Bind: "127.0.0.1", Port: freePort(t), NoLaunch: true, Timeout: 20 * time.Second,
	}
	if err := m.Listen(); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		a := &cluster.Agent{
			Master: m.Addr(), Token: m.Token(), Index: 0, Version: "test",
			NewClient: func(c *config.Config) (s3.Client, error) {
				sc := c.S3Config()
				sc.AccessKey, sc.SecretKey = srv.AccessKey, srv.SecretKey
				return s3.NewRaw(sc)
			},
		}
		_ = a.Run()
	}()
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}

	t0 := time.Now()
	m.Close()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the agent was still running 10s after the master closed")
	}
	if d := time.Since(t0); d > 5*time.Second {
		t.Errorf("shutting down took %s", d)
	}
}

// freePort finds a port nothing is using, so tests do not fight each other
// or whatever else is on this machine for the default one.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

var _ = context.Background
