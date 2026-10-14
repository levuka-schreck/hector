package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"hector/internal/bench"
	"hector/internal/config"
	"hector/internal/result"
	"hector/internal/s3"
)

// Agent is the node side of a cluster profile. It dials the master, takes
// the configuration it is given, and runs its share of every cell.
type Agent struct {
	Master  string
	Token   string
	Index   int
	Version string
	// NewClient builds the S3 client once the configuration has arrived.
	// The agent finds its own credentials, exactly as the master did, so
	// no secret crosses the control connection.
	NewClient func(*config.Config) (s3.Client, error)
	Log       func(string)

	conn *conn
	cfg  *config.Config
	cl   s3.Client
	eng  *bench.Engine

	mu    sync.Mutex
	gates map[int]chan struct{} // seq -> released by the master's "go"
	walls map[int]*atomic.Bool  // seq -> set when the master says stonewall

	quit     chan struct{}
	quitOnce sync.Once
	stop     atomic.Bool
}

func (a *Agent) logf(format string, v ...any) {
	if a.Log != nil {
		a.Log(fmt.Sprintf(format, v...))
	}
}

// Run joins the cluster and serves until the master says to stop.
func (a *Agent) Run() error {
	a.gates = map[int]chan struct{}{}
	a.walls = map[int]*atomic.Bool{}
	a.quit = make(chan struct{})

	c, err := dialConn(a.Master)
	if err != nil {
		return fmt.Errorf("connecting to the master at %s: %w", a.Master, err)
	}
	a.conn = c
	defer a.close()

	host, _ := os.Hostname()
	join := &Msg{
		Kind: KindJoin, Proto: Proto, Version: a.Version, Host: host,
		Platform: runtime.GOOS + "-" + runtime.GOARCH,
		Token:    a.Token, NodeIndex: a.Index,
	}
	if err := c.Send(join); err != nil {
		return fmt.Errorf("joining: %w", err)
	}

	// The master measures the clock offset before anything else, then says
	// hello, then sends the configuration.
	for {
		msg, err := c.Recv(2 * time.Minute)
		if err != nil {
			return fmt.Errorf("waiting for the master: %w", err)
		}
		switch msg.Kind {
		case KindPing:
			if err := c.Send(&Msg{Kind: KindPong, MasterNs: msg.MasterNs, AgentNs: time.Now().UnixNano()}); err != nil {
				return err
			}
		case KindHello:
			a.logf("joined as node %d of %d", msg.NodeIndex, msg.Nodes)
		case KindSetup:
			if err := a.applySetup(msg.Setup); err != nil {
				_ = c.Send(&Msg{Kind: KindFailed, Seq: setupSeq, Error: err.Error()})
				return err
			}
			if err := c.Send(&Msg{Kind: KindReady, Seq: setupSeq, Node: a.nodeInfo()}); err != nil {
				return err
			}
			go a.readLoop()
			return a.profile()
		case KindTerminate:
			if msg.Error != "" {
				return fmt.Errorf("the master refused this agent: %s", msg.Error)
			}
			return nil
		default:
			return fmt.Errorf("unexpected %q before setup", msg.Kind)
		}
	}
}

// applySetup takes the master's configuration as it stands, so every node
// runs the same grid, and builds the client that will drive it.
func (a *Agent) applySetup(s *Setup) error {
	if s == nil {
		return fmt.Errorf("the master sent no configuration")
	}
	cfg := new(config.Config)
	if err := json.Unmarshal(s.Config, cfg); err != nil {
		return fmt.Errorf("reading the configuration: %w", err)
	}
	// This node's own slice of the keyspace and of the data pattern.
	cfg.Prefix = s.Prefix
	cfg.Seed += s.SeedBase
	// Output belongs to the master; an agent writes no files.
	cfg.JSONPath, cfg.HTMLPath, cfg.CSVPath = "", "", ""
	cfg.Quiet = true
	if err := cfg.Finalize(); err != nil {
		return fmt.Errorf("the master's configuration will not run here: %w", err)
	}
	a.cfg = cfg

	if a.NewClient == nil {
		return fmt.Errorf("this agent has no way to build a client")
	}
	cl, err := a.NewClient(cfg)
	if err != nil {
		return err
	}
	a.cl = cl
	// Fail now rather than at the first cell: a node that cannot reach the
	// endpoint, or has the wrong keys, should say so while the master is
	// still waiting for it.
	if _, err := cl.Probe(context.Background()); err != nil {
		return fmt.Errorf("this node cannot use the endpoint: %w", err)
	}
	return nil
}

// profile runs the whole grid under the master's coordination.
func (a *Agent) profile() error {
	coord := &agentCoord{a: a}
	a.eng = &bench.Engine{
		Cfg: a.cfg, Client: a.cl, Tool: result.Tool{Name: "hector", Version: a.Version},
		Coord:  coord,
		Report: a.report,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-a.quit; cancel() }()

	_, err := a.eng.Run(ctx)
	if err != nil && a.stop.Load() {
		return nil // the master said stop; that is not a failure
	}
	if err != nil {
		_ = a.conn.Send(&Msg{Kind: KindFailed, Error: err.Error()})
		return err
	}
	// Stay up until the master is finished with the cluster, so it can
	// close the connections rather than seeing them drop.
	<-a.quit
	return nil
}

// report sends one cell's raw measurements back for merging.
func (a *Agent) report(seq int, pt config.Point, cell *result.Cell, rep *bench.CellReport) {
	msg := &Msg{
		Kind: KindResult, Seq: seq, NodeIndex: a.Index, Report: rep,
		Cell: &CellKey{Op: pt.Op, ObjectSize: pt.ObjectSize, PartSize: pt.PartSize,
			Concurrency: pt.Concurrency, StorageClass: pt.StorageClass},
	}
	if err := a.conn.Send(msg); err != nil {
		a.logf("could not send results: %v", err)
	}
}

// nodeInfo is what this machine reports about itself.
func (a *Agent) nodeInfo() *result.Node {
	host, _ := os.Hostname()
	n := &result.Node{
		Host: host, Platform: runtime.GOOS + "-" + runtime.GOARCH,
		Version: a.Version, CPUs: runtime.NumCPU(),
	}
	if a.cfg != nil {
		n.Workers = a.cfg.MaxConcurrency()
	}
	return n
}

// readLoop handles everything the master says during the profile.
func (a *Agent) readLoop() {
	for {
		msg, err := a.conn.Recv(0)
		if err != nil {
			if err != io.EOF && !a.stop.Load() {
				a.logf("lost the master: %v", err)
			}
			a.stopNow()
			return
		}
		switch msg.Kind {
		case KindGo:
			close(a.gate(msg.Seq))
		case KindStonewall:
			a.wall(msg.Seq).Store(true)
		case KindPing:
			_ = a.conn.Send(&Msg{Kind: KindPong, MasterNs: msg.MasterNs, AgentNs: time.Now().UnixNano()})
		case KindTerminate:
			a.stopNow()
			return
		}
	}
}

// gate returns the channel the master's "go" closes for a cell, creating it
// if the agent reached the barrier first.
func (a *Agent) gate(seq int) chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	g, ok := a.gates[seq]
	if !ok {
		g = make(chan struct{})
		a.gates[seq] = g
	}
	return g
}

func (a *Agent) wall(seq int) *atomic.Bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	w, ok := a.walls[seq]
	if !ok {
		w = new(atomic.Bool)
		a.walls[seq] = w
	}
	return w
}

// stopNow ends the profile promptly. Without it an interrupted run waits
// for the cell in flight to finish, which for a long cell means the master
// exits and leaves agents behind.
func (a *Agent) stopNow() {
	a.stop.Store(true)
	a.quitOnce.Do(func() { close(a.quit) })
}

func (a *Agent) close() {
	a.stopNow()
	if a.cl != nil {
		a.cl.Close()
	}
	if a.conn != nil {
		_ = a.conn.Close()
	}
}

// agentCoord is the engine's view of the cluster: wait here, stop when told,
// say when you are done.
type agentCoord struct{ a *Agent }

func (c *agentCoord) Barrier(seq int) error {
	a := c.a
	g := a.gate(seq)
	if err := a.conn.Send(&Msg{Kind: KindReady, Seq: seq, NodeIndex: a.Index}); err != nil {
		return fmt.Errorf("telling the master we are ready: %w", err)
	}
	select {
	case <-g:
		return nil
	case <-a.quit:
		return bench.ErrInterrupted
	}
}

// Stonewall mirrors the master's stonewall flag into the cell's own, and
// keeps doing so until the cell is over.
func (c *agentCoord) Stonewall(seq int, stopped *atomic.Bool) func() {
	a := c.a
	w := a.wall(seq)
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(5 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if w.Load() {
					stopped.Store(true)
					return
				}
			case <-a.quit:
				stopped.Store(true)
				return
			case <-done:
				return
			}
		}
	}()
	return func() { close(done) }
}

func (c *agentCoord) LocalDone(seq int) {
	_ = c.a.conn.Send(&Msg{Kind: KindDone, Seq: seq, NodeIndex: c.a.Index})
}
