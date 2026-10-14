package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hector/internal/bench"
	"hector/internal/config"
	"hector/internal/hist"
	"hector/internal/result"
	"hector/internal/units"
)

// Master coordinates a cluster profile: it accepts the agents, hands them
// the configuration, releases each cell together and merges what comes back.
type Master struct {
	Nodes    []Node
	Cfg      *config.Config
	Version  string
	Launcher string // remote shell; empty means $RSH, then ssh
	Bind     string // address to listen on; empty means all interfaces
	Port     int
	Timeout  time.Duration // how long to wait for agents to join
	NoLaunch bool          // agents are started by hand
	Log      func(string)

	ln     net.Listener
	token  string
	nodes  []*node
	closed atomic.Bool
	mu     sync.Mutex
	prefix string
}

// node is one agent's state on the master side.
type node struct {
	idx   int
	spec  Node
	conn  *conn
	info  result.Node
	ready chan int
	done  chan int
	res   chan *Msg
	fail  chan *Msg

	launch    *exec.Cmd
	launchOut *lockedBuffer
	cancel    context.CancelFunc
	dead      chan struct{}

	skewNs, rttNs int64
	gone          atomic.Bool
}

// lockedBuffer collects a launcher's output from the goroutine running it.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (m *Master) logf(format string, a ...any) {
	if m.Log != nil {
		m.Log(fmt.Sprintf(format, a...))
	}
}

// Token is the per-run secret an agent must present.
func (m *Master) Token() string { return m.token }

// Addr is where agents should dial: the port actually listening, and the
// most defensible guess at an address that reaches it.
//
// An explicit --cluster-advertise wins. Failing that, a master bound to one
// interface is reachable at that interface and nowhere else, so that is the
// address to hand out -- advertising the default route instead would send
// agents somewhere nothing is listening.
func (m *Master) Addr() string {
	if m.ln == nil {
		return ""
	}
	_, port, _ := net.SplitHostPort(m.ln.Addr().String())
	host := m.Cfg.ClusterHost
	if host == "" && m.Bind != "" && !isWildcard(m.Bind) {
		host = m.Bind
	}
	if host == "" {
		host = advertisedHost()
	}
	return net.JoinHostPort(host, port)
}

func isWildcard(h string) bool {
	return h == "" || h == "0.0.0.0" || h == "::" || h == "[::]"
}

// NodeInfo is what the report records about each machine.
func (m *Master) NodeInfo() []result.Node {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]result.Node, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, n.info)
	}
	return out
}

// Listen opens the control port. It is separate from Start so a caller can
// learn the address before any agent is launched.
func (m *Master) Listen() error {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Errorf("generating a run token: %w", err)
	}
	m.token = hex.EncodeToString(b)

	bind := m.Bind
	if bind == "" {
		bind = "0.0.0.0"
	}
	port := m.Port
	if port == 0 {
		port = DefaultPort
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(bind, fmt.Sprint(port)))
	if err != nil {
		return fmt.Errorf("listening on %s: %w (another hector may be running, or pick a port with --cluster-port)",
			net.JoinHostPort(bind, fmt.Sprint(port)), err)
	}
	m.ln = ln
	return nil
}

// Start launches the agents and waits for every one to join and be set up.
func (m *Master) Start() error {
	if m.ln == nil {
		if err := m.Listen(); err != nil {
			return err
		}
	}
	m.prefix = m.Cfg.Prefix

	if !m.NoLaunch {
		for i := range m.Nodes {
			n := &node{idx: i, spec: m.Nodes[i], dead: make(chan struct{})}
			m.mu.Lock()
			m.nodes = append(m.nodes, n)
			m.mu.Unlock()
			if err := m.launch(n); err != nil {
				return err
			}
		}
	} else {
		m.logf("start each agent by hand, then this run continues:")
		for i, s := range m.Nodes {
			m.logf("    %s agent --master %s --token %s --node %d",
				s.Exec, m.Addr(), m.token, i)
		}
		m.mu.Lock()
		for i := range m.Nodes {
			m.nodes = append(m.nodes, &node{idx: i, spec: m.Nodes[i], dead: make(chan struct{})})
		}
		m.mu.Unlock()
	}

	if err := m.waitForJoins(); err != nil {
		return err
	}
	return m.sendSetup()
}

// launch starts one agent over the remote shell.
func (m *Master) launch(n *node) error {
	shell := m.Launcher
	if shell == "" {
		shell = os.Getenv("RSH")
	}
	if shell == "" {
		shell = "ssh"
	}
	parts := strings.Fields(shell)
	if len(parts) == 0 {
		return fmt.Errorf("empty remote shell command")
	}
	if _, err := exec.LookPath(parts[0]); err != nil {
		return fmt.Errorf("remote shell %q not found: %w (set --launcher or RSH, or start the agents yourself with --cluster-no-launch)",
			parts[0], err)
	}
	remote := fmt.Sprintf("%s agent --master %s --token %s --node %d",
		shellQuote(n.spec.Exec), shellQuote(m.Addr()), shellQuote(m.token), n.idx)

	args := append([]string{}, parts[1:]...)
	// -n stops ssh consuming the master's stdin, which would swallow a
	// Ctrl-C and leave agents running on every node.
	if base := parts[0]; base == "ssh" || strings.HasSuffix(base, "/ssh") {
		args = append(args, "-n", "-o", "BatchMode=yes")
	}
	args = append(args, n.spec.Host, remote)

	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, parts[0], args...)
	out := new(lockedBuffer)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.Stdin = nil
	if err := cmd.Start(); err != nil {
		cancel()
		return fmt.Errorf("launching an agent on %s: %w", n.spec.Name(), err)
	}
	n.launch, n.launchOut, n.cancel = cmd, out, cancel
	go func() { _ = cmd.Wait(); close(n.dead) }()
	m.logf("launched an agent on %s", n.spec.Name())
	return nil
}

// shellQuote makes a value safe inside the remote command line.
func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	for _, r := range s {
		ok := r == '/' || r == '.' || r == '-' || r == '_' || r == ':' || r == '@' ||
			(r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
		if !ok {
			return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
		}
	}
	return s
}

// waitForJoins accepts one connection per node and matches it to the node
// its index names.
func (m *Master) waitForJoins() error {
	timeout := m.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	deadline := time.Now().Add(timeout)
	joined := 0
	for joined < len(m.Nodes) {
		left := time.Until(deadline)
		if left <= 0 {
			return m.joinTimeout()
		}
		if l, ok := m.ln.(*net.TCPListener); ok {
			_ = l.SetDeadline(time.Now().Add(left))
		}
		c, err := m.ln.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				return m.joinTimeout()
			}
			if m.closed.Load() {
				return bench.ErrInterrupted
			}
			return fmt.Errorf("accepting an agent: %w", err)
		}
		k := newConn(c)
		msg, err := k.Recv(30 * time.Second)
		if err != nil {
			m.logf("a connection from %s said nothing: %v", k.RemoteAddr(), err)
			k.Close()
			continue
		}
		n, err := m.acceptJoin(k, msg)
		if err != nil {
			m.logf("rejected %s: %v", k.RemoteAddr(), err)
			_ = k.Send(&Msg{Kind: KindTerminate, Error: err.Error()})
			k.Close()
			continue
		}
		joined++
		m.logf("%s joined (%s, %s)", n.info.Name, n.info.Platform, skewNote(n.skewNs, n.rttNs))
	}
	return nil
}

// joinTimeout explains which nodes never arrived, and why, using whatever
// the launcher printed. A cluster that will not start is the most common
// failure there is, and "timeout" on its own helps nobody.
func (m *Master) joinTimeout() error {
	var missing []string
	m.mu.Lock()
	for _, n := range m.nodes {
		if n.conn != nil {
			continue
		}
		why := ""
		select {
		case <-n.dead:
			out := strings.TrimSpace(n.launchOut.String())
			if out == "" {
				why = " (the remote command exited without output)"
			} else {
				why = " (" + firstLines(out, 3) + ")"
			}
		default:
			if n.launch != nil {
				why = " (the remote command is still running but the agent never connected)"
			}
		}
		missing = append(missing, n.spec.Name()+why)
	}
	m.mu.Unlock()
	if len(missing) == 0 {
		return fmt.Errorf("timed out waiting for agents")
	}
	hint := fmt.Sprintf("agents dial back to %s, so that address must be reachable from every node; --cluster-advertise sets it when this machine's own name is not routable from them", m.Addr())
	return fmt.Errorf("these nodes never joined:\n  %s\n%s", strings.Join(missing, "\n  "), hint)
}

func firstLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = append(lines[:n], "...")
	}
	return strings.Join(lines, "; ")
}

// acceptJoin checks a joining agent and takes it on.
func (m *Master) acceptJoin(c *conn, msg *Msg) (*node, error) {
	if msg.Kind != KindJoin {
		return nil, fmt.Errorf("expected a join, got %q", msg.Kind)
	}
	if msg.Proto != Proto {
		return nil, fmt.Errorf("protocol version %d, but this master speaks %d; the nodes are running a different hector", msg.Proto, Proto)
	}
	if msg.Token != m.token {
		return nil, fmt.Errorf("wrong run token")
	}
	if msg.NodeIndex < 0 || msg.NodeIndex >= len(m.Nodes) {
		return nil, fmt.Errorf("node index %d is outside this cluster", msg.NodeIndex)
	}
	m.mu.Lock()
	n := m.nodes[msg.NodeIndex]
	if n.conn != nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("node %d (%s) has already joined", msg.NodeIndex, n.spec.Name())
	}
	n.conn = c
	n.ready = make(chan int, 64)
	n.done = make(chan int, 64)
	n.res = make(chan *Msg, 64)
	n.fail = make(chan *Msg, 8)
	m.mu.Unlock()

	skew, rtt, err := m.measureClock(c)
	if err != nil {
		return nil, fmt.Errorf("measuring the clock offset: %w", err)
	}
	n.skewNs, n.rttNs = skew, rtt
	n.info = result.Node{
		Name: n.spec.Name(), Host: msg.Host, Platform: msg.Platform,
		Version: msg.Version, ClockSkewNs: skew, RTTNs: rtt,
	}
	if err := c.Send(&Msg{Kind: KindHello, NodeIndex: msg.NodeIndex, Nodes: len(m.Nodes)}); err != nil {
		return nil, err
	}
	go m.readLoop(n)
	return n, nil
}

// measureClock estimates the offset between this machine's clock and the
// agent's, keeping the estimate from the fastest round trip because that is
// the one least distorted by queueing.
func (m *Master) measureClock(c *conn) (skewNs, rttNs int64, err error) {
	const probes = 7
	best := int64(-1)
	for i := 0; i < probes; i++ {
		t0 := time.Now()
		if err = c.Send(&Msg{Kind: KindPing, MasterNs: t0.UnixNano()}); err != nil {
			return 0, 0, err
		}
		msg, err := c.Recv(15 * time.Second)
		if err != nil {
			return 0, 0, err
		}
		t3 := time.Now()
		if msg.Kind != KindPong {
			return 0, 0, fmt.Errorf("expected a pong, got %q", msg.Kind)
		}
		rtt := t3.Sub(t0).Nanoseconds()
		if best < 0 || rtt < best {
			best = rtt
			mid := t0.UnixNano() + rtt/2
			skewNs = msg.AgentNs - mid
		}
	}
	return skewNs, best, nil
}

// readLoop fans one node's messages out to the per-cell channels.
func (m *Master) readLoop(n *node) {
	for {
		msg, err := n.conn.Recv(0)
		if err != nil {
			if !m.closed.Load() && !n.gone.Load() {
				n.gone.Store(true)
				select {
				case n.fail <- &Msg{Kind: KindFailed, Error: fmt.Sprintf("%s: connection lost: %v", n.spec.Name(), err)}:
				default:
				}
			}
			return
		}
		switch msg.Kind {
		case KindReady:
			if msg.Node != nil {
				m.absorbNode(n, msg.Node)
			}
			select {
			case n.ready <- msg.Seq:
			default:
			}
		case KindDone:
			select {
			case n.done <- msg.Seq:
			default:
			}
		case KindResult:
			select {
			case n.res <- msg:
			default:
			}
		case KindFailed:
			select {
			case n.fail <- msg:
			default:
			}
		}
	}
}

// absorbNode merges the facts an agent reports about itself. They arrive
// after the run has started, because a node cannot describe its own CPU
// count until it is running.
func (m *Master) absorbNode(n *node, in *result.Node) {
	m.mu.Lock()
	defer m.mu.Unlock()
	keep := n.info
	n.info = *in
	n.info.Name = keep.Name
	n.info.ClockSkewNs, n.info.RTTNs = keep.ClockSkewNs, keep.RTTNs
	if n.info.Version == "" {
		n.info.Version = keep.Version
	}
}

// sendSetup hands every agent the configuration and waits for it to be
// applied, so a node that cannot start is found now rather than at the
// first cell.
func (m *Master) sendSetup() error {
	raw, err := json.Marshal(m.Cfg)
	if err != nil {
		return fmt.Errorf("encoding the configuration: %w", err)
	}
	m.mu.Lock()
	nodes := append([]*node{}, m.nodes...)
	m.mu.Unlock()

	for _, n := range nodes {
		s := &Setup{
			Config: raw,
			// Each node owns a slice of the keyspace, so nodes cannot
			// overwrite or read each other's objects.
			Prefix:   fmt.Sprintf("%sn%02d/", m.prefix, n.idx),
			Node:     n.idx,
			SeedBase: uint64(n.idx) * 1 << 32,
		}
		if err := n.conn.Send(&Msg{Kind: KindSetup, Seq: setupSeq, Setup: s, Nodes: len(nodes)}); err != nil {
			return fmt.Errorf("%s: %w", n.spec.Name(), err)
		}
	}
	return m.awaitAll(nodes, setupSeq, func(n *node) <-chan int { return n.ready },
		2*time.Minute, "set itself up")
}

// RunCell releases one grid point on every node and merges what comes back.
func (m *Master) RunCell(seq int, pt config.Point) (*result.Cell, error) {
	m.mu.Lock()
	nodes := append([]*node{}, m.nodes...)
	m.mu.Unlock()

	// Wait for everyone to reach the barrier, then release them together.
	if err := m.awaitAll(nodes, seq, func(n *node) <-chan int { return n.ready },
		m.cellTimeout(), "reach the barrier"); err != nil {
		return nil, err
	}
	for _, n := range nodes {
		if err := n.conn.Send(&Msg{Kind: KindGo, Seq: seq}); err != nil {
			return nil, fmt.Errorf("%s: %w", n.spec.Name(), err)
		}
	}

	quit := make(chan struct{})
	go m.stonewallWatch(nodes, seq, quit)
	err := m.awaitAll(nodes, seq, func(n *node) <-chan int { return n.done }, m.cellTimeout(), "finish the cell")
	close(quit)
	if err != nil {
		return nil, err
	}

	msgs, err := m.collectResults(nodes, seq)
	if err != nil {
		return nil, err
	}
	return m.merge(nodes, pt, msgs)
}

// cellTimeout is generous: a cell can legitimately run for a long time, and
// killing a slow profile is worse than waiting for it.
func (m *Master) cellTimeout() time.Duration {
	t := 30 * time.Minute
	if m.Cfg.Duration > 0 {
		if want := 4*m.Cfg.Duration + 5*time.Minute; want > t {
			t = want
		}
	}
	return t
}

// stonewallWatch tells everyone to stop measuring as soon as the first node
// finishes its share.
func (m *Master) stonewallWatch(nodes []*node, seq int, quit <-chan struct{}) {
	cases := make(chan int, len(nodes))
	var wg sync.WaitGroup
	for _, n := range nodes {
		wg.Add(1)
		go func(n *node) {
			defer wg.Done()
			select {
			case s := <-n.done:
				// Put it back: awaitAll is the one that consumes these.
				select {
				case n.done <- s:
				default:
				}
				select {
				case cases <- s:
				default:
				}
			case <-quit:
			}
		}(n)
	}
	select {
	case <-cases:
		for _, n := range nodes {
			_ = n.conn.Send(&Msg{Kind: KindStonewall, Seq: seq})
		}
	case <-quit:
	}
	wg.Wait()
}

// awaitAll waits for one message of a kind from every node, and turns a
// node dropping out into an error that names it.
func (m *Master) awaitAll(nodes []*node, seq int, pick func(*node) <-chan int, timeout time.Duration, what string) error {
	deadline := time.After(timeout)
	for _, n := range nodes {
		if n.conn == nil {
			return fmt.Errorf("%s never joined", n.spec.Name())
		}
		for {
			select {
			case got := <-pick(n):
				if got != seq {
					continue // a message from an earlier cell
				}
			case f := <-n.fail:
				if m.closed.Load() {
					return bench.ErrInterrupted
				}
				return fmt.Errorf("%s: %s", n.spec.Name(), f.Error)
			case <-deadline:
				return fmt.Errorf("timed out after %s waiting for %s to %s", units.Duration(int64(timeout)), n.spec.Name(), what)
			}
			break
		}
	}
	return nil
}

// collectResults gathers one report per node for a cell.
func (m *Master) collectResults(nodes []*node, seq int) ([]*Msg, error) {
	out := make([]*Msg, 0, len(nodes))
	deadline := time.After(2 * time.Minute)
	for _, n := range nodes {
		for {
			select {
			case msg := <-n.res:
				if msg.Seq != seq {
					continue
				}
				out = append(out, msg)
			case f := <-n.fail:
				if m.closed.Load() {
					return nil, bench.ErrInterrupted
				}
				return nil, fmt.Errorf("%s: %s", n.spec.Name(), f.Error)
			case <-deadline:
				return nil, fmt.Errorf("timed out waiting for results from %s", n.spec.Name())
			}
			break
		}
	}
	return out, nil
}

// merge combines every node's measurement of one cell into one.
//
// Rates are recomputed from the merged totals over the longest node's
// window rather than summed: per-node rates were measured over windows that
// only approximately coincide, and adding them would report a number that
// no moment in the profile actually saw.
func (m *Master) merge(nodes []*node, pt config.Point, msgs []*Msg) (*result.Cell, error) {
	cell := &result.Cell{Op: pt.Op, ObjectSize: pt.ObjectSize, Concurrency: pt.Concurrency,
		StorageClass: pt.StorageClass}
	if pt.Op == opMultipart {
		cell.PartSize = pt.PartSize
	}
	lat, ttfb := hist.New(), hist.New()
	var phases bench.PhaseTotals
	var reused, poolReqs, elapsed int64
	cell.ErrorCodes = map[string]int64{}
	byIdx := map[int]*node{}
	for _, n := range nodes {
		byIdx[n.idx] = n
	}

	for _, msg := range msgs {
		r := msg.Report
		if r == nil {
			return nil, fmt.Errorf("a node reported no measurements for %s", pt.Op)
		}
		name := ""
		if n, ok := byIdx[msg.NodeIndex]; ok {
			name = n.spec.Name()
		}
		cell.Ops += r.Ops
		cell.Bytes += r.Bytes
		cell.Requests += r.Requests
		cell.Errors += r.Errors
		cell.Throttled += r.Throttled
		cell.Retried += r.Retried
		cell.NewConns += r.NewConns
		reused += r.Reused
		poolReqs += r.PoolRequests
		if r.ElapsedNs > elapsed {
			elapsed = r.ElapsedNs
		}
		for k, v := range r.ErrorCodes {
			cell.ErrorCodes[k] += v
		}
		phases.Add(r.Phases)
		if err := mergeWire(lat, r.Latency); err != nil {
			return nil, fmt.Errorf("%s: latency histogram: %w", name, err)
		}
		if err := mergeWire(ttfb, r.TTFB); err != nil {
			return nil, fmt.Errorf("%s: first-byte histogram: %w", name, err)
		}
		// Workers keep their node's name, so the report can show which
		// machine a slow stream was on.
		for _, w := range r.Workers {
			w.Node = name
			cell.Workers = append(cell.Workers, w)
		}
		cell.Nodes = append(cell.Nodes, result.NodeCell{
			Name: name, Ops: r.Ops, Bytes: r.Bytes, ElapsedNs: r.ElapsedNs,
			Errors: r.Errors, Throttled: r.Throttled,
		})
	}
	sort.Slice(cell.Nodes, func(i, j int) bool { return cell.Nodes[i].Name < cell.Nodes[j].Name })

	if len(cell.ErrorCodes) == 0 {
		cell.ErrorCodes = nil
	}
	cell.ElapsedNs = elapsed
	if s := float64(elapsed) / 1e9; s > 0 {
		cell.BytesPerSec = float64(cell.Bytes) / s
		cell.OpsPerSec = float64(cell.Ops) / s
		// Per-node rates are over the cell's window, not each node's own.
		// Rated by its own window a node that finished early looks faster
		// than it contributed, and the parts add up to more than the whole
		// -- which is not a thing a reader should have to reason about.
		// The question these answer is "how much of the cluster's output
		// came from this machine", and for that the shared window is the
		// only denominator that makes them comparable.
		for i := range cell.Nodes {
			cell.Nodes[i].BytesPerSec = float64(cell.Nodes[i].Bytes) / s
			cell.Nodes[i].OpsPerSec = float64(cell.Nodes[i].Ops) / s
		}
	}
	if lat.Count() > 0 {
		cell.Latency = lat.Summarize(m.Cfg.Histograms)
	}
	if ttfb.Count() > 0 {
		cell.TTFB = ttfb.Summarize(m.Cfg.Histograms)
	}
	cell.Phases = bench.SummarizePhases(phases)
	if poolReqs > 0 {
		cell.ReuseRatio = float64(reused) / float64(poolReqs)
	}
	cell.Short = time.Duration(elapsed) < m.Cfg.MinReliable
	cell.Warnings = append(bench.Diagnose(m.Cfg, cell), m.clusterWarnings(cell)...)
	return cell, nil
}

const opMultipart = "multipart"

func mergeWire(h *hist.Histogram, w *hist.Wire) error {
	if w == nil {
		return nil
	}
	other, err := w.Decode()
	if err != nil {
		return err
	}
	h.Merge(other)
	return nil
}

// clusterWarnings are the things only a cluster can be wrong about.
func (m *Master) clusterWarnings(cell *result.Cell) []string {
	var w []string
	if len(cell.Nodes) < 2 {
		return w
	}
	// Uneven nodes. If one machine moved far less than another, the
	// aggregate is not telling you about the endpoint.
	lo, hi := cell.Nodes[0].BytesPerSec, cell.Nodes[0].BytesPerSec
	loName, hiName := cell.Nodes[0].Name, cell.Nodes[0].Name
	for _, n := range cell.Nodes[1:] {
		if n.BytesPerSec < lo {
			lo, loName = n.BytesPerSec, n.Name
		}
		if n.BytesPerSec > hi {
			hi, hiName = n.BytesPerSec, n.Name
		}
	}
	if lo > 0 && hi/lo > 1.5 {
		w = append(w, fmt.Sprintf("%s moved %.1fx what %s did; the nodes are not equal, so the total describes an uneven cluster rather than the endpoint's ceiling",
			hiName, hi/lo, loName))
	}
	// Clock offset large enough to matter against the cell's own length.
	if worst := m.worstSkewNs(); worst > cell.ElapsedNs/20 && worst > int64(time.Millisecond) {
		w = append(w, fmt.Sprintf("node clocks differ by up to %s, which is %.0f%% of this cell; the aggregate rate assumes the measurement windows lined up",
			units.Duration(worst), 100*float64(worst)/float64(max64(cell.ElapsedNs, 1))))
	}
	return w
}

func (m *Master) worstSkewNs() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var worst int64
	for _, n := range m.nodes {
		s := n.skewNs
		if s < 0 {
			s = -s
		}
		if s > worst {
			worst = s
		}
	}
	return worst
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func skewNote(skewNs, rttNs int64) string {
	s := skewNs
	if s < 0 {
		s = -s
	}
	if s < int64(time.Millisecond) {
		return fmt.Sprintf("clocks agree, %s away", units.Duration(rttNs/2))
	}
	return fmt.Sprintf("clock differs by %s, %s away", units.Duration(s), units.Duration(rttNs/2))
}

// Close shuts the cluster down: agents are told to stop, and the remote
// commands are killed if they do not.
func (m *Master) Close() {
	if !m.closed.CompareAndSwap(false, true) {
		return
	}
	m.mu.Lock()
	nodes := append([]*node{}, m.nodes...)
	ln := m.ln
	m.mu.Unlock()

	for _, n := range nodes {
		if n.conn != nil {
			_ = n.conn.Send(&Msg{Kind: KindTerminate})
		}
	}
	// A short grace period: an agent that heard terminate exits by itself,
	// which is tidier than killing its ssh.
	deadline := time.After(3 * time.Second)
	for _, n := range nodes {
		if n.launch == nil {
			continue
		}
		select {
		case <-n.dead:
		case <-deadline:
		}
	}
	for _, n := range nodes {
		if n.cancel != nil {
			n.cancel()
		}
		if n.conn != nil {
			_ = n.conn.Close()
		}
	}
	if ln != nil {
		_ = ln.Close()
	}
}

// advertisedHost guesses this machine's routable address, for the address
// agents are told to dial.
func advertisedHost() string {
	// A UDP "connection" to a public address picks the interface the
	// kernel would actually route from, without sending anything.
	if c, err := net.Dial("udp", "203.0.113.1:9"); err == nil {
		defer c.Close()
		if h, _, err := net.SplitHostPort(c.LocalAddr().String()); err == nil && h != "" {
			return h
		}
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "127.0.0.1"
}
