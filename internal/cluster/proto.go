// Package cluster profiles an endpoint from several machines at once: one
// master coordinates, and an agent on each node drives its own share of the
// load.
//
// One client is usually not the limit anyone cares about. A single machine
// runs out of CPU signing requests, of descriptors, or of network long
// before object storage runs out of anything, and a profile that stops there
// has measured the client. Cluster mode exists so the number at the end
// describes the endpoint.
//
// Three choices shape the plumbing:
//
//   - Agents dial the master, so only the master needs an inbound port.
//     Firewalls and NAT let this through where a listener per node does not.
//   - Messages are newline-delimited JSON, so a cluster can mix operating
//     systems and architectures without agreeing on byte order or struct
//     layout.
//   - Clock offset between nodes is measured over the control connection
//     while they join, because an aggregate rate is only meaningful if the
//     measurement windows really did overlap.
//
// The control connection is not encrypted and is authenticated only by a
// per-run token sent in the clear. Run it on a network you trust.
package cluster

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"hector/internal/bench"
	"hector/internal/result"
)

// Proto is the wire protocol version. Master and agent must match exactly:
// the payload is JSON, but what the fields mean is not negotiated.
const Proto = 1

// DefaultPort is the master's control port.
const DefaultPort = 20051

// setupSeq is the sequence number an agent uses to acknowledge its setup.
// Cells are numbered from 1, so it can never collide with one.
const setupSeq = 0

// Message kinds, master to agent.
const (
	KindHello     = "hello"     // join accepted, here is who you are
	KindSetup     = "setup"     // the whole profile configuration
	KindPing      = "ping"      // clock offset probe
	KindGo        = "go"        // release the barrier for this cell
	KindStonewall = "stonewall" // someone finished: stop measuring
	KindTerminate = "terminate" // shut down
)

// Message kinds, agent to master.
const (
	KindJoin   = "join"   // I am here, this is who I am
	KindPong   = "pong"   // clock offset reply
	KindReady  = "ready"  // set up and waiting at the barrier
	KindDone   = "done"   // I have finished this cell
	KindResult = "result" // my measurements for this cell
	KindFailed = "failed" // I could not run this cell
)

// Msg is one protocol message. Only the fields a kind needs are populated,
// and unknown fields from a newer peer are ignored rather than fatal.
type Msg struct {
	Kind string `json:"kind"`
	Seq  int    `json:"seq,omitempty"` // which cell this concerns

	// join
	Proto     int    `json:"proto,omitempty"`
	Version   string `json:"version,omitempty"`
	Host      string `json:"host,omitempty"`     // as the node sees itself
	Platform  string `json:"platform,omitempty"` // os-arch
	Token     string `json:"token,omitempty"`    // per-run secret from the master
	NodeIndex int    `json:"node_index"`         // which line of the node list this is

	// hello / setup
	Setup *Setup `json:"setup,omitempty"`
	Nodes int    `json:"nodes,omitempty"` // how many nodes in all

	// ping / pong
	MasterNs int64 `json:"master_ns,omitempty"`
	AgentNs  int64 `json:"agent_ns,omitempty"`

	// result
	Cell   *CellKey          `json:"cell,omitempty"`
	Report *bench.CellReport `json:"report,omitempty"`

	// failed
	Error string `json:"error,omitempty"`

	// node facts, sent with the setup acknowledgement
	Node *result.Node `json:"node,omitempty"`
}

// CellKey identifies a grid point, so a result can be matched to the cell it
// belongs to even if messages arrive out of order.
type CellKey struct {
	Op           string `json:"op"`
	ObjectSize   int64  `json:"object_size"`
	PartSize     int64  `json:"part_size,omitempty"`
	Concurrency  int    `json:"concurrency"`
	StorageClass string `json:"storage_class,omitempty"`
}

// Setup is the whole profile configuration, sent to each agent once when it
// joins. Agents apply it verbatim, so every node runs the same grid.
//
// Credentials are deliberately not in here. An agent is given its keys the
// same way the master was -- from its own environment or its own flags --
// so a secret never crosses the control connection, which is unencrypted.
type Setup struct {
	Config json.RawMessage `json:"config"`
	// Prefix is this node's own key namespace under the run's prefix.
	// Without it two nodes would write the same keys and read each
	// other's objects, and the profile would measure a fight.
	Prefix string `json:"prefix"`
	// Node is this node's index, and SeedBase offsets its data pattern so
	// two nodes do not upload identical bytes to an endpoint that
	// deduplicates.
	Node     int    `json:"node"`
	SeedBase uint64 `json:"seed_base"`
}

// maxMessage bounds one frame. A cell's histograms and per-worker rows fit
// comfortably; anything larger is a bug or a hostile peer.
const (
	maxMessage   = 8 << 20
	writeTimeout = 30 * time.Second
)

// conn is a framed message connection. Writes are serialised; reads are not,
// so exactly one goroutine may call Recv.
type conn struct {
	c      net.Conn
	r      *bufio.Reader
	mu     sync.Mutex
	closed bool
}

func newConn(c net.Conn) *conn {
	return &conn{c: c, r: bufio.NewReaderSize(c, 64<<10)}
}

// Send writes one message. It is safe to call from several goroutines.
func (k *conn) Send(m *Msg) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(b) > maxMessage {
		return fmt.Errorf("message of %d bytes exceeds the %d byte limit", len(b), maxMessage)
	}
	b = append(b, '\n')
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		return net.ErrClosed
	}
	_ = k.c.SetWriteDeadline(time.Now().Add(writeTimeout))
	_, err = k.c.Write(b)
	return err
}

// Recv reads one message. A timeout of 0 means no deadline.
func (k *conn) Recv(timeout time.Duration) (*Msg, error) {
	if timeout > 0 {
		_ = k.c.SetReadDeadline(time.Now().Add(timeout))
	} else {
		_ = k.c.SetReadDeadline(time.Time{})
	}
	line, err := k.r.ReadString('\n')
	if err != nil {
		if err == io.EOF && line == "" {
			return nil, io.EOF
		}
		return nil, err
	}
	if len(line) > maxMessage {
		return nil, fmt.Errorf("oversized message (%d bytes)", len(line))
	}
	m := new(Msg)
	if err := json.Unmarshal([]byte(line), m); err != nil {
		return nil, fmt.Errorf("malformed message: %w", err)
	}
	return m, nil
}

func (k *conn) Close() error {
	k.mu.Lock()
	k.closed = true
	k.mu.Unlock()
	return k.c.Close()
}

func (k *conn) RemoteAddr() string {
	if k.c == nil {
		return ""
	}
	return k.c.RemoteAddr().String()
}

// dialConn opens a framed connection to a master.
func dialConn(addr string) (*conn, error) {
	c, err := net.DialTimeout("tcp", addr, 30*time.Second)
	if err != nil {
		return nil, err
	}
	return newConn(c), nil
}
