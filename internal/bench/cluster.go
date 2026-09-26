package bench

import (
	"sync/atomic"

	"hector/internal/config"
	"hector/internal/hist"
	"hector/internal/result"
)

// One client is often not enough to find an endpoint's ceiling: a single
// machine runs out of CPU, of file descriptors, or of network before the
// storage does. Cluster mode runs the same grid from several machines at
// once and merges the results, so the number at the end describes the
// endpoint rather than the laptop in front of it.
//
// The engine does not know about sockets or nodes. It knows that before a
// cell it must wait, that it may be told to stop early, and that when it
// finishes it must say so. Everything else lives in internal/cluster.

// A Coordinator releases the nodes together and keeps their measurement
// windows aligned. The local, single-machine case passes nil.
type Coordinator interface {
	// Barrier blocks until every node is ready to start this cell. It
	// returns an error if the cluster fell apart while waiting.
	Barrier(seq int) error
	// Stonewall arranges for stopped to be set when any node finishes its
	// share, and returns a function to call when this node is done with
	// the cell. Without it the nodes that finish last would be measured
	// over a window in which they had the endpoint to themselves, which
	// flatters the aggregate rate.
	Stonewall(seq int, stopped *atomic.Bool) func()
	// LocalDone reports that this node has finished the cell.
	LocalDone(seq int)
}

// PhaseTotals is a cell's phase sums in a form that crosses the wire. The
// engine's own accumulator is unexported and means nothing outside this
// package; this is the same numbers with names a protocol can carry.
type PhaseTotals struct {
	DNSNs     int64 `json:"dns_ns,omitempty"`
	ConnectNs int64 `json:"connect_ns,omitempty"`
	TLSNs     int64 `json:"tls_ns,omitempty"`
	WriteNs   int64 `json:"write_ns,omitempty"`
	TTFBNs    int64 `json:"ttfb_ns,omitempty"`
	BodyNs    int64 `json:"body_ns,omitempty"`
	TotalNs   int64 `json:"total_ns,omitempty"`
	N         int64 `json:"n,omitempty"`
}

func (s phaseSums) totals() PhaseTotals {
	return PhaseTotals{
		DNSNs: s.dns, ConnectNs: s.connect, TLSNs: s.tls, WriteNs: s.write,
		TTFBNs: s.ttfb, BodyNs: s.body, TotalNs: s.total, N: s.n,
	}
}

func (p PhaseTotals) sums() phaseSums {
	return phaseSums{
		dns: p.DNSNs, connect: p.ConnectNs, tls: p.TLSNs, write: p.WriteNs,
		ttfb: p.TTFBNs, body: p.BodyNs, total: p.TotalNs, n: p.N,
	}
}

// Add folds another node's totals in.
func (p *PhaseTotals) Add(o PhaseTotals) {
	p.DNSNs += o.DNSNs
	p.ConnectNs += o.ConnectNs
	p.TLSNs += o.TLSNs
	p.WriteNs += o.WriteNs
	p.TTFBNs += o.TTFBNs
	p.BodyNs += o.BodyNs
	p.TotalNs += o.TotalNs
	p.N += o.N
}

// CellReport is one node's measurement of one grid point, in the form the
// master needs to merge it exactly. Rates are deliberately absent: they are
// derived after merging, because summing per-node rates measured over
// different windows gives a number that describes nothing.
type CellReport struct {
	Ops       int64 `json:"ops"`
	Bytes     int64 `json:"bytes"`
	Requests  int64 `json:"requests"`
	ElapsedNs int64 `json:"elapsed_ns"`

	Errors    int64 `json:"errors,omitempty"`
	Throttled int64 `json:"throttled,omitempty"`
	Retried   int64 `json:"retried,omitempty"`
	Reused    int64 `json:"reused,omitempty"`
	NewConns  int64 `json:"new_conns,omitempty"`
	// PoolRequests is the denominator for Reused: requests the client
	// made, which for a multipart upload is more than one per operation.
	PoolRequests int64 `json:"pool_requests,omitempty"`

	ErrorCodes map[string]int64 `json:"error_codes,omitempty"`
	Latency    *hist.Wire       `json:"latency,omitempty"`
	TTFB       *hist.Wire       `json:"ttfb,omitempty"`
	Phases     PhaseTotals      `json:"phases"`
	Workers    []result.Worker  `json:"workers,omitempty"`
}

// Report turns a locally measured cell into what crosses the wire.
func Report(cell *result.Cell, lat, ttfb *hist.Histogram, ph PhaseTotals, reused, poolReqs int64) *CellReport {
	rep := &CellReport{
		Ops: cell.Ops, Bytes: cell.Bytes, Requests: cell.Requests,
		ElapsedNs: cell.ElapsedNs, Errors: cell.Errors, Throttled: cell.Throttled,
		Retried: cell.Retried, Reused: reused, NewConns: cell.NewConns,
		PoolRequests: poolReqs, ErrorCodes: cell.ErrorCodes,
		Phases: ph, Workers: cell.Workers,
	}
	if lat != nil && lat.Count() > 0 {
		rep.Latency = lat.Encode()
	}
	if ttfb != nil && ttfb.Count() > 0 {
		rep.TTFB = ttfb.Encode()
	}
	return rep
}

// SummarizePhases turns merged phase totals into the shares a report shows.
// It is exported because a cluster master does the merging, and averaging
// already-averaged shares would be wrong.
func SummarizePhases(p PhaseTotals) map[string]result.Phase {
	s := p.sums()
	return s.summarize()
}

// Diagnose explains a cell in words. A cluster master builds its cells by
// merging, so it needs the same explanations a locally run cell gets.
func Diagnose(c *config.Config, cell *result.Cell) []string { return diagnose(c, cell) }

// A cluster master builds its result by hand rather than through Run, so
// the pieces Run would have used are exported for it. Keeping one
// implementation means a cluster report and a local one are built the same
// way and can be compared.

// NewRunID returns an identifier for one profile.
func NewRunID() string { return newRunID() }

// HostFacts records the machine a profile was started from.
func HostFacts() result.Host { return hostFacts() }

// Total fills in a result's cluster-wide totals.
func Total(r *result.Result) { (&Engine{Cfg: r.Config}).total(r) }
