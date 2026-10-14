// Package result is hector's output schema. Every other format -- text,
// HTML, CSV, XLSX -- is a view of this, so a profile saved today can be
// re-rendered by a later build without being re-run.
package result

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"hector/internal/config"
	"hector/internal/hist"
	"hector/internal/s3"
)

// Schema identifies the format. It changes only when a reader would break.
const Schema = "hector/result/v1"

// Tool is what produced the results.
type Tool struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	GoVer    string `json:"go_version"`
	Platform string `json:"platform"`
}

// Phase is one part of a request's life, summarised over a cell.
type Phase struct {
	MeanNs int64   `json:"mean_ns"`
	P50Ns  int64   `json:"p50_ns,omitempty"`
	P99Ns  int64   `json:"p99_ns,omitempty"`
	Share  float64 `json:"share"` // of total request time, 0 to 1
}

// Worker is one concurrent stream within a cell.
type Worker struct {
	ID        int     `json:"id"`
	Node      string  `json:"node,omitempty"` // cluster mode
	Ops       int64   `json:"ops"`
	Bytes     int64   `json:"bytes"`
	ElapsedNs int64   `json:"elapsed_ns"`
	Rate      float64 `json:"rate_bps"`
	Errors    int64   `json:"errors,omitempty"`
	Throttled int64   `json:"throttled,omitempty"`
}

// Cell is one measured point: an operation at one object size, part size
// and concurrency. This is the unit the surface is drawn from.
type Cell struct {
	Op          string `json:"op"`
	ObjectSize  int64  `json:"object_size"`
	PartSize    int64  `json:"part_size,omitempty"`
	Concurrency int    `json:"concurrency"`
	// StorageClass is empty when the profile did not ask for one, which
	// means the bucket's default applied.
	StorageClass string `json:"storage_class,omitempty"`

	Ops       int64 `json:"ops"`
	Bytes     int64 `json:"bytes"`
	Requests  int64 `json:"requests"`
	ElapsedNs int64 `json:"elapsed_ns"`

	BytesPerSec float64 `json:"bytes_per_sec"`
	OpsPerSec   float64 `json:"ops_per_sec"`

	// Latency of the whole operation, and of its first byte. For a
	// multipart upload an "operation" is the whole upload, so TTFB is the
	// first byte of the first request in it.
	Latency *hist.Summary `json:"latency,omitempty"`
	TTFB    *hist.Summary `json:"ttfb,omitempty"`

	// Where the time went, averaged over the cell's requests.
	Phases map[string]Phase `json:"phases,omitempty"`

	// What went wrong, and what the client did about it.
	Errors     int64            `json:"errors,omitempty"`
	Throttled  int64            `json:"throttled,omitempty"`
	Retried    int64            `json:"retried,omitempty"`
	ReuseRatio float64          `json:"reuse_ratio"`
	NewConns   int64            `json:"new_conns,omitempty"`
	ErrorCodes map[string]int64 `json:"error_codes,omitempty"`

	Workers  []Worker `json:"workers,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
	Short    bool     `json:"short,omitempty"` // ran too briefly to trust

	// Nodes is the per-machine split in cluster mode. An aggregate that
	// came mostly from one node is not the endpoint's ceiling, and the
	// only way to see that is to keep the parts.
	Nodes []NodeCell `json:"nodes,omitempty"`
}

// NodeCell is one machine's share of a cell.
type NodeCell struct {
	Name      string `json:"name"`
	Ops       int64  `json:"ops"`
	Bytes     int64  `json:"bytes"`
	ElapsedNs int64  `json:"elapsed_ns"`
	// Rates are over the cell's shared window rather than this node's own,
	// so the nodes' rates add up to the cell's.
	BytesPerSec float64 `json:"bytes_per_sec"`
	OpsPerSec   float64 `json:"ops_per_sec"`
	Errors      int64   `json:"errors,omitempty"`
	Throttled   int64   `json:"throttled,omitempty"`
}

// Finding is an automated observation about the whole profile.
type Finding struct {
	Severity string `json:"severity"` // info, notice, warning
	Op       string `json:"op,omitempty"`
	Title    string `json:"title"`
	Detail   string `json:"detail"`
}

// Node is one machine in a distributed profile.
type Node struct {
	Name        string `json:"name"`
	Host        string `json:"host"`
	Platform    string `json:"platform"`
	Version     string `json:"version"`
	CPUs        int    `json:"cpus,omitempty"`
	MemBytes    int64  `json:"mem_bytes,omitempty"`
	ClockSkewNs int64  `json:"clock_skew_ns"`
	RTTNs       int64  `json:"rtt_ns,omitempty"`
	Workers     int    `json:"workers"`
}

// Host is the machine the profile ran from. Against object storage the
// client is often the bottleneck, so its facts belong in the report.
type Host struct {
	Hostname    string `json:"hostname"`
	OS          string `json:"os"`
	Arch        string `json:"arch"`
	LogicalCPUs int    `json:"logical_cpus"`
	MemBytes    int64  `json:"mem_bytes,omitempty"`
	MaxFDs      uint64 `json:"max_open_files,omitempty"`
}

// Result is a complete profile.
type Result struct {
	Schema      string          `json:"schema"`
	Tool        Tool            `json:"tool"`
	RunID       string          `json:"run_id"`
	Label       string          `json:"label,omitempty"`
	Started     time.Time       `json:"started"`
	Finished    time.Time       `json:"finished"`
	Interrupted bool            `json:"interrupted,omitempty"`
	Config      *config.Config  `json:"config"`
	Endpoint    s3.EndpointInfo `json:"endpoint"`
	Host        Host            `json:"host"`
	Pattern     string          `json:"pattern_description"`
	Ops         []string        `json:"ops"`
	Cells       []Cell          `json:"cells,omitempty"`
	Nodes       []Node          `json:"nodes,omitempty"`
	Findings    []Finding       `json:"findings,omitempty"`
	Warnings    []string        `json:"warnings,omitempty"`
	Totals      Totals          `json:"totals"`
}

// Totals are the whole profile at a glance.
type Totals struct {
	Ops        int64   `json:"ops"`
	Bytes      int64   `json:"bytes"`
	Requests   int64   `json:"requests"`
	Errors     int64   `json:"errors"`
	Throttled  int64   `json:"throttled"`
	Retried    int64   `json:"retried"`
	ReuseRatio float64 `json:"reuse_ratio"`
	WallNs     int64   `json:"wall_ns"`
}

// Save writes indented JSON, creating the directory if it is missing.
func (r *Result) Save(path string) error {
	b, err := json.MarshalIndent(r, "", " ")
	if err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		os.MkdirAll(dir, 0o755)
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// Load reads a saved profile.
func Load(path string) (*Result, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	r := new(Result)
	if err := json.Unmarshal(b, r); err != nil {
		return nil, fmt.Errorf("%s: not a hector result: %w", path, err)
	}
	if r.Schema != Schema {
		return nil, fmt.Errorf("%s: schema %q, this build reads %q", path, r.Schema, Schema)
	}
	return r, nil
}

// OpsPresent lists the operations a result actually measured, in run order.
func (r *Result) OpsPresent() []string {
	seen := map[string]bool{}
	var out []string
	for _, op := range s3.AllOps {
		for _, c := range r.Cells {
			if c.Op == op && !seen[op] {
				seen[op] = true
				out = append(out, op)
			}
		}
	}
	return out
}
