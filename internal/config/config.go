// Package config holds a profile's settings and the grid it sweeps.
package config

import (
	"fmt"
	"sort"
	"time"

	"hector/internal/datagen"
	"hector/internal/s3"
	"hector/internal/units"
)

// Defaults that make a first run useful without any flags.
const (
	DefaultObjectSize  = 8 << 20
	DefaultPartSize    = 8 << 20
	DefaultConcurrency = 8
	MinPartSize        = 5 << 20 // S3's floor for every part but the last
)

// Config is a whole profile.
type Config struct {
	// Endpoint.
	Endpoint  string `json:"endpoint"`
	Bucket    string `json:"bucket"`
	Prefix    string `json:"prefix,omitempty"`
	Region    string `json:"region"`
	PathStyle bool   `json:"path_style"`
	Client    string `json:"client"` // raw or sdk

	// The grid. Every combination of these runs, for every operation.
	ObjectSizes  []int64 `json:"object_sizes"`
	PartSizes    []int64 `json:"part_sizes"`
	Concurrency  []int   `json:"concurrency"`
	PartParallel int     `json:"part_parallel"` // parts uploaded at once within one object

	// What to measure.
	Ops      []string      `json:"ops"`
	Objects  int           `json:"objects_per_worker"`
	Duration time.Duration `json:"duration,omitempty"`     // per cell, 0 for count-based
	Warmup   int           `json:"warmup_ops,omitempty"`   // ops per worker, excluded from results
	RangeLen int64         `json:"range_length,omitempty"` // bytes a ranged GET asks for
	ListKeys int           `json:"list_keys,omitempty"`    // max-keys for a LIST

	// Client behaviour. These decide whether the profile measures the
	// endpoint or the client in front of it.
	MaxIdleConnsPerHost int           `json:"max_idle_conns_per_host"`
	DisableKeepAlives   bool          `json:"disable_keep_alives,omitempty"`
	InsecureTLS         bool          `json:"insecure_tls,omitempty"`
	ForceHTTP2          bool          `json:"force_http2,omitempty"`
	MaxAttempts         int           `json:"max_attempts"`
	SignPayload         bool          `json:"sign_payload,omitempty"`
	DialTimeout         time.Duration `json:"dial_timeout"`
	ResponseTimeout     time.Duration `json:"response_timeout"`

	// Data.
	Pattern     datagen.Spec `json:"-"`
	PatternName string       `json:"pattern"`
	Seed        uint64       `json:"seed"`
	SeedSet     bool         `json:"-"`
	Verify      bool         `json:"verify,omitempty"`

	// Housekeeping.
	Keep        bool          `json:"keep_objects,omitempty"` // leave objects behind
	Rest        time.Duration `json:"rest_between_cells,omitempty"`
	MinReliable time.Duration `json:"min_reliable_duration"`
	Histograms  bool          `json:"histograms,omitempty"`

	// Output. Master-side only.
	JSONPath, HTMLPath, CSVPath string   `json:"-"`
	Label                       string   `json:"label,omitempty"`
	CommandLine                 string   `json:"command_line"`
	Quiet                       bool     `json:"-"`
	Warnings                    []string `json:"-"`

	// Cluster.
	ClusterFile     string        `json:"cluster_file,omitempty"`
	ClusterPort     int           `json:"cluster_port,omitempty"`
	ClusterHost     string        `json:"cluster_host,omitempty"`  // how agents should reach this master
	ClusterHosts    []string      `json:"cluster_hosts,omitempty"` // the nodes, when no node file is used
	ClusterBind     string        `json:"-"`
	ClusterNoLaunch bool          `json:"cluster_no_launch,omitempty"`
	ClusterTimeout  time.Duration `json:"-"`
	Launcher        string        `json:"cluster_launcher,omitempty"`
}

// Defaults returns a runnable configuration.
func Defaults() *Config {
	return &Config{
		Region: "us-east-1", Client: "raw",
		ObjectSizes: []int64{DefaultObjectSize}, PartSizes: []int64{DefaultPartSize},
		Concurrency: []int{DefaultConcurrency}, PartParallel: 4,
		Ops: []string{s3.OpPut, s3.OpGet}, Objects: 20, Warmup: 2,
		RangeLen: 1 << 20, ListKeys: 1000,
		MaxIdleConnsPerHost: 128, MaxAttempts: 1,
		DialTimeout: 10 * time.Second, ResponseTimeout: 60 * time.Second,
		Pattern: datagen.Spec{Kind: datagen.Random}, PatternName: "random",
		MinReliable: 250 * time.Millisecond,
	}
}

// Point is one cell of the grid.
type Point struct {
	Op          string
	ObjectSize  int64
	PartSize    int64
	Concurrency int
}

// Points is every cell a profile measures, in run order: concurrency
// outermost so a scaling curve is contiguous, then object size, then part
// size, then the operations in lifecycle order so writers precede readers.
func (c *Config) Points() []Point {
	var out []Point
	for _, conc := range c.Concurrency {
		for _, size := range c.ObjectSizes {
			for _, part := range c.PartSizes {
				for _, op := range c.orderedOps() {
					if op == s3.OpMultipart && size < MinPartSize {
						continue // a multipart upload needs at least one full part
					}
					if op != s3.OpMultipart && part != c.PartSizes[0] {
						continue // part size only varies the multipart tests
					}
					out = append(out, Point{Op: op, ObjectSize: size, PartSize: part, Concurrency: conc})
				}
			}
		}
	}
	return out
}

// orderedOps puts the operations in the order they must run: something has
// to upload an object before anything can read, copy or delete it.
func (c *Config) orderedOps() []string {
	rank := map[string]int{}
	for i, op := range s3.AllOps {
		rank[op] = i
	}
	out := append([]string(nil), c.Ops...)
	sort.SliceStable(out, func(i, j int) bool { return rank[out[i]] < rank[out[j]] })
	return out
}

// NeedsSeedObjects reports whether the profile reads objects it must put
// there first, so the engine can prepare them before measuring.
func (c *Config) NeedsSeedObjects() bool {
	for _, op := range c.Ops {
		switch op {
		case s3.OpGet, s3.OpRange, s3.OpHead, s3.OpCopy, s3.OpDelete, s3.OpList:
			return true
		}
	}
	return false
}

// Writes reports whether any operation uploads.
func (c *Config) Writes() bool {
	for _, op := range c.Ops {
		if s3.Writes(op) {
			return true
		}
	}
	return false
}

// Finalize validates and normalises. It is called once after parsing.
func (c *Config) Finalize() error {
	if c.Endpoint == "" {
		return fmt.Errorf("no endpoint: pass --endpoint https://s3.us-east-1.amazonaws.com or a host:port")
	}
	if c.Bucket == "" {
		return fmt.Errorf("no bucket: pass --bucket NAME")
	}
	if len(c.Ops) == 0 {
		return fmt.Errorf("no operations selected")
	}
	known := map[string]bool{}
	for _, op := range s3.AllOps {
		known[op] = true
	}
	seen := map[string]bool{}
	var ops []string
	for _, op := range c.Ops {
		if !known[op] {
			return fmt.Errorf("unknown operation %q (want %v)", op, s3.AllOps)
		}
		if !seen[op] {
			seen[op] = true
			ops = append(ops, op)
		}
	}
	c.Ops = ops

	c.ObjectSizes = sortedUnique64(c.ObjectSizes, []int64{DefaultObjectSize})
	c.PartSizes = sortedUnique64(c.PartSizes, []int64{DefaultPartSize})
	c.Concurrency = sortedUniqueInt(c.Concurrency, []int{DefaultConcurrency})

	for _, p := range c.PartSizes {
		if p < MinPartSize {
			return fmt.Errorf("part size %s is below S3's %s minimum", units.Human(p), units.Human(MinPartSize))
		}
	}
	for _, n := range c.Concurrency {
		if n < 1 {
			return fmt.Errorf("concurrency must be at least 1")
		}
		if n > 4096 {
			return fmt.Errorf("concurrency %d is beyond the 4096 supported", n)
		}
	}
	for _, s := range c.ObjectSizes {
		if s < 0 {
			return fmt.Errorf("negative object size")
		}
	}
	if seen[s3.OpMultipart] {
		big := false
		for _, s := range c.ObjectSizes {
			if s >= MinPartSize {
				big = true
			}
		}
		if !big {
			return fmt.Errorf("multipart needs an object of at least %s; every --size is smaller", units.Human(MinPartSize))
		}
	}
	if c.Objects < 1 && c.Duration <= 0 {
		c.Objects = 20
	}
	if c.PartParallel < 1 {
		c.PartParallel = 1
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 1
	}
	if c.MinReliable <= 0 {
		c.MinReliable = 250 * time.Millisecond
	}
	if c.Client != "raw" && c.Client != "sdk" {
		return fmt.Errorf("unknown client %q (want raw or sdk)", c.Client)
	}
	if c.RangeLen <= 0 {
		c.RangeLen = 1 << 20
	}
	// A ranged GET cannot ask for more than the object holds.
	if smallest := c.ObjectSizes[0]; c.RangeLen > smallest && seen[s3.OpRange] {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"--range %s is larger than the smallest object (%s); ranged reads will return the whole object there",
			units.Human(c.RangeLen), units.Human(smallest)))
	}
	c.PatternName = c.Pattern.String()
	return nil
}

// S3Config is the client configuration this profile implies.
func (c *Config) S3Config() s3.Config {
	return s3.Config{
		Endpoint: c.Endpoint, Bucket: c.Bucket, Prefix: c.Prefix, Region: c.Region,
		PathStyle:           c.PathStyle,
		MaxIdleConnsPerHost: c.MaxIdleConnsPerHost, DisableKeepAlives: c.DisableKeepAlives,
		InsecureTLS: c.InsecureTLS, ForceHTTP2: c.ForceHTTP2,
		DialTimeout: c.DialTimeout, ResponseTimeout: c.ResponseTimeout,
		MaxAttempts: c.MaxAttempts, SignPayload: c.SignPayload,
	}
}

func sortedUnique64(v, fallback []int64) []int64 {
	if len(v) == 0 {
		return fallback
	}
	out := append([]int64(nil), v...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	n := 0
	for i, x := range out {
		if i == 0 || x != out[n-1] {
			out[n] = x
			n++
		}
	}
	return out[:n]
}

func sortedUniqueInt(v, fallback []int) []int {
	if len(v) == 0 {
		return fallback
	}
	out := append([]int(nil), v...)
	sort.Ints(out)
	n := 0
	for i, x := range out {
		if i == 0 || x != out[n-1] {
			out[n] = x
			n++
		}
	}
	return out[:n]
}

// MaxConcurrency is the widest cell in the grid. It decides how many
// connections the pool needs and, in a cluster, how much load one node will
// be asked to produce.
func (c *Config) MaxConcurrency() int {
	n := 0
	for _, v := range c.Concurrency {
		if v > n {
			n = v
		}
	}
	return n
}
