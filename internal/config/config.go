// Package config holds a profile's settings and the grid it sweeps.
package config

import (
	"fmt"
	"sort"
	"strings"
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
	ObjectSizes []int64 `json:"object_sizes"`
	PartSizes   []int64 `json:"part_sizes"`
	Concurrency []int   `json:"concurrency"`
	// StorageClasses is the fourth axis. Empty means one cell with no
	// x-amz-storage-class header, so the bucket's default applies.
	StorageClasses []string `json:"storage_classes,omitempty"`
	PartParallel   int      `json:"part_parallel"` // parts uploaded at once within one object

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
	Op           string
	ObjectSize   int64
	PartSize     int64
	Concurrency  int
	StorageClass string // empty means the bucket's default
}

// Points is every cell a profile measures, in run order: concurrency
// outermost so a scaling curve is contiguous, then object size, then part
// size, then the operations in lifecycle order so writers precede readers.
func (c *Config) Points() []Point {
	classes := c.StorageClasses
	if len(classes) == 0 {
		classes = []string{""} // no header: the bucket's default
	}
	var out []Point
	for _, class := range classes {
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
						// Reading out of a tier is the more interesting half
						// of the question, so every operation is swept: the
						// objects a read-side cell uses are seeded into that
						// cell's own class. The exception is a class whose
						// objects cannot be read at all without restoring
						// them first -- those cells would measure nothing
						// but the error path.
						if s3.Archive(class) && !archiveReadable(op) {
							continue
						}
						out = append(out, Point{Op: op, ObjectSize: size, PartSize: part,
							Concurrency: conc, StorageClass: class})
					}
				}
			}
		}
	}
	return out
}

// archiveReadable reports whether an operation works against an object in
// an archive tier. Writing one is fine, and so are the metadata operations:
// HEAD and LIST read an object's description, which is not archived, and
// DELETE needs nothing of the object at all. Reading its bytes -- a GET, a
// ranged GET, or a server-side COPY, which reads the source -- fails with
// InvalidObjectState until the object has been restored.
func archiveReadable(op string) bool {
	switch op {
	case s3.OpGet, s3.OpRange, s3.OpCopy:
		return false
	}
	return true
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
	if err := c.finalizeClasses(); err != nil {
		return err
	}
	c.PatternName = c.Pattern.String()
	return nil
}

// finalizeClasses tidies the storage-class axis and warns about the two
// ways it costs money quietly. A profiler that writes a few thousand
// objects into DEEP_ARCHIVE and deletes them a minute later leaves a bill
// for 180 days of storage, and nothing in the numbers would ever say so.
func (c *Config) finalizeClasses() error {
	var out []string
	seen := map[string]bool{}
	for _, cl := range c.StorageClasses {
		cl = s3.NormalizeClass(cl)
		if cl == "" || seen[cl] {
			continue
		}
		seen[cl] = true
		out = append(out, cl)
	}
	sort.SliceStable(out, func(i, j int) bool {
		return s3.ClassRank(out[i]) < s3.ClassRank(out[j])
	})
	c.StorageClasses = out
	if len(out) == 0 {
		return nil
	}

	var unknown []string
	for _, cl := range out {
		if !s3.KnownClass(cl) {
			unknown = append(unknown, cl)
		}
	}
	if len(unknown) > 0 {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"%s is not a storage class AWS defines; it is sent as given, which is right for an endpoint with tiers of its own and a typo otherwise",
			strings.Join(unknown, ", ")))
	}

	// Reads that cannot happen.
	reads := false
	for _, op := range c.Ops {
		if op == s3.OpGet || op == s3.OpRange || op == s3.OpCopy {
			reads = true
		}
	}
	var archive []string
	for _, cl := range out {
		if s3.Archive(cl) {
			archive = append(archive, cl)
		}
	}
	if reads && len(archive) > 0 {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"objects in %s cannot be read back without restoring them first, so GET, ranged GET and COPY are skipped for %s; the write, HEAD, LIST and DELETE cells still run",
			strings.Join(archive, " and "), plural(len(archive), "that class", "those classes")))
	}
	if len(archive) == len(out) && !c.hasWritableOp() {
		return fmt.Errorf("every operation asked for needs to read object data, and every storage class asked for (%s) must be restored before it can be read: there is nothing to measure",
			strings.Join(archive, ", "))
	}

	// Money.
	var minDays []string
	for _, cl := range out {
		if d := s3.MinBillableDays(cl); d > 0 {
			minDays = append(minDays, fmt.Sprintf("%s %d days", cl, d))
		}
	}
	if len(minDays) > 0 {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"this profile writes objects and deletes them minutes later, but %s have a minimum billable duration (%s); the objects will be charged for that whole period",
			plural(len(minDays), "one class does", "some classes do"), strings.Join(minDays, ", ")))
	}
	if small := c.ObjectSizes[0]; small > 0 {
		for _, cl := range out {
			if m := s3.MinBillableBytes(cl); m > 0 && small < m {
				c.Warnings = append(c.Warnings, fmt.Sprintf(
					"%s bills a minimum of %s per object and the smallest here is %s, so storage is charged as if every object were the larger size",
					cl, units.Human(m), units.Human(small)))
				break
			}
		}
	}
	return nil
}

// hasWritableOp reports whether anything in the profile would still run
// against a tier that cannot be read.
func (c *Config) hasWritableOp() bool {
	for _, op := range c.Ops {
		if archiveReadable(op) {
			return true
		}
	}
	return false
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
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
