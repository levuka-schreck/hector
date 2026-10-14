// Package bench runs a profile: for every cell of the grid it drives N
// concurrent workers through one operation and records what each request
// cost.
package bench

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hector/internal/config"
	"hector/internal/datagen"
	"hector/internal/hist"
	"hector/internal/result"
	"hector/internal/s3"
)

// ErrInterrupted ends a profile early while keeping what was measured.
var ErrInterrupted = errors.New("interrupted")

// Events receives progress so output can stream while a long profile runs.
type Events interface {
	Begin(r *result.Result)
	Cell(c *result.Cell)
	Warn(msg string)
	End(r *result.Result)
}

// Engine runs a profile against one client.
type Engine struct {
	Cfg     *config.Config
	Client  s3.Client
	Ev      Events
	Tool    result.Tool
	Analyze func(*result.Result) []result.Finding

	// Coord is set on a cluster agent, so its cells start and stop with
	// everyone else's. Nil is the ordinary single-machine case.
	Coord Coordinator
	// Report, when set, receives each cell's raw measurements as well as
	// the summarised cell, which is what an agent sends back for merging.
	Report func(seq int, pt config.Point, cell *result.Cell, rep *CellReport)
}

// Run executes the profile. On error or interruption it still returns what
// was measured, because half a profile is worth more than none.
func (e *Engine) Run(ctx context.Context) (*result.Result, error) {
	c := e.Cfg
	r := &result.Result{
		Schema: result.Schema, Tool: e.Tool, RunID: newRunID(), Label: c.Label,
		Started: time.Now(), Config: c, Pattern: c.Pattern.Describe(),
		Ops: c.Ops, Host: hostFacts(),
	}
	warn := func(msg string) {
		r.Warnings = append(r.Warnings, msg)
		if e.Ev != nil {
			e.Ev.Warn(msg)
		}
	}

	info, err := e.Client.Probe(ctx)
	r.Endpoint = info
	if err != nil {
		return r, err
	}
	for _, w := range c.Warnings {
		warn(w)
	}
	if n := maxConcurrency(c); n > 0 && r.Host.MaxFDs > 0 && uint64(n)*2 > r.Host.MaxFDs {
		warn(fmt.Sprintf("concurrency %d may need more file descriptors than the %d this process is allowed; raise it with ulimit -n",
			n, r.Host.MaxFDs))
	}
	if e.Ev != nil {
		e.Ev.Begin(r)
	}

	var stop atomic.Bool
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			stop.Store(true)
		case <-done:
		}
	}()

	pool, err := newKeyPool(c)
	if err != nil {
		return r, err
	}
	defer pool.close()

	start := time.Now()
	runErr := e.runPoints(ctx, r, pool, &stop, warn)
	r.Finished = time.Now()
	r.Totals.WallNs = time.Since(start).Nanoseconds()
	e.total(r)

	if errors.Is(runErr, ErrInterrupted) {
		r.Interrupted = true
		runErr = nil
	}
	if !c.Keep {
		e.cleanup(context.WithoutCancel(ctx), pool, warn)
	}
	if e.Analyze != nil {
		r.Findings = e.Analyze(r)
	}
	if e.Ev != nil {
		e.Ev.End(r)
	}
	return r, runErr
}

func maxConcurrency(c *config.Config) int {
	n := 0
	for _, x := range c.Concurrency {
		if x > n {
			n = x
		}
	}
	return n
}

// runPoints walks the grid.
func (e *Engine) runPoints(ctx context.Context, r *result.Result, pool *keyPool, stop *atomic.Bool, warn func(string)) error {
	c := e.Cfg
	// Seeding is per size and per class: an object written to one tier is
	// not an object in another, so each tier's read cells need their own.
	type seedKey struct {
		size  int64
		class string
	}
	seeded := map[seedKey]bool{}
	// Cells are numbered from 1 so that a sequence number is never zero on
	// the wire, where zero means "not a cell".
	seq := 0
	for _, pt := range c.Points() {
		seq++
		if stop.Load() {
			return ErrInterrupted
		}
		// Readers need something to read. Seed once per object size, with
		// the same content the writers would have used.
		sk := seedKey{pt.ObjectSize, pt.StorageClass}
		if needsSeed(pt.Op) && !seeded[sk] {
			if err := e.seed(ctx, pool, pt, stop, warn); err != nil {
				return err
			}
			seeded[sk] = true
		}
		// DELETE consumes what it touches, so it gets its own objects
		// rather than eating the corpus the reads depend on.
		if pt.Op == s3.OpDelete {
			if err := e.seedDeletes(ctx, pool, pt, stop); err != nil {
				return err
			}
		}
		cell, err := e.runCell(ctx, pool, pt, stop, seq)
		if err != nil {
			return err
		}
		r.Cells = append(r.Cells, *cell)
		if e.Ev != nil {
			e.Ev.Cell(&r.Cells[len(r.Cells)-1])
		}
		if c.Rest > 0 {
			select {
			case <-time.After(c.Rest):
			case <-ctx.Done():
				return ErrInterrupted
			}
		}
	}
	return nil
}

func needsSeed(op string) bool {
	switch op {
	case s3.OpGet, s3.OpRange, s3.OpHead, s3.OpCopy, s3.OpList:
		return true
	}
	return false
}

// seed uploads the objects a read-side test will use. It is not measured:
// the profile is about the operation under test, not its setup.
func (e *Engine) seed(ctx context.Context, pool *keyPool, pt config.Point, stop *atomic.Bool, warn func(string)) error {
	n := pool.corpusSize()
	if n == 0 {
		return nil
	}
	parallel := min(pt.Concurrency, 16)
	sem := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	for i := 0; i < n; i++ {
		if stop.Load() {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			key := pool.key(pt.StorageClass, pt.ObjectSize, i)
			// Already there from an earlier cell at this size and class?
			// Leave it.
			if h := e.Client.Head(ctx, key); h.Err == nil {
				return
			}
			res := e.Client.Put(ctx, key, pt.ObjectSize, pool.body(i, pt.ObjectSize), opts(pt))
			if res.Err != nil && firstErr.Load() == nil {
				firstErr.Store(res.Err)
			}
		}(i)
	}
	wg.Wait()
	if v := firstErr.Load(); v != nil {
		return fmt.Errorf("preparing objects to read: %w", v.(error))
	}
	return nil
}

// seedDeletes puts exactly the objects this cell will delete, so deleting
// measures a delete rather than a 404, and nothing else loses its data.
func (e *Engine) seedDeletes(ctx context.Context, pool *keyPool, pt config.Point, stop *atomic.Bool) error {
	n := pool.deleteBudget(pt, e.Cfg)
	sem := make(chan struct{}, min(pt.Concurrency, 16))
	var wg sync.WaitGroup
	var firstErr atomic.Value
	// Small objects: a delete costs the same whatever the object held, and
	// uploading the profile's full object size here would dwarf the test.
	const size = 1 << 10
	for id := 0; id < pt.Concurrency; id++ {
		for k := 0; k < n; k++ {
			if stop.Load() {
				break
			}
			wg.Add(1)
			sem <- struct{}{}
			go func(id, k int) {
				defer wg.Done()
				defer func() { <-sem }()
				if r := e.Client.Put(ctx, pool.deleteKey(pt, id, k), size, pool.body(id*31+k, size), opts(pt)); r.Err != nil {
					if firstErr.Load() == nil {
						firstErr.Store(r.Err)
					}
				}
			}(id, k)
		}
	}
	wg.Wait()
	if v := firstErr.Load(); v != nil {
		return fmt.Errorf("preparing objects to delete: %w", v.(error))
	}
	return nil
}

// runCell drives one grid point.
func (e *Engine) runCell(ctx context.Context, pool *keyPool, pt config.Point, stop *atomic.Bool, seq int) (*result.Cell, error) {
	c := e.Cfg
	cell := &result.Cell{
		Op: pt.Op, ObjectSize: pt.ObjectSize, Concurrency: pt.Concurrency,
		StorageClass: pt.StorageClass,
	}
	if pt.Op == s3.OpMultipart {
		cell.PartSize = pt.PartSize
	}

	// Enough scheduler slots that workers block on the network rather than
	// on each other.
	if want := pt.Concurrency + 2; runtime.GOMAXPROCS(0) < want {
		prev := runtime.GOMAXPROCS(want)
		defer runtime.GOMAXPROCS(prev)
	}

	before := e.Client.Stats()
	outs := make([]workerOut, pt.Concurrency)
	var ready, done sync.WaitGroup
	release := make(chan struct{})
	ready.Add(pt.Concurrency)
	done.Add(pt.Concurrency)

	deadline := time.Time{}
	if c.Duration > 0 {
		deadline = time.Now().Add(c.Duration) // set properly after the barrier
	}
	// In a cluster, a node that finishes early stops the rest: otherwise
	// the stragglers get the endpoint to themselves for the tail of the
	// cell and the merged rate describes a window nobody shared.
	var wall atomic.Bool
	halt := func() bool { return stop.Load() || wall.Load() }

	for i := 0; i < pt.Concurrency; i++ {
		go func(i int) {
			defer done.Done()
			o := &outs[i]
			o.lat, o.ttfb = hist.New(), hist.New()
			o.codes = map[string]int64{}
			ready.Done()
			<-release
			e.worker(ctx, i, pt, pool, halt, deadline, o)
		}(i)
	}
	ready.Wait()
	// Everyone waits here, so the cell begins on every node at once.
	if e.Coord != nil {
		if err := e.Coord.Barrier(seq); err != nil {
			return cell, err
		}
	}
	var stonewallDone func()
	if e.Coord != nil {
		stonewallDone = e.Coord.Stonewall(seq, &wall)
	}
	if c.Duration > 0 {
		deadline = time.Now().Add(c.Duration)
	}
	t0 := time.Now()
	close(release)
	done.Wait()
	elapsed := time.Since(t0)
	if stonewallDone != nil {
		stonewallDone()
	}
	if e.Coord != nil {
		e.Coord.LocalDone(seq)
	}

	lat, ttfb := hist.New(), hist.New()
	var sums phaseSums
	cell.ErrorCodes = map[string]int64{}
	for i := range outs {
		o := &outs[i]
		o.w.ID = i
		cell.Ops += o.w.Ops
		cell.Bytes += o.w.Bytes
		cell.Requests += o.reqs
		cell.Errors += o.w.Errors
		cell.Throttled += o.w.Throttled
		cell.Retried += o.retried
		lat.Merge(o.lat)
		ttfb.Merge(o.ttfb)
		sums.add(o.phases)
		for k, v := range o.codes {
			cell.ErrorCodes[k] += v
		}
		cell.Workers = append(cell.Workers, o.w)
	}
	if len(cell.ErrorCodes) == 0 {
		cell.ErrorCodes = nil
	}
	cell.ElapsedNs = elapsed.Nanoseconds()
	if s := elapsed.Seconds(); s > 0 {
		cell.BytesPerSec = float64(cell.Bytes) / s
		cell.OpsPerSec = float64(cell.Ops) / s
	}
	if lat.Count() > 0 {
		cell.Latency = lat.Summarize(c.Histograms)
	}
	if ttfb.Count() > 0 {
		cell.TTFB = ttfb.Summarize(c.Histograms)
	}
	cell.Phases = sums.summarize()
	after := e.Client.Stats()
	poolReqs, reused := after.Requests-before.Requests, after.Reused-before.Reused
	if poolReqs > 0 {
		cell.ReuseRatio = float64(reused) / float64(poolReqs)
		cell.NewConns = after.NewConns - before.NewConns
	}
	cell.Short = elapsed < c.MinReliable
	cell.Warnings = diagnose(c, cell)
	// An agent reports the raw measurements as well, because merging
	// percentiles and phase shares after they have been summarised would
	// be averaging averages. The histograms merge bucket by bucket.
	if e.Report != nil {
		e.Report(seq, pt, cell, Report(cell, lat, ttfb, sums.totals(), reused, poolReqs))
	}
	if stop.Load() {
		return cell, ErrInterrupted
	}
	return cell, nil
}

// worker runs one concurrent stream until its share is done.
func (e *Engine) worker(ctx context.Context, id int, pt config.Point, pool *keyPool,
	halt func() bool, deadline time.Time, o *workerOut) {
	c := e.Cfg
	t0 := time.Now()
	for n := 0; ; n++ {
		if halt() || ctx.Err() != nil {
			break
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			break
		}
		if deadline.IsZero() && n >= c.Warmup+c.Objects {
			break
		}
		if pt.Op == s3.OpDelete && n >= pool.deleteBudget(pt, c) {
			break // nothing left that this worker owns
		}
		res := e.once(ctx, id, n, pt, pool)
		measured := n >= c.Warmup || !deadline.IsZero()
		if !measured {
			continue // warmup: fills the connection pool, not the results
		}
		o.reqs += int64(res.Requests)
		o.retried += int64(max(0, res.Attempts-1))
		o.w.Throttled += int64(res.Throttled)
		if res.Err != nil {
			o.w.Errors++
			o.codes[errCode(res.Err)]++
			continue
		}
		o.w.Ops++
		o.w.Bytes += res.Bytes
		o.lat.Record(res.Phases.TotalNs)
		if res.Phases.TTFBNs > 0 {
			o.ttfb.Record(res.Phases.TTFBNs)
		}
		o.phases.add1(res.Phases)
	}
	o.w.ElapsedNs = time.Since(t0).Nanoseconds()
	if s := float64(o.w.ElapsedNs) / 1e9; s > 0 {
		o.w.Rate = float64(o.w.Bytes) / s
	}
}

// once performs a single operation of the cell's kind.
func (e *Engine) once(ctx context.Context, id, n int, pt config.Point, pool *keyPool) s3.OpResult {
	c := e.Cfg
	cl := e.Client
	switch pt.Op {
	case s3.OpPut:
		k := pool.writeKey(pt, id, n)
		return cl.Put(ctx, k, pt.ObjectSize, pool.body(id*100003+n, pt.ObjectSize), opts(pt))
	case s3.OpMultipart:
		k := pool.writeKey(pt, id, n)
		return cl.MultipartPut(ctx, k, pt.ObjectSize, pt.PartSize, c.PartParallel,
			pool.body(id*100003+n, pt.ObjectSize), opts(pt))
	case s3.OpGet:
		return cl.Get(ctx, pool.readKey(pt, id, n))
	case s3.OpRange:
		length := c.RangeLen
		if length > pt.ObjectSize {
			length = pt.ObjectSize
		}
		off := int64(0)
		if pt.ObjectSize > length {
			off = (int64(n) * 7919 % (pt.ObjectSize - length))
		}
		return cl.GetRange(ctx, pool.readKey(pt, id, n), off, length)
	case s3.OpHead:
		return cl.Head(ctx, pool.readKey(pt, id, n))
	case s3.OpList:
		return cl.List(ctx, pool.listPrefix(), c.ListKeys)
	case s3.OpCopy:
		return cl.Copy(ctx, pool.readKey(pt, id, n), pool.copyKey(pt, id, n), opts(pt))
	case s3.OpDelete:
		return cl.Delete(ctx, pool.deleteKey(pt, id, n))
	}
	return s3.OpResult{Op: pt.Op, Err: fmt.Errorf("unknown operation %q", pt.Op)}
}

// opts carries the settings that vary per grid point rather than per run.
func opts(pt config.Point) s3.Opts { return s3.Opts{StorageClass: pt.StorageClass} }

func errCode(err error) string {
	var e *s3.Error
	if errors.As(err, &e) {
		if e.Code != "" {
			return e.Code
		}
		return fmt.Sprintf("HTTP %d", e.Status)
	}
	return "transport"
}

func (e *Engine) cleanup(ctx context.Context, pool *keyPool, warn func(string)) {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	keys, err := e.Client.ListAll(cctx, pool.base)
	if err != nil {
		warn(fmt.Sprintf("could not list objects to clean up: %v (objects may be left under %s)", err, pool.base))
		return
	}
	sem := make(chan struct{}, 16)
	var wg sync.WaitGroup
	var failed atomic.Int64
	for _, k := range keys {
		wg.Add(1)
		sem <- struct{}{}
		go func(k string) {
			defer wg.Done()
			defer func() { <-sem }()
			if r := e.Client.Delete(cctx, k); r.Err != nil {
				failed.Add(1)
			}
		}(k)
	}
	wg.Wait()
	if n := failed.Load(); n > 0 {
		warn(fmt.Sprintf("%d of %d objects could not be deleted; they are under %s", n, len(keys), pool.base))
	}
}

func (e *Engine) total(r *result.Result) {
	var weighted, reqs float64
	for _, c := range r.Cells {
		r.Totals.Ops += c.Ops
		r.Totals.Bytes += c.Bytes
		r.Totals.Requests += c.Requests
		r.Totals.Errors += c.Errors
		r.Totals.Throttled += c.Throttled
		r.Totals.Retried += c.Retried
		weighted += c.ReuseRatio * float64(c.Requests)
		reqs += float64(c.Requests)
	}
	switch {
	case e.Client != nil:
		r.Totals.ReuseRatio = e.Client.Stats().ReuseRatio()
	case reqs > 0:
		// A cluster master does no I/O of its own, so the reuse that
		// matters is the nodes', weighted by how much each cell did.
		r.Totals.ReuseRatio = weighted / reqs
	}
}

func newRunID() string {
	b := make([]byte, 6)
	rand.Read(b)
	return time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b)
}

// workerOut is what one concurrent stream recorded.
type workerOut struct {
	w       result.Worker
	lat     *hist.Histogram
	ttfb    *hist.Histogram
	phases  phaseSums
	codes   map[string]int64
	reqs    int64
	retried int64
}

// keyPool owns the object namespace a profile uses and the data behind it.
type keyPool struct {
	base   string
	cfg    *config.Config
	gens   []*datagen.Generator
	corpus int // shared read objects per object size
	mu     sync.Mutex
}

func newKeyPool(c *config.Config) (*keyPool, error) {
	// One namespace per run, so concurrent profiles against one bucket
	// cannot delete each other's objects during cleanup.
	b := make([]byte, 4)
	rand.Read(b)
	p := &keyPool{base: "hector-" + hex.EncodeToString(b), cfg: c}
	// Enough objects that workers are not all reading one key, which would
	// measure the endpoint's cache rather than its storage. Sized from the
	// widest cell in the profile, once.
	widest := 1
	for _, n := range c.Concurrency {
		if n > widest {
			widest = n
		}
	}
	p.corpus = min(64, widest*4)
	// A pool of generators rather than one per worker: workers come and go
	// with the concurrency axis, and each generator holds a buffer.
	const streams = 16
	for i := 0; i < streams; i++ {
		g, err := datagen.NewWithPeriod(c.Pattern, 1<<20, 1<<20, 1<<20, c.Seed, i+1)
		if err != nil {
			p.close()
			return nil, err
		}
		p.gens = append(p.gens, g)
	}
	return p, nil
}

func (p *keyPool) close() {
	for _, g := range p.gens {
		g.Close()
	}
	p.gens = nil
}

// body returns content for one object. Each stream is distinct, so a
// deduplicating endpoint cannot serve the whole profile from one copy.
func (p *keyPool) body(stream int, size int64) s3.Body {
	g := p.gens[((stream%len(p.gens))+len(p.gens))%len(p.gens)]
	return func() io.ReadCloser { return datagen.NewReader(g, size) }
}

// corpusSize is how many objects the read-side operations share. It is
// fixed for the whole profile: the corpus is seeded once per object size,
// so sizing it from one cell's concurrency would leave wider cells reading
// keys that were never created.
func (p *keyPool) corpusSize() int { return p.corpus }

// Every key carries the storage class it was written for. Two tiers must
// not share an object: a GET cell for STANDARD_IA that read an object
// written as STANDARD would be measuring the wrong tier, and would do it
// silently.
func classSeg(class string) string {
	if class == "" {
		return "default"
	}
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			return r
		}
		return '-'
	}, class)
}

func (p *keyPool) key(class string, size int64, i int) string {
	return fmt.Sprintf("%s/seed/%s/%d/%06d", p.base, classSeg(class), size, i)
}

func (p *keyPool) writeKey(pt config.Point, id, n int) string {
	return fmt.Sprintf("%s/w/%s/%d/%03d-%06d", p.base, classSeg(pt.StorageClass), pt.ObjectSize, id, n)
}

func (p *keyPool) copyKey(pt config.Point, id, n int) string {
	return fmt.Sprintf("%s/c/%s/%03d-%06d", p.base, classSeg(pt.StorageClass), id, n)
}

// readKey spreads workers across the seeded objects so they are not all
// reading one key, which would measure the endpoint's cache.
func (p *keyPool) readKey(pt config.Point, id, n int) string {
	c := p.corpusSize()
	if c == 0 {
		c = 1
	}
	return p.key(pt.StorageClass, pt.ObjectSize, (id*7+n)%c)
}

// deleteKey names one object this cell will delete. Keys are unique per
// cell, worker and iteration, so nothing is deleted twice and nothing else
// depends on them.
func (p *keyPool) deleteKey(pt config.Point, id, n int) string {
	return fmt.Sprintf("%s/d/%s/%d-%d/%03d-%06d", p.base, classSeg(pt.StorageClass),
		pt.ObjectSize, pt.Concurrency, id, n)
}

// deleteBudget is how many objects each worker of a delete cell gets. In
// duration mode the count is not known ahead of time, so a generous number
// is prepared and the worker stops when it runs out.
func (p *keyPool) deleteBudget(pt config.Point, c *config.Config) int {
	if c.Duration > 0 {
		return 2000
	}
	return c.Warmup + c.Objects
}

func (p *keyPool) listPrefix() string { return "" }
