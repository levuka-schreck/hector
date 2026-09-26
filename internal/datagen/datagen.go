// Package datagen produces the bytes hector uploads, and verifies them on
// the way back.
//
// Why this matters against object storage: an endpoint that compresses or
// deduplicates will serve a benchmark of zeroes from almost nothing, and a
// cluster whose nodes all upload identical bytes measures the deduplicator
// rather than the storage. So the default is incompressible random data
// with every 4 KiB block uniquely stamped with its own offset, and every
// worker on every node gets its own stream. compress:N and dedupe:N exist
// to measure data reduction deliberately, when that is the question.
package datagen

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
)

// Kind selects the data pattern.
type Kind int

const (
	Random   Kind = iota // incompressible, dedupe-resistant (default)
	Zero                 // all zero bytes
	Compress             // Pct% of each 4 KiB block is zero
	Dedupe               // Pct% of 4 KiB blocks are identical copies
)

const (
	blockSize = 4096
	stampSize = 16
	minPeriod = 4 << 20
	// DefaultCellPeriod is the default repeat distance of random data: at
	// or above every common compression unit (lz4's 64 KiB window, btrfs
	// 128 KiB extents, ZFS records up to 1 MiB) while staying cache-warm,
	// so page-cache-speed cells are not dominated by fetching source data.
	DefaultCellPeriod = 1 << 20
)

// Spec is a parsed --pattern value.
type Spec struct {
	Kind Kind
	Pct  int
}

// ParseSpec accepts random | zero | compress:N | dedupe:N.
func ParseSpec(s string) (Spec, error) {
	name, arg, hasArg := strings.Cut(strings.ToLower(strings.TrimSpace(s)), ":")
	pct := 0
	if hasArg {
		v, err := strconv.Atoi(strings.TrimSuffix(arg, "%"))
		if err != nil || v < 0 || v > 100 {
			return Spec{}, fmt.Errorf("pattern %q: percentage must be 0-100", s)
		}
		pct = v
	}
	switch name {
	case "", "random":
		return Spec{Kind: Random}, nil
	case "zero", "zeros":
		return Spec{Kind: Zero}, nil
	case "compress", "compressible":
		if !hasArg {
			pct = 50
		}
		if pct > 99 {
			pct = 99
		}
		return Spec{Kind: Compress, Pct: pct}, nil
	case "dedupe", "dedup":
		if !hasArg {
			pct = 50
		}
		return Spec{Kind: Dedupe, Pct: pct}, nil
	}
	return Spec{}, fmt.Errorf("unknown pattern %q (want random, zero, compress:N or dedupe:N)", s)
}

func (s Spec) String() string {
	switch s.Kind {
	case Zero:
		return "zero"
	case Compress:
		return fmt.Sprintf("compress:%d", s.Pct)
	case Dedupe:
		return fmt.Sprintf("dedupe:%d", s.Pct)
	}
	return "random"
}

// Describe is a one-line human description for reports.
func (s Spec) Describe() string {
	switch s.Kind {
	case Zero:
		return "all zeros (exercises zero-detection paths)"
	case Compress:
		return fmt.Sprintf("%d%% of each 4 KiB block zeroed (~%.1f:1 compressible), stamped", s.Pct, 100/float64(100-s.Pct))
	case Dedupe:
		return fmt.Sprintf("%d%% of 4 KiB blocks identical (dedupable), rest random and stamped", s.Pct)
	}
	return "random, incompressible, every 4 KiB block uniquely stamped"
}

// Generator serves write buffers and verifies read buffers for one stream.
// It is not safe for concurrent use; each worker owns one.
type Generator struct {
	spec    Spec
	pool    []byte
	period  int64 // pool period (allocation)
	cell    int64 // period in use for the current record size
	minCell int64
	stamp   bool
	dup     []bool
	nonce   uint32
	gen     uint32
}

// New builds a generator able to serve slices up to maxSlice bytes, with up
// to inflight bytes handed out before they are consumed (vectored writes).
// seed and stream make the pool and stamps unique per run and per worker.
func New(spec Spec, maxSlice, inflight int64, seed uint64, stream int) (*Generator, error) {
	return NewWithPeriod(spec, maxSlice, inflight, minPeriod, seed, stream)
}

// NewWithPeriod is New with an explicit minimum pool period, used to bound
// memory when hundreds of workers each need their own pool.
func NewWithPeriod(spec Spec, maxSlice, inflight, period int64, seed uint64, stream int) (*Generator, error) {
	if period < 64<<10 {
		period = 64 << 10
	}
	if inflight < maxSlice {
		inflight = maxSlice
	}
	g := &Generator{spec: spec, nonce: uint32(seed>>32) ^ uint32(seed) ^ uint32(stream)*0x9E3779B9}
	switch spec.Kind {
	case Zero:
		g.period = blockSize
		size := roundUp(maxSlice, blockSize) + blockSize
		pool := make([]byte, size)
		g.pool = pool // anonymous mmap memory is already zero
		return g, nil
	}

	g.stamp = true
	g.minCell = DefaultCellPeriod
	g.period = roundUp(max(period, 2*inflight), blockSize)
	size := g.period + roundUp(maxSlice, blockSize)
	pool := make([]byte, size)
	g.pool = pool
	fillRandom(pool[:g.period], seed^uint64(stream+1)*0xD1B54A32D192ED03)

	nblocks := int(g.period / blockSize)
	switch spec.Kind {
	case Compress:
		keep := blockSize * (100 - spec.Pct) / 100
		if keep < stampSize {
			keep = stampSize
		}
		for b := 0; b < nblocks; b++ {
			clear(pool[b*blockSize+keep : (b+1)*blockSize])
		}
	case Dedupe:
		// Duplicate blocks share one fixed body across workers and runs,
		// so they dedupe within a file, across files and across runs.
		g.dup = make([]bool, nblocks)
		canon := make([]byte, blockSize)
		fillRandom(canon, 0x5EED_DED0)
		// Evenly spaced selection: every prefix of the pool (and so every
		// cell period) holds the requested share of duplicate blocks.
		for b := 0; b < nblocks; b++ {
			if (b+1)*spec.Pct/100 > b*spec.Pct/100 {
				g.dup[b] = true
				copy(pool[b*blockSize:], canon)
			}
		}
	}
	// Mirror the head into the tail so any slice starting inside the
	// period is contiguous.
	for i := g.period; i < int64(len(pool)); i++ {
		pool[i] = pool[i%g.period]
	}
	g.cell = g.period
	return g, nil
}

// SetMinCellPeriod changes the smallest repeat distance used by Use.
func (g *Generator) SetMinCellPeriod(p int64) {
	if p > 0 {
		g.minCell = roundUp(p, blockSize)
	}
}

// Use sizes the repeat distance for a record size: at least the minimum
// cell period and twice the bytes in flight, and a multiple of both the
// record size and 4 KiB so record-aligned slices never straddle it.
func (g *Generator) Use(rec, inflight int64) {
	if !g.stamp {
		return
	}
	unit := lcm(rec, blockSize)
	p := roundUp(max(g.minCell, 2*max(rec, inflight)), unit)
	if unit > g.period || p > g.period {
		p = g.period
	}
	g.cell = p
}

// Period returns the repeat distance currently in use.
func (g *Generator) Period() int64 { return g.cell }

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func lcm(a, b int64) int64 { return a / gcd(a, b) * b }

// Close releases the pool.
func (g *Generator) Close() {
	if g != nil && g.pool != nil {
		g.pool = nil
	}
}

// Spec returns the pattern in use.
func (g *Generator) Spec() Spec { return g.spec }

// SetGeneration tags subsequent writes (write=1, rewrite=2, ...).
func (g *Generator) SetGeneration(gen uint32) { g.gen = gen }

// Fill writes the content for object offset off into dst. Unlike Source it
// never touches the pool, so one generator can serve any number of
// concurrent readers -- which is what a multipart upload is, and what a
// worker pool sharing a stream is. It copies once, the same as a caller
// copying out of Source, so it costs nothing extra.
func (g *Generator) Fill(dst []byte, off int64) {
	n := int64(len(dst))
	if n == 0 {
		return
	}
	if !g.stamp {
		copy(dst, g.pool[:n])
		return
	}
	o := off % g.cell
	copy(dst, g.pool[o:o+n])
	end := off + n
	for bnd := (off + blockSize - 1) &^ (blockSize - 1); bnd+stampSize <= end; bnd += blockSize {
		if g.dup != nil && g.dup[(bnd%g.cell)/blockSize] {
			continue
		}
		p := bnd - off
		binary.LittleEndian.PutUint64(dst[p:], uint64(bnd))
		binary.LittleEndian.PutUint32(dst[p+8:], g.nonce)
		binary.LittleEndian.PutUint32(dst[p+12:], g.gen)
	}
}

// Source returns n bytes to write at file offset off. The slice aliases the
// pool and is stamped in place, so a generator can serve only one caller at
// a time. Concurrent readers must use Fill.
func (g *Generator) Source(off int64, n int) []byte {
	if !g.stamp {
		return g.pool[:n]
	}
	o := off % g.cell
	b := g.pool[o : o+int64(n)]
	end := off + int64(n)
	for bnd := (off + blockSize - 1) &^ (blockSize - 1); bnd+stampSize <= end; bnd += blockSize {
		if g.dup != nil && g.dup[(bnd%g.cell)/blockSize] {
			continue
		}
		p := bnd - off
		binary.LittleEndian.PutUint64(b[p:], uint64(bnd))
		binary.LittleEndian.PutUint32(b[p+8:], g.nonce)
		binary.LittleEndian.PutUint32(b[p+12:], g.gen)
	}
	return b
}

// VerifyError describes the first mismatch in a buffer.
type VerifyError struct {
	Offset int64
	What   string
}

func (e *VerifyError) Error() string {
	return fmt.Sprintf("data mismatch at file offset %d: %s", e.Offset, e.What)
}

// Verify checks buf, read from file offset off, against what this generator
// wrote. The write generation is not checked (partial rewrites make it
// ambiguous); offset, nonce and every body byte are.
func (g *Generator) Verify(buf []byte, off int64) error {
	n := int64(len(buf))
	switch {
	case g.spec.Kind == Zero:
		for i, c := range buf {
			if c != 0 {
				return &VerifyError{off + int64(i), fmt.Sprintf("byte 0x%02x, want 0x00", c)}
			}
		}
		return nil
	}
	var want [stampSize]byte
	for pos := int64(0); pos < n; {
		x := off + pos
		blk := x &^ (blockSize - 1)
		segEnd := min(blk+blockSize, off+n)
		bodyFrom := x
		if dupBlk := g.dup != nil && g.dup[(blk%g.cell)/blockSize]; !dupBlk && x < blk+stampSize {
			binary.LittleEndian.PutUint64(want[0:], uint64(blk))
			binary.LittleEndian.PutUint32(want[8:], g.nonce)
			stampEnd := min(blk+stampSize, segEnd)
			for y := x; y < stampEnd; y++ {
				k := y - blk
				if k >= 12 { // generation bytes are not checked
					continue
				}
				if buf[y-off] != want[k] {
					if k < 8 {
						if blk >= off && blk+8 <= off+n {
							got := binary.LittleEndian.Uint64(buf[blk-off:])
							return &VerifyError{blk, fmt.Sprintf("block carries the stamp for offset %d (misdirected, stale or torn write)", got)}
						}
						return &VerifyError{blk, "block stamp does not match its offset (misdirected, stale or torn write)"}
					}
					return &VerifyError{blk, "block written by a different run or worker (nonce mismatch)"}
				}
			}
			bodyFrom = stampEnd
		}
		if bodyFrom < segEnd {
			po := bodyFrom % g.cell
			got := buf[bodyFrom-off : segEnd-off]
			exp := g.pool[po : po+(segEnd-bodyFrom)]
			for i := range got {
				if got[i] != exp[i] {
					return &VerifyError{bodyFrom + int64(i), fmt.Sprintf("body byte 0x%02x, want 0x%02x", got[i], exp[i])}
				}
			}
		}
		pos = segEnd - off
	}
	return nil
}

func roundUp(v, a int64) int64 { return (v + a - 1) / a * a }

func fillRandom(b []byte, seed uint64) {
	r := rand.New(rand.NewPCG(seed, seed^0x6A09E667F3BCC909))
	i := 0
	for ; i+8 <= len(b); i += 8 {
		binary.LittleEndian.PutUint64(b[i:], r.Uint64())
	}
	for ; i < len(b); i++ {
		b[i] = byte(r.Uint64())
	}
}

func splitmix(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}
