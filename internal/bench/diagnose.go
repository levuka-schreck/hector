package bench

import (
	"fmt"
	"os"
	"runtime"

	"hector/internal/config"
	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/units"
)

// phaseSums accumulates where request time went across a cell. Means are
// kept rather than histograms per phase: the two that deserve percentiles,
// total and TTFB, get them, and the rest answer "where did the time go?",
// which a mean answers well enough.
type phaseSums struct {
	dns, connect, tls, write, ttfb, body, total int64
	n                                           int64
}

func (s *phaseSums) add1(p s3.Phases) {
	s.dns += p.DNSNs
	s.connect += p.ConnectNs
	s.tls += p.TLSNs
	s.write += p.WriteNs
	s.ttfb += p.TTFBNs
	s.body += p.BodyNs
	s.total += p.TotalNs
	s.n++
}

func (s *phaseSums) add(o phaseSums) {
	s.dns += o.dns
	s.connect += o.connect
	s.tls += o.tls
	s.write += o.write
	s.ttfb += o.ttfb
	s.body += o.body
	s.total += o.total
	s.n += o.n
}

func (s *phaseSums) summarize() map[string]result.Phase {
	if s.n == 0 || s.total == 0 {
		return nil
	}
	// Whatever the operation took that was not spent on the connection was
	// spent inside the client: signing, marshalling, waiting for a slot in
	// the pool, sleeping between retries. It is reported rather than left
	// as a gap, because a report that renormalizes the phases it knows
	// about would quietly hand that time to the network. Against a fast
	// endpoint it is often the largest phase, and that is the answer to
	// "why is this slower than the endpoint says it is".
	wire := s.dns + s.connect + s.tls + s.write + s.ttfb + s.body
	out := map[string]result.Phase{}
	for name, v := range map[string]int64{
		"dns": s.dns, "connect": s.connect, "tls": s.tls,
		"write": s.write, "ttfb": s.ttfb, "body": s.body,
		"client": s.total - wire,
	} {
		if v <= 0 {
			continue
		}
		out[name] = result.Phase{MeanNs: v / s.n, Share: float64(v) / float64(s.total)}
	}
	return out
}

// diagnose explains a cell's result while the numbers are still in hand.
// These are the observations an experienced engineer makes when reading an
// object-storage profile, and they are worth more than the numbers alone.
func diagnose(c *config.Config, cell *result.Cell) []string {
	var w []string

	if cell.Ops == 0 && cell.Errors > 0 {
		w = append(w, fmt.Sprintf("every operation failed (%s)", topCode(cell)))
		return w
	}
	if cell.Short {
		w = append(w, fmt.Sprintf("this cell ran for %s, under the %s needed to trust it; raise --objects or --duration",
			dur(cell.ElapsedNs), c.MinReliable))
	}
	if cell.Errors > 0 {
		pct := 100 * float64(cell.Errors) / float64(cell.Errors+cell.Ops)
		w = append(w, fmt.Sprintf("%.1f%% of operations failed (%s); the rates below describe only the ones that worked",
			pct, topCode(cell)))
	}
	if cell.Throttled > 0 {
		w = append(w, fmt.Sprintf("the endpoint asked for a slower rate %d times at %d concurrent %s; this is its rate limit, not a fault",
			cell.Throttled, cell.Concurrency, s3.OpLabel[cell.Op]))
	}
	// The single most common S3 client mistake.
	if cell.Requests > 4 && cell.ReuseRatio < 0.5 {
		w = append(w, fmt.Sprintf("only %.0f%% of requests reused a connection: this cell is measuring connection setup as much as storage. Raise --max-idle-conns above the concurrency (%d), and check nothing between here and the endpoint is closing connections",
			cell.ReuseRatio*100, cell.Concurrency))
	}
	if p, ok := cell.Phases["tls"]; ok && p.Share > 0.15 {
		w = append(w, fmt.Sprintf("%.0f%% of request time went on TLS handshakes; connections are not being kept alive", p.Share*100))
	}
	// Latency-bound or bandwidth-bound: the question that decides whether
	// to add concurrency or bigger parts. Which phase carries the payload
	// depends on the direction, so an upload is not judged by its response.
	if ttfb, ok := cell.Phases["ttfb"]; ok && cell.ObjectSize > 0 {
		data := cell.Phases[s3.DataPhase(cell.Op)]
		if ttfb.Share > 0.7 && data.Share < 0.2 {
			w = append(w, fmt.Sprintf("%.0f%% of the time was spent waiting for the endpoint and only %.0f%% moving data: this is latency-bound. More concurrency will help; larger objects or parts will not",
				ttfb.Share*100, data.Share*100))
		}
	}
	return w
}

func topCode(cell *result.Cell) string {
	best, n := "", int64(0)
	for k, v := range cell.ErrorCodes {
		if v > n {
			best, n = k, v
		}
	}
	if best == "" {
		return "no code"
	}
	return fmt.Sprintf("mostly %s", best)
}

func dur(ns int64) string { return units.Duration(ns) }

// hostFacts records the client machine. Against object storage the client
// is often the limit, so its CPU count and descriptor ceiling belong in the
// report rather than being guessed at afterwards.
func hostFacts() result.Host {
	h := result.Host{
		OS: runtime.GOOS, Arch: runtime.GOARCH, LogicalCPUs: runtime.NumCPU(),
	}
	h.Hostname, _ = os.Hostname()
	h.MemBytes = memBytes()
	h.MaxFDs = maxFDs()
	return h
}
