package analysis

import (
	"fmt"
	"sort"

	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/units"
)

func findings(r *result.Result) []result.Finding {
	var out []result.Finding
	add := func(sev, title, detail string) {
		out = append(out, result.Finding{Severity: sev, Title: title, Detail: detail})
	}
	if len(r.Cells) == 0 {
		return nil
	}

	// Connection reuse, profile-wide. The most common reason S3 numbers
	// are wrong, and the easiest to fix.
	if r.Totals.ReuseRatio < 0.8 && r.Totals.Requests > 20 && !r.Config.DisableKeepAlives {
		add("warning", "Connections were not being reused.",
			fmt.Sprintf("Only %.0f%% of %d requests got an existing connection, so much of what is measured here is DNS, TCP and TLS setup rather than storage. Raise --max-idle-conns above the highest concurrency (%d), and check whether a proxy or load balancer between here and the endpoint is closing connections.",
				r.Totals.ReuseRatio*100, r.Totals.Requests, maxConc(r)))
	}
	// Throttling.
	if r.Totals.Throttled > 0 {
		when := throttleOnset(r)
		add("warning", "The endpoint asked for a slower rate.",
			fmt.Sprintf("%d responses were 503 SlowDown or 429. %s This is the endpoint's rate limit, not a fault: it is the most useful number in the profile if you are sizing a workload. Retrying hides it, which is why --retries defaults to 0.",
				r.Totals.Throttled, when))
	}
	// Errors.
	if r.Totals.Errors > 0 {
		add("warning", "Some operations failed.",
			fmt.Sprintf("%d of %d operations failed (%s). The rates reported describe only the ones that succeeded, so read them alongside the failure count rather than on their own.",
				r.Totals.Errors, r.Totals.Errors+r.Totals.Ops, codeSummary(r)))
	}
	// Latency-bound versus bandwidth-bound: what to change next.
	if b := boundBy(r); b != "" {
		add("notice", b, boundDetail(r))
	}
	// Scaling: where does adding concurrency stop helping?
	for _, op := range r.OpsPresent() {
		if f := scaling(r, op); f != nil {
			out = append(out, *f)
		}
	}
	// Part size, when multipart was swept.
	if f := partSize(r); f != nil {
		out = append(out, *f)
	}
	// Time the client spent off the wire. Against a fast endpoint this is
	// routinely the largest phase, and it is the one thing a profile of
	// "the endpoint" can be most wrong about.
	if share, op := clientBound(r); share > 0.3 {
		add("notice", "Much of each operation was spent inside the client, not on the wire.",
			fmt.Sprintf("On %s, %.0f%% of the time went on signing, marshalling, waiting for a connection from the pool and sleeping between retries rather than on the network. %s The endpoint is faster than these numbers make it look.",
				s3.OpLabel[op], share*100, clientAdvice(r)))
	}
	// The client may be the limit rather than the endpoint.
	if maxConc(r) > 4*r.Host.LogicalCPUs {
		add("notice", "Concurrency is well above this machine's CPU count.",
			fmt.Sprintf("The profile ran up to %d concurrent operations on %d CPU. For small objects that makes the client the bottleneck rather than the endpoint; the throughput ceiling you see may be this machine's. Profile from more than one client with --cluster to be sure.",
				maxConc(r), r.Host.LogicalCPUs))
	}
	if r.Config.SignPayload {
		add("notice", "Payloads were signed.",
			"--sign-payload hashes every uploaded byte with SHA-256 on this machine before sending it. That cost is the client's, not the endpoint's, and it is included in the upload rates here.")
	}
	if r.Endpoint.TLS == false {
		add("info", "This profile ran over plain HTTP.",
			"No TLS handshake cost is included, and the numbers will be optimistic against any endpoint you would really reach over HTTPS.")
	}
	return out
}

func maxConc(r *result.Result) int {
	n := 0
	for _, c := range r.Cells {
		if c.Concurrency > n {
			n = c.Concurrency
		}
	}
	return n
}

func codeSummary(r *result.Result) string {
	total := map[string]int64{}
	for _, c := range r.Cells {
		for k, v := range c.ErrorCodes {
			total[k] += v
		}
	}
	type kv struct {
		k string
		v int64
	}
	var all []kv
	for k, v := range total {
		all = append(all, kv{k, v})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].v > all[j].v })
	s := ""
	for i, x := range all {
		if i == 3 {
			s += ", ..."
			break
		}
		if i > 0 {
			s += ", "
		}
		s += fmt.Sprintf("%s x%d", x.k, x.v)
	}
	return s
}

// throttleOnset names the concurrency where throttling started, which is
// the number worth knowing.
func throttleOnset(r *result.Result) string {
	best := 0
	for _, c := range r.Cells {
		if c.Throttled > 0 && (best == 0 || c.Concurrency < best) {
			best = c.Concurrency
		}
	}
	if best == 0 {
		return ""
	}
	return fmt.Sprintf("It began at %d concurrent operations.", best)
}

// clientBound finds the operation losing the most time off the wire, and how
// much. Metadata operations are where it shows up first, because there are
// no bytes to hide it behind.
func clientBound(r *result.Result) (float64, string) {
	best, op := 0.0, ""
	for _, c := range r.Cells {
		if c.Short || c.Ops == 0 {
			continue
		}
		if p, ok := c.Phases["client"]; ok && p.Share > best {
			best, op = p.Share, c.Op
		}
	}
	return best, op
}

// clientAdvice names the likeliest cause that this profile can see.
func clientAdvice(r *result.Result) string {
	switch {
	case r.Config.SignPayload:
		return "Signing payloads is part of that: --sign-payload hashes every byte before it is sent."
	case r.Config.Client == "sdk":
		return "That is the SDK's own overhead per call; --client raw measures the same endpoint without it."
	case maxConc(r) > 4*r.Host.LogicalCPUs:
		return fmt.Sprintf("With %d concurrent operations on %d CPU, much of it is likely time queued behind other goroutines.",
			maxConc(r), r.Host.LogicalCPUs)
	}
	return "Against a loopback or a very close endpoint this is normal and says more about the client than the storage."
}

// boundBy decides whether the profile is waiting or moving data.
func boundBy(r *result.Result) string {
	var ttfb, body float64
	var n int
	for _, c := range r.Cells {
		if c.Short || c.Ops == 0 {
			continue
		}
		t, okT := c.Phases["ttfb"]
		if !okT {
			continue
		}
		ttfb += t.Share
		body += c.Phases[s3.DataPhase(c.Op)].Share
		n++
	}
	if n == 0 {
		return ""
	}
	ttfb, body = ttfb/float64(n), body/float64(n)
	switch {
	case ttfb > 0.6:
		return "This endpoint is latency-bound at these sizes."
	case body > 0.6:
		return "This endpoint is bandwidth-bound at these sizes."
	}
	return ""
}

func boundDetail(r *result.Result) string {
	var ttfb, body float64
	var n int
	for _, c := range r.Cells {
		if t, ok := c.Phases["ttfb"]; ok {
			ttfb += t.Share
			body += c.Phases[s3.DataPhase(c.Op)].Share
			n++
		}
	}
	if n > 0 {
		ttfb, body = ttfb/float64(n)*100, body/float64(n)*100
	}
	if ttfb > body {
		return fmt.Sprintf("On average %.0f%% of each request was spent waiting for the endpoint and %.0f%% moving data. Adding concurrency will raise aggregate throughput; larger objects or parts will not, because the time is going on round trips rather than bytes.", ttfb, body)
	}
	return fmt.Sprintf("On average %.0f%% of each request was spent moving data and %.0f%% waiting for the first byte. The pipe is the limit, so more concurrency will not help much; larger parts and fewer round trips will.", body, ttfb)
}

// scaling finds where extra concurrency stops paying for an operation.
//
// What "paying" means depends on the operation. HEAD, DELETE, COPY and LIST
// move no payload worth speaking of, so their byte rate is zero however
// well they scale; rating them by it would report every one of them as
// peaking at zero. They are rated by operations per second instead, which
// is the thing anyone running them actually wants more of.
func scaling(r *result.Result, op string) *result.Finding {
	type pt struct {
		conc int
		rate float64
	}
	byBytes := s3.Writes(op) || op == s3.OpGet || op == s3.OpRange
	var pts []pt
	for _, c := range r.Cells {
		if c.Op == op && !c.Short && c.Ops > 0 {
			rate := c.OpsPerSec
			if byBytes {
				rate = c.BytesPerSec
			}
			pts = append(pts, pt{c.Concurrency, rate})
		}
	}
	if len(pts) < 3 {
		return nil
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].conc < pts[j].conc })
	best, bestAt := 0.0, 0
	for _, p := range pts {
		if p.rate > best {
			best, bestAt = p.rate, p.conc
		}
	}
	if best <= 0 {
		return nil
	}
	show := func(v float64) string {
		if byBytes {
			return units.Rate(v)
		}
		return fmt.Sprintf("%s operations per second", units.Count(v))
	}
	what := "Throughput"
	if !byBytes {
		what = "The rate"
	}
	top := pts[len(pts)-1]
	if bestAt == top.conc {
		return &result.Finding{Severity: "info", Op: op,
			Title: fmt.Sprintf("%s was still scaling at %d concurrent.", s3.OpLabel[op], top.conc),
			Detail: fmt.Sprintf("%s peaked at the highest concurrency profiled (%s). The endpoint has more to give; profile higher to find its ceiling.",
				what, show(best))}
	}
	return &result.Finding{Severity: "info", Op: op,
		Title: fmt.Sprintf("%s peaked at %d concurrent.", s3.OpLabel[op], bestAt),
		Detail: fmt.Sprintf("%s reached %s at %d concurrent and was %s at %d. Beyond the peak, extra concurrency adds queueing rather than throughput.",
			what, show(best), bestAt, show(top.rate), top.conc)}
}

// partSize reports the best part size, when more than one was profiled.
func partSize(r *result.Result) *result.Finding {
	type pt struct {
		part int64
		bps  float64
		size int64
	}
	var pts []pt
	for _, c := range r.Cells {
		if c.Op == s3.OpMultipart && c.PartSize > 0 && !c.Short && c.Ops > 0 {
			pts = append(pts, pt{c.PartSize, c.BytesPerSec, c.ObjectSize})
		}
	}
	if len(pts) < 2 {
		return nil
	}
	seen := map[int64]bool{}
	for _, p := range pts {
		seen[p.part] = true
	}
	if len(seen) < 2 {
		return nil
	}
	best := pts[0]
	worst := pts[0]
	for _, p := range pts {
		if p.bps > best.bps {
			best = p
		}
		if p.bps < worst.bps {
			worst = p
		}
	}
	gain := 0.0
	if worst.bps > 0 {
		gain = (best.bps/worst.bps - 1) * 100
	}
	return &result.Finding{Severity: "notice", Op: s3.OpMultipart,
		Title: fmt.Sprintf("%s parts were the fastest for multipart uploads.", units.Short(best.part)),
		Detail: fmt.Sprintf("At %s objects, %s parts reached %s against %s for %s parts, a difference of %.0f%%. Part size decides how many round trips an upload costs and how much a retry has to resend.",
			units.Short(best.size), units.Short(best.part), units.Rate(best.bps),
			units.Rate(worst.bps), units.Short(worst.part), gain)}
}
