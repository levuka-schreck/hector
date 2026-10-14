// Package report renders a profile: a text stream while it runs, and an
// interactive HTML report afterwards.
package report

import (
	"fmt"
	"io"
	"runtime"
	"sort"
	"strings"
	"time"

	"hector/internal/config"
	"hector/internal/hist"
	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/units"
)

// Platform is the os-arch this build runs on.
func Platform() string { return runtime.GOOS + "-" + runtime.GOARCH }

// Text streams a profile to a terminal as it runs.
type Text struct {
	W   io.Writer
	Cfg *config.Config
}

// Begin prints what is about to happen and what it will run against.
func (t *Text) Begin(r *result.Result) {
	w := t.W
	c := t.Cfg
	fmt.Fprintf(w, "hector %s: profiling %s\n\n", r.Tool.Version, endpointLine(r))
	e := r.Endpoint
	fmt.Fprintf(w, "  Endpoint   %s\n", e.Endpoint)
	line := []string{"bucket " + e.Bucket, "region " + e.Region}
	if e.PathStyle {
		line = append(line, "path-style")
	}
	if e.Flavour != "" {
		line = append(line, e.Flavour)
	}
	if e.HTTPVersion != "" {
		line = append(line, e.HTTPVersion)
	}
	if e.TLSVersion != "" {
		line = append(line, e.TLSVersion)
	}
	fmt.Fprintf(w, "             %s\n", strings.Join(line, ", "))
	if len(e.ResolvedIPs) > 0 {
		fmt.Fprintf(w, "             resolves to %s\n", strings.Join(e.ResolvedIPs, ", "))
	}
	if e.RTTNs > 0 {
		fmt.Fprintf(w, "             a bodyless round trip takes %s, which is this profile's latency floor\n",
			units.Duration(e.RTTNs))
	}
	fmt.Fprintf(w, "  Client     %s\n", clientLine(r))
	fmt.Fprintf(w, "  Host       %s, %d CPU\n", r.Host.Hostname, r.Host.LogicalCPUs)
	// In a cluster this machine did none of the I/O, so the nodes that did
	// are named here along with the clock offset between them: an
	// aggregate rate is only meaningful if the windows really overlapped.
	for i, n := range r.Nodes {
		label := "  Nodes      "
		if i > 0 {
			label = "             "
		}
		parts := []string{n.Name, n.Platform}
		if n.CPUs > 0 {
			parts = append(parts, fmt.Sprintf("%d CPU", n.CPUs))
		}
		if n.Workers > 0 {
			parts = append(parts, fmt.Sprintf("%d concurrent", n.Workers))
		}
		skew := n.ClockSkewNs
		if skew < 0 {
			skew = -skew
		}
		if skew > int64(time.Millisecond) {
			parts = append(parts, "clock "+units.Duration(skew)+" off")
		}
		fmt.Fprintf(w, "%s%s\n", label, strings.Join(parts, ", "))
	}
	fmt.Fprintf(w, "  Data       %s\n", r.Pattern)
	fmt.Fprintf(w, "  Grid       %s%s\n", gridLine(c), clusterGrid(r))
	fmt.Fprintln(w)
	t.header()
}

func (t *Text) header() {
	if t.showClass() {
		fmt.Fprintf(t.W, "%-14s %-13s %9s %6s %10s %10s %9s %9s %6s %s\n",
			"operation", "tier", "size", "conc", "throughput", "ops/s",
			"ttfb p50", "ttfb p99", "reuse", "notes")
		fmt.Fprintln(t.W, strings.Repeat("-", 114))
		return
	}
	fmt.Fprintf(t.W, "%-14s %9s %6s %10s %10s %9s %9s %6s %s\n",
		"operation", "size", "conc", "throughput", "ops/s", "ttfb p50", "ttfb p99", "reuse", "notes")
	fmt.Fprintln(t.W, strings.Repeat("-", 100))
}

// showClass reports whether the tier is worth a column. One tier is already
// named in the header, so repeating it on every row says nothing.
func (t *Text) showClass() bool {
	return t.Cfg != nil && len(t.Cfg.StorageClasses) > 1
}

// Cell prints one measured point as soon as it is done.
func (t *Text) Cell(c *result.Cell) {
	name := s3.OpLabel[c.Op]
	if c.Op == s3.OpMultipart && c.PartSize > 0 {
		name = fmt.Sprintf("MPU/%s", units.Short(c.PartSize))
	}
	var notes []string
	if c.Errors > 0 {
		notes = append(notes, fmt.Sprintf("%d failed", c.Errors))
	}
	if c.Throttled > 0 {
		notes = append(notes, fmt.Sprintf("%d throttled", c.Throttled))
	}
	if c.Short {
		notes = append(notes, "too short")
	}
	rate := units.Rate(c.BytesPerSec)
	if !movesData(c.Op) {
		rate = "\u2013" // HEAD, DELETE and COPY move no payload
	}
	if t.showClass() {
		fmt.Fprintf(t.W, "%-14s %-13s %9s %6d %10s %10s %9s %9s %5.0f%% %s\n",
			name, classLabel(c.StorageClass), units.Short(c.ObjectSize), c.Concurrency,
			rate, trim(c.OpsPerSec),
			pct(c.TTFB, 50), pct(c.TTFB, 99), c.ReuseRatio*100,
			strings.Join(notes, ", "))
	} else {
		fmt.Fprintf(t.W, "%-14s %9s %6d %10s %10s %9s %9s %5.0f%% %s\n",
			name, units.Short(c.ObjectSize), c.Concurrency,
			rate, trim(c.OpsPerSec),
			pct(c.TTFB, 50), pct(c.TTFB, 99), c.ReuseRatio*100,
			strings.Join(notes, ", "))
	}
	// Per node, when there is more than one. A total that came mostly from
	// one machine is not the endpoint's ceiling, and this is where that
	// shows.
	if len(c.Nodes) > 1 {
		for _, n := range c.Nodes {
			nrate := units.Rate(n.BytesPerSec)
			if !movesData(c.Op) {
				nrate = "\u2013"
			}
			extra := ""
			if n.Errors > 0 {
				extra = fmt.Sprintf("  %d failed", n.Errors)
			}
			fmt.Fprintf(t.W, "  %-12s %9s %6s %10s %10s%s\n",
				n.Name, "", "", nrate, trim(n.OpsPerSec), extra)
		}
	}
	for _, msg := range c.Warnings {
		fmt.Fprintf(t.W, "    note: %s\n", wrap(msg, 92, "          "))
	}
}

// clusterGrid says how much load the cluster produced in total, since the
// concurrency column is what each node ran rather than the whole cluster.
// classLabel shortens a tier for the table: the full names are long enough
// to double the width of a row.
func classLabel(class string) string {
	if class == "" {
		return "default"
	}
	return strings.NewReplacer(
		"INTELLIGENT_TIERING", "INTELLIGENT",
		"REDUCED_REDUNDANCY", "REDUCED_RED",
		"EXPRESS_ONEZONE", "EXPRESS_1Z",
	).Replace(class)
}

func clusterGrid(r *result.Result) string {
	if len(r.Nodes) < 2 {
		return ""
	}
	return fmt.Sprintf(", on each of %d nodes", len(r.Nodes))
}

// Warn prints a profile-level warning.
func (t *Text) Warn(msg string) {
	fmt.Fprintf(t.W, "  warning: %s\n", wrap(msg, 92, "           "))
}

// End prints the totals and the findings.
func (t *Text) End(r *result.Result) {
	w := t.W
	fmt.Fprintln(w)
	tot := r.Totals
	fmt.Fprintf(w, "%d operations, %d requests, %s moved in %s\n",
		tot.Ops, tot.Requests, units.Human(tot.Bytes), units.Duration(tot.WallNs))
	line := fmt.Sprintf("%.0f%% of requests reused a connection", tot.ReuseRatio*100)
	if tot.Errors > 0 {
		line += fmt.Sprintf(", %d failed", tot.Errors)
	}
	if tot.Throttled > 0 {
		line += fmt.Sprintf(", %d throttled", tot.Throttled)
	}
	if tot.Retried > 0 {
		line += fmt.Sprintf(", %d retried", tot.Retried)
	}
	fmt.Fprintln(w, line)

	if len(r.Findings) > 0 {
		fmt.Fprintln(w, "\nFindings:")
		for _, f := range r.Findings {
			tag := map[string]string{"warning": "[warning] ", "notice": "[note] "}[f.Severity]
			fmt.Fprintf(w, "  %s%s\n", tag, f.Title)
			fmt.Fprintf(w, "      %s\n", wrap(f.Detail, 76, "      "))
		}
	}
	if r.Interrupted {
		fmt.Fprintln(w, "\nThe profile was interrupted; the results above are what completed.")
	}
}

// Progress is the quiet reporter: one line per cell on stderr.
type Progress struct {
	W     io.Writer
	Cfg   *config.Config
	total int
	done  int
}

func (p *Progress) Begin(r *result.Result) {
	p.total = len(p.Cfg.Points())
	fmt.Fprintf(p.W, "hector %s: %s, %d cells\n", r.Tool.Version, endpointLine(r), p.total)
}

func (p *Progress) Cell(c *result.Cell) {
	p.done++
	fmt.Fprintf(p.W, "\r  %d/%d  %s %s x%d: %s      ",
		p.done, p.total, s3.OpLabel[c.Op], units.Short(c.ObjectSize), c.Concurrency,
		units.Rate(c.BytesPerSec))
}

func (p *Progress) Warn(msg string) { fmt.Fprintf(p.W, "\n  warning: %s\n", msg) }

func (p *Progress) End(r *result.Result) {
	fmt.Fprintf(p.W, "\rFinished in %s: %d operations, %s moved%s\n",
		units.Duration(r.Totals.WallNs), r.Totals.Ops, units.Human(r.Totals.Bytes),
		strings.Repeat(" ", 20))
	for _, f := range r.Findings {
		if f.Severity != "info" {
			fmt.Fprintf(p.W, "  [%s] %s\n", f.Severity, f.Title)
		}
	}
}

func endpointLine(r *result.Result) string {
	e := r.Endpoint
	s := e.Bucket + " at " + hostOf(e.Endpoint)
	if e.Flavour != "" {
		s += " (" + e.Flavour + ")"
	}
	return s
}

func hostOf(u string) string {
	s := strings.TrimPrefix(strings.TrimPrefix(u, "https://"), "http://")
	if i := strings.IndexByte(s, '/'); i >= 0 {
		s = s[:i]
	}
	return s
}

func clientLine(r *result.Result) string {
	c := r.Config
	parts := []string{r.Endpoint.Client}
	parts = append(parts, fmt.Sprintf("%d idle conns/host", c.MaxIdleConnsPerHost))
	if c.DisableKeepAlives {
		parts = append(parts, "keep-alive off")
	}
	if c.MaxAttempts > 1 {
		parts = append(parts, fmt.Sprintf("up to %d attempts", c.MaxAttempts))
	} else {
		parts = append(parts, "no retries")
	}
	if c.SignPayload {
		parts = append(parts, "signed payloads")
	}
	return strings.Join(parts, ", ")
}

func gridLine(c *config.Config) string {
	var ops []string
	for _, op := range c.Ops {
		ops = append(ops, s3.OpLabel[op])
	}
	s := fmt.Sprintf("%s x %s x %s concurrent",
		strings.Join(ops, "+"), sizes(c.ObjectSizes), ints(c.Concurrency))
	if len(c.StorageClasses) > 0 {
		s += " x " + strings.Join(c.StorageClasses, "+")
	}
	for _, op := range c.Ops {
		if op == s3.OpMultipart && len(c.PartSizes) > 1 {
			s += fmt.Sprintf(" x %s parts", sizes(c.PartSizes))
			break
		}
	}
	if c.Duration > 0 {
		s += fmt.Sprintf(", %s per cell", c.Duration)
	} else {
		s += fmt.Sprintf(", %d objects per worker", c.Objects)
	}
	return s
}

func sizes(v []int64) string {
	out := make([]string, len(v))
	for i, x := range v {
		out[i] = units.Short(x)
	}
	return strings.Join(out, ",")
}

func ints(v []int) string {
	out := make([]string, len(v))
	for i, x := range v {
		out[i] = fmt.Sprint(x)
	}
	return strings.Join(out, ",")
}

// pct reads a percentile off a summary, or a dash when nothing was timed.
func pct(s *hist.Summary, q int) string {
	if s == nil {
		return "-"
	}
	switch q {
	case 50:
		return units.Duration(int64(s.P50))
	case 90:
		return units.Duration(int64(s.P90))
	case 99:
		return units.Duration(int64(s.P99))
	case 999:
		return units.Duration(int64(s.P999))
	}
	return units.Duration(s.MaxNs)
}

func trim(v float64) string {
	switch {
	case v >= 1000:
		return fmt.Sprintf("%.0f", v)
	case v >= 10:
		return fmt.Sprintf("%.1f", v)
	}
	return fmt.Sprintf("%.2f", v)
}

// wrap breaks a long note so a terminal stays readable.
func wrap(s string, width int, indent string) string {
	words := strings.Fields(s)
	var lines []string
	cur := ""
	for _, w := range words {
		if cur == "" {
			cur = w
			continue
		}
		if len(cur)+1+len(w) > width {
			lines = append(lines, cur)
			cur = w
			continue
		}
		cur += " " + w
	}
	if cur != "" {
		lines = append(lines, cur)
	}
	return strings.Join(lines, "\n"+indent)
}

// SortCells puts cells in a stable order for output.
func SortCells(cells []result.Cell) {
	rank := map[string]int{}
	for i, op := range s3.AllOps {
		rank[op] = i
	}
	sort.SliceStable(cells, func(i, j int) bool {
		a, b := cells[i], cells[j]
		if a.Concurrency != b.Concurrency {
			return a.Concurrency < b.Concurrency
		}
		if a.ObjectSize != b.ObjectSize {
			return a.ObjectSize < b.ObjectSize
		}
		if rank[a.Op] != rank[b.Op] {
			return rank[a.Op] < rank[b.Op]
		}
		return a.PartSize < b.PartSize
	})
}

// movesData reports whether an operation's byte rate means anything. HEAD,
// DELETE and COPY move metadata or move data server-side, so for them
// operations per second is the measure that matters.
func movesData(op string) bool {
	switch op {
	case s3.OpHead, s3.OpDelete, s3.OpCopy:
		return false
	}
	return true
}
