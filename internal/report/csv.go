package report

import (
	"encoding/csv"
	"os"
	"strconv"

	"hector/internal/hist"
	"hector/internal/result"
)

// WriteCSV writes one row per cell, then one per phase, so a spreadsheet
// can pivot on either without the file being two files.
func WriteCSV(path string, runs ...*result.Result) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()

	w.Write([]string{"run_id", "label", "op", "object_size", "part_size", "concurrency",
		"ops", "requests", "bytes", "elapsed_ns", "bytes_per_sec", "ops_per_sec",
		"ttfb_p50_ns", "ttfb_p99_ns", "lat_p50_ns", "lat_p99_ns", "lat_p999_ns",
		"errors", "throttled", "retried", "reuse_ratio", "new_conns", "short", "warnings"})
	for _, r := range runs {
		for _, c := range r.Cells {
			w.Write([]string{r.RunID, r.Label, c.Op, i64(c.ObjectSize), i64(c.PartSize), itoa(c.Concurrency),
				i64(c.Ops), i64(c.Requests), i64(c.Bytes), i64(c.ElapsedNs),
				ff(c.BytesPerSec), ff(c.OpsPerSec),
				q(c.TTFB, 50), q(c.TTFB, 99), q(c.Latency, 50), q(c.Latency, 99), q(c.Latency, 999),
				i64(c.Errors), i64(c.Throttled), i64(c.Retried), ff(c.ReuseRatio), i64(c.NewConns),
				strconv.FormatBool(c.Short), join(c.Warnings)})
		}
	}
	w.Write(nil)
	w.Write([]string{"run_id", "op", "object_size", "part_size", "concurrency", "phase", "mean_ns", "share"})
	for _, r := range runs {
		for _, c := range r.Cells {
			for _, name := range []string{"dns", "connect", "tls", "write", "ttfb", "body", "client"} {
				p, ok := c.Phases[name]
				if !ok {
					continue
				}
				w.Write([]string{r.RunID, c.Op, i64(c.ObjectSize), i64(c.PartSize), itoa(c.Concurrency),
					name, i64(p.MeanNs), ff(p.Share)})
			}
		}
	}
	return w.Error()
}

func i64(v int64) string { return strconv.FormatInt(v, 10) }
func itoa(v int) string  { return strconv.Itoa(v) }
func ff(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}
func join(v []string) string {
	s := ""
	for i, x := range v {
		if i > 0 {
			s += " | "
		}
		s += x
	}
	return s
}

// q reads a percentile off a summary, or empty when nothing was timed.
func q(s *hist.Summary, p int) string {
	if s == nil {
		return ""
	}
	switch p {
	case 50:
		return ff(s.P50)
	case 99:
		return ff(s.P99)
	case 999:
		return ff(s.P999)
	}
	return ""
}
