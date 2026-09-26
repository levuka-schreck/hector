package report

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"html"
	"os"
	"strings"

	"hector/internal/result"
)

//go:embed assets/report.html
var reportTemplate string

// WriteHTML writes a self-contained interactive report. With more than one
// run the report opens with a run picker and compare view. The page makes
// no network requests, so it works on air-gapped lab machines.
func WriteHTML(path string, runs ...*result.Result) error {
	if len(runs) == 0 {
		return fmt.Errorf("no results to report")
	}
	payload := struct {
		Runs []*result.Result `json:"runs"`
	}{runs}
	// encoding/json escapes <, > and & so the payload cannot close the
	// script element it lives in.
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	page := strings.Replace(reportTemplate, "/*HECTOR_DATA*/{}", string(data), 1)
	page = strings.Replace(page, "<!--HECTOR_TITLE-->", html.EscapeString(Title(runs[0])), 1)
	return os.WriteFile(path, []byte(page), 0o644)
}

// Title names a run for headings and window titles.
func Title(r *result.Result) string {
	if r.Label != "" {
		return r.Label
	}
	e := r.Endpoint
	if e.Bucket != "" {
		return e.Bucket + " at " + hostOf(e.Endpoint)
	}
	if e.Endpoint != "" {
		return hostOf(e.Endpoint)
	}
	return "hector profile"
}
