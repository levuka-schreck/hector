// Package analysis turns a finished profile into findings: the things an
// experienced engineer would point out when reading it.
package analysis

import "hector/internal/result"

// Analyze is wired in by the command; the rules live in findings.go.
func Analyze(r *result.Result) []result.Finding { return findings(r) }
