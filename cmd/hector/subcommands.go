package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"hector/internal/compare"
	"hector/internal/report"
	"hector/internal/result"
)

// cmdReport re-renders saved profiles. Several open in compare view.
func cmdReport(args []string) int {
	var paths []string
	out, csvPath := "", ""
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-o", "--html", "--out":
			if i+1 >= len(args) {
				return fail(2, "report: %s needs a file", args[i])
			}
			i++
			out = args[i]
		case "--csv":
			if i+1 >= len(args) {
				return fail(2, "report: --csv needs a file")
			}
			i++
			csvPath = args[i]
		case "-h", "--help":
			fmt.Println("hector report RUN.json... [-o report.html] [--csv FILE]")
			return 0
		default:
			paths = append(paths, args[i])
		}
	}
	if len(paths) == 0 {
		return fail(2, "report: name at least one saved profile")
	}
	var runs []*result.Result
	for _, p := range paths {
		r, err := result.Load(p)
		if err != nil {
			return fail(1, "%v", err)
		}
		runs = append(runs, r)
	}
	if out == "" && csvPath == "" {
		out = strings.TrimSuffix(paths[0], ".json") + ".html"
	}
	var wrote []string
	if out != "" {
		if err := report.WriteHTML(out, runs...); err != nil {
			return fail(1, "%v", err)
		}
		wrote = append(wrote, out)
	}
	if csvPath != "" {
		if err := report.WriteCSV(csvPath, runs...); err != nil {
			return fail(1, "%v", err)
		}
		wrote = append(wrote, csvPath)
	}
	fmt.Printf("Wrote %s\n", joinAnd(wrote))
	return 0
}

// cmdCompare reports what changed between two profiles, and can fail a
// build on a regression.
func cmdCompare(args []string) int {
	var paths []string
	threshold := 5.0
	htmlOut := ""
	gate := false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--threshold":
			if i+1 >= len(args) {
				return fail(2, "compare: --threshold needs a percentage")
			}
			i++
			v, err := strconv.ParseFloat(args[i], 64)
			if err != nil {
				return fail(2, "compare: --threshold %q is not a number", args[i])
			}
			threshold = v
		case "--html":
			if i+1 >= len(args) {
				return fail(2, "compare: --html needs a file")
			}
			i++
			htmlOut = args[i]
		case "--fail-on-regression":
			gate = true
		case "-h", "--help":
			fmt.Println("hector compare BASE.json NEW.json [--threshold PCT] [--html FILE] [--fail-on-regression]")
			return 0
		default:
			paths = append(paths, args[i])
		}
	}
	if len(paths) != 2 {
		return fail(2, "compare: name exactly two saved profiles")
	}
	base, err := result.Load(paths[0])
	if err != nil {
		return fail(1, "%v", err)
	}
	newer, err := result.Load(paths[1])
	if err != nil {
		return fail(1, "%v", err)
	}
	d := compare.Compare(base, newer, threshold)
	compare.Write(os.Stdout, d)
	if htmlOut != "" {
		if err := report.WriteHTML(htmlOut, base, newer); err != nil {
			return fail(1, "%v", err)
		}
		fmt.Printf("\nWrote %s\n", htmlOut)
	}
	if gate && d.Regressions > 0 {
		return fail(1, "%d of %d comparable cells regressed by more than %.0f%%", d.Regressions, d.Compared, threshold)
	}
	return 0
}
