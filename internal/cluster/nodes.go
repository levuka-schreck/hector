package cluster

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

// A node list names the machines that will drive load. Unlike a filesystem
// benchmark there is no per-node working directory or test file to name:
// every node profiles the same bucket, so a line is a host and, at most, a
// couple of settings that differ from the defaults.
//
//	# one node per line; blank lines and # comments are ignored
//	prof1.internal
//	user@prof2.internal
//	prof3.internal   exec=/opt/hector/bin/hector
//
// One setting is understood:
//
//	exec   path to the hector binary on that node (default "hector")
//
// Every node runs the same grid, because a cell merged from nodes that ran
// different concurrencies would have no honest label. A host may be listed
// once: running more load from one machine is what --concurrency is for,
// and a second agent on the same host would compete with the first for its
// connection pool and measure that instead.

// Node is one machine in the cluster.
type Node struct {
	Host string // may be user@host; handed to the launcher as it stands
	Exec string // path to hector on that node
	Line int    // line number in the file, for error messages
}

// Name is the host without any user@ part, for display.
func (n Node) Name() string {
	if _, h, ok := strings.Cut(n.Host, "@"); ok {
		return h
	}
	return n.Host
}

// ParseNodeFile reads a node list.
func ParseNodeFile(path string) ([]Node, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("node list: %w", err)
	}
	defer f.Close()

	var out []Node
	seen := map[string]int{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for line := 1; sc.Scan(); line++ {
		n, ok, err := parseNodeLine(sc.Text(), line)
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line, err)
		}
		if !ok {
			continue
		}
		if prev, dup := seen[n.Host]; dup {
			return nil, fmt.Errorf("%s line %d: %s is already listed on line %d; use --concurrency to put more load on one machine",
				path, line, n.Host, prev)
		}
		seen[n.Host] = line
		out = append(out, n)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s names no nodes", path)
	}
	return out, nil
}

// ParseNodeList builds the same thing from repeated --cluster-host flags,
// so a two-machine run needs no file at all.
func ParseNodeList(hosts []string) ([]Node, error) {
	var out []Node
	seen := map[string]int{}
	for i, h := range hosts {
		n, ok, err := parseNodeLine(h, i+1)
		if err != nil {
			return nil, fmt.Errorf("--cluster-host %q: %w", h, err)
		}
		if !ok {
			return nil, fmt.Errorf("--cluster-host %q names no host", h)
		}
		if _, dup := seen[n.Host]; dup {
			return nil, fmt.Errorf("--cluster-host %q was given twice", n.Host)
		}
		seen[n.Host] = i
		out = append(out, n)
	}
	return out, nil
}

func parseNodeLine(s string, line int) (Node, bool, error) {
	if i := strings.IndexByte(s, '#'); i >= 0 {
		s = s[:i]
	}
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return Node{}, false, nil
	}
	n := Node{Host: fields[0], Exec: "hector", Line: line}
	if strings.Contains(n.Host, "=") {
		return Node{}, false, fmt.Errorf("the first field must be a host, not a setting")
	}
	for _, f := range fields[1:] {
		k, v, ok := strings.Cut(f, "=")
		if !ok {
			return Node{}, false, fmt.Errorf("%q is not key=value; the only setting after a host is exec=/path/to/hector", f)
		}
		switch k {
		case "exec":
			if v == "" {
				return Node{}, false, fmt.Errorf("exec= needs a path")
			}
			n.Exec = v
		default:
			return Node{}, false, fmt.Errorf("unknown setting %q; a node line takes a host and, at most, exec=", k)
		}
	}
	return n, true, nil
}

// Names lists the nodes for a message.
func Names(nodes []Node) []string {
	out := make([]string, len(nodes))
	for i, n := range nodes {
		out[i] = n.Name()
	}
	return out
}
