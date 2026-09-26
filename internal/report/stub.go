package report

import (
	"fmt"
	"io"
	"strings"

	"hector/internal/s3"
	"hector/internal/units"
)

// WriteEndpoint prints what a probe learned, for `hector endpoint`.
func WriteEndpoint(w io.Writer, e s3.EndpointInfo, clientDesc string) {
	row := func(k, v string) {
		if v != "" {
			fmt.Fprintf(w, "  %-12s %s\n", k, v)
		}
	}
	row("Endpoint", e.Endpoint)
	row("Bucket", e.Bucket)
	row("Region", e.Region)
	style := "virtual-host style"
	if e.PathStyle {
		style = "path-style"
	}
	row("Addressing", style)
	row("Implementation", e.Flavour)
	row("HTTP", e.HTTPVersion)
	if e.TLS {
		row("TLS", strings.TrimSpace(e.TLSVersion+" "+e.TLSCipher))
	} else {
		row("TLS", "none (plain HTTP)")
	}
	if len(e.ResolvedIPs) > 0 {
		row("Resolves to", strings.Join(e.ResolvedIPs, ", "))
	}
	if e.RTTNs > 0 {
		row("Round trip", units.Duration(e.RTTNs)+" for a bodyless request")
	}
	row("Request IDs", map[bool]string{true: "yes", false: "no"}[e.RequestIDs])
	row("Client", clientDesc)
}
