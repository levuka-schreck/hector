package s3

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Probe checks the endpoint before a profile starts and records what it
// learned. Finding out that the bucket does not exist after a ten-minute
// run is the kind of thing a profiler should never do to anyone.
func (r *Raw) Probe(ctx context.Context) (EndpointInfo, error) {
	info := EndpointInfo{
		Endpoint: r.base.String(), Bucket: r.cfg.Bucket, Region: r.cfg.Region,
		PathStyle: r.cfg.PathStyle, TLS: r.base.Scheme == "https", Client: r.Name(),
	}
	host := r.base.Hostname()
	if !r.cfg.PathStyle {
		host = r.cfg.Bucket + "." + host
	}
	if ips, err := net.DefaultResolver.LookupHost(ctx, host); err == nil {
		info.ResolvedIPs = ips
		if len(info.ResolvedIPs) > 8 {
			info.ResolvedIPs = info.ResolvedIPs[:8]
		}
	}

	// A zero-key listing is the cheapest call that proves both that the
	// endpoint answers and that the credentials can see the bucket.
	q := url.Values{"list-type": {"2"}, "max-keys": {"0"}}
	u := r.urlFor("", q)
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return info, err
	}
	req.Header.Set("User-Agent", r.cfg.UserAgent)
	r.signer.Sign(req, r.creds, "", time.Now())

	t := newTracer()
	start := time.Now()
	resp, err := r.hc.Do(t.attach(req))
	if err != nil {
		return info, fmt.Errorf("cannot reach %s: %w", u, err)
	}
	defer resp.Body.Close()
	t.headersDone()
	body := drain(resp.Body, 1<<20)
	info.RTTNs = time.Since(start).Nanoseconds()

	info.HTTPVersion = resp.Proto
	info.Server = resp.Header.Get("Server")
	info.RequestIDs = resp.Header.Get("x-amz-request-id") != "" || resp.Header.Get("x-amz-id-2") != ""
	info.Flavour = flavour(resp)
	if cs := t.tlsInfo(); cs != nil {
		info.TLSVersion = tlsName(cs.Version)
		info.TLSCipher = cipherName(cs.CipherSuite)
	}
	if resp.StatusCode >= 300 {
		e := parseError(resp, body)
		e.Op = "probe"
		switch {
		case e.Status == 404:
			return info, fmt.Errorf("bucket %q does not exist at %s (%s)", r.cfg.Bucket, r.base.Host, e.Code)
		case e.Status == 403:
			return info, fmt.Errorf("access denied to bucket %q: check the credentials and the region (%s)", r.cfg.Bucket, e.Code)
		case e.Status == 301 || e.Code == "PermanentRedirect":
			return info, fmt.Errorf("bucket %q is not in region %q; the endpoint redirected. Set --region, or --path-style for a non-AWS endpoint", r.cfg.Bucket, r.cfg.Region)
		}
		return info, e
	}
	return info, nil
}

func drain(r interface{ Read([]byte) (int, error) }, limit int64) []byte {
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	var total int64
	for total < limit {
		n, err := r.Read(tmp)
		buf = append(buf, tmp[:n]...)
		total += int64(n)
		if err != nil {
			break
		}
	}
	return buf
}

// flavour guesses the implementation from its response headers. It is only
// used to label the report, never to change behaviour.
func flavour(resp *http.Response) string {
	srv := resp.Header.Get("Server")
	switch {
	case strings.Contains(srv, "MinIO"):
		return "MinIO"
	case strings.Contains(srv, "Ceph") || resp.Header.Get("x-rgw-object-count") != "":
		return "Ceph RGW"
	case strings.Contains(strings.ToLower(srv), "amazons3"):
		return "AWS S3"
	case resp.Header.Get("x-amz-request-id") != "" && resp.Header.Get("x-amz-id-2") != "":
		return "AWS S3 or compatible"
	case srv != "":
		return srv
	}
	return ""
}

func tlsName(v uint16) string {
	switch v {
	case 0x0301:
		return "TLS 1.0"
	case 0x0302:
		return "TLS 1.1"
	case 0x0303:
		return "TLS 1.2"
	case 0x0304:
		return "TLS 1.3"
	}
	return fmt.Sprintf("0x%04x", v)
}

func cipherName(id uint16) string {
	for _, cs := range tlsCipherSuites() {
		if cs.ID == id {
			return cs.Name
		}
	}
	return fmt.Sprintf("0x%04x", id)
}
