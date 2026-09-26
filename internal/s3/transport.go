package s3

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

// newTransport builds the HTTP transport both backends use, so a profile
// comparing them is comparing the clients and not two different pools.
func newTransport(cfg Config) *http.Transport {
	tr := new(http.Transport)
	ApplyTransport(tr, cfg)
	return tr
}

// ApplyTransport sets hector's transport settings on t. It assigns fields
// rather than replacing the struct, because an http.Transport holds a mutex
// and copying one is a data race waiting to happen -- which matters here
// because the SDK backend hands us a transport it already owns.
func ApplyTransport(t *http.Transport, cfg Config) {
	cfg = cfg.WithDefaults()
	t.Proxy = http.ProxyFromEnvironment
	t.DialContext = (&net.Dialer{
		Timeout:   cfg.DialTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext
	t.MaxIdleConns = cfg.MaxIdleConnsPerHost * 4
	t.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost
	t.MaxConnsPerHost = 0 // unbounded: the profile sets concurrency, not the pool
	t.IdleConnTimeout = 90 * time.Second
	t.TLSHandshakeTimeout = cfg.DialTimeout
	t.ResponseHeaderTimeout = cfg.ResponseTimeout
	t.ExpectContinueTimeout = 0 // no 100-continue: it adds a round trip per PUT
	t.DisableKeepAlives = cfg.DisableKeepAlives
	t.DisableCompression = true // object bytes are not text; gzip would lie
	t.ForceAttemptHTTP2 = cfg.ForceHTTP2
	t.WriteBufferSize = 64 << 10
	t.ReadBufferSize = 64 << 10
	if cfg.InsecureTLS {
		t.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
}
