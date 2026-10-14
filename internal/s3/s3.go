// Package s3 talks to an S3 endpoint and reports what each request cost,
// broken into the phases that decide object-storage performance.
//
// Two backends implement Client: "raw" speaks HTTP directly and measures the
// service, and "sdk" (build tag `sdk`) goes through the AWS SDK and measures
// what an application using it would see. They are deliberately separate:
// the SDK's own retry and pooling layers are part of what you may want to
// measure, or part of what you may want out of the way.
package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// Op names an operation. These are the units a profile is made of.
const (
	OpPut       = "put"
	OpMultipart = "multipart"
	OpGet       = "get"
	OpRange     = "range"
	OpHead      = "head"
	OpList      = "list"
	OpDelete    = "delete"
	OpCopy      = "copy"
)

// AllOps is every operation, in the order a lifecycle runs them.
var AllOps = []string{OpPut, OpMultipart, OpGet, OpRange, OpHead, OpList, OpCopy, OpDelete}

// OpLabel is how an operation is named in reports.
var OpLabel = map[string]string{
	OpPut: "PUT", OpMultipart: "Multipart PUT", OpGet: "GET", OpRange: "Ranged GET",
	OpHead: "HEAD", OpList: "LIST", OpDelete: "DELETE", OpCopy: "COPY",
}

// Writes reports whether an operation puts data on the endpoint.
func Writes(op string) bool { return op == OpPut || op == OpMultipart || op == OpCopy }

// DataPhase names the phase in which an operation's payload crosses the
// wire. For an upload that is sending the request; for a download it is
// reading the response. Confusing the two makes an upload look as though it
// moved no data at all.
func DataPhase(op string) string {
	if op == OpPut || op == OpMultipart {
		return "write"
	}
	return "body"
}

// PhaseLabel is how a phase is named in reports.
var PhaseLabel = map[string]string{
	"dns": "DNS", "connect": "Connect", "tls": "TLS",
	"write": "Send request", "ttfb": "Wait for first byte", "body": "Read body",
	"client": "In the client",
}

// Phases is where one request's time went. Every field is measured from
// net/http/httptrace, not estimated.
//
// TTFB is the number that matters most against object storage: it is the
// endpoint thinking, while Body is the pipe moving bytes. A profile where
// TTFB dominates is latency-bound and wants more concurrency; one where Body
// dominates is bandwidth-bound and wants bigger parts.
type Phases struct {
	DNSNs     int64 `json:"dns_ns,omitempty"`
	ConnectNs int64 `json:"connect_ns,omitempty"`
	TLSNs     int64 `json:"tls_ns,omitempty"`
	WriteNs   int64 `json:"write_ns,omitempty"` // request sent, after a connection was in hand
	TTFBNs    int64 `json:"ttfb_ns"`            // request sent to first response byte
	BodyNs    int64 `json:"body_ns,omitempty"`  // first byte to last
	TotalNs   int64 `json:"total_ns"`

	Reused   bool  `json:"reused"`              // the connection had served a request before
	WasIdle  bool  `json:"was_idle,omitempty"`  // it came from the idle pool
	IdleNs   int64 `json:"idle_ns,omitempty"`   // how long it had been idle
	NewConns int   `json:"new_conns,omitempty"` // connections opened for this operation
}

// Add accumulates b into p, for an operation made of several requests such
// as a multipart upload. Connection facts count rather than average.
func (p *Phases) Add(b Phases) {
	p.DNSNs += b.DNSNs
	p.ConnectNs += b.ConnectNs
	p.TLSNs += b.TLSNs
	p.WriteNs += b.WriteNs
	p.TTFBNs += b.TTFBNs
	p.BodyNs += b.BodyNs
	p.TotalNs += b.TotalNs
	if !b.Reused {
		p.NewConns++
	}
	p.Reused = p.Reused || b.Reused
}

// OpResult is one completed operation.
type OpResult struct {
	Op        string
	Key       string
	Bytes     int64 // payload moved, excluding headers
	Status    int   // last HTTP status seen
	Attempts  int   // 1 means it worked first time
	Throttled int   // 503 SlowDown or 429 responses along the way
	Requests  int   // HTTP requests the operation took (multipart makes many)
	Parts     int   // parts, for a multipart upload
	Phases    Phases
	Err       error

	// Listing results.
	Keys      int  // objects a LIST returned
	Truncated bool // the listing had more pages

	// rawBody is the response body of the last request, kept for the few
	// operations whose answer is in the body (listings, multipart control).
	rawBody []byte
	etag    string
}

// Failed reports whether the operation did not complete.
func (r OpResult) Failed() bool { return r.Err != nil }

// Body supplies an object's content. It returns a fresh reader each time so
// a retry can resend without the whole object being held in memory.
type Body func() io.ReadCloser

// Client is an S3 endpoint. Both backends implement it.
type Client interface {
	// Name is "raw" or "sdk", recorded in the results.
	Name() string
	// Describe is a one-line summary of how this client is configured.
	Describe() string

	// Put, MultipartPut and Copy take Opts because the settings in it --
	// the storage class, today -- vary across a profile's grid, while the
	// client and its connection pool are built once for the whole run.
	Put(ctx context.Context, key string, size int64, body Body, o Opts) OpResult
	MultipartPut(ctx context.Context, key string, size, partSize int64, parallel int, body Body, o Opts) OpResult
	Get(ctx context.Context, key string) OpResult
	GetRange(ctx context.Context, key string, off, length int64) OpResult
	Head(ctx context.Context, key string) OpResult
	List(ctx context.Context, prefix string, max int) OpResult
	Delete(ctx context.Context, key string) OpResult
	Copy(ctx context.Context, srcKey, dstKey string, o Opts) OpResult

	// ListAll pages through a prefix and returns every key, for cleanup
	// rather than measurement. It is on the interface rather than on one
	// backend because a profile that cannot list what it made cannot tidy
	// up after itself, and leaving objects in someone's bucket is the one
	// failure a profiler must not have.
	ListAll(ctx context.Context, prefix string) ([]string, error)

	// Probe checks the endpoint is reachable and the bucket usable, and
	// reports what it learned. It runs once before a profile starts.
	Probe(ctx context.Context) (EndpointInfo, error)
	// Stats are cumulative connection-pool facts since the client was made.
	Stats() PoolStats
	Close()
}

// EndpointInfo is what a probe learned about the endpoint, for the report.
type EndpointInfo struct {
	Endpoint    string   `json:"endpoint"`
	Bucket      string   `json:"bucket"`
	Region      string   `json:"region"`
	PathStyle   bool     `json:"path_style"`
	TLS         bool     `json:"tls"`
	TLSVersion  string   `json:"tls_version,omitempty"`
	TLSCipher   string   `json:"tls_cipher,omitempty"`
	HTTPVersion string   `json:"http_version,omitempty"`
	Server      string   `json:"server,omitempty"`      // Server response header
	Flavour     string   `json:"flavour,omitempty"`     // AWS, MinIO, Ceph, ... when it can be told
	RequestIDs  bool     `json:"request_ids,omitempty"` // endpoint returns x-amz-request-id
	ResolvedIPs []string `json:"resolved_ips,omitempty"`
	RTTNs       int64    `json:"rtt_ns,omitempty"` // a bodyless round trip, as a latency floor
	Client      string   `json:"client"`           // raw or sdk
}

// PoolStats says how the connection pool behaved. A profile where most
// requests opened a new connection is measuring TLS handshakes.
type PoolStats struct {
	Requests  int64 `json:"requests"`
	Reused    int64 `json:"reused"`
	NewConns  int64 `json:"new_conns"`
	Throttled int64 `json:"throttled"`
	Retried   int64 `json:"retried"`
	Failed    int64 `json:"failed"`
}

// ReuseRatio is the share of requests that got an existing connection.
func (s PoolStats) ReuseRatio() float64 {
	if s.Requests == 0 {
		return 0
	}
	return float64(s.Reused) / float64(s.Requests)
}

// Error is an S3 error response, parsed from the XML body when there is one.
type Error struct {
	Status    int
	Code      string // NoSuchBucket, SlowDown, AccessDenied, ...
	Message   string
	RequestID string
	Op        string
	Key       string
}

func (e *Error) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s", e.Op)
	if e.Key != "" {
		fmt.Fprintf(&b, " %s", e.Key)
	}
	fmt.Fprintf(&b, ": HTTP %d", e.Status)
	if e.Code != "" {
		fmt.Fprintf(&b, " %s", e.Code)
	}
	if e.Message != "" {
		fmt.Fprintf(&b, ": %s", e.Message)
	}
	if e.RequestID != "" {
		fmt.Fprintf(&b, " (request %s)", e.RequestID)
	}
	return b.String()
}

// Throttle reports whether the endpoint asked the caller to slow down.
// These are not failures: they are the endpoint's rate limit talking, and a
// profile should count them rather than hide them behind a retry.
func (e *Error) Throttle() bool {
	switch e.Status {
	case 429, 503:
		return true
	}
	switch e.Code {
	case "SlowDown", "RequestLimitExceeded", "TooManyRequests", "ServiceUnavailable":
		return true
	}
	return false
}

// Retryable reports whether another attempt could reasonably succeed.
func (e *Error) Retryable() bool {
	if e.Throttle() {
		return true
	}
	return e.Status >= 500 || e.Code == "RequestTimeout" || e.Code == "InternalError"
}

// IsNotFound reports whether the key or bucket is absent.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && (e.Status == 404 || e.Code == "NoSuchKey" || e.Code == "NoSuchBucket")
}

// Config is everything both backends need.
type Config struct {
	Endpoint  string // https://s3.us-east-1.amazonaws.com or http://10.0.0.5:9000
	Bucket    string
	Prefix    string
	Region    string
	AccessKey string
	SecretKey string
	Session   string
	PathStyle bool // bucket in the path, which MinIO, Ceph and most proxies need

	// Transport. These are the knobs that decide whether you measure the
	// endpoint or your own client.
	MaxIdleConnsPerHost int
	DisableKeepAlives   bool
	InsecureTLS         bool
	ForceHTTP2          bool
	DialTimeout         time.Duration
	ResponseTimeout     time.Duration // to first byte, not to the last
	RequestTimeout      time.Duration // whole operation, 0 for none

	// Retry policy. A profiler's default is not to retry, so throttling and
	// errors show up in the numbers instead of being smoothed away.
	MaxAttempts int
	RetryBase   time.Duration
	RetryMax    time.Duration

	// SignPayload hashes request bodies instead of sending UNSIGNED-PAYLOAD.
	// It costs SHA-256 over every uploaded byte on the client, which is the
	// client's cost, not the endpoint's.
	SignPayload bool

	UserAgent string
}

// WithDefaults fills in the values a profile needs when they were not given.
func (c Config) WithDefaults() Config {
	if c.Region == "" {
		c.Region = "us-east-1"
	}
	if c.MaxIdleConnsPerHost == 0 {
		c.MaxIdleConnsPerHost = 128
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 10 * time.Second
	}
	if c.ResponseTimeout == 0 {
		c.ResponseTimeout = 60 * time.Second
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 1 // measure the endpoint, do not paper over it
	}
	if c.RetryBase == 0 {
		c.RetryBase = 50 * time.Millisecond
	}
	if c.RetryMax == 0 {
		c.RetryMax = 2 * time.Second
	}
	if c.UserAgent == "" {
		c.UserAgent = "hector"
	}
	return c
}
