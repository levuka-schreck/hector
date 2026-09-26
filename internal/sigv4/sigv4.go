// Package sigv4 signs S3 requests with AWS Signature Version 4.
//
// This exists rather than using the AWS SDK for one reason: a profiler must
// not charge the service for work the client did. Signing costs HMAC-SHA256
// over a canonical string, and the derived signing key changes only once a
// day, so it is cached. Payload bodies are sent with UNSIGNED-PAYLOAD by
// default, because hashing a 5 GiB upload before sending it would dominate
// the measurement and tell you nothing about S3.
package sigv4

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// UnsignedPayload is the x-amz-content-sha256 value that tells S3 not to
// expect a body hash. AWS allows it over HTTPS; most S3-compatible
// implementations allow it over plain HTTP too.
const UnsignedPayload = "UNSIGNED-PAYLOAD"

// EmptyPayload is the SHA-256 of zero bytes, used for GET, HEAD and DELETE.
const EmptyPayload = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// Credentials are the keys a request is signed with. An empty AccessKey
// means the endpoint is anonymous and requests go unsigned.
type Credentials struct {
	AccessKey    string
	SecretKey    string
	SessionToken string // optional, for temporary credentials
}

// Anonymous reports whether these credentials sign anything.
func (c Credentials) Anonymous() bool { return c.AccessKey == "" || c.SecretKey == "" }

// Signer signs requests for one region. It is safe for concurrent use: the
// derived signing key is cached and rebuilt only when the date rolls over.
type Signer struct {
	Region  string
	Service string // "s3" unless signing for something else

	mu       sync.RWMutex
	cachedAt string // yyyymmdd the cached key was derived for
	cachedAK string // access key the cached key belongs to
	key      []byte
}

// New returns a signer for a region.
func New(region string) *Signer {
	if region == "" {
		region = "us-east-1"
	}
	return &Signer{Region: region, Service: "s3"}
}

func hmacSHA256(key []byte, s string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(s))
	return h.Sum(nil)
}

// SHA256Hex is the hex digest of b, for callers that want a signed payload.
func SHA256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// signingKey returns the date/region/service-scoped key, deriving it only
// when the day or the access key changes.
func (s *Signer) signingKey(c Credentials, dateStamp string) []byte {
	s.mu.RLock()
	if s.cachedAt == dateStamp && s.cachedAK == c.AccessKey && s.key != nil {
		k := s.key
		s.mu.RUnlock()
		return k
	}
	s.mu.RUnlock()

	k := hmacSHA256([]byte("AWS4"+c.SecretKey), dateStamp)
	k = hmacSHA256(k, s.Region)
	k = hmacSHA256(k, s.Service)
	k = hmacSHA256(k, "aws4_request")

	s.mu.Lock()
	s.cachedAt, s.cachedAK, s.key = dateStamp, c.AccessKey, k
	s.mu.Unlock()
	return k
}

// Sign adds the Authorization header to req. payloadHash is the hex SHA-256
// of the body, or UnsignedPayload, or EmptyPayload for bodyless requests.
// Anonymous credentials leave the request untouched.
func (s *Signer) Sign(req *http.Request, c Credentials, payloadHash string, now time.Time) {
	if c.Anonymous() {
		return
	}
	if payloadHash == "" {
		payloadHash = UnsignedPayload
	}
	utc := now.UTC()
	amzDate := utc.Format("20060102T150405Z")
	dateStamp := utc.Format("20060102")

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if c.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.SessionToken)
	}

	signed, canonHeaders := canonicalHeaders(req)
	canonical := strings.Join([]string{
		req.Method,
		canonicalURI(req.URL.EscapedPath()),
		canonicalQuery(req.URL.RawQuery),
		canonHeaders,
		signed,
		payloadHash,
	}, "\n")

	scope := dateStamp + "/" + s.Region + "/" + s.Service + "/aws4_request"
	toSign := strings.Join([]string{
		"AWS4-HMAC-SHA256", amzDate, scope, SHA256Hex([]byte(canonical)),
	}, "\n")
	sig := hex.EncodeToString(hmacSHA256(s.signingKey(c, dateStamp), toSign))

	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+c.AccessKey+"/"+scope+
		", SignedHeaders="+signed+", Signature="+sig)
}

// canonicalHeaders returns the signed-header list and the canonical header
// block. Host, Content-Type, Content-MD5 and every x-amz-* header are
// signed; nothing else is, which is what S3 expects and keeps the signature
// stable when a proxy adds headers of its own.
func canonicalHeaders(req *http.Request) (signedList, block string) {
	type hv struct{ name, value string }
	var hs []hv
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	hs = append(hs, hv{"host", host})
	for name, vals := range req.Header {
		l := strings.ToLower(name)
		if l != "content-type" && l != "content-md5" && !strings.HasPrefix(l, "x-amz-") {
			continue
		}
		if l == "x-amz-content-sha256" && len(vals) == 0 {
			continue
		}
		hs = append(hs, hv{l, strings.Join(vals, ",")})
	}
	sort.Slice(hs, func(i, j int) bool { return hs[i].name < hs[j].name })

	var names []string
	var b strings.Builder
	for _, h := range hs {
		names = append(names, h.name)
		b.WriteString(h.name)
		b.WriteByte(':')
		b.WriteString(trimAll(h.value))
		b.WriteByte('\n')
	}
	return strings.Join(names, ";"), b.String()
}

// trimAll trims the ends and collapses runs of spaces, as SigV4 requires.
func trimAll(v string) string {
	v = strings.TrimSpace(v)
	if !strings.Contains(v, "  ") {
		return v
	}
	return strings.Join(strings.Fields(v), " ")
}

// canonicalURI encodes the path for signing. S3 signs the path once, not
// twice as most other AWS services do, so an already-escaped path is used
// as it stands.
func canonicalURI(escapedPath string) string {
	if escapedPath == "" {
		return "/"
	}
	return escapedPath
}

// canonicalQuery sorts and re-encodes the query string. Values are encoded
// per RFC 3986, which differs from Go's url.Values.Encode for spaces and
// tildes, so it is done here rather than borrowed.
func canonicalQuery(raw string) string {
	if raw == "" {
		return ""
	}
	type kv struct{ k, v string }
	var parts []kv
	for _, p := range strings.Split(raw, "&") {
		if p == "" {
			continue
		}
		k, v, _ := strings.Cut(p, "=")
		parts = append(parts, kv{uriEncode(unescape(k), true), uriEncode(unescape(v), true)})
	}
	sort.Slice(parts, func(i, j int) bool {
		if parts[i].k != parts[j].k {
			return parts[i].k < parts[j].k
		}
		return parts[i].v < parts[j].v
	})
	var b strings.Builder
	for i, p := range parts {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func unescape(s string) string {
	if !strings.ContainsAny(s, "%+") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '+':
			b.WriteByte(' ')
		case s[i] == '%' && i+2 < len(s):
			hi, ok1 := fromHex(s[i+1])
			lo, ok2 := fromHex(s[i+2])
			if ok1 && ok2 {
				b.WriteByte(hi<<4 | lo)
				i += 2
				continue
			}
			b.WriteByte(s[i])
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

const hexUpper = "0123456789ABCDEF"

// uriEncode is the RFC 3986 encoding SigV4 specifies: unreserved characters
// pass through, everything else becomes %XX in upper case. With slash=false
// the path separator is left alone, which is how object keys are encoded.
func uriEncode(s string, encodeSlash bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		case c == '/' && !encodeSlash:
			b.WriteByte('/')
		default:
			b.WriteByte('%')
			b.WriteByte(hexUpper[c>>4])
			b.WriteByte(hexUpper[c&15])
		}
	}
	return b.String()
}

// EncodeKey escapes an object key for use in a request path. Slashes stay,
// because they are the key's own separators, not path segments.
func EncodeKey(key string) string { return uriEncode(key, false) }
