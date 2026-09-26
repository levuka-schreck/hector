package sigv4

import (
	"crypto/hmac"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
)

// Verification is the other half of signing: recomputing a signature from a
// request as it arrived, over exactly the headers the client said it signed.
//
// A signer chooses which headers to sign; a service does not get to choose,
// it reads SignedHeaders out of the Authorization header and canonicalizes
// those. Doing it that way lets hector's test endpoint verify any client's
// signature -- its own and the AWS SDK's -- rather than only signatures that
// happen to have been produced by this package.

// Auth is a parsed SigV4 Authorization header.
type Auth struct {
	AccessKey     string
	DateStamp     string // yyyymmdd
	Region        string
	Service       string
	SignedHeaders []string // lower case, in signing order
	Signature     string
}

// ParseAuth reads an "AWS4-HMAC-SHA256 Credential=..., SignedHeaders=...,
// Signature=..." header. It reports false for anything it does not recognise.
func ParseAuth(h string) (Auth, bool) {
	var a Auth
	rest, ok := strings.CutPrefix(h, "AWS4-HMAC-SHA256")
	if !ok {
		return a, false
	}
	for _, part := range strings.Split(rest, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return a, false
		}
		switch k {
		case "Credential":
			// access-key/yyyymmdd/region/service/aws4_request
			f := strings.Split(v, "/")
			if len(f) != 5 || f[4] != "aws4_request" {
				return a, false
			}
			a.AccessKey, a.DateStamp, a.Region, a.Service = f[0], f[1], f[2], f[3]
		case "SignedHeaders":
			if v == "" {
				return a, false
			}
			a.SignedHeaders = strings.Split(v, ";")
		case "Signature":
			a.Signature = v
		}
	}
	if a.AccessKey == "" || a.Signature == "" || len(a.SignedHeaders) == 0 {
		return a, false
	}
	return a, true
}

// Request is a request as it arrived on the wire. EscapedPath and RawQuery
// are taken from the request line rather than a parsed URL, because signing
// covers the bytes the client actually sent.
type Request struct {
	Method        string
	EscapedPath   string
	RawQuery      string
	Host          string
	Header        http.Header
	ContentLength int64 // -1 if unknown; Go strips Content-Length from Header
	PayloadHash   string
}

// FromHTTP describes an inbound server request for verification.
func FromHTTP(r *http.Request) Request {
	path, query, _ := strings.Cut(r.RequestURI, "?")
	return Request{
		Method: r.Method, EscapedPath: path, RawQuery: query,
		Host: r.Host, Header: r.Header, ContentLength: r.ContentLength,
		PayloadHash: r.Header.Get("X-Amz-Content-Sha256"),
	}
}

// Verify recomputes the signature for r and compares it with the one the
// client sent. It returns the signature it expected, which is what makes a
// failure debuggable.
func Verify(r Request, secretKey string, a Auth) (want string, ok bool) {
	amzDate := header(r, "x-amz-date")
	if amzDate == "" {
		return "", false
	}
	payload := r.PayloadHash
	if payload == "" {
		payload = UnsignedPayload
	}

	var names []string
	var block strings.Builder
	for _, n := range a.SignedHeaders {
		n = strings.ToLower(n)
		names = append(names, n)
		block.WriteString(n)
		block.WriteByte(':')
		block.WriteString(trimAll(header(r, n)))
		block.WriteByte('\n')
	}
	signed := strings.Join(names, ";")

	path := r.EscapedPath
	if path == "" {
		path = "/"
	}
	canonical := strings.Join([]string{
		r.Method, canonicalURI(path), canonicalQuery(r.RawQuery),
		block.String(), signed, payload,
	}, "\n")

	scope := a.DateStamp + "/" + a.Region + "/" + a.Service + "/aws4_request"
	toSign := strings.Join([]string{
		"AWS4-HMAC-SHA256", amzDate, scope, SHA256Hex([]byte(canonical)),
	}, "\n")

	k := hmacSHA256([]byte("AWS4"+secretKey), a.DateStamp)
	k = hmacSHA256(k, a.Region)
	k = hmacSHA256(k, a.Service)
	k = hmacSHA256(k, "aws4_request")
	want = hex.EncodeToString(hmacSHA256(k, toSign))
	return want, hmac.Equal([]byte(want), []byte(a.Signature))
}

// header reads one header in canonical form. Host and Content-Length are
// special: Go's server moves both out of the header map, and a client that
// signed them still expects them to count.
func header(r Request, name string) string {
	switch name {
	case "host":
		if r.Host != "" {
			return r.Host
		}
	case "content-length":
		if v := r.Header.Values("Content-Length"); len(v) > 0 {
			return strings.Join(v, ",")
		}
		if r.ContentLength >= 0 {
			return strconv.FormatInt(r.ContentLength, 10)
		}
		return ""
	}
	return strings.Join(r.Header.Values(name), ",")
}
