package sigv4

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// These signatures were produced by this package and verified byte for byte
// against github.com/aws/aws-sdk-go-v2/aws/signer/v4 with
// DisableURIPathEscaping set, which is how the SDK's S3 client signs. They
// are golden values so the dependency-free build stays verified; run
// `go test -tags sdk ./internal/sigv4/` to re-check against the live SDK.
var golden = []struct {
	name, method, url, payloadHash, signature string
}{
	{"GET object", "GET", "https://examplebucket.s3.amazonaws.com/test.txt", EmptyPayload,
		"bbfdf4d3c3eab24da182f8f790e0c7d8e2a20658191717a6546076effa9f5a5e"},
	{"GET with query", "GET", "https://examplebucket.s3.amazonaws.com/?list-type=2&prefix=a%2Fb&max-keys=100", EmptyPayload,
		"2b523b6b88ee92ef9c51c5d2870d18b21f44f3d088da5f701b86807194af4d8f"},
	{"PUT unsigned body", "PUT", "https://examplebucket.s3.amazonaws.com/big.bin", UnsignedPayload,
		"b7fc2430b87e029d0261a55583ede8c25eca3c89f047c2b19b22d045bbcb665a"},
	{"key needing escapes", "GET", "https://examplebucket.s3.amazonaws.com/dir/a%20b%2Bc~d.txt", EmptyPayload,
		"ef9346c10ce88a3fedc9e15194fa21821eff3392f152bd0882131f94b3a12821"},
	{"multipart part", "PUT", "https://examplebucket.s3.amazonaws.com/o?partNumber=7&uploadId=abc%3Ddef", UnsignedPayload,
		"86d988c5a912277e70220001325f6269b4b2e4b8d8304814731bfc12ad6dba5c"},
	{"path style endpoint", "GET", "http://127.0.0.1:9000/bucket/key", EmptyPayload,
		"ba2c0f103df49d240b2590593c270f239c04dd9ac98f51b1cbe3d20ce655f12b"},
	{"listing with delimiter", "GET", "https://examplebucket.s3.amazonaws.com/?delimiter=%2F&encoding-type=url&list-type=2", EmptyPayload,
		"f2f2b4cfa7a2d7659af294f61ae0071e7736c6695b50ffdf4c10707f20a954f5"},
	{"amz headers", "PUT", "https://examplebucket.s3.amazonaws.com/o", UnsignedPayload,
		"7c4d4ac8be4eaa2aa258bcc8a35a03f69da56dd6e7dc3658a79f9d091bdf5e2b"},
}

const (
	testAK = "AKIDEXAMPLE"
	testSK = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
)

var testTime = time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)

// headersFor reproduces the extra headers each golden case carried.
func headersFor(name string) map[string]string {
	switch name {
	case "PUT unsigned body":
		return map[string]string{"Content-Type": "application/octet-stream"}
	case "amz headers":
		return map[string]string{"x-amz-storage-class": "STANDARD_IA", "x-amz-meta-run": "  spaces   collapsed  "}
	}
	return nil
}

func TestSignatureMatchesReference(t *testing.T) {
	s := New("us-east-1")
	c := Credentials{AccessKey: testAK, SecretKey: testSK}
	for _, g := range golden {
		req, err := http.NewRequest(g.method, g.url, nil)
		if err != nil {
			t.Fatalf("%s: %v", g.name, err)
		}
		for k, v := range headersFor(g.name) {
			req.Header.Set(k, v)
		}
		s.Sign(req, c, g.payloadHash, testTime)
		auth := req.Header.Get("Authorization")
		i := strings.Index(auth, "Signature=")
		if i < 0 {
			t.Fatalf("%s: no signature in %q", g.name, auth)
		}
		if got := auth[i+len("Signature="):]; got != g.signature {
			t.Errorf("%s:\n  got  %s\n  want %s", g.name, got, g.signature)
		}
		if !strings.Contains(auth, "Credential="+testAK+"/20150830/us-east-1/s3/aws4_request") {
			t.Errorf("%s: bad credential scope in %q", g.name, auth)
		}
	}
}

func TestAnonymousIsNotSigned(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://example.com/b/k", nil)
	New("us-east-1").Sign(req, Credentials{}, EmptyPayload, testTime)
	if req.Header.Get("Authorization") != "" {
		t.Error("anonymous credentials should leave the request unsigned")
	}
}

func TestSessionTokenIsSigned(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://example.com/b/k", nil)
	New("us-east-1").Sign(req, Credentials{AccessKey: testAK, SecretKey: testSK, SessionToken: "tok"}, EmptyPayload, testTime)
	if req.Header.Get("X-Amz-Security-Token") != "tok" {
		t.Error("session token header missing")
	}
	if !strings.Contains(req.Header.Get("Authorization"), "x-amz-security-token") {
		t.Error("session token must be a signed header, or the endpoint rejects it")
	}
}

// The signing key is cached per day; a different day or key must not reuse
// it, and concurrent signing must not race (run with -race).
func TestSigningKeyCacheIsCorrectAndConcurrent(t *testing.T) {
	s := New("us-east-1")
	c1 := Credentials{AccessKey: testAK, SecretKey: testSK}
	c2 := Credentials{AccessKey: "AKIDOTHER", SecretKey: "othersecret"}
	sign := func(c Credentials, when time.Time) string {
		req, _ := http.NewRequest("GET", "https://example.com/b/k", nil)
		s.Sign(req, c, EmptyPayload, when)
		return req.Header.Get("Authorization")
	}
	a := sign(c1, testTime)
	if b := sign(c1, testTime); a != b {
		t.Error("same key and time should give the same signature")
	}
	if b := sign(c2, testTime); a == b {
		t.Error("a different access key must not reuse the cached signing key")
	}
	if b := sign(c1, testTime.AddDate(0, 0, 1)); a == b {
		t.Error("a different date must not reuse the cached signing key")
	}
	if b := sign(c1, testTime); a != b {
		t.Error("the cache must recover after being invalidated")
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, when := c1, testTime
			if i%2 == 0 {
				c = c2
			}
			if i%3 == 0 {
				when = testTime.AddDate(0, 0, 1)
			}
			if sign(c, when) == "" {
				t.Error("empty signature")
			}
		}(i)
	}
	wg.Wait()
}

func TestURIEncoding(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"plain.txt", "plain.txt"},
		{"a b.txt", "a%20b.txt"},
		{"dir/sub/obj", "dir/sub/obj"}, // slashes are the key's own
		{"a+b", "a%2Bb"},               // plus is not a space in a key
		{"tilde~and-dash_and.dot", "tilde~and-dash_and.dot"},
		{"100%", "100%25"},
		{"\u00e9", "%C3%A9"}, // non-ASCII is percent-encoded per byte
	} {
		if got := EncodeKey(c.in); got != c.want {
			t.Errorf("EncodeKey(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestCanonicalQuerySortsAndEncodes(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", ""},
		{"b=2&a=1", "a=1&b=2"},
		{"a=2&a=1", "a=1&a=2"},         // duplicate keys sort by value
		{"uploads", "uploads="},        // valueless keys get an empty value
		{"prefix=a/b", "prefix=a%2Fb"}, // slashes in a value are encoded
		{"k=a~b", "k=a~b"},             // tilde is unreserved
		{"k=a+b", "k=a%20b"},           // plus decodes to space, re-encodes as %20
	} {
		if got := canonicalQuery(c.in); got != c.want {
			t.Errorf("canonicalQuery(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestHeaderValuesAreTrimmedAndCollapsed(t *testing.T) {
	if got := trimAll("  a   b  "); got != "a b" {
		t.Errorf("trimAll = %q, want %q", got, "a b")
	}
	if got := trimAll("plain"); got != "plain" {
		t.Errorf("trimAll(plain) = %q", got)
	}
}

// Only host, content-type, content-md5 and x-amz-* are signed, so a proxy
// adding its own headers cannot invalidate the signature.
func TestUnrelatedHeadersAreNotSigned(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://example.com/b/k", nil)
	req.Header.Set("User-Agent", "hector")
	req.Header.Set("X-Forwarded-For", "10.0.0.1")
	req.Header.Set("Accept-Encoding", "gzip")
	New("us-east-1").Sign(req, Credentials{AccessKey: testAK, SecretKey: testSK}, EmptyPayload, testTime)
	auth := req.Header.Get("Authorization")
	for _, h := range []string{"user-agent", "x-forwarded-for", "accept-encoding"} {
		if strings.Contains(auth, h) {
			t.Errorf("%s should not be signed: %s", h, auth)
		}
	}
	if !strings.Contains(auth, "SignedHeaders=host;x-amz-content-sha256;x-amz-date") {
		t.Errorf("unexpected signed header set: %s", auth)
	}
}

// Verification is the other half: a service reads SignedHeaders off the
// request and canonicalizes exactly those, rather than deciding for itself
// which headers were signed. That is what lets hector's test endpoint check
// the AWS SDK's signatures as strictly as it checks its own.

func TestParseAuthReadsAHeader(t *testing.T) {
	a, ok := ParseAuth("AWS4-HMAC-SHA256 Credential=AKID/20150830/eu-west-1/s3/aws4_request, " +
		"SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=deadbeef")
	if !ok {
		t.Fatal("a well-formed header did not parse")
	}
	if a.AccessKey != "AKID" || a.DateStamp != "20150830" || a.Region != "eu-west-1" || a.Service != "s3" {
		t.Errorf("credential scope read wrong: %+v", a)
	}
	if got := strings.Join(a.SignedHeaders, ","); got != "host,x-amz-content-sha256,x-amz-date" {
		t.Errorf("signed headers read wrong: %s", got)
	}
	if a.Signature != "deadbeef" {
		t.Errorf("signature read wrong: %s", a.Signature)
	}
}

func TestParseAuthRejectsRubbish(t *testing.T) {
	for _, h := range []string{
		"",
		"Basic dXNlcjpwYXNz",
		"AWS4-HMAC-SHA256 Credential=AKID/20150830/s3/aws4_request, SignedHeaders=host, Signature=x",
		"AWS4-HMAC-SHA256 Credential=AKID/20150830/eu/s3/nope, SignedHeaders=host, Signature=x",
		"AWS4-HMAC-SHA256 Credential=AKID/20150830/eu/s3/aws4_request, SignedHeaders=, Signature=x",
		"AWS4-HMAC-SHA256 Credential=AKID/20150830/eu/s3/aws4_request, SignedHeaders=host",
	} {
		if _, ok := ParseAuth(h); ok {
			t.Errorf("accepted %q", h)
		}
	}
}

// A signature this package produced must verify, and any change to the
// request must break it. That second half is the point: a verifier that
// accepts everything proves nothing.
func TestVerifyAcceptsOurOwnSignature(t *testing.T) {
	for _, g := range golden {
		req, err := http.NewRequest(g.method, g.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range headersFor(g.name) {
			req.Header.Set(k, v)
		}
		New("us-east-1").Sign(req, Credentials{AccessKey: testAK, SecretKey: testSK}, g.payloadHash, testTime)

		a, ok := ParseAuth(req.Header.Get("Authorization"))
		if !ok {
			t.Fatalf("%s: could not parse the header we just wrote", g.name)
		}
		r := Request{
			Method: g.method, EscapedPath: req.URL.EscapedPath(), RawQuery: req.URL.RawQuery,
			Host: req.URL.Host, Header: req.Header, ContentLength: -1,
			PayloadHash: g.payloadHash,
		}
		if _, ok := Verify(r, testSK, a); !ok {
			t.Errorf("%s: our own signature did not verify", g.name)
		}
		if _, ok := Verify(r, "not-the-secret", a); ok {
			t.Errorf("%s: verified against the wrong secret", g.name)
		}

		tampered := r
		tampered.Method = "DELETE"
		if _, ok := Verify(tampered, testSK, a); ok {
			t.Errorf("%s: changing the method did not break the signature", g.name)
		}
		tampered = r
		tampered.EscapedPath = r.EscapedPath + "x"
		if _, ok := Verify(tampered, testSK, a); ok {
			t.Errorf("%s: changing the path did not break the signature", g.name)
		}
		tampered = r
		tampered.Host = "elsewhere.example.com"
		if _, ok := Verify(tampered, testSK, a); ok {
			t.Errorf("%s: changing the host did not break the signature", g.name)
		}
		tampered = r
		tampered.PayloadHash = SHA256Hex([]byte("different"))
		if _, ok := Verify(tampered, testSK, a); ok {
			t.Errorf("%s: changing the payload hash did not break the signature", g.name)
		}
	}
}

// Go's server moves Content-Length out of the header map, so a client that
// signed it -- the AWS SDK signs it on every upload -- would fail to verify
// unless the value is read back off the request.
func TestVerifyReadsContentLengthOffTheRequest(t *testing.T) {
	const body = "twelve bytes"
	req, err := http.NewRequest("PUT", "https://b.s3.amazonaws.com/k", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Amz-Date", testTime.UTC().Format("20060102T150405Z"))
	req.Header.Set("X-Amz-Content-Sha256", UnsignedPayload)
	req.Header.Set("Content-Length", strconv.Itoa(len(body)))

	// Sign by hand over a header set that includes content-length, the way
	// the SDK does, then verify with it stripped from the map.
	r := Request{
		Method: "PUT", EscapedPath: "/k", Host: "b.s3.amazonaws.com",
		Header: req.Header, ContentLength: int64(len(body)), PayloadHash: UnsignedPayload,
	}
	a := Auth{
		AccessKey: testAK, DateStamp: "20150830", Region: "us-east-1", Service: "s3",
		SignedHeaders: []string{"content-length", "host", "x-amz-content-sha256", "x-amz-date"},
	}
	want, _ := Verify(r, testSK, a)
	a.Signature = want

	stripped := r
	stripped.Header = req.Header.Clone()
	stripped.Header.Del("Content-Length") // what net/http hands a handler
	if _, ok := Verify(stripped, testSK, a); !ok {
		t.Error("a signed Content-Length did not verify once Go moved it off the header map")
	}
}
