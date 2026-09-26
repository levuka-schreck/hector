//go:build sdk

package sigv4

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsv4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// The golden signatures in sigv4_test.go are what keeps the dependency-free
// build verified, but a golden value is only worth what produced it. This
// re-derives every one of them with the AWS SDK's own signer, so the claim
// "checked against the SDK, byte for byte" is a test rather than a memory.
//
// DisableURIPathEscaping is the setting that matters: S3 signs an object key
// once, where every other AWS service escapes it twice. Getting that wrong
// produces SignatureDoesNotMatch on exactly the keys that contain a space or
// a plus, and on nothing else, which is a miserable bug to find in
// production.

func TestGoldenSignaturesMatchTheSDK(t *testing.T) {
	signer := awsv4.NewSigner(func(o *awsv4.SignerOptions) {
		o.DisableURIPathEscaping = true
	})
	creds := aws.Credentials{AccessKeyID: testAK, SecretAccessKey: testSK}

	for _, g := range golden {
		t.Run(g.name, func(t *testing.T) {
			req, err := http.NewRequest(g.method, g.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range headersFor(g.name) {
				req.Header.Set(k, v)
			}
			// The SDK signs whatever headers are on the request, so it has
			// to be given the two this package sets for itself.
			req.Header.Set("X-Amz-Date", testTime.UTC().Format("20060102T150405Z"))
			req.Header.Set("X-Amz-Content-Sha256", g.payloadHash)

			if err := signer.SignHTTP(context.Background(), creds, req,
				g.payloadHash, "s3", "us-east-1", testTime); err != nil {
				t.Fatal(err)
			}
			want := signatureOf(t, req.Header.Get("Authorization"))
			if want != g.signature {
				t.Errorf("the SDK signs this differently from the golden value:\n  sdk    %s\n  golden %s", want, g.signature)
			}
		})
	}
}

// And the other direction: this package's signature, checked against the
// SDK's for the same request, so a change to either one is caught.
func TestSignerAgreesWithTheSDK(t *testing.T) {
	sdk := awsv4.NewSigner(func(o *awsv4.SignerOptions) {
		o.DisableURIPathEscaping = true
	})
	ours := New("us-east-1")
	creds := aws.Credentials{AccessKeyID: testAK, SecretAccessKey: testSK}
	c := Credentials{AccessKey: testAK, SecretKey: testSK}

	cases := []struct {
		name, method, url, hash string
		headers                 map[string]string
	}{
		{"plain get", "GET", "https://b.s3.amazonaws.com/k", EmptyPayload, nil},
		{"space in key", "GET", "https://b.s3.amazonaws.com/a%20b", EmptyPayload, nil},
		{"plus in key", "GET", "https://b.s3.amazonaws.com/a%2Bb", EmptyPayload, nil},
		{"tilde in key", "GET", "https://b.s3.amazonaws.com/a~b", EmptyPayload, nil},
		{"unicode key", "GET", "https://b.s3.amazonaws.com/%C3%BC%C3%A9", EmptyPayload, nil},
		{"nested path", "GET", "https://b.s3.amazonaws.com/a/b/c/d", EmptyPayload, nil},
		{"query needing sort", "GET", "https://b.s3.amazonaws.com/?z=1&a=2&m=3", EmptyPayload, nil},
		{"query needing escape", "GET", "https://b.s3.amazonaws.com/?prefix=a%20b%2Fc", EmptyPayload, nil},
		{"empty query value", "GET", "https://b.s3.amazonaws.com/?uploads=", UnsignedPayload, nil},
		{"path style", "PUT", "http://127.0.0.1:9000/bucket/obj", UnsignedPayload,
			map[string]string{"Content-Type": "application/octet-stream"}},
		{"port in host", "GET", "http://s3.example.com:8080/b/k", EmptyPayload, nil},
		{"collapsing spaces", "PUT", "https://b.s3.amazonaws.com/o", UnsignedPayload,
			map[string]string{"x-amz-meta-note": "  many   spaces  "}},
		{"copy source", "PUT", "https://b.s3.amazonaws.com/dst", UnsignedPayload,
			map[string]string{"x-amz-copy-source": "/b/a%20b"}},
		{"session token", "GET", "https://b.s3.amazonaws.com/k", EmptyPayload,
			map[string]string{"X-Amz-Security-Token": "session-token-value"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mk := func() *http.Request {
				r, err := http.NewRequest(tc.method, tc.url, nil)
				if err != nil {
					t.Fatal(err)
				}
				for k, v := range tc.headers {
					r.Header.Set(k, v)
				}
				return r
			}

			mine := mk()
			cc := c
			if tok := tc.headers["X-Amz-Security-Token"]; tok != "" {
				cc.SessionToken = tok
			}
			ours.Sign(mine, cc, tc.hash, testTime)

			theirs := mk()
			theirs.Header.Set("X-Amz-Date", testTime.UTC().Format("20060102T150405Z"))
			theirs.Header.Set("X-Amz-Content-Sha256", tc.hash)
			cr := creds
			if tok := tc.headers["X-Amz-Security-Token"]; tok != "" {
				cr.SessionToken = tok
			}
			if err := sdk.SignHTTP(context.Background(), cr, theirs,
				tc.hash, "s3", "us-east-1", testTime); err != nil {
				t.Fatal(err)
			}

			got, want := signatureOf(t, mine.Header.Get("Authorization")), signatureOf(t, theirs.Header.Get("Authorization"))
			if got != want {
				t.Errorf("signature differs from the SDK's\n  ours %s\n  sdk  %s\n  ours auth: %s\n  sdk  auth: %s",
					got, want, mine.Header.Get("Authorization"), theirs.Header.Get("Authorization"))
			}
		})
	}
}

func signatureOf(t *testing.T, auth string) string {
	t.Helper()
	i := strings.Index(auth, "Signature=")
	if i < 0 {
		t.Fatalf("no signature in %q", auth)
	}
	return auth[i+len("Signature="):]
}
