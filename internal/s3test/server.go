// Package s3test is an S3-compatible endpoint that runs in the process.
//
// It exists so hector can be tested end to end without a bucket, and so a
// user can sanity-check hector itself before trusting its numbers against
// real storage: run a profile against this and the results describe the
// local loopback and Go's runtime, which is a known quantity.
//
// It verifies SigV4 rather than ignoring it, so a signing regression fails
// a test instead of reaching production. Latency, throttling and failures
// can be injected, which is how the diagnostics get tested: a profiler that
// has never seen a 503 has not been shown to report one.
package s3test

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hector/internal/sigv4"
)

// Behaviour injects the conditions a real endpoint has and a loopback does
// not. All of it is off by default.
type Behaviour struct {
	// Latency added before every response, and its spread.
	Latency, Jitter time.Duration
	// FirstByteDelay is added after the request is read but before the
	// response starts, which is what shows up as TTFB.
	FirstByteDelay time.Duration
	// ThrottleOver returns 503 SlowDown while more than this many requests
	// are in flight at once, which is how a real endpoint's rate limit
	// shows up: under load, not after a fixed number of requests. Zero
	// means never.
	ThrottleOver int64
	// ErrorRate is the share of requests that fail with 500, 0 to 1.
	ErrorRate float64
	// MaxObjectBytes caps stored object size; larger uploads are accepted
	// and discarded, so a test can move terabytes without the memory.
	MaxObjectBytes int64
}

// Server is a running endpoint.
type Server struct {
	URL       string
	Bucket    string
	AccessKey string
	SecretKey string
	Region    string

	srv  *httptest.Server
	beh  Behaviour
	behM sync.RWMutex

	mu      sync.RWMutex
	objects map[string]*object
	uploads map[string]*upload

	inFlight  atomic.Int64
	requests  atomic.Int64
	throttled atomic.Int64
	rnd       *rand.Rand
	rndM      sync.Mutex
}

type object struct {
	size     int64
	etag     string
	modified time.Time
	data     []byte // kept only up to MaxObjectBytes
	class    string // whatever x-amz-storage-class asked for
}

type upload struct {
	key   string
	class string // taken from the create, as S3 does
	mu    sync.Mutex
	parts map[int]*object
}

// New starts an endpoint with a bucket and credentials already in place.
func New(bucket string) *Server {
	s := &Server{
		Bucket: bucket, AccessKey: "AKIAHECTORTEST", SecretKey: "hectortestsecretkey",
		Region:  "us-east-1",
		objects: map[string]*object{}, uploads: map[string]*upload{},
		rnd: rand.New(rand.NewSource(1)),
	}
	s.beh.MaxObjectBytes = 1 << 20 // keep only the first MiB of each object
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	s.URL = s.srv.URL
	return s
}

// Close stops the endpoint.
func (s *Server) Close() { s.srv.Close() }

// SetBehaviour changes the injected conditions while running.
func (s *Server) SetBehaviour(b Behaviour) {
	if b.MaxObjectBytes == 0 {
		b.MaxObjectBytes = 1 << 20
	}
	s.behM.Lock()
	s.beh = b
	s.behM.Unlock()
}

func (s *Server) behaviour() Behaviour {
	s.behM.RLock()
	defer s.behM.RUnlock()
	return s.beh
}

// Counts reports what the endpoint saw, for assertions.
func (s *Server) Counts() (requests, throttled int64) {
	return s.requests.Load(), s.throttled.Load()
}

// ObjectCount is how many objects the bucket holds.
func (s *Server) ObjectCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.objects)
}

// archived reports whether a class needs restoring before it can be read.
// It mirrors s3.Archive rather than importing it: this endpoint stands in
// for the service, and a stand-in that shares the client's opinion of the
// rules is not testing them.
func archived(class string) bool {
	switch strings.ToUpper(strings.TrimSpace(class)) {
	case "GLACIER", "DEEP_ARCHIVE":
		return true
	}
	return false
}

// Class is the storage class an object was written with, for tests that
// check the header arrived.
func (s *Server) Class(key string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if o := s.objects[key]; o != nil {
		return o.class
	}
	return ""
}

// Keys lists what the bucket holds, sorted, so a test can check where
// objects landed and not only how many there are.
func (s *Server) Keys() []string {
	s.mu.RLock()
	out := make([]string, 0, len(s.objects))
	for k := range s.objects {
		out = append(out, k)
	}
	s.mu.RUnlock()
	sort.Strings(out)
	return out
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	b := s.behaviour()

	if !s.checkAuth(r) {
		writeErr(w, 403, "SignatureDoesNotMatch", "the request signature does not match")
		return
	}
	if b.ThrottleOver > 0 && n > b.ThrottleOver {
		s.throttled.Add(1)
		w.Header().Set("Retry-After", "1")
		writeErr(w, 503, "SlowDown", "please reduce your request rate")
		return
	}
	if b.ErrorRate > 0 {
		s.rndM.Lock()
		hit := s.rnd.Float64() < b.ErrorRate
		s.rndM.Unlock()
		if hit {
			writeErr(w, 500, "InternalError", "we encountered an internal error")
			return
		}
	}
	if d := jitter(b.Latency, b.Jitter, s); d > 0 {
		time.Sleep(d)
	}

	bucket, key := s.route(r.URL.Path, r.Host)
	if bucket != s.Bucket {
		writeErr(w, 404, "NoSuchBucket", "the specified bucket does not exist")
		return
	}
	q := r.URL.Query()
	switch {
	case r.Method == "GET" && key == "":
		s.list(w, q)
	case r.Method == "POST" && q.Has("uploads"):
		s.createUpload(w, r, key)
	case r.Method == "PUT" && q.Get("uploadId") != "":
		s.putPart(w, r, q)
	case r.Method == "POST" && q.Get("uploadId") != "":
		s.completeUpload(w, r, key, q.Get("uploadId"))
	case r.Method == "DELETE" && q.Get("uploadId") != "":
		s.abortUpload(w, q.Get("uploadId"))
	case r.Method == "PUT" && r.Header.Get("x-amz-copy-source") != "":
		s.copy(w, r, key)
	case r.Method == "PUT":
		s.put(w, r, key)
	case r.Method == "GET", r.Method == "HEAD":
		s.get(w, r, key, r.Method == "HEAD", b)
	case r.Method == "DELETE":
		s.del(w, key)
	default:
		writeErr(w, 405, "MethodNotAllowed", "")
	}
}

func jitter(base, spread time.Duration, s *Server) time.Duration {
	if spread <= 0 {
		return base
	}
	s.rndM.Lock()
	f := s.rnd.Float64()
	s.rndM.Unlock()
	return base + time.Duration(f*float64(spread))
}

// checkAuth recomputes the signature from the request as it arrived and
// compares, which is what makes this a real test of a signer rather than a
// rubber stamp. It canonicalizes exactly the headers the client declared in
// SignedHeaders, as a real endpoint does, so both of hector's backends are
// held to the same standard: the raw client's own SigV4 and the AWS SDK's.
func (s *Server) checkAuth(r *http.Request) bool {
	hdr := r.Header.Get("Authorization")
	if hdr == "" {
		return true // anonymous: the endpoint is open in tests that want that
	}
	a, ok := sigv4.ParseAuth(hdr)
	if !ok || a.AccessKey != s.AccessKey {
		return false
	}
	if _, err := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date")); err != nil {
		return false
	}
	_, ok = sigv4.Verify(sigv4.FromHTTP(r), s.SecretKey, a)
	return ok
}

// route splits a request path into bucket and key, handling both addressing
// styles so hector's path-style support is exercised.
func (s *Server) route(path, host string) (bucket, key string) {
	if h, _, ok := strings.Cut(host, "."); ok && h == s.Bucket {
		return s.Bucket, strings.TrimPrefix(path, "/")
	}
	p := strings.TrimPrefix(path, "/")
	bucket, key, _ = strings.Cut(p, "/")
	if k, err := url.PathUnescape(key); err == nil {
		key = k
	}
	return bucket, key
}

func (s *Server) put(w http.ResponseWriter, r *http.Request, key string) {
	o, err := s.readObject(r.Body)
	if err != nil {
		writeErr(w, 400, "IncompleteBody", err.Error())
		return
	}
	o.class = r.Header.Get("x-amz-storage-class")
	s.mu.Lock()
	s.objects[key] = o
	s.mu.Unlock()
	w.Header().Set("ETag", o.etag)
	w.WriteHeader(200)
}

func (s *Server) readObject(body io.Reader) (*object, error) {
	limit := s.behaviour().MaxObjectBytes
	h := md5.New()
	buf := make([]byte, 128<<10)
	var total int64
	var kept []byte
	for {
		n, err := body.Read(buf)
		if n > 0 {
			h.Write(buf[:n])
			total += int64(n)
			if int64(len(kept)) < limit {
				room := limit - int64(len(kept))
				if int64(n) < room {
					room = int64(n)
				}
				kept = append(kept, buf[:room]...)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	return &object{size: total, etag: `"` + hex.EncodeToString(h.Sum(nil)) + `"`,
		modified: time.Now().UTC(), data: kept}, nil
}

func (s *Server) get(w http.ResponseWriter, r *http.Request, key string, headOnly bool, b Behaviour) {
	s.mu.RLock()
	o := s.objects[key]
	s.mu.RUnlock()
	if o == nil {
		writeErr(w, 404, "NoSuchKey", "the specified key does not exist")
		return
	}
	// An archived object cannot be read without restoring it first, which
	// is what a real endpoint says and what makes a profile that reads back
	// from GLACIER measure nothing but the error path. HEAD still works:
	// metadata is not archived.
	if !headOnly && archived(o.class) {
		w.Header().Set("x-amz-storage-class", o.class)
		writeErr(w, 403, "InvalidObjectState",
			"the operation is not valid for the object's storage class")
		return
	}
	if o.class != "" {
		w.Header().Set("x-amz-storage-class", o.class)
	}
	start, end := int64(0), o.size-1
	status := 200
	if rh := r.Header.Get("Range"); rh != "" {
		var s1, e1 int64
		if _, err := fmt.Sscanf(rh, "bytes=%d-%d", &s1, &e1); err == nil {
			if e1 >= o.size {
				e1 = o.size - 1
			}
			if s1 <= e1 {
				start, end, status = s1, e1, 206
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, o.size))
			}
		}
	}
	n := end - start + 1
	if n < 0 {
		n = 0
	}
	w.Header().Set("ETag", o.etag)
	w.Header().Set("Last-Modified", o.modified.Format(http.TimeFormat))
	w.Header().Set("Content-Length", strconv.FormatInt(n, 10))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("x-amz-request-id", "hectortest")
	if headOnly {
		w.WriteHeader(status)
		return
	}
	if b.FirstByteDelay > 0 {
		time.Sleep(b.FirstByteDelay)
	}
	w.WriteHeader(status)
	// Objects are stored truncated, so the tail is served as zeroes: the
	// bytes on the wire are real, only their content is uninteresting.
	writeN(w, o.data, start, n)
}

func writeN(w io.Writer, stored []byte, off, n int64) {
	chunk := make([]byte, 64<<10)
	for n > 0 {
		c := int64(len(chunk))
		if c > n {
			c = n
		}
		for i := int64(0); i < c; i++ {
			if p := off + i; p < int64(len(stored)) {
				chunk[i] = stored[p]
			} else {
				chunk[i] = 0
			}
		}
		if _, err := w.Write(chunk[:c]); err != nil {
			return
		}
		off += c
		n -= c
	}
}

func (s *Server) del(w http.ResponseWriter, key string) {
	s.mu.Lock()
	delete(s.objects, key)
	s.mu.Unlock()
	w.WriteHeader(204)
}

func (s *Server) copy(w http.ResponseWriter, r *http.Request, dst string) {
	src := strings.TrimPrefix(r.Header.Get("x-amz-copy-source"), "/")
	_, srcKey, _ := strings.Cut(src, "/")
	if k, err := url.PathUnescape(srcKey); err == nil {
		srcKey = k
	}
	class := r.Header.Get("x-amz-storage-class")
	s.mu.Lock()
	o := s.objects[srcKey]
	if o != nil {
		cp := *o
		cp.modified = time.Now().UTC()
		// A copy without the header keeps the source's class, which is what
		// S3 does; with it, the copy is written to the class named.
		if class != "" {
			cp.class = class
		}
		s.objects[dst] = &cp
	}
	s.mu.Unlock()
	if o == nil {
		writeErr(w, 404, "NoSuchKey", "the copy source does not exist")
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(200)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>%s</ETag><LastModified>%s</LastModified></CopyObjectResult>`,
		o.etag, o.modified.Format(time.RFC3339))
}

func (s *Server) list(w http.ResponseWriter, q url.Values) {
	prefix := q.Get("prefix")
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			maxKeys = n
		}
	}
	s.mu.RLock()
	keys := make([]string, 0, len(s.objects))
	for k := range s.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	type row struct {
		key   string
		size  int64
		class string
	}
	var rows []row
	truncated := false
	after := q.Get("continuation-token")
	for _, k := range keys {
		if after != "" && k <= after {
			continue
		}
		if len(rows) >= maxKeys {
			truncated = true
			break
		}
		rows = append(rows, row{k, s.objects[k].size, s.objects[k].class})
	}
	s.mu.RUnlock()

	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	fmt.Fprintf(&b, "<Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated>",
		s.Bucket, xmlEsc(prefix), len(rows), maxKeys, truncated)
	for _, r := range rows {
		cls := r.class
		if cls == "" {
			cls = "STANDARD"
		}
		fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>%d</Size><StorageClass>%s</StorageClass></Contents>", xmlEsc(r.key), r.size, xmlEsc(cls))
	}
	if truncated && len(rows) > 0 {
		fmt.Fprintf(&b, "<NextContinuationToken>%s</NextContinuationToken>", xmlEsc(rows[len(rows)-1].key))
	}
	b.WriteString("</ListBucketResult>")
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("x-amz-request-id", "hectortest")
	w.WriteHeader(200)
	io.WriteString(w, b.String())
}

func (s *Server) createUpload(w http.ResponseWriter, r *http.Request, key string) {
	id := fmt.Sprintf("u%d-%d", time.Now().UnixNano(), s.requests.Load())
	s.mu.Lock()
	s.uploads[id] = &upload{key: key, class: r.Header.Get("x-amz-storage-class"),
		parts: map[int]*object{}}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(200)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`,
		s.Bucket, xmlEsc(key), id)
}

func (s *Server) putPart(w http.ResponseWriter, r *http.Request, q url.Values) {
	id := q.Get("uploadId")
	num, _ := strconv.Atoi(q.Get("partNumber"))
	s.mu.RLock()
	up := s.uploads[id]
	s.mu.RUnlock()
	if up == nil {
		writeErr(w, 404, "NoSuchUpload", "the upload does not exist")
		return
	}
	o, err := s.readObject(r.Body)
	if err != nil {
		writeErr(w, 400, "IncompleteBody", err.Error())
		return
	}
	up.mu.Lock()
	up.parts[num] = o
	up.mu.Unlock()
	w.Header().Set("ETag", o.etag)
	w.WriteHeader(200)
}

func (s *Server) completeUpload(w http.ResponseWriter, r *http.Request, key, id string) {
	s.mu.Lock()
	up := s.uploads[id]
	delete(s.uploads, id)
	s.mu.Unlock()
	if up == nil {
		writeErr(w, 404, "NoSuchUpload", "the upload does not exist")
		return
	}
	var req struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Parts   []struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		} `xml:"Part"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err := xml.Unmarshal(body, &req); err != nil {
		writeErr(w, 400, "MalformedXML", err.Error())
		return
	}
	up.mu.Lock()
	var total int64
	var data []byte
	limit := s.behaviour().MaxObjectBytes
	nums := make([]int, 0, len(req.Parts))
	for _, p := range req.Parts {
		nums = append(nums, p.PartNumber)
	}
	sort.Ints(nums)
	ok := true
	for _, n := range nums {
		p := up.parts[n]
		if p == nil {
			ok = false
			break
		}
		total += p.size
		if int64(len(data)) < limit {
			data = append(data, p.data...)
		}
	}
	up.mu.Unlock()
	if !ok {
		writeErr(w, 400, "InvalidPart", "one or more parts were not uploaded")
		return
	}
	if int64(len(data)) > limit {
		data = data[:limit]
	}
	etag := fmt.Sprintf(`"%s-%d"`, hex.EncodeToString(md5.New().Sum(nil))[:32], len(nums))
	s.mu.Lock()
	s.objects[key] = &object{size: total, etag: etag, modified: time.Now().UTC(),
		data: data, class: up.class}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(200)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>%s</ETag></CompleteMultipartUploadResult>`,
		s.Bucket, xmlEsc(key), etag)
}

func (s *Server) abortUpload(w http.ResponseWriter, id string) {
	s.mu.Lock()
	delete(s.uploads, id)
	s.mu.Unlock()
	w.WriteHeader(204)
}

// PendingUploads is how many multipart uploads were never completed or
// aborted. A profiler that leaks these costs its user money.
func (s *Server) PendingUploads() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.uploads)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("x-amz-request-id", "hectortest")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message><RequestId>hectortest</RequestId></Error>`,
		code, xmlEsc(msg))
}

func xmlEsc(s string) string {
	var b strings.Builder
	xml.EscapeText(&b, []byte(s))
	return b.String()
}
