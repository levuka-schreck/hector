package s3

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Put uploads an object in one request.
func (r *Raw) Put(ctx context.Context, key string, size int64, body Body, o Opts) OpResult {
	h := map[string]string{"Content-Type": "application/octet-stream"}
	withClass(h, o.StorageClass)
	res := r.do(ctx, OpPut, request{
		method: "PUT", key: key, body: body, size: size, headers: h,
	})
	if res.Err == nil {
		res.Bytes = size // a PUT's payload is what was sent, not what came back
	}
	return res
}

// Get reads a whole object.
func (r *Raw) Get(ctx context.Context, key string) OpResult {
	return r.do(ctx, OpGet, request{method: "GET", key: key, wantBody: true})
}

// GetRange reads part of an object. Ranged reads are how most applications
// actually consume large objects, and they behave differently from whole-
// object reads: the endpoint does more work per byte returned.
func (r *Raw) GetRange(ctx context.Context, key string, off, length int64) OpResult {
	return r.do(ctx, OpRange, request{
		method: "GET", key: key, wantBody: true,
		headers: map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", off, off+length-1)},
	})
}

// Head fetches object metadata. It is the cheapest round trip an endpoint
// serves, so it measures the latency floor.
func (r *Raw) Head(ctx context.Context, key string) OpResult {
	return r.do(ctx, OpHead, request{method: "HEAD", key: key})
}

// Delete removes an object.
func (r *Raw) Delete(ctx context.Context, key string) OpResult {
	return r.do(ctx, OpDelete, request{method: "DELETE", key: key})
}

// Copy duplicates an object server-side, with no bytes crossing the client.
func (r *Raw) Copy(ctx context.Context, srcKey, dstKey string, o Opts) OpResult {
	src := "/" + r.cfg.Bucket + "/" + r.key(srcKey)
	h := map[string]string{"x-amz-copy-source": src}
	withClass(h, o.StorageClass)
	return r.do(ctx, OpCopy, request{
		method: "PUT", key: dstKey, discard: true, headers: h,
	})
}

// withClass adds the storage-class header when one was asked for. S3 takes
// it on a PUT, on the create of a multipart upload and on a COPY; it is not
// valid on an individual part, and sending it there is an error.
func withClass(h map[string]string, class string) {
	if class != "" {
		h["x-amz-storage-class"] = class
	}
}

// List runs one ListObjectsV2 page. Listing scales with the number of keys
// under a prefix rather than with their size, so it is measured separately.
func (r *Raw) List(ctx context.Context, prefix string, max int) OpResult {
	q := url.Values{"list-type": {"2"}}
	if p := r.key(prefix); p != "" {
		q.Set("prefix", p)
	}
	if max > 0 {
		q.Set("max-keys", strconv.Itoa(max))
	}
	res := r.do(ctx, OpList, request{method: "GET", query: q, discard: true})
	if res.Err == nil {
		var lst listBucketResult
		if err := xml.Unmarshal(res.rawBody, &lst); err != nil {
			res.Err = fmt.Errorf("list: unreadable response: %w", err)
			return res
		}
		res.Keys = len(lst.Contents)
		res.Truncated = lst.IsTruncated
		// What a listing moved is the response, not the objects it names.
		// Summing their sizes would report a throughput that never crossed
		// the wire, which for a big bucket is a spectacular lie.
		res.Bytes = int64(len(res.rawBody))
	}
	return res
}

type listBucketResult struct {
	XMLName     xml.Name `xml:"ListBucketResult"`
	IsTruncated bool     `xml:"IsTruncated"`
	Contents    []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
	} `xml:"Contents"`
	NextToken string `xml:"NextContinuationToken"`
}

// ListAll pages through a prefix, returning every key. Used for cleanup
// rather than measurement.
func (r *Raw) ListAll(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	token := ""
	for {
		q := url.Values{"list-type": {"2"}, "max-keys": {"1000"}}
		if p := r.key(prefix); p != "" {
			q.Set("prefix", p)
		}
		if token != "" {
			q.Set("continuation-token", token)
		}
		res := r.do(ctx, OpList, request{method: "GET", query: q, discard: true})
		if res.Err != nil {
			return out, res.Err
		}
		var lst listBucketResult
		if err := xml.Unmarshal(res.rawBody, &lst); err != nil {
			return out, err
		}
		pre := r.cfg.Prefix
		for _, c := range lst.Contents {
			k := c.Key
			if pre != "" {
				k = strings.TrimPrefix(strings.TrimPrefix(k, strings.TrimSuffix(pre, "/")), "/")
			}
			out = append(out, k)
		}
		if !lst.IsTruncated || lst.NextToken == "" {
			return out, nil
		}
		token = lst.NextToken
	}
}

// MultipartPut uploads an object as parts, uploading up to `parallel` of
// them at once. This is how large objects reach S3 in practice, and the part
// size is the tuning knob people most often get wrong: too small and every
// part costs a round trip, too large and a retry resends more than it should.
func (r *Raw) MultipartPut(ctx context.Context, key string, size, partSize int64, parallel int, body Body, o Opts) OpResult {
	res := OpResult{Op: OpMultipart, Key: key, Attempts: 1}
	if partSize < 5<<20 {
		partSize = 5 << 20 // S3's floor for every part but the last
	}
	if parallel < 1 {
		parallel = 1
	}

	// 1. Create. The storage class belongs here and only here: a part
	// carrying the header is rejected, and the completed object takes the
	// class the upload was created with.
	createHdr := map[string]string{"Content-Type": "application/octet-stream"}
	withClass(createHdr, o.StorageClass)
	create := r.do(ctx, OpMultipart, request{
		method: "POST", key: key, query: url.Values{"uploads": {""}}, discard: true,
		headers: createHdr,
	})
	res.Requests += create.Requests
	res.Phases.Add(create.Phases)
	res.Throttled += create.Throttled
	if create.Err != nil {
		res.Err = fmt.Errorf("create multipart upload: %w", create.Err)
		return res
	}
	var init struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		UploadID string   `xml:"UploadId"`
	}
	if err := xml.Unmarshal(create.rawBody, &init); err != nil || init.UploadID == "" {
		res.Err = fmt.Errorf("create multipart upload: no upload id in response")
		return res
	}

	// 2. Upload the parts.
	nparts := int((size + partSize - 1) / partSize)
	res.Parts = nparts
	type partOut struct {
		etag string
		res  OpResult
	}
	outs := make([]partOut, nparts)
	sem := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	var firstErr error
	var mu sync.Mutex
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()

	for i := 0; i < nparts; i++ {
		off := int64(i) * partSize
		n := partSize
		if off+n > size {
			n = size - off
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, off, n int64) {
			defer wg.Done()
			defer func() { <-sem }()
			pr := r.do(pctx, OpMultipart, request{
				method: "PUT", key: key,
				query: url.Values{"partNumber": {strconv.Itoa(i + 1)}, "uploadId": {init.UploadID}},
				body:  partBody(body, off, n), size: n,
			})
			outs[i] = partOut{etag: pr.etag, res: pr}
			if pr.Err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = pr.Err
					cancel() // no point uploading the rest
				}
				mu.Unlock()
			}
		}(i, off, n)
	}
	wg.Wait()

	for _, o := range outs {
		res.Requests += o.res.Requests
		res.Phases.Add(o.res.Phases)
		res.Throttled += o.res.Throttled
		if o.res.Err == nil {
			res.Bytes += o.res.Bytes
		}
	}
	if firstErr != nil {
		r.abortMultipart(ctx, key, init.UploadID, &res)
		res.Err = fmt.Errorf("upload part: %w", firstErr)
		return res
	}

	// 3. Complete.
	var body2 strings.Builder
	body2.WriteString("<CompleteMultipartUpload>")
	for i, o := range outs {
		fmt.Fprintf(&body2, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, o.etag)
	}
	body2.WriteString("</CompleteMultipartUpload>")
	payload := body2.String()
	done := r.do(ctx, OpMultipart, request{
		method: "POST", key: key, query: url.Values{"uploadId": {init.UploadID}},
		body: func() io.ReadCloser { return io.NopCloser(strings.NewReader(payload)) },
		size: int64(len(payload)), discard: true,
		headers: map[string]string{"Content-Type": "application/xml"},
	})
	res.Requests += done.Requests
	res.Phases.Add(done.Phases)
	res.Throttled += done.Throttled
	res.Status = done.Status
	if done.Err != nil {
		r.abortMultipart(ctx, key, init.UploadID, &res)
		res.Err = fmt.Errorf("complete multipart upload: %w", done.Err)
		return res
	}
	// S3 can return 200 with an error document in the body: a completion
	// that reports failure must not be counted as a success.
	if bytes := done.rawBody; len(bytes) > 0 && strings.Contains(string(bytes), "<Error>") {
		res.Err = fmt.Errorf("complete multipart upload: %s", strings.TrimSpace(string(bytes)))
		return res
	}
	res.Bytes = size
	return res
}

// abortMultipart cleans up a failed upload so the bucket is not left paying
// for parts nobody will ever complete.
func (r *Raw) abortMultipart(ctx context.Context, key, uploadID string, res *OpResult) {
	// A fresh context: the operation's may already be cancelled.
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	a := r.do(actx, OpMultipart, request{
		method: "DELETE", key: key, query: url.Values{"uploadId": {uploadID}}, discard: true,
	})
	res.Requests += a.Requests
	res.Phases.Add(a.Phases)
}

// partBody slices a window out of an object's content for one part.
func partBody(body Body, off, n int64) Body {
	return func() io.ReadCloser {
		rc := body()
		if off > 0 {
			if s, ok := rc.(io.Seeker); ok {
				if _, err := s.Seek(off, io.SeekStart); err == nil {
					return readCloser{io.LimitReader(rc, n), rc}
				}
			}
			io.CopyN(io.Discard, rc, off)
		}
		return readCloser{io.LimitReader(rc, n), rc}
	}
}

type readCloser struct {
	io.Reader
	c io.Closer
}

func (r readCloser) Close() error { return r.c.Close() }
