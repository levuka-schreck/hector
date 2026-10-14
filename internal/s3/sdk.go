//go:build sdk

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
)

// SDK is the second backend: requests go through the AWS SDK, so what is
// measured is what an application built on the SDK would see, including its
// retry and pooling behaviour.
//
// The per-phase breakdown is thinner here on purpose. The SDK owns the HTTP
// client, so hooking httptrace into it would measure the SDK's internals
// rather than the endpoint's; total and TTFB are what can be honestly
// reported through it. Use --client raw when the phases are the question.
type SDK struct {
	cfg  Config
	api  *awss3.Client
	hc   *http.Client
	cnt  counters
	once sync.Once
}

// NewSDK builds the SDK-backed client.
func NewSDK(cfg Config) (*SDK, error) {
	cfg = cfg.WithDefaults()
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, fmt.Errorf("the SDK client needs an endpoint and a bucket")
	}
	ep := cfg.Endpoint
	if !strings.Contains(ep, "://") {
		ep = "https://" + ep
	}
	// Both backends share one transport builder and the SDK is handed the
	// resulting client whole, rather than the SDK's own buildable client
	// configured to look similar. A profile that compares the two is then
	// comparing the clients, not two different connection pools -- and the
	// pool Close() closes is the one that actually served the requests.
	c := &SDK{cfg: cfg}
	c.hc = &http.Client{
		Transport: &traceRT{base: newTransport(cfg), cnt: &c.cnt},
		Timeout:   cfg.RequestTimeout,
	}

	opts := []func(*awss3.Options){
		func(o *awss3.Options) {
			o.Region = cfg.Region
			o.BaseEndpoint = aws.String(ep)
			o.UsePathStyle = cfg.PathStyle
			o.HTTPClient = c.hc
			if cfg.AccessKey != "" {
				ak, sk, st := cfg.AccessKey, cfg.SecretKey, cfg.Session
				o.Credentials = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
					return aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk, SessionToken: st,
						Source: "hector"}, nil
				})
			}
			// The profile's retry policy, not the SDK's default of three.
			o.RetryMaxAttempts = cfg.MaxAttempts
			if cfg.MaxAttempts <= 1 {
				o.RetryMaxAttempts = 1
			}
			o.APIOptions = append(o.APIOptions, payloadSigning(cfg.SignPayload))
		},
	}
	c.api = awss3.New(awss3.Options{}, opts...)
	return c, nil
}

// payloadSigning makes the SDK hash request bodies, or not, exactly as the
// raw client does. Left alone it decides for itself from the TLS state and
// hashes every uploaded byte over plain HTTP: that is hector's own CPU
// charged to the endpoint's upload rate, and it needs a seekable body to do
// it. Every S3 operation carries one of these under a shared id, so the swap
// finds its target; if it somehow does not, there is no hash to replace.
func payloadSigning(sign bool) func(*middleware.Stack) error {
	return func(stack *middleware.Stack) error {
		var m middleware.FinalizeMiddleware = &v4.UnsignedPayload{}
		if sign {
			m = &v4.ComputePayloadSHA256{}
		}
		_, _ = stack.Finalize.Swap(m.ID(), m)
		return nil
	}
}

func (c *SDK) Name() string { return "sdk" }

func (c *SDK) Describe() string {
	parts := []string{"AWS SDK for Go v2"}
	if c.cfg.PathStyle {
		parts = append(parts, "path-style")
	}
	parts = append(parts, fmt.Sprintf("%d idle conns/host", c.cfg.MaxIdleConnsPerHost))
	if c.cfg.MaxAttempts > 1 {
		parts = append(parts, fmt.Sprintf("up to %d attempts", c.cfg.MaxAttempts))
	} else {
		parts = append(parts, "no retries")
	}
	return strings.Join(parts, ", ")
}

func (c *SDK) Stats() PoolStats { return c.cnt.snapshot() }
func (c *SDK) Close()           { c.hc.CloseIdleConnections() }

func (c *SDK) key(k string) string {
	if c.cfg.Prefix == "" {
		return k
	}
	return strings.TrimSuffix(c.cfg.Prefix, "/") + "/" + k
}

// track runs one logical operation and reports what it cost. The phases come
// from the connection rather than from the SDK, so they are as real as the
// raw client's; TotalNs is the whole API call, which is deliberately more
// than the phases sum to. The difference is the SDK's own overhead.
func (c *SDK) track(ctx context.Context, op, key string, f func(context.Context, *opTrace) (int64, error)) OpResult {
	res := OpResult{Op: op, Key: key, Attempts: 1}
	o := &opTrace{}
	start := time.Now()
	n, err := f(withOpTrace(ctx, o), o)
	total := time.Since(start).Nanoseconds()

	res.Phases, res.Requests, _ = o.wire()
	res.Phases.TotalNs = total
	if res.Requests == 0 {
		res.Requests = 1 // the call failed before reaching the wire
	}
	if res.Requests > 1 {
		res.Attempts = res.Requests
		c.cnt.retried.Add(int64(res.Requests - 1))
	}
	res.Bytes = n
	if err != nil {
		res.Err = translate(op, key, err)
		var e *Error
		if errors.As(res.Err, &e) && e.Throttle() {
			res.Throttled++
			c.cnt.throttled.Add(1)
		} else {
			c.cnt.failed.Add(1)
		}
	}
	return res
}

// translate turns an SDK error into the same shape the raw client reports,
// so findings and reports do not have to know which backend ran.
func translate(op, key string, err error) error {
	e := &Error{Op: op, Key: key}
	var api smithy.APIError
	if ok := errorsAs(err, &api); ok {
		e.Code = api.ErrorCode()
		e.Message = api.ErrorMessage()
	}
	var re *awshttp.ResponseError
	if errorsAs(err, &re) {
		e.Status = re.HTTPStatusCode()
		e.RequestID = re.ServiceRequestID()
	}
	if e.Code == "" {
		e.Code = "transport"
		e.Message = err.Error()
	}
	return e
}

func (c *SDK) Put(ctx context.Context, key string, size int64, body Body, o Opts) OpResult {
	return c.track(ctx, OpPut, key, func(ctx context.Context, _ *opTrace) (int64, error) {
		_, err := c.api.PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(c.cfg.Bucket), Key: aws.String(c.key(key)),
			Body: body(), ContentLength: aws.Int64(size),
			StorageClass: types.StorageClass(o.StorageClass),
		})
		if err != nil {
			return 0, err
		}
		return size, nil
	})
}

func (c *SDK) Get(ctx context.Context, key string) OpResult {
	return c.track(ctx, OpGet, key, func(ctx context.Context, _ *opTrace) (int64, error) {
		out, err := c.api.GetObject(ctx, &awss3.GetObjectInput{
			Bucket: aws.String(c.cfg.Bucket), Key: aws.String(c.key(key)),
		})
		if err != nil {
			return 0, err
		}
		defer out.Body.Close()
		return io.Copy(io.Discard, out.Body)
	})
}

func (c *SDK) GetRange(ctx context.Context, key string, off, length int64) OpResult {
	return c.track(ctx, OpRange, key, func(ctx context.Context, _ *opTrace) (int64, error) {
		out, err := c.api.GetObject(ctx, &awss3.GetObjectInput{
			Bucket: aws.String(c.cfg.Bucket), Key: aws.String(c.key(key)),
			Range: aws.String(fmt.Sprintf("bytes=%d-%d", off, off+length-1)),
		})
		if err != nil {
			return 0, err
		}
		defer out.Body.Close()
		return io.Copy(io.Discard, out.Body)
	})
}

func (c *SDK) Head(ctx context.Context, key string) OpResult {
	return c.track(ctx, OpHead, key, func(ctx context.Context, _ *opTrace) (int64, error) {
		_, err := c.api.HeadObject(ctx, &awss3.HeadObjectInput{
			Bucket: aws.String(c.cfg.Bucket), Key: aws.String(c.key(key)),
		})
		return 0, err
	})
}

func (c *SDK) Delete(ctx context.Context, key string) OpResult {
	return c.track(ctx, OpDelete, key, func(ctx context.Context, _ *opTrace) (int64, error) {
		_, err := c.api.DeleteObject(ctx, &awss3.DeleteObjectInput{
			Bucket: aws.String(c.cfg.Bucket), Key: aws.String(c.key(key)),
		})
		return 0, err
	})
}

func (c *SDK) Copy(ctx context.Context, srcKey, dstKey string, o Opts) OpResult {
	return c.track(ctx, OpCopy, dstKey, func(ctx context.Context, _ *opTrace) (int64, error) {
		_, err := c.api.CopyObject(ctx, &awss3.CopyObjectInput{
			Bucket: aws.String(c.cfg.Bucket), Key: aws.String(c.key(dstKey)),
			CopySource:   aws.String(c.cfg.Bucket + "/" + c.key(srcKey)),
			StorageClass: types.StorageClass(o.StorageClass),
		})
		return 0, err
	})
}

func (c *SDK) List(ctx context.Context, prefix string, maxKeys int) OpResult {
	keys := 0
	truncated := false
	res := c.track(ctx, OpList, "", func(ctx context.Context, o *opTrace) (int64, error) {
		in := &awss3.ListObjectsV2Input{Bucket: aws.String(c.cfg.Bucket)}
		if p := c.key(prefix); p != "" {
			in.Prefix = aws.String(p)
		}
		if maxKeys > 0 {
			in.MaxKeys = aws.Int32(int32(maxKeys))
		}
		out, err := c.api.ListObjectsV2(ctx, in)
		if err != nil {
			return 0, err
		}
		keys = len(out.Contents)
		truncated = aws.ToBool(out.IsTruncated)
		// What a listing moved is the response, not the objects it names.
		// Summing their sizes would report a throughput that never crossed
		// the wire, which for a big bucket is a spectacular lie.
		_, _, body := o.wire()
		return body, nil
	})
	res.Keys, res.Truncated = keys, truncated
	return res
}

func (c *SDK) MultipartPut(ctx context.Context, key string, size, partSize int64, parallel int, body Body, o Opts) OpResult {
	if partSize < 5<<20 {
		partSize = 5 << 20 // S3's floor for every part but the last
	}
	n := int((size + partSize - 1) / partSize)
	bucket, k := aws.String(c.cfg.Bucket), aws.String(c.key(key))

	res := c.track(ctx, OpMultipart, key, func(ctx context.Context, _ *opTrace) (int64, error) {
		// The class goes on the create; a part carrying it is rejected, and
		// the finished object takes the class the upload was created with.
		create, err := c.api.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
			Bucket: bucket, Key: k, StorageClass: types.StorageClass(o.StorageClass)})
		if err != nil {
			return 0, fmt.Errorf("create multipart upload: %w", err)
		}
		// From here on a failure leaves parts behind that the bucket would
		// keep charging for, so every exit aborts the upload.
		abort := func() {
			actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			c.api.AbortMultipartUpload(actx, &awss3.AbortMultipartUploadInput{
				Bucket: bucket, Key: k, UploadId: create.UploadId})
		}

		parts := make([]types.CompletedPart, n)
		sem := make(chan struct{}, max(1, parallel))
		var wg sync.WaitGroup
		var firstErr error
		var mu sync.Mutex
		pctx, cancel := context.WithCancel(ctx)
		defer cancel()

		for i := 0; i < n; i++ {
			off := int64(i) * partSize
			sz := partSize
			if off+sz > size {
				sz = size - off
			}
			wg.Add(1)
			sem <- struct{}{}
			go func(i int, off, sz int64) {
				defer wg.Done()
				defer func() { <-sem }()
				out, err := c.api.UploadPart(pctx, &awss3.UploadPartInput{
					Bucket: bucket, Key: k, UploadId: create.UploadId,
					PartNumber: aws.Int32(int32(i + 1)),
					Body:       partReader(body, off, sz), ContentLength: aws.Int64(sz),
				})
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					if firstErr == nil {
						firstErr = err
						cancel() // no point uploading the rest
					}
					return
				}
				parts[i] = types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(int32(i + 1))}
			}(i, off, sz)
		}
		wg.Wait()
		if firstErr != nil {
			abort()
			return 0, fmt.Errorf("upload part: %w", firstErr)
		}

		if _, err := c.api.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
			Bucket: bucket, Key: k, UploadId: create.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		}); err != nil {
			abort()
			return 0, fmt.Errorf("complete multipart upload: %w", err)
		}
		return size, nil
	})
	res.Parts = n
	// Every part is a request; the attempt count is the upload's shape, not
	// a retry count, so it is not reported as one.
	res.Attempts = 1
	return res
}

// ListAll pages through a prefix, returning every key with the profile's own
// prefix stripped back off, so the keys read the same as the ones it asked
// for. Used for cleanup rather than measurement.
func (c *SDK) ListAll(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	in := &awss3.ListObjectsV2Input{Bucket: aws.String(c.cfg.Bucket), MaxKeys: aws.Int32(1000)}
	if p := c.key(prefix); p != "" {
		in.Prefix = aws.String(p)
	}
	for {
		page, err := c.api.ListObjectsV2(ctx, in)
		if err != nil {
			return out, translate(OpList, "", err)
		}
		for _, o := range page.Contents {
			k := aws.ToString(o.Key)
			if pre := c.cfg.Prefix; pre != "" {
				k = strings.TrimPrefix(strings.TrimPrefix(k, strings.TrimSuffix(pre, "/")), "/")
			}
			out = append(out, k)
		}
		if !aws.ToBool(page.IsTruncated) || aws.ToString(page.NextContinuationToken) == "" {
			return out, nil
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

func (c *SDK) Probe(ctx context.Context) (EndpointInfo, error) {
	info := EndpointInfo{
		Endpoint: c.cfg.Endpoint, Bucket: c.cfg.Bucket, Region: c.cfg.Region,
		PathStyle: c.cfg.PathStyle, TLS: strings.HasPrefix(c.cfg.Endpoint, "https"),
		Client: c.Name(),
	}
	o := &opTrace{}
	start := time.Now()
	_, err := c.api.ListObjectsV2(withOpTrace(ctx, o), &awss3.ListObjectsV2Input{
		Bucket: aws.String(c.cfg.Bucket), MaxKeys: aws.Int32(1),
	})
	info.RTTNs = time.Since(start).Nanoseconds()
	if err != nil {
		return info, translate("probe", "", err)
	}
	if p, _, _ := o.wire(); p.TLSNs > 0 {
		info.TLS = true
	}
	return info, nil
}
