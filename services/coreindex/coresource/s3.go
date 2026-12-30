package coresource

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	s3PartSize    = 32 << 20
	emptyHash     = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	s3Attempts    = 6
	s3PartTimeout = 30 * time.Minute
)

type s3Target struct {
	name     string
	endpoint string
	bucket   string
	region   string
	keyID    string
	secret   string
	acl      string
	public   string

	client    *http.Client
	slots     chan struct{}
	limit     *limiter
	partSize  int
	retryWait time.Duration
	now       func() time.Time
}

func newS3Target(path string, s map[string]string, o PublishOptions, limit *limiter) (*s3Target, error) {
	for _, key := range []string{"S3_ENDPOINT", "S3_BUCKET", "S3_REGION", "S3_KEY_ID", "S3_SECRET", "PUBLIC_URL"} {
		if s[key] == "" {
			return nil, fmt.Errorf("%s does not set %s", path, key)
		}
	}
	return &s3Target{
		name: s["S3_ENDPOINT"] + "/" + s["S3_BUCKET"], endpoint: strings.TrimRight(s["S3_ENDPOINT"], "/"),
		bucket: s["S3_BUCKET"], region: s["S3_REGION"], keyID: s["S3_KEY_ID"], secret: s["S3_SECRET"], acl: s["S3_ACL"],
		public: strings.TrimRight(s["PUBLIC_URL"], "/"),
		client: newHTTPClient(o.Uploads), slots: make(chan struct{}, o.Uploads), limit: limit, partSize: o.partSize, retryWait: o.retryWait, now: time.Now,
	}, nil
}

// newHTTPClient speaks HTTP/1.1 only: HTTP/2 puts every transfer on one connection, and hosts limit the speed of each connection.
func newHTTPClient(connections int) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetHTTP1(true)
	tr.ForceAttemptHTTP2 = false
	tr.TLSNextProto = nil
	tr.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	tr.MaxIdleConnsPerHost = connections
	tr.ResponseHeaderTimeout = 2 * time.Minute
	tr.DisableCompression = true
	return &http.Client{Transport: tr}
}

func (t *s3Target) publicURL() string { return t.public }
func (t *s3Target) String() string    { return t.name }

func hmacSHA256(key []byte, text string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(text))
	return h.Sum(nil)
}

// sign adds an AWS Signature Version 4 over every header already set, the host and the payload's checksum.
func (t *s3Target) sign(req *http.Request, payloadHash string) {
	stamp := t.now().UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	names := []string{"host"}
	values := map[string]string{"host": req.URL.Host}
	for name := range req.Header {
		lower := strings.ToLower(name)
		names = append(names, lower)
		values[lower] = strings.TrimSpace(req.Header.Get(name))
	}
	slices.Sort(names)
	var headers strings.Builder
	for _, name := range names {
		headers.WriteString(name + ":" + values[name] + "\n")
	}
	signed := strings.Join(names, ";")
	query := strings.ReplaceAll(req.URL.Query().Encode(), "+", "%20")
	canonical := strings.Join([]string{req.Method, req.URL.EscapedPath(), query, headers.String(), signed, payloadHash}, "\n")
	scope := strings.Join([]string{stamp[:8], t.region, "s3", "aws4_request"}, "/")
	digest := sha256.Sum256([]byte(canonical))
	key := []byte("AWS4" + t.secret)
	for _, part := range strings.Split(scope, "/") {
		key = hmacSHA256(key, part)
	}
	signature := hex.EncodeToString(hmacSHA256(key, strings.Join([]string{"AWS4-HMAC-SHA256", stamp, scope, hex.EncodeToString(digest[:])}, "\n")))
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s,SignedHeaders=%s,Signature=%s", t.keyID, scope, signed, signature))
}

type s3Error struct {
	Status  int    `xml:"-"`
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

func (e *s3Error) Error() string {
	return strings.TrimSpace(fmt.Sprintf("status %d %s %s", e.Status, e.Code, e.Message))
}

// do sends one request, again after a network failure or a busy answer, and returns the answer's headers and body.
func (t *s3Target) do(ctx context.Context, method, key string, query url.Values, header map[string]string, body []byte) (http.Header, []byte, error) {
	address := t.endpoint + "/" + t.bucket
	if key != "" {
		address += "/" + key
	}
	if len(query) > 0 {
		address += "?" + strings.ReplaceAll(query.Encode(), "+", "%20")
	}
	sum := emptyHash
	if len(body) > 0 {
		h := sha256.Sum256(body)
		sum = hex.EncodeToString(h[:])
	}
	var last error
	for attempt := range s3Attempts {
		if attempt > 0 {
			if err := sleep(ctx, t.retryWait<<(attempt-1)); err != nil {
				return nil, nil, err
			}
		}
		h, data, err := t.once(ctx, method, address, header, body, sum)
		if err == nil {
			return h, data, nil
		}
		last = err
		if e, ok := err.(*s3Error); ok && e.Status < 500 && e.Status != http.StatusTooManyRequests && e.Status != http.StatusRequestTimeout && e.Status != http.StatusOK {
			break
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
	}
	if e, ok := last.(*s3Error); ok && e.Status == http.StatusNotFound {
		return nil, nil, errNotFound
	}
	return nil, nil, fmt.Errorf("%s %s: %w", method, strings.SplitN(address, "?", 2)[0], last)
}

func (t *s3Target) once(ctx context.Context, method, address string, header map[string]string, body []byte, sum string) (http.Header, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s3PartTimeout)
	defer cancel()
	var r io.Reader = http.NoBody
	if len(body) > 0 {
		r = limitReader{ctx, bytes.NewReader(body), t.limit}
	}
	req, err := http.NewRequestWithContext(ctx, method, address, r)
	if err != nil {
		return nil, nil, err
	}
	req.ContentLength = int64(len(body))
	for k, v := range header {
		req.Header.Set(k, v)
	}
	t.sign(req, sum)
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode/100 != 2 || bytes.Contains(data[:min(len(data), 512)], []byte("<Error>")) {
		e := &s3Error{}
		xml.Unmarshal(data, e)
		e.Status = resp.StatusCode
		return nil, nil, e
	}
	return resp.Header, data, nil
}

func (t *s3Target) objectHeaders(o putOptions) map[string]string {
	h := map[string]string{}
	if t.acl != "" {
		h["X-Amz-Acl"] = t.acl
	}
	if o.contentType != "" {
		h["Content-Type"] = o.contentType
	}
	if o.cacheControl != "" {
		h["Cache-Control"] = o.cacheControl
	}
	return h
}

func (t *s3Target) get(ctx context.Context, key string) ([]byte, error) {
	_, data, err := t.do(ctx, http.MethodGet, key, nil, nil, nil)
	return data, err
}

func (t *s3Target) remove(ctx context.Context, key string) error {
	_, _, err := t.do(ctx, http.MethodDelete, key, nil, nil, nil)
	if err == errNotFound {
		return nil
	}
	return err
}

func (t *s3Target) abandon(ctx context.Context, prefix string) error {
	for {
		_, data, err := t.do(ctx, http.MethodGet, "", url.Values{"uploads": {""}, "prefix": {prefix + "/"}}, nil, nil)
		if err != nil {
			return err
		}
		var list struct {
			IsTruncated bool
			Upload      []struct{ Key, UploadId string }
		}
		if err := xml.Unmarshal(data, &list); err != nil {
			return fmt.Errorf("list unfinished uploads: %w", err)
		}
		for _, u := range list.Upload {
			if _, _, err := t.do(ctx, http.MethodDelete, u.Key, url.Values{"uploadId": {u.UploadId}}, nil, nil); err != nil && err != errNotFound {
				return err
			}
		}
		if !list.IsTruncated || len(list.Upload) == 0 {
			return nil
		}
	}
}

type s3Part struct {
	PartNumber int
	ETag       string
}

// s3Upload sends one part per upload slot at a time, and a file of one part as a single request.
type s3Upload struct {
	t     *s3Target
	ctx   context.Context
	stop  context.CancelFunc
	key   string
	o     putOptions
	buf   []byte
	id    string
	parts []s3Part
	wg    sync.WaitGroup
	mu    sync.Mutex
	err   error
}

func (t *s3Target) create(ctx context.Context, key string, o putOptions) (upload, error) {
	ctx, stop := context.WithCancel(ctx)
	return &s3Upload{t: t, ctx: ctx, stop: stop, key: key, o: o}, nil
}

func (u *s3Upload) failed() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.err
}

func (u *s3Upload) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		if len(u.buf) == u.t.partSize {
			if err := u.sendPart(); err != nil {
				return 0, err
			}
		}
		if u.buf == nil {
			u.buf = make([]byte, 0, min(u.t.partSize, max(len(p), 1<<20)))
		}
		n := min(len(p), u.t.partSize-len(u.buf))
		u.buf = append(u.buf, p[:n]...)
		p = p[n:]
	}
	return written, nil
}

func (u *s3Upload) sendPart() error {
	if err := u.failed(); err != nil {
		return err
	}
	if u.id == "" {
		_, data, err := u.t.do(u.ctx, http.MethodPost, u.key, url.Values{"uploads": {""}}, u.t.objectHeaders(u.o), nil)
		if err != nil {
			return err
		}
		var started struct{ UploadId string }
		if err := xml.Unmarshal(data, &started); err != nil || started.UploadId == "" {
			return fmt.Errorf("start upload of %s: the storage host returned no upload ID", u.key)
		}
		u.id = started.UploadId
	}
	select {
	case u.t.slots <- struct{}{}:
	case <-u.ctx.Done():
		return u.ctx.Err()
	}
	body, n := u.buf, len(u.parts)+1
	u.buf = nil
	u.mu.Lock()
	u.parts = append(u.parts, s3Part{PartNumber: n})
	u.mu.Unlock()
	u.wg.Go(func() {
		defer func() { <-u.t.slots }()
		h, _, err := u.t.do(u.ctx, http.MethodPut, u.key, url.Values{"partNumber": {strconv.Itoa(n)}, "uploadId": {u.id}}, nil, body)
		u.mu.Lock()
		defer u.mu.Unlock()
		if err != nil {
			if u.err == nil {
				u.err = err
			}
			u.stop()
			return
		}
		u.parts[n-1].ETag = h.Get("ETag")
	})
	return nil
}

func (u *s3Upload) commit() error {
	defer u.stop()
	if u.id == "" {
		_, _, err := u.t.do(u.ctx, http.MethodPut, u.key, nil, u.t.objectHeaders(u.o), u.buf)
		return err
	}
	if len(u.buf) > 0 {
		if err := u.sendPart(); err != nil {
			u.abort()
			return err
		}
	}
	u.wg.Wait()
	if err := u.failed(); err != nil {
		u.abort()
		return err
	}
	body, err := xml.Marshal(struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Part    []s3Part
	}{Part: u.parts})
	if err == nil {
		_, _, err = u.t.do(u.ctx, http.MethodPost, u.key, url.Values{"uploadId": {u.id}}, map[string]string{"Content-Type": "application/xml"}, body)
	}
	if err != nil {
		u.abort()
	}
	return err
}

func (u *s3Upload) abort() {
	u.stop()
	u.wg.Wait()
	if u.id == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(u.ctx), time.Minute)
	defer cancel()
	u.t.do(ctx, http.MethodDelete, u.key, url.Values{"uploadId": {u.id}}, nil, nil)
	u.id = ""
}
