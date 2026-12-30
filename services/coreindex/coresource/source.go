package coresource

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	readAttempts    = 7
	readIdleTimeout = time.Minute
	maxCatalogBytes = 256 << 20
)

// errGone means the source no longer has a file its catalog named.
var errGone = errors.New("the source does not have the file")

// source reads a publisher's files over HTTP or from a folder.
type source struct {
	root      string // web address or folder, without a trailing slash
	web       bool
	client    *http.Client
	agent     string
	retryWait time.Duration
}

func openSource(where string, connections int, agent string, retryWait time.Duration) *source {
	s := &source{root: strings.TrimRight(where, "/"), client: newHTTPClient(connections), agent: agent, retryWait: retryWait}
	s.web = isWeb(where)
	return s
}

func isWeb(ref string) bool {
	return strings.HasPrefix(ref, "https://") || strings.HasPrefix(ref, "http://")
}

func (s *source) catalogAddress(chain string) string { return s.root + "/" + chain + "/" + CatalogName }

func (s *source) catalog(ctx context.Context, chain string) (*Catalog, error) {
	address := s.catalogAddress(chain)
	data, err := s.readAll(ctx, address)
	if errors.Is(err, errGone) {
		return nil, fmt.Errorf("%s publishes no chain named %q: %s was not found", s.root, chain, address)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", address, err)
	}
	c, err := ParseCatalog(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", address, err)
	}
	if c.LastBlock == 0 {
		return nil, fmt.Errorf("%s lists no blocks", address)
	}
	return c, nil
}

func (s *source) readAll(ctx context.Context, address string) ([]byte, error) {
	var last error
	for attempt := range readAttempts {
		if attempt > 0 {
			if err := sleep(ctx, s.retryWait<<(attempt-1)); err != nil {
				return nil, err
			}
		}
		r, err := s.open(ctx, address, 0, -1)
		if err == nil {
			var data []byte
			data, err = io.ReadAll(io.LimitReader(r, maxCatalogBytes))
			r.Close()
			if err == nil {
				return data, nil
			}
		}
		if last = err; permanent(err) {
			break
		}
	}
	return nil, last
}

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

func permanent(err error) bool {
	var p permanentError
	return errors.As(err, &p) || errors.Is(err, errGone) || errors.Is(err, context.Canceled)
}

// resolve turns a URL from chain's catalog into an address.
func (s *source) resolve(chain, ref string) (string, error) {
	if isWeb(ref) {
		return ref, nil
	}
	if u, err := url.Parse(ref); err != nil || u.Scheme != "" || !filepath.IsLocal(ref) {
		return "", fmt.Errorf("the catalog names %q, which is no web address or path below the catalog", ref)
	}
	return s.root + "/" + chain + "/" + ref, nil
}

// open reads length bytes from offset, or the whole file when length is negative.
func (s *source) open(ctx context.Context, address string, offset, length int64) (io.ReadCloser, error) {
	if !isWeb(address) {
		f, err := os.Open(address)
		if errors.Is(err, os.ErrNotExist) {
			return nil, errGone
		}
		if err != nil {
			return nil, permanentError{err}
		}
		if length < 0 {
			return f, nil
		}
		return struct {
			io.Reader
			io.Closer
		}{io.NewSectionReader(f, offset, length), f}, nil
	}

	ctx, cancel := context.WithCancelCause(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		cancel(nil)
		return nil, permanentError{err}
	}
	req.Header.Set("User-Agent", s.agent)
	if length >= 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	}
	resp, err := s.client.Do(req)
	if err != nil {
		cancel(nil)
		return nil, err
	}
	fail := func(err error) (io.ReadCloser, error) {
		resp.Body.Close()
		cancel(nil)
		return nil, err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		if length >= 0 {
			return fail(permanentError{fmt.Errorf("%s: the server does not answer requests for part of a file, which a restore needs", address)})
		}
	case http.StatusPartialContent:
		if want := fmt.Sprintf("bytes %d-", offset); !strings.HasPrefix(resp.Header.Get("Content-Range"), want) {
			return fail(permanentError{fmt.Errorf("%s: asked for bytes from %d and got %q", address, offset, resp.Header.Get("Content-Range"))})
		}
	case http.StatusForbidden, http.StatusNotFound, http.StatusGone: // storage that hides its listing answers 403 for a missing file
		return fail(errGone)
	case http.StatusRequestedRangeNotSatisfiable:
		return fail(permanentError{fmt.Errorf("%s is shorter than the catalog says", address)})
	default:
		return fail(fmt.Errorf("%s: %s", address, resp.Status))
	}
	idle := time.AfterFunc(readIdleTimeout, func() { cancel(fmt.Errorf("%s sent nothing for %s", address, readIdleTimeout)) })
	return &idleReader{body: resp.Body, idle: idle, ctx: ctx, cancel: cancel}, nil
}

type idleReader struct {
	body   io.ReadCloser
	idle   *time.Timer
	ctx    context.Context
	cancel context.CancelCauseFunc
}

func (r *idleReader) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	r.idle.Reset(readIdleTimeout)
	if err != nil && err != io.EOF && r.ctx.Err() != nil {
		err = context.Cause(r.ctx)
	}
	return n, err
}

func (r *idleReader) Close() error {
	r.idle.Stop()
	err := r.body.Close()
	r.cancel(nil)
	return err
}

// resumingReader reads one byte range and, when the connection breaks, asks again for the rest of it.
type resumingReader struct {
	s              *source
	ctx            context.Context
	address        string
	offset, remain int64
	body           io.ReadCloser
	failures       int
}

func (s *source) read(ctx context.Context, address string, offset, length int64) *resumingReader {
	return &resumingReader{s: s, ctx: ctx, address: address, offset: offset, remain: length}
}

func (r *resumingReader) Read(p []byte) (int, error) {
	for {
		if r.remain == 0 {
			return 0, io.EOF
		}
		if r.body == nil {
			body, err := r.s.open(r.ctx, r.address, r.offset, r.remain)
			if err != nil {
				if err := r.retry(err); err != nil {
					return 0, err
				}
				continue
			}
			r.body = body
		}
		n, err := r.body.Read(p[:min(int64(len(p)), r.remain)])
		r.offset += int64(n)
		r.remain -= int64(n)
		if n > 0 {
			r.failures = 0
		}
		if err != nil && r.remain > 0 {
			r.Close()
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			if err := r.retry(err); err != nil {
				return n, err
			}
		}
		if n > 0 {
			return n, nil
		}
	}
}

func (r *resumingReader) retry(err error) error {
	if permanent(err) || r.ctx.Err() != nil {
		return err
	}
	if r.failures++; r.failures >= readAttempts {
		return fmt.Errorf("gave up after %d attempts: %w", r.failures, err)
	}
	return sleep(r.ctx, r.s.retryWait<<(r.failures-1))
}

func (r *resumingReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}
