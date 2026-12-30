package coresource

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

var errNotFound = errors.New("not found")

type putOptions struct {
	contentType  string
	cacheControl string
}

// target is where a publisher's files go. A file appears under its key only once its upload is committed.
type target interface {
	create(ctx context.Context, key string, o putOptions) (upload, error)
	get(ctx context.Context, key string) ([]byte, error)
	remove(ctx context.Context, key string) error
	abandon(ctx context.Context, prefix string) error // drops uploads an interrupted run left under prefix
	publicURL() string
	String() string
}

type upload interface {
	io.Writer
	commit() error
	abort()
}

func putBytes(ctx context.Context, t target, key string, data []byte, o putOptions) error {
	u, err := t.create(ctx, key, o)
	if err != nil {
		return err
	}
	if _, err := u.Write(data); err != nil {
		u.abort()
		return err
	}
	return u.commit()
}

// openTarget takes a folder, or a file of settings for S3-compatible storage.
func openTarget(where string, o PublishOptions, limit *limiter) (target, error) {
	st, err := os.Stat(where)
	switch {
	case err != nil:
		return nil, err
	case st.IsDir():
		return &folderTarget{root: where, limit: limit}, nil
	}
	settings, err := readSettings(where)
	if err != nil {
		return nil, err
	}
	return newS3Target(where, settings, o, limit)
}

// readSettings reads KEY=value lines, as a shell would source them.
func readSettings(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(strings.TrimPrefix(line, "export "), "=")
		if !ok {
			return nil, fmt.Errorf("%s line %d is not KEY=value", path, n)
		}
		value = strings.TrimSpace(value)
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		out[strings.TrimSpace(key)] = value
	}
	return out, sc.Err()
}

type folderTarget struct {
	root  string
	limit *limiter
}

const partialSuffix = ".partial"

func (t *folderTarget) publicURL() string { return "" }
func (t *folderTarget) String() string    { return t.root }

type folderUpload struct {
	f    *os.File
	path string
	w    io.Writer
}

func (t *folderTarget) create(ctx context.Context, key string, _ putOptions) (upload, error) {
	path := filepath.Join(t.root, filepath.FromSlash(key))
	if err := coremanifest.MkdirAllDurable(filepath.Dir(path)); err != nil {
		return nil, err
	}
	f, err := os.Create(path + partialSuffix)
	if err != nil {
		return nil, err
	}
	return &folderUpload{f: f, path: path, w: limitWriter{ctx, f, t.limit}}, nil
}

func (u *folderUpload) Write(p []byte) (int, error) { return u.w.Write(p) }

func (u *folderUpload) abort() {
	u.f.Close()
	os.Remove(u.path + partialSuffix)
}

func (u *folderUpload) commit() error {
	err := u.f.Sync()
	if err == nil {
		err = u.f.Close()
	}
	if err == nil {
		err = os.Rename(u.path+partialSuffix, u.path)
	}
	if err != nil {
		u.abort()
		return err
	}
	return coremanifest.SyncDir(filepath.Dir(u.path))
}

func (t *folderTarget) get(_ context.Context, key string) ([]byte, error) {
	data, err := os.ReadFile(filepath.Join(t.root, filepath.FromSlash(key)))
	if errors.Is(err, os.ErrNotExist) {
		return nil, errNotFound
	}
	return data, err
}

func (t *folderTarget) remove(_ context.Context, key string) error {
	err := os.Remove(filepath.Join(t.root, filepath.FromSlash(key)))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (t *folderTarget) abandon(_ context.Context, prefix string) error {
	left, err := filepath.Glob(filepath.Join(t.root, filepath.FromSlash(prefix), "*", "*"+partialSuffix))
	if err != nil {
		return err
	}
	for _, path := range left {
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

// limiter spaces bytes out to a rate that every upload of a run shares.
type limiter struct {
	perSecond float64
	mu        sync.Mutex
	free      time.Time
}

func newLimiter(perSecond int64) *limiter {
	if perSecond <= 0 {
		return nil
	}
	return &limiter{perSecond: float64(perSecond)}
}

func (l *limiter) wait(ctx context.Context, n int) error {
	if l == nil {
		return ctx.Err()
	}
	l.mu.Lock()
	now := time.Now()
	if l.free.Before(now) {
		l.free = now
	}
	delay := l.free.Sub(now)
	l.free = l.free.Add(time.Duration(float64(n) / l.perSecond * float64(time.Second)))
	l.mu.Unlock()
	return sleep(ctx, delay)
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type limitWriter struct {
	ctx   context.Context
	w     io.Writer
	limit *limiter
}

func (l limitWriter) Write(p []byte) (int, error) {
	if err := l.limit.wait(l.ctx, len(p)); err != nil {
		return 0, err
	}
	return l.w.Write(p)
}

type limitReader struct {
	ctx   context.Context
	r     io.Reader
	limit *limiter
}

func (l limitReader) Read(p []byte) (int, error) {
	n, err := l.r.Read(p[:min(len(p), 32<<10)])
	if n > 0 {
		if werr := l.limit.wait(l.ctx, n); werr != nil {
			return 0, werr
		}
	}
	return n, err
}
