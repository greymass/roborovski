package coresource

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var sliceFiles = []string{"data.log", "blocks.index", "sha256.txt"}

type hashCounter struct {
	h hash.Hash
	n int64
}

func newHashCounter() *hashCounter { return &hashCounter{h: sha256.New()} }

func (c *hashCounter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return c.h.Write(p)
}

func (c *hashCounter) sum() string { return hex.EncodeToString(c.h.Sum(nil)) }

// packer writes tar entries as zstd frames that end where the caller says, which together form one .tar.zst.
type packer struct {
	enc *zstd.Encoder
}

func newPacker() (*packer, error) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return nil, err
	}
	return &packer{enc: enc}, nil
}

type packEntry struct {
	name string
	size int64
	open func() (io.Reader, func(), error)
}

func fileEntry(name, from string, size int64) packEntry {
	return packEntry{name: name, size: size, open: func() (io.Reader, func(), error) {
		f, err := os.Open(from)
		if err != nil {
			return nil, nil, err
		}
		return io.LimitReader(f, size), func() { f.Close() }, nil
	}}
}

func bytesEntry(name, text string) packEntry {
	return packEntry{name: name, size: int64(len(text)), open: func() (io.Reader, func(), error) {
		return strings.NewReader(text), func() {}, nil
	}}
}

// frame writes the entries as one zstd frame and returns the frame's length and checksum.
func (p *packer) frame(w io.Writer, entries []packEntry) (n int64, sum string, err error) {
	count := newHashCounter()
	p.enc.Reset(io.MultiWriter(w, count))
	tw := tar.NewWriter(p.enc)
	for _, e := range entries {
		if err := addEntry(tw, e); err != nil {
			p.enc.Close()
			return 0, "", err
		}
	}
	if err := tw.Flush(); err != nil {
		return 0, "", err
	}
	if err := p.enc.Close(); err != nil {
		return 0, "", err
	}
	return count.n, count.sum(), nil
}

func addEntry(tw *tar.Writer, e packEntry) error {
	r, done, err := e.open()
	if err != nil {
		return err
	}
	defer done()
	if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: e.name, Size: e.size, Mode: 0644}); err != nil {
		return err
	}
	n, err := io.Copy(tw, r)
	if err == nil && n != e.size {
		err = fmt.Errorf("%s holds %d bytes, expected %d", e.name, n, e.size)
	}
	return err
}

// end writes the frame that closes the tar file.
func (p *packer) end(w io.Writer) error {
	p.enc.Reset(w)
	if _, err := p.enc.Write(make([]byte, 1024)); err != nil {
		return err
	}
	return p.enc.Close()
}

// diskError marks a failure on this machine, which another download cannot fix.
type diskError struct{ err error }

func (e *diskError) Error() string { return e.err.Error() }
func (e *diskError) Unwrap() error { return e.err }

type diskWriter struct{ w io.Writer }

func (d diskWriter) Write(p []byte) (int, error) {
	n, err := d.w.Write(p)
	if err != nil {
		err = &diskError{err}
	}
	return n, err
}

var decoders = sync.Pool{New: func() any {
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		panic(err)
	}
	return d
}}

// unpack writes the named tar entries of r into dir, syncs them and returns the checksum of each.
func unpack(r io.Reader, dir string, names []string, wrap func(io.Writer) io.Writer) (map[string]string, error) {
	dec := decoders.Get().(*zstd.Decoder)
	defer func() {
		dec.Reset(nil)
		decoders.Put(dec)
	}()
	if err := dec.Reset(r); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, &diskError{err}
	}
	sums := map[string]string{}
	tr := tar.NewReader(dec)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		name := path.Base(h.Name)
		for _, want := range names {
			if name != want {
				continue
			}
			if sums[name], err = unpackFile(tr, filepath.Join(dir, name), wrap); err != nil {
				return nil, err
			}
		}
	}
	for _, want := range names {
		if sums[want] == "" {
			return nil, fmt.Errorf("the file holds no %s", want)
		}
	}
	d, err := os.Open(dir)
	if err != nil {
		return nil, &diskError{err}
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return nil, &diskError{err}
	}
	return sums, nil
}

func unpackFile(r io.Reader, to string, wrap func(io.Writer) io.Writer) (string, error) {
	f, err := os.Create(to)
	if err != nil {
		return "", &diskError{err}
	}
	defer f.Close()
	var w io.Writer = f
	if wrap != nil {
		w = wrap(f)
	}
	count := newHashCounter()
	if _, err := io.Copy(io.MultiWriter(diskWriter{w}, count), r); err != nil {
		return "", err
	}
	if err := f.Sync(); err != nil {
		return "", &diskError{err}
	}
	return count.sum(), nil
}
