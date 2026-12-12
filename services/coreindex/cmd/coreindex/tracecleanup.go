package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/logger"
)

// trace_index_ goes last so a stride stays listed until its other files are gone.
func traceStrideFiles(span string) []string {
	return []string{"trace_" + span + ".log", "trace_" + span + ".clog", "trace_trx_id_" + span + ".log", "trace_index_" + span + ".log"}
}

type traceCleaner struct {
	dir     string
	mode    string
	archive string
	stride  uint32
	delay   uint32
	dryRun  bool
	next    uint32
	started bool
}

func newTraceCleaner(cfg *Config) *traceCleaner {
	if !cfg.IsTraceCleanupEnabled() {
		return nil
	}
	return &traceCleaner{
		dir:     cfg.TracePath,
		mode:    cfg.TraceCleanupMode,
		archive: cfg.TraceCleanupArchivePath,
		stride:  uint32(cfg.Stride),
		delay:   uint32(cfg.TraceCleanupBlockDelay),
		dryRun:  cfg.TraceCleanupDryRun,
	}
}

// clean removes every stride whose last block is at least delay blocks below the committed head.
func (c *traceCleaner) clean(committed uint32) (int, error) {
	if !c.started {
		lowest, ok, err := lowestTraceStride(c.dir, c.stride)
		if err != nil || !ok {
			return 0, err
		}
		c.next, c.started = lowest, true
	}
	if uint64(committed)+1 < uint64(c.delay) {
		return 0, nil
	}
	limit := uint64(committed) + 1 - uint64(c.delay)
	removed := 0
	for uint64(c.next)+uint64(c.stride) <= limit {
		names := traceStrideFiles(fmt.Sprintf("%010d-%010d", c.next, c.next+c.stride))
		if c.mode == "move" && !c.dryRun {
			for _, name := range names {
				_, serr := os.Lstat(filepath.Join(c.dir, name))
				if _, err := os.Lstat(filepath.Join(c.archive, name)); err == nil && serr == nil {
					return removed, fmt.Errorf("%s already exists in %s; move or remove it to let cleanup continue", name, c.archive)
				}
			}
		}
		for _, name := range names {
			ok, err := c.remove(name)
			if err != nil {
				return removed, err
			}
			if ok {
				removed++
			}
		}
		c.next += c.stride
	}
	return removed, nil
}

func runTraceCleaner(ctx context.Context, c *traceCleaner, head *atomic.Uint32, wake <-chan struct{}) {
	total, lastLog := 0, time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
		}
		removed, err := c.clean(head.Load())
		total += removed
		if err != nil {
			logger.Warning("Trace cleanup stopped at block %d: %v (will retry after the next commit)", c.next, err)
		}
		if total > 0 && time.Since(lastLog) >= 30*time.Second {
			logger.Printf("sync", "Trace cleanup: %d files removed so far; trace files now start at block %d", total, c.next)
			lastLog = time.Now()
		}
	}
}

func (c *traceCleaner) remove(name string) (bool, error) {
	src := filepath.Join(c.dir, name)
	if _, err := os.Lstat(src); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if c.dryRun {
		logger.Printf("sync", "Trace cleanup (dry run): would %s %s", c.mode, name)
		return false, nil
	}
	if c.mode == "move" {
		if err := moveFile(src, filepath.Join(c.archive, name)); err != nil {
			return false, err
		}
		return true, nil
	}
	if err := os.Remove(src); err != nil {
		return false, err
	}
	return true, nil
}

func moveFile(src, dst string) error {
	err := os.Rename(src, dst)
	if !errors.Is(err, syscall.EXDEV) {
		return err
	}
	tmp := dst + ".partial"
	if err := copyFileSynced(src, tmp); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(dst)); err != nil {
		return err
	}
	return os.Remove(src)
}

func copyFileSynced(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func lowestTraceStride(dir string, stride uint32) (uint32, bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	var lowest uint32
	found := false
	for _, e := range entries {
		var lb, ub uint64
		if n, _ := fmt.Sscanf(e.Name(), "trace_index_%010d-%010d.log", &lb, &ub); n != 2 || ub-lb != uint64(stride) {
			continue
		}
		if !found || uint32(lb) < lowest {
			lowest, found = uint32(lb), true
		}
	}
	return lowest, found, nil
}
