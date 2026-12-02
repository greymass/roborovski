package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/greymass/roborovski/libraries/logger"
)

// trace_index_ goes last so a stride stays listed until its other files are gone.
var traceFilePrefixes = []string{"trace_", "trace_trx_id_", "trace_index_"}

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
		span := fmt.Sprintf("%010d-%010d", c.next, c.next+c.stride)
		for _, p := range traceFilePrefixes {
			ok, err := c.remove(p + span + ".log")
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
	if c.dryRun {
		if _, err := os.Stat(src); err == nil {
			logger.Printf("sync", "Trace cleanup (dry run): would %s %s", c.mode, name)
		}
		return false, nil
	}
	var err error
	if c.mode == "move" {
		err = os.Rename(src, filepath.Join(c.archive, name))
	} else {
		err = os.Remove(src)
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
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
