package internal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"
)

const (
	mergeReadMemory  = 1 << 30
	maxRunReadBuffer = 256 << 10
)

type runFile struct {
	file    *os.File
	entries int64
}

func openRun(path string) (*runFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open run file: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("stat run file: %w", err)
	}
	if info.Size()%WALEntrySize != 0 {
		f.Close()
		return nil, fmt.Errorf("run file %s ends inside an entry: %d bytes", path, info.Size())
	}
	return &runFile{file: f, entries: info.Size() / WALEntrySize}, nil
}

func (r *runFile) readFrom(firstByte byte, reader *bufio.Reader) error {
	var readErr error
	var b [1]byte
	start := sort.Search(int(r.entries), func(i int) bool {
		if _, err := r.file.ReadAt(b[:], int64(i)*WALEntrySize); err != nil {
			readErr = err
			return true
		}
		return b[0] >= firstByte
	})
	if readErr != nil {
		return fmt.Errorf("search run file: %w", readErr)
	}
	offset := int64(start) * WALEntrySize
	reader.Reset(io.NewSectionReader(r.file, offset, r.entries*WALEntrySize-offset))
	return nil
}

type Merger struct {
	basePath     string
	runs         []*runFile
	totalEntries int64
	entries      atomic.Int64
	partitions   atomic.Int64
}

func NewMerger(basePath string, runPaths []string) (*Merger, error) {
	m := &Merger{basePath: basePath}
	for i, path := range runPaths {
		r, err := openRun(path)
		if err != nil {
			m.Close()
			return nil, fmt.Errorf("open run %d: %w", i, err)
		}
		m.runs = append(m.runs, r)
		m.totalEntries += r.entries
	}
	return m, nil
}

func (m *Merger) Close() error {
	var errs []error
	for _, r := range m.runs {
		errs = append(errs, r.file.Close())
	}
	return errors.Join(errs...)
}

// Run has each worker merge one directory of 256 partitions at a time.
func (m *Merger) Run(workers int) error {
	workers = min(max(workers, 1), 256)
	bufferSize := min(maxRunReadBuffer, mergeReadMemory/(workers*max(len(m.runs), 1)))

	var next atomic.Int64
	var failed atomic.Bool
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			readers := make([]*bufio.Reader, len(m.runs))
			for i := range readers {
				readers[i] = bufio.NewReaderSize(nil, bufferSize)
			}
			for !failed.Load() {
				firstByte := next.Add(1) - 1
				if firstByte > 0xff {
					return
				}
				if err := m.mergeDirectory(byte(firstByte), readers); err != nil {
					errs[w] = err
					failed.Store(true)
				}
			}
		}()
	}
	wg.Wait()

	if err := errors.Join(errs...); err != nil {
		return err
	}
	if merged := m.entries.Load(); merged != m.totalEntries {
		return fmt.Errorf("merged %d of %d entries: a run file is not in partition order", merged, m.totalEntries)
	}
	return nil
}

func (m *Merger) mergeDirectory(firstByte byte, readers []*bufio.Reader) error {
	for i, run := range m.runs {
		if err := run.readFrom(firstByte, readers[i]); err != nil {
			return err
		}
	}
	for secondByte := range 256 {
		id := uint16(firstByte)<<8 | uint16(secondByte)
		writer := NewPartitionWriter(PartitionIDToPath(m.basePath, id))
		for _, reader := range readers {
			if err := readPartition(reader, id, writer); err != nil {
				return fmt.Errorf("read partition %04x: %w", id, err)
			}
		}
		if len(writer.entries) == 0 {
			continue
		}
		if err := os.MkdirAll(PartitionIDToDirPath(m.basePath, id), 0755); err != nil {
			return fmt.Errorf("mkdir partition dir %04x: %w", id, err)
		}
		if err := writer.Finalize(); err != nil {
			return fmt.Errorf("finalize partition %04x: %w", id, err)
		}
		m.entries.Add(int64(len(writer.entries)))
		m.partitions.Add(1)
	}
	return nil
}

func readPartition(reader *bufio.Reader, id uint16, writer *PartitionWriter) error {
	for {
		data, err := reader.Peek(WALEntrySize)
		if err == io.EOF && len(data) == 0 {
			return nil
		}
		if err != nil {
			return err
		}
		entry, err := DecodeWALEntry(data)
		if err != nil {
			return err
		}
		if Prefix5ToPartitionID(entry.Prefix5) != id {
			return nil
		}
		writer.AddEntry(Prefix5ToPrefix3(entry.Prefix5), entry.BlockNum)
		if _, err := reader.Discard(WALEntrySize); err != nil {
			return err
		}
	}
}
