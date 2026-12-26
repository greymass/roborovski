package internal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"time"

	"github.com/greymass/roborovski/libraries/compression"
)

var (
	ErrInvalidIndex = errors.New("invalid index file")
	ErrNotFound     = errors.New("not found")
)

// BlockIndexEntry represents a block's location in the log file
type BlockIndexEntry struct {
	BlockNum uint32
	Offset   uint64
	Size     uint32
	GlobMin  uint64
	GlobMax  uint64
}

// BlockIndex provides O(1) lookup of blocks by block number
type BlockIndex struct {
	entries  []BlockIndexEntry
	minBlock uint32
	maxBlock uint32
}

// LoadBlockIndex loads an index from a file
func LoadBlockIndex(path string) (*BlockIndex, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	// Read count
	countBytes := make([]byte, 4)
	if _, err := file.Read(countBytes); err != nil {
		return nil, err
	}
	count := binary.LittleEndian.Uint32(countBytes)

	if count == 0 || count > 10000000 { // Sanity check: max 10M blocks per index
		return nil, ErrInvalidIndex
	}

	// Read entries
	idx := &BlockIndex{
		entries: make([]BlockIndexEntry, count),
	}

	entryBytes := make([]byte, 32)
	for i := uint32(0); i < count; i++ {
		if _, err := file.Read(entryBytes); err != nil {
			return nil, err
		}

		entry := BlockIndexEntry{
			BlockNum: binary.LittleEndian.Uint32(entryBytes[0:4]),
			Offset:   binary.LittleEndian.Uint64(entryBytes[4:12]),
			Size:     binary.LittleEndian.Uint32(entryBytes[12:16]),
			GlobMin:  binary.LittleEndian.Uint64(entryBytes[16:24]),
			GlobMax:  binary.LittleEndian.Uint64(entryBytes[24:32]),
		}
		idx.entries[i] = entry

		// Track min/max
		if i == 0 {
			idx.minBlock = entry.BlockNum
			idx.maxBlock = entry.BlockNum
		} else {
			if entry.BlockNum < idx.minBlock {
				idx.minBlock = entry.BlockNum
			}
			if entry.BlockNum > idx.maxBlock {
				idx.maxBlock = entry.BlockNum
			}
		}
	}

	return idx, nil
}

// Count returns the number of entries
func (idx *BlockIndex) Count() int {
	return len(idx.entries)
}

// GetAllEntries returns all entries (for validation)
func (idx *BlockIndex) GetAllEntries() []BlockIndexEntry {
	return idx.entries
}

// GetTotalGlobs returns the total number of globs across all blocks
func (idx *BlockIndex) GetTotalGlobs() int {
	total := 0
	for _, entry := range idx.entries {
		if entry.GlobMax >= entry.GlobMin {
			total += int(entry.GlobMax - entry.GlobMin + 1)
		}
	}
	return total
}

// SliceInfo contains metadata about a single slice
type SliceInfo struct {
	SliceNum       uint32 `json:"slice_num"`
	StartBlock     uint32 `json:"start_block"`
	EndBlock       uint32 `json:"end_block"`
	MaxBlock       uint32 `json:"max_block"`
	BlocksPerSlice uint32 `json:"blocks_per_slice"`
	Finalized      bool   `json:"finalized"`
	GlobMin        uint64 `json:"glob_min"`
	GlobMax        uint64 `json:"glob_max"`
	IndexLimit     int    `json:"-"`
	DataEnd        uint64 `json:"-"`
}

// loadCommittedIndex reads the first n entries of blocks.index, which the manifest commits whatever the header count says.
func loadCommittedIndex(path string, n int) (*BlockIndex, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) < 4+n*32 {
		return nil, fmt.Errorf("blocks.index holds %d entries, the manifest commits %d", (len(data)-4)/32, n)
	}
	idx := &BlockIndex{entries: make([]BlockIndexEntry, n)}
	for i := 0; i < n; i++ {
		b := data[4+i*32 : 4+(i+1)*32]
		e := BlockIndexEntry{
			BlockNum: binary.LittleEndian.Uint32(b[0:4]),
			Offset:   binary.LittleEndian.Uint64(b[4:12]),
			Size:     binary.LittleEndian.Uint32(b[12:16]),
			GlobMin:  binary.LittleEndian.Uint64(b[16:24]),
			GlobMax:  binary.LittleEndian.Uint64(b[24:32]),
		}
		idx.entries[i] = e
		if i == 0 || e.BlockNum < idx.minBlock {
			idx.minBlock = e.BlockNum
		}
		if e.BlockNum > idx.maxBlock {
			idx.maxBlock = e.BlockNum
		}
	}
	return idx, nil
}

func lastCommittedEntry(path string, n int) (endBlock uint32, globMin, globMax uint64, err error) {
	idx, err := loadCommittedIndex(path, n)
	if err != nil {
		return 0, 0, 0, err
	}
	first, last := idx.entries[0], idx.entries[n-1]
	return last.BlockNum, first.GlobMin, last.GlobMax, nil
}

const (
	storeReadAttempts   = 5
	storeReadRetryDelay = 5 * time.Millisecond
)

var storeReadAt = func(f *os.File, buf []byte, off int64) (int, error) {
	return f.ReadAt(buf, off)
}

// mismatch marks a check failure that a later read of the same bytes can pass.
type mismatch string

func (m mismatch) Error() string { return string(m) }

// retryRead repeats read while it fails a check: ZFS before 2.1.12 can return zeros for a page another process is mapping.
func retryRead(read func() error) (reads int, err error) {
	delay := storeReadRetryDelay
	for reads = 1; ; reads++ {
		err = read()
		var m mismatch
		if err == nil || !errors.As(err, &m) {
			return reads, err
		}
		if reads == storeReadAttempts {
			return reads, fmt.Errorf("%w (%d reads)", err, reads)
		}
		time.Sleep(delay)
		delay *= 2
	}
}

// readRecord reads one data.log record, checks its size prefix and CRC, and returns the decompressed payload and the reads it took.
func readRecord(f *os.File, e BlockIndexEntry) ([]byte, int, error) {
	frame := make([]byte, 4+int(e.Size)+4)
	reads, err := retryRead(func() error {
		if _, err := storeReadAt(f, frame, int64(e.Offset)); err != nil {
			return fmt.Errorf("read frame at offset %d: %w", e.Offset, err)
		}
		if size := binary.LittleEndian.Uint32(frame[0:4]); size != e.Size {
			return mismatch(fmt.Sprintf("size prefix %d does not match index size %d", size, e.Size))
		}
		if want, got := binary.LittleEndian.Uint32(frame[4+e.Size:]), crc32.ChecksumIEEE(frame[4:4+e.Size]); want != got {
			return mismatch(fmt.Sprintf("CRC mismatch: trailer %08x, computed %08x", want, got))
		}
		return nil
	})
	if err != nil {
		return nil, reads, err
	}
	body := frame[4 : 4+e.Size]
	if len(body) >= 4 && binary.LittleEndian.Uint32(body[0:4]) == 0xFD2FB528 {
		out, err := compression.ZstdDecompress(nil, body)
		if err != nil {
			return nil, reads, fmt.Errorf("zstd: %w", err)
		}
		return out, reads, nil
	}
	return body, reads, nil
}
