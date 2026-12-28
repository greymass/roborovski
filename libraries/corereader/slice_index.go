package corereader

import (
	"encoding/binary"
	"fmt"
	"os"
	"sync"
)

const (
	sliceIndexHeaderSize = 4
	sliceIndexEntrySize  = 32
)

// sliceIndex serves a slice's blocks.index: one entry by its position, or the whole index as a map on request.
type sliceIndex struct {
	file  *os.File // nil when the entries do not cover consecutive blocks; entries then answers every lookup
	first uint32
	limit func() (uint32, bool)

	mu      sync.Mutex
	entries map[uint32]blockIndexEntry
}

func openSliceIndex(path string, limit func() (uint32, bool)) (*sliceIndex, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	idx := &sliceIndex{file: file, limit: limit}
	consecutive, err := idx.readExtent()
	if err == nil && consecutive {
		return idx, nil
	}
	if err == nil {
		_, err = idx.all()
	}
	file.Close()
	if err != nil {
		return nil, err
	}
	idx.file = nil
	return idx, nil
}

// readExtent sets first and reports whether the entries hold one consecutive block each, judged by the first, the last and the count.
func (idx *sliceIndex) readExtent() (bool, error) {
	st, err := idx.file.Stat()
	if err != nil {
		return false, err
	}
	if st.Size() < sliceIndexHeaderSize {
		return false, fmt.Errorf("block index too small")
	}
	count := (st.Size() - sliceIndexHeaderSize) / sliceIndexEntrySize
	if count == 0 {
		return false, nil
	}
	first, _, err := idx.readEntry(0)
	if err != nil {
		return false, err
	}
	last, _, err := idx.readEntry(count - 1)
	if err != nil {
		return false, err
	}
	idx.first = first
	return int64(last)-int64(first) == count-1, nil
}

func (idx *sliceIndex) readEntry(pos int64) (uint32, blockIndexEntry, error) {
	var buf [sliceIndexEntrySize]byte
	if _, err := idx.file.ReadAt(buf[:], sliceIndexHeaderSize+pos*sliceIndexEntrySize); err != nil {
		return 0, blockIndexEntry{}, err
	}
	blockNum, entry := parseBlockIndexEntry(buf[:])
	return blockNum, entry, nil
}

// lookup returns blockNum's entry within the limit; a miss may only mean that the index on disk has moved on.
func (idx *sliceIndex) lookup(blockNum uint32) (blockIndexEntry, bool) {
	if idx.file == nil {
		entry, found := idx.entries[blockNum]
		return entry, found
	}
	if blockNum < idx.first || idx.beyondLimit(blockNum) {
		return blockIndexEntry{}, false
	}
	got, entry, err := idx.readEntry(int64(blockNum - idx.first))
	if err != nil || got != blockNum {
		return blockIndexEntry{}, false
	}
	return entry, true
}

func (idx *sliceIndex) beyondLimit(blockNum uint32) bool {
	if idx.limit == nil {
		return false
	}
	lim, ok := idx.limit()
	return ok && blockNum > lim
}

func (idx *sliceIndex) isEmpty() bool {
	if idx.file == nil {
		return len(idx.entries) == 0
	}
	return idx.beyondLimit(idx.first)
}

// all returns the index as it stood at the first call; callers must not change the map.
func (idx *sliceIndex) all() (map[uint32]blockIndexEntry, error) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.entries != nil {
		return idx.entries, nil
	}
	st, err := idx.file.Stat()
	if err != nil {
		return nil, err
	}
	data := make([]byte, st.Size())
	if _, err := idx.file.ReadAt(data, 0); err != nil {
		return nil, err
	}
	entries, err := parseBlockIndex(data)
	if err != nil {
		return nil, err
	}
	idx.entries = boundIndex(entries, idx.limit)
	return idx.entries, nil
}

func (idx *sliceIndex) close() {
	if idx.file != nil {
		idx.file.Close()
	}
}

func parseBlockIndex(data []byte) (map[uint32]blockIndexEntry, error) {
	if len(data) < sliceIndexHeaderSize {
		return nil, fmt.Errorf("block index too small")
	}
	data = data[sliceIndexHeaderSize:]
	index := make(map[uint32]blockIndexEntry, len(data)/sliceIndexEntrySize)
	for ; len(data) >= sliceIndexEntrySize; data = data[sliceIndexEntrySize:] {
		blockNum, entry := parseBlockIndexEntry(data)
		index[blockNum] = entry
	}
	return index, nil
}

func parseBlockIndexEntry(buf []byte) (uint32, blockIndexEntry) {
	return binary.LittleEndian.Uint32(buf[0:4]), blockIndexEntry{
		Offset:  binary.LittleEndian.Uint64(buf[4:12]),
		Size:    binary.LittleEndian.Uint32(buf[12:16]),
		GlobMin: binary.LittleEndian.Uint64(buf[16:24]),
		GlobMax: binary.LittleEndian.Uint64(buf[24:32]),
	}
}
