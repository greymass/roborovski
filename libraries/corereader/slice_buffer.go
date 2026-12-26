package corereader

import (
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/greymass/roborovski/libraries/compression"
	"github.com/greymass/roborovski/libraries/logger"
)

// sliceDataPool provides reusable buffers for reading slice files.
// Buffers start small and grow as needed - once grown, they stay large in the pool.
// This adapts automatically to different chain activity levels.
var sliceDataPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, 0)
		return &buf
	},
}

type SliceBufferPool struct {
	mu sync.RWMutex

	buffers   map[uint32]*SliceBuffer
	lruList   *list.List
	maxBytes  int64
	usedBytes int64

	slicesLoaded int64
	blocksServed int64
	evictions    int64
	skipped      int64
	enabled      bool
}

type SliceBuffer struct {
	sliceNum  uint32
	data      []byte
	index     map[uint32]blockIndexEntry
	sizeBytes int64
	lruElem   *list.Element
}

func NewSliceBufferPool(maxSizeMB int64) *SliceBufferPool {
	if maxSizeMB <= 0 {
		logger.Printf("debug", "Slice buffer pool DISABLED (maxSizeMB=%d)", maxSizeMB)
		return &SliceBufferPool{enabled: false}
	}

	maxBytes := maxSizeMB * 1024 * 1024
	logger.Printf("debug", "Slice buffer pool ENABLED: %d MB max (%d bytes)", maxSizeMB, maxBytes)

	return &SliceBufferPool{
		buffers:  make(map[uint32]*SliceBuffer),
		lruList:  list.New(),
		maxBytes: maxBytes,
		enabled:  true,
	}
}

func (pool *SliceBufferPool) GetSliceBuffer(sliceNum uint32) *SliceBuffer {
	if !pool.enabled {
		return nil
	}

	pool.mu.RLock()
	buffer, found := pool.buffers[sliceNum]
	pool.mu.RUnlock()

	if found {
		pool.mu.Lock()
		pool.blocksServed++
		pool.lruList.MoveToFront(buffer.lruElem)
		pool.mu.Unlock()
		return buffer
	}

	return nil
}

func (pool *SliceBufferPool) Has(sliceNum uint32) bool {
	if !pool.enabled {
		return false
	}

	pool.mu.RLock()
	_, found := pool.buffers[sliceNum]
	pool.mu.RUnlock()

	return found
}

func (pool *SliceBufferPool) LoadSlice(sliceNum uint32, data []byte, index map[uint32]blockIndexEntry, finalized bool) bool {
	if !pool.enabled {
		return false
	}

	if !finalized {
		pool.mu.Lock()
		pool.skipped++
		pool.mu.Unlock()
		return false
	}

	pool.mu.Lock()
	defer pool.mu.Unlock()

	if existing, found := pool.buffers[sliceNum]; found {
		pool.lruList.MoveToFront(existing.lruElem)
		return false
	}

	return pool.loadLocked(sliceNum, data, index)
}

func (pool *SliceBufferPool) loadLocked(sliceNum uint32, data []byte, index map[uint32]blockIndexEntry) bool {
	sizeBytes := int64(len(data))

	for pool.usedBytes+sizeBytes > pool.maxBytes && pool.lruList.Len() > 0 {
		oldest := pool.lruList.Back()
		if oldest == nil {
			break
		}

		oldSlice := oldest.Value.(uint32)
		oldBuffer := pool.buffers[oldSlice]

		ReturnSliceData(oldBuffer.data)

		pool.lruList.Remove(oldest)
		delete(pool.buffers, oldSlice)
		pool.usedBytes -= oldBuffer.sizeBytes
		pool.evictions++
	}

	buffer := &SliceBuffer{
		sliceNum:  sliceNum,
		data:      data,
		index:     index,
		sizeBytes: sizeBytes,
	}
	buffer.lruElem = pool.lruList.PushFront(sliceNum)
	pool.buffers[sliceNum] = buffer
	pool.usedBytes += sizeBytes
	pool.slicesLoaded++

	return true
}

func (buffer *SliceBuffer) GetBlockData(blockNum uint32) ([]byte, error) {
	entry, found := buffer.index[blockNum]
	if !found {
		return nil, fmt.Errorf("block %d not in buffered slice %d", blockNum, buffer.sliceNum)
	}

	offset := entry.Offset + 4
	size := entry.Size

	if offset+uint64(size) > uint64(len(buffer.data)) {
		return nil, fmt.Errorf("block %d offset out of bounds in buffered slice %d", blockNum, buffer.sliceNum)
	}

	rawData := buffer.data[offset : offset+uint64(size)]

	if len(rawData) >= 4 && binary.LittleEndian.Uint32(rawData[0:4]) == 0xFD2FB528 {
		decompressed, err := compression.ZstdDecompress(nil, rawData)
		if err != nil {
			return nil, fmt.Errorf("failed to decompress block %d from buffered slice: %w", blockNum, err)
		}
		return decompressed, nil
	}

	return rawData, nil
}

func (pool *SliceBufferPool) GetStats() (slicesLoaded, blocksServed, evictions, skipped int64, usedMB, maxMB int64, bufferCount int) {
	pool.mu.RLock()
	defer pool.mu.RUnlock()

	return pool.slicesLoaded, pool.blocksServed, pool.evictions, pool.skipped,
		pool.usedBytes / 1024 / 1024, pool.maxBytes / 1024 / 1024, len(pool.buffers)
}

func (pool *SliceBufferPool) LogStats() {
	loaded, served, evict, skip, usedMB, maxMB, count := pool.GetStats()

	logger.Printf("debug", "=== SLICE BUFFER POOL STATS ===")
	logger.Printf("debug", "Buffers in memory: %d slices (%d MB / %d MB)",
		count, usedMB, maxMB)
	logger.Printf("debug", "Slices loaded: %d (from disk)", loaded)
	logger.Printf("debug", "Blocks served: %d (from memory buffers)", served)
	logger.Printf("debug", "Evictions: %d (LRU) | Skipped: %d (non-finalized)", evict, skip)
}

func loadSliceData(basePath string, sliceInfo SliceInfo) ([]byte, map[uint32]blockIndexEntry, error) {
	data, index, _, err := loadSliceDataPooled(basePath, sliceInfo)
	return data, index, err
}

// loadSliceDataPooled is like loadSliceData but returns the pool pointer for proper return.
// The caller MUST call sliceDataPool.Put(poolPtr) when done with the data.
func loadSliceDataPooled(basePath string, sliceInfo SliceInfo) (data []byte, index map[uint32]blockIndexEntry, poolPtr *[]byte, err error) {
	return loadSliceBlocks(basePath, sliceInfo, 0, math.MaxUint32)
}

var readDataLog = func(f *os.File, buf []byte) error {
	_, err := io.ReadFull(f, buf)
	return err
}

const (
	sliceReadAttempts   = 5
	sliceReadRetryDelay = 5 * time.Millisecond
)

var errSliceChecksum = errors.New("slice data does not match its checksums")

// loadSliceBlocks reads a slice again when blocks first to last fail their checksums: ZFS before 2.1.12 can return zeros for a page another reader is mapping.
func loadSliceBlocks(basePath string, sliceInfo SliceInfo, first, last uint32) (data []byte, index map[uint32]blockIndexEntry, poolPtr *[]byte, err error) {
	sliceDir := filepath.Join(basePath, fmt.Sprintf("history_%010d-%010d",
		sliceInfo.StartBlock, sliceInfo.MaxBlock))

	delay := sliceReadRetryDelay
	for attempt := 1; ; attempt++ {
		data, index, poolPtr, err = readSliceFiles(sliceDir)
		if err != nil {
			return nil, nil, nil, err
		}
		bad, ok := verifySliceBlocks(data, index, first, last)
		if ok {
			return data, index, poolPtr, nil
		}
		sliceDataPool.Put(poolPtr)
		if attempt == sliceReadAttempts {
			return nil, nil, nil, fmt.Errorf("block %d in slice %d after %d reads: %w", bad, sliceInfo.SliceNum, attempt, errSliceChecksum)
		}
		logger.Printf("warning", "Block %d in slice %d failed its checksum, reading the slice again", bad, sliceInfo.SliceNum)
		time.Sleep(delay)
		delay *= 2
	}
}

func readSliceFiles(sliceDir string) ([]byte, map[uint32]blockIndexEntry, *[]byte, error) {
	blockIdx, err := loadBlockIndexSimple(filepath.Join(sliceDir, "blocks.index"))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to load block index: %w", err)
	}

	f, err := os.Open(filepath.Join(sliceDir, "data.log"))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to open data.log: %w", err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to stat data.log: %w", err)
	}
	fileSize := fi.Size()

	bufPtr := sliceDataPool.Get().(*[]byte)
	if int64(cap(*bufPtr)) < fileSize {
		*bufPtr = make([]byte, fileSize)
	}
	data := (*bufPtr)[:fileSize]

	if err := readDataLog(f, data); err != nil {
		sliceDataPool.Put(bufPtr)
		return nil, nil, nil, fmt.Errorf("failed to read data.log: %w", err)
	}
	return data, blockIdx, bufPtr, nil
}

func verifySliceBlocks(data []byte, index map[uint32]blockIndexEntry, first, last uint32) (uint32, bool) {
	for blockNum, e := range index {
		if blockNum >= first && blockNum <= last && !e.matchesData(data) {
			return blockNum, false
		}
	}
	return 0, true
}

func (e blockIndexEntry) matchesData(data []byte) bool {
	end := e.Offset + 4 + uint64(e.Size)
	return end+4 <= uint64(len(data)) &&
		binary.LittleEndian.Uint32(data[e.Offset:]) == e.Size &&
		crc32.ChecksumIEEE(data[e.Offset+4:end]) == binary.LittleEndian.Uint32(data[end:])
}

// ReturnSliceData returns a buffer to the pool.
// DEPRECATED: Use loadSliceDataPooled and return the poolPtr directly.
func ReturnSliceData(data []byte) {
	if data == nil {
		return
	}
	// BUG: Creates new pointer, doesn't actually pool. Kept for API compatibility.
	buf := data[:cap(data)]
	sliceDataPool.Put(&buf)
}

// DropFrom forgets buffers for slices numbered sliceNum and above; readers holding one keep their copy.
func (pool *SliceBufferPool) DropFrom(sliceNum uint32) {
	if pool == nil || !pool.enabled {
		return
	}
	pool.mu.Lock()
	defer pool.mu.Unlock()
	for num, buf := range pool.buffers {
		if num < sliceNum {
			continue
		}
		pool.lruList.Remove(buf.lruElem)
		delete(pool.buffers, num)
		pool.usedBytes -= buf.sizeBytes
	}
}
