package abicache

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

const IndexEntrySize = indexEntrySize

// Extend appends the entries of the cache at fromPath for blocks above after to the cache at basePath, which ends at or below after.
func Extend(basePath, fromPath string, after uint32) error {
	index, err := os.ReadFile(filepath.Join(fromPath, "abis.index"))
	if err != nil {
		return err
	}
	if len(index)%indexEntrySize != 0 {
		return fmt.Errorf("%s: abis.index holds %d bytes, not a whole number of entries", fromPath, len(index))
	}
	first, last := -1, uint32(0)
	for i := 0; i < len(index); i += indexEntrySize {
		block := binary.LittleEndian.Uint32(index[i:])
		if block < last {
			return fmt.Errorf("%s: abis.index lists block %d after block %d", fromPath, block, last)
		}
		last = block
		if first < 0 && block > after {
			first = i
		}
	}
	w, err := NewWriter(basePath)
	if err != nil {
		return err
	}
	defer w.Close()
	if have, err := os.ReadFile(filepath.Join(basePath, "abis.index")); err != nil {
		return err
	} else if n := len(have); n >= indexEntrySize && binary.LittleEndian.Uint32(have[n-indexEntrySize:]) > after {
		return fmt.Errorf("%s holds ABI entries above block %d", basePath, after)
	}
	if first < 0 {
		return w.Sync()
	}

	from, err := os.Open(filepath.Join(fromPath, "abis.dat"))
	if err != nil {
		return err
	}
	defer from.Close()
	start := binary.LittleEndian.Uint64(index[first+12:])
	if _, err := from.Seek(int64(start), io.SeekStart); err != nil {
		return err
	}
	base, err := w.dataFile.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w.dataFile, from); err != nil {
		return err
	}
	add := index[first:]
	for i := 0; i < len(add); i += indexEntrySize {
		offset := binary.LittleEndian.Uint64(add[i+12:])
		if offset < start {
			return fmt.Errorf("%s: abis.index points back to byte %d", fromPath, offset)
		}
		binary.LittleEndian.PutUint64(add[i+12:], offset-start+uint64(base))
	}
	if err := w.dataFile.Sync(); err != nil {
		return err
	}
	if _, err := w.indexFile.Write(add); err != nil {
		return err
	}
	if err := w.Sync(); err != nil {
		return err
	}
	return coremanifest.SyncDir(basePath)
}
