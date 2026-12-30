package appendlog

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

var ErrSliceUnfinished = errors.New("slice is not finished")

func SliceDirName(span, num uint32) string {
	return fmt.Sprintf("history_%010d-%010d", num*span+1, (num+1)*span)
}

// SliceNumbers lists the slices that have a directory under basePath, in order.
func SliceNumbers(basePath string, span uint32) ([]uint32, error) {
	dirs, err := listSliceDirs(basePath, span)
	if err != nil {
		return nil, err
	}
	nums := make([]uint32, len(dirs))
	for i, d := range dirs {
		nums[i] = d.num
	}
	return nums, nil
}

// FinishedSlice is what a finished slice's own files say about it.
type FinishedSlice struct {
	Info     SliceInfo
	Bounds   CoreBounds
	LastData []byte // decompressed last block
}

// ReadFinishedSlice checks that dir holds every block of slice num and that its last record passes its CRC.
func ReadFinishedSlice(dir string, span, num uint32) (*FinishedSlice, error) {
	dataPath := filepath.Join(dir, "data.log")
	hdr, err := readSliceHeader(dataPath, span, num)
	if err != nil {
		return nil, err
	}
	if hdr.Finalized != 1 {
		return nil, fmt.Errorf("%s: %w", dir, ErrSliceUnfinished)
	}
	idx, err := LoadBlockIndex(filepath.Join(dir, "blocks.index"))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", dir, err)
	}
	entries := idx.GetAllEntries()
	start, end := hdr.StartBlock, hdr.EndBlock
	if start == 1 && len(entries) > 0 && entries[0].BlockNum == 2 {
		start = 2
	}
	if uint32(len(entries)) != end-start+1 {
		return nil, fmt.Errorf("%s: blocks.index lists %d blocks, the slice holds %d", dir, len(entries), end-start+1)
	}
	offset := uint64(HeaderSize)
	for i, e := range entries {
		if e.BlockNum != start+uint32(i) || e.Offset != offset {
			return nil, fmt.Errorf("%s: index entry %d is block %d at byte %d, expected block %d at byte %d", dir, i, e.BlockNum, e.Offset, start+uint32(i), offset)
		}
		offset += 8 + uint64(e.Size)
	}
	st, err := os.Stat(dataPath)
	if err != nil {
		return nil, err
	}
	if uint64(st.Size()) != offset {
		return nil, fmt.Errorf("%s: data.log holds %d bytes, its index covers %d", dir, st.Size(), offset)
	}
	b := CoreBounds{Head: end, SliceDataEnd: offset, SliceIndexLen: uint32(len(entries))}
	data, err := checkCommittedSlice(dir, span, num, b)
	if err != nil {
		return nil, err
	}
	info := SliceInfo{SliceNum: num, StartBlock: hdr.StartBlock, EndBlock: end, MaxBlock: end, BlocksPerSlice: span, Finalized: true, GlobMin: entries[0].GlobMin}
	for _, e := range entries {
		info.GlobMin = min(info.GlobMin, e.GlobMin)
		info.GlobMax = max(info.GlobMax, e.GlobMax)
	}
	return &FinishedSlice{Info: info, Bounds: b, LastData: data}, nil
}

// CheckSliceRecords reads every record of a finished slice through its CRC.
func CheckSliceRecords(dir string) error {
	r, err := NewReaderWithHeader(filepath.Join(dir, "data.log"))
	if err != nil {
		return err
	}
	defer r.Close()
	return r.ScanWithHeader(func(uint64, []byte) error { return nil })
}

// PutSliceInfos adds or replaces entries of slices.json.
func PutSliceInfos(basePath string, span uint32, put []SliceInfo) error {
	infos, err := readSliceInfos(basePath, span)
	if err != nil {
		return err
	}
	at := make(map[uint32]int, len(infos))
	for i, info := range infos {
		at[info.SliceNum] = i
	}
	for _, info := range put {
		if i, ok := at[info.SliceNum]; ok {
			infos[i] = info
			continue
		}
		at[info.SliceNum] = len(infos)
		infos = append(infos, info)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].SliceNum < infos[j].SliceNum })
	data, err := json.Marshal(infos)
	if err != nil {
		return err
	}
	return coremanifest.WriteFileAtomic(filepath.Join(basePath, "slices.json"), data)
}
