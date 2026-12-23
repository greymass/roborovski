package internal

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"

	"github.com/greymass/roborovski/libraries/corereader"
)

const MemoryGuideURL = "https://roborovski.io/guides/actionindex/#memory"

const gib = int64(1) << 30

type MemoryTotal struct {
	Bytes  int64
	Source string
}

// ResolveMemoryTotal takes the total from memory-limit-gb, then GOMEMLIMIT, then 0.9 of the cgroup's memory.max.
func ResolveMemoryTotal(settingGB int) (MemoryTotal, error) {
	return resolveMemoryTotal(settingGB, os.Getenv("GOMEMLIMIT"), debug.SetMemoryLimit(-1), "/proc/self/cgroup", "/sys/fs/cgroup")
}

func resolveMemoryTotal(settingGB int, gomemlimit string, runtimeLimit int64, procCgroup, cgroupRoot string) (MemoryTotal, error) {
	if settingGB > 0 {
		return MemoryTotal{Bytes: int64(settingGB) * gib, Source: "memory-limit-gb"}, nil
	}
	if gomemlimit != "" && runtimeLimit > 0 && runtimeLimit < math.MaxInt64 {
		return MemoryTotal{Bytes: runtimeLimit, Source: "GOMEMLIMIT"}, nil
	}
	if limit, ok := cgroupMemoryMax(procCgroup, cgroupRoot); ok {
		return MemoryTotal{Bytes: limit / 10 * 9, Source: "cgroup memory.max"}, nil
	}
	return MemoryTotal{}, fmt.Errorf("actionindex needs a memory total: set memory-limit-gb, set the GOMEMLIMIT environment variable, or run it in a cgroup with memory.max; see %s", MemoryGuideURL)
}

// cgroupMemoryMax returns the smallest memory.max on the path from the process's cgroup v2 to the root.
func cgroupMemoryMax(procCgroup, cgroupRoot string) (int64, bool) {
	f, err := os.Open(procCgroup)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	var rel string
	found := false
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if path, ok := strings.CutPrefix(scanner.Text(), "0::"); ok {
			rel, found = path, true
			break
		}
	}
	if !found {
		return 0, false
	}
	root := filepath.Clean(cgroupRoot)
	dir := filepath.Join(root, rel)
	var smallest int64
	for {
		if data, err := os.ReadFile(filepath.Join(dir, "memory.max")); err == nil {
			if v, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64); err == nil && v > 0 && (smallest == 0 || v < smallest) {
				smallest = v
			}
		}
		if dir == root || !strings.HasPrefix(dir, root) {
			break
		}
		dir = filepath.Dir(dir)
	}
	return smallest, smallest > 0
}

type MemtablePlan struct {
	SizeMB        int
	StopThreshold int
}

// PlanMemtables gives the memtables an eighth of the total unless memtable-stop-threshold is set.
func PlanMemtables(total int64, sizeMB, explicitThreshold int) MemtablePlan {
	threshold := explicitThreshold
	if threshold <= 0 {
		threshold = int(total / 8 / (int64(sizeMB) << 20))
	}
	return MemtablePlan{SizeMB: sizeMB, StopThreshold: max(threshold, 4)}
}

func (p MemtablePlan) Bytes() int64 {
	return int64(p.SizeMB) << 20 * int64(p.StopThreshold)
}

type FixedMemory struct {
	LiveHeap    int64
	PebbleCache int64
	BlockCache  int64
}

func (f FixedMemory) Bytes() int64 {
	return f.LiveHeap + f.PebbleCache + f.BlockCache
}

// MeasureLiveHeap collects garbage and reads the heap still live, which holds everything loaded at startup.
func MeasureLiveHeap() int64 {
	runtime.GC()
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return int64(sample[0].Value.Uint64())
}

type MemoryDivision struct {
	Total     MemoryTotal
	Fixed     FixedMemory
	Memtables int64
	Headroom  int64
	Slices    int64
	Commit    int64
}

// DivideMemory keeps a fifth as headroom and splits what the fixed parts and memtables leave two to one between slices and the commit buffer.
func DivideMemory(total MemoryTotal, memtables MemtablePlan, fixed FixedMemory) MemoryDivision {
	usable := total.Bytes / 5 * 4
	rest := max(usable-memtables.Bytes()-fixed.Bytes(), 0)
	return MemoryDivision{
		Total:     total,
		Fixed:     fixed,
		Memtables: memtables.Bytes(),
		Headroom:  total.Bytes - usable,
		Slices:    rest / 3 * 2,
		Commit:    rest / 3,
	}
}

func (d MemoryDivision) CommitEntries() int {
	return int(d.Commit / bulkEntryBytes)
}

func (d MemoryDivision) CommitBlocks() uint32 {
	return uint32(max(d.Commit*10000/gib, 10000))
}

func (d MemoryDivision) String() string {
	return fmt.Sprintf("total %s GiB (%s), fixed %s (live heap %s, pebble cache %s, block cache %s), memtables %s, headroom %s, slices %s, commit %s",
		gibs(d.Total.Bytes), d.Total.Source, gibs(d.Fixed.Bytes()), gibs(d.Fixed.LiveHeap), gibs(d.Fixed.PebbleCache), gibs(d.Fixed.BlockCache),
		gibs(d.Memtables), gibs(d.Headroom), gibs(d.Slices), gibs(d.Commit))
}

// CheckSliceFloor fails when the slice share cannot hold the largest slice still to sync, naming the smallest total that can.
func (d MemoryDivision) CheckSliceFloor(largest corereader.SliceCost, memtableSizeMB, explicitThreshold int) error {
	if d.Slices > 0 && d.Slices >= largest.Bytes {
		return nil
	}
	smallest := SmallestMemoryTotal(d.Fixed, largest.Bytes, memtableSizeMB, explicitThreshold)
	slice := "no slice is left to sync"
	if largest.Bytes > 0 {
		slice = fmt.Sprintf("the largest slice still to sync, blocks %d to %d with %d actions, needs %s GiB",
			largest.Slice.StartBlock, max(largest.Slice.MaxBlock, largest.Slice.EndBlock), largest.Actions, gibs(largest.Bytes))
	}
	return fmt.Errorf("memory %s; %s. The smallest total that works is %d GiB; see %s", d, slice, smallest/gib, MemoryGuideURL)
}

// SmallestMemoryTotal is the smallest whole GiB total whose slice share holds floor bytes.
func SmallestMemoryTotal(fixed FixedMemory, floor int64, memtableSizeMB, explicitThreshold int) int64 {
	need := float64(fixed.Bytes()) + 1.5*float64(max(floor, 1))
	total := max(int64(math.Ceil(need/0.675/float64(gib))), 1) * gib
	for {
		d := DivideMemory(MemoryTotal{Bytes: total}, PlanMemtables(total, memtableSizeMB, explicitThreshold), fixed)
		if d.Slices > 0 && d.Slices >= floor {
			return total
		}
		total += gib
	}
}

func gibs(n int64) string {
	return strconv.FormatFloat(float64(n)/float64(gib), 'f', 1, 64)
}
