package internal

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

const (
	MaxMapCountPath     = "/proc/sys/vm/max_map_count"
	mapCountHeadroom    = 1024
	recommendedMapCount = 262144
)

type MapBudget struct {
	Partitions int
	Slices     int
	Headroom   int
}

func (b MapBudget) Total() int {
	return b.Partitions + b.Slices + b.Headroom
}

func NewMapBudget(cfg *Config, localHistory bool) MapBudget {
	b := MapBudget{Partitions: PartitionCount, Headroom: mapCountHeadroom}
	if cfg.MaxMappedPartitions > 0 && cfg.MaxMappedPartitions < PartitionCount {
		b.Partitions = cfg.MaxMappedPartitions
	}
	if localHistory {
		b.Slices = cfg.LRUCacheSlices
	}
	return b
}

// CheckMapCount returns limit 0 and no error when path is absent, as on hosts without /proc.
func CheckMapCount(path string, b MapBudget) (int, error) {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	limit, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", path, err)
	}
	if limit >= b.Total() {
		return limit, nil
	}
	want := max(recommendedMapCount, b.Total())
	return limit, fmt.Errorf("vm.max_map_count is %d and txindex needs %d memory maps (%d partitions, %d slices, %d for the runtime); "+
		"set it with `sysctl -w vm.max_map_count=%d` and keep it in /etc/sysctl.d/, or lower max-mapped-partitions",
		limit, b.Total(), b.Partitions, b.Slices, b.Headroom, want)
}
