package internal

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeMapCount(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "max_map_count")
	if err := os.WriteFile(path, []byte(value+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestMapCountRefusesKernelDefault(t *testing.T) {
	b := NewMapBudget(&Config{LRUCacheSlices: 20}, true)
	if b.Total() != 65536+20+1024 {
		t.Fatalf("budget = %d", b.Total())
	}
	limit, err := CheckMapCount(writeMapCount(t, "65530"), b)
	if err == nil || limit != 65530 {
		t.Fatalf("limit %d, err %v", limit, err)
	}
	for _, want := range []string{"vm.max_map_count is 65530", "needs 66580", "sysctl -w vm.max_map_count=262144", "max-mapped-partitions"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
}

func TestMapCountAcceptsRaisedLimit(t *testing.T) {
	b := NewMapBudget(&Config{LRUCacheSlices: 20}, true)
	for _, value := range []string{"66580", "262144"} {
		if _, err := CheckMapCount(writeMapCount(t, value), b); err != nil {
			t.Fatalf("%s: %v", value, err)
		}
	}
	if _, err := CheckMapCount(writeMapCount(t, "66579"), b); err == nil {
		t.Fatal("one map short passed")
	}
}

func TestMapCountUsesPartitionCap(t *testing.T) {
	b := NewMapBudget(&Config{LRUCacheSlices: 20, MaxMappedPartitions: 4096}, true)
	if b.Partitions != 4096 {
		t.Fatalf("partitions = %d", b.Partitions)
	}
	if _, err := CheckMapCount(writeMapCount(t, "65530"), b); err != nil {
		t.Fatal(err)
	}
}

func TestMapCountSkipsSlicesForRemoteHistory(t *testing.T) {
	if b := NewMapBudget(&Config{LRUCacheSlices: 20}, false); b.Slices != 0 {
		t.Fatalf("slices = %d", b.Slices)
	}
}

func TestMapCountSkipsHostsWithoutProc(t *testing.T) {
	limit, err := CheckMapCount(filepath.Join(t.TempDir(), "absent"), NewMapBudget(&Config{}, true))
	if err != nil || limit != 0 {
		t.Fatalf("limit %d, err %v", limit, err)
	}
}

func TestMapCountRefusesUnreadableValue(t *testing.T) {
	if _, err := CheckMapCount(writeMapCount(t, "lots"), NewMapBudget(&Config{}, true)); err == nil {
		t.Fatal("unparsable value passed")
	}
}
