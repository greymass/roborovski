package tracereader

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestReadLayoutFindsLowestBlockOfConfiguredStride(t *testing.T) {
	dir := t.TempDir()
	writeForkScenario(t, dir, 20000, 30000, []forkScenarioEntry{{Number: 25002, Marker: 'B', Size: 8}, {Number: 25001, Marker: 'A', Size: 8}}, 25001)
	writeForkScenario(t, dir, 30000, 40000, []forkScenarioEntry{{Number: 30000, Marker: 'C', Size: 8}}, 30000)
	writeForkScenario(t, dir, 0, 500, []forkScenarioEntry{{Number: 300, Marker: 'D', Size: 8}}, 300)

	l, err := ReadLayout(&Config{Stride: 10000, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if l.Lowest != 25001 {
		t.Fatalf("Lowest = %d, want 25001", l.Lowest)
	}
	if !reflect.DeepEqual(l.Strides, []uint32{500, 10000}) {
		t.Fatalf("Strides = %v, want [500 10000]", l.Strides)
	}
}

func TestReadLayoutSkipsEmptyIndexFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "trace_index_0000010000-0000020000.log"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	writeForkScenario(t, dir, 20000, 30000, []forkScenarioEntry{{Number: 20000, Marker: 'A', Size: 8}}, 20000)

	l, err := ReadLayout(&Config{Stride: 10000, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if l.Lowest != 20000 {
		t.Fatalf("Lowest = %d, want 20000", l.Lowest)
	}
}

func TestReadLayoutOtherStrideOnly(t *testing.T) {
	dir := t.TempDir()
	writeForkScenario(t, dir, 0, 500, []forkScenarioEntry{{Number: 300, Marker: 'D', Size: 8}}, 300)

	l, err := ReadLayout(&Config{Stride: 10000, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if l.Lowest != 0 || !reflect.DeepEqual(l.Strides, []uint32{500}) {
		t.Fatalf("layout = %+v, want no blocks and strides [500]", l)
	}
}
