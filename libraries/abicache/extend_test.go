package abicache

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type abiRow struct {
	block    uint32
	contract uint64
	abi      string
}

func writeRows(t *testing.T, dir string, rows []abiRow) {
	t.Helper()
	w, err := NewWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := w.Write(r.block, r.contract, []byte(r.abi)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestExtendMatchesOneWriter(t *testing.T) {
	var rows []abiRow
	for i := uint32(1); i <= 12; i++ {
		rows = append(rows, abiRow{block: i * 10, contract: uint64(i % 3), abi: fmt.Sprintf(`{"version":"%s"}`, strings.Repeat("x", int(i)))})
	}
	whole := t.TempDir()
	writeRows(t, whole, rows)
	for _, kept := range []int{0, 5, 12} {
		dir := filepath.Join(t.TempDir(), "abis")
		writeRows(t, dir, rows[:kept])
		if err := Extend(dir, whole, uint32(kept*10)); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"abis.dat", "abis.index"} {
			got, _ := os.ReadFile(filepath.Join(dir, name))
			want, _ := os.ReadFile(filepath.Join(whole, name))
			if string(got) != string(want) {
				t.Fatalf("kept %d entries: %s differs from a cache one writer made", kept, name)
			}
		}
	}
}

func TestExtendRefusesEntriesAboveTheBoundary(t *testing.T) {
	from, dir := t.TempDir(), t.TempDir()
	writeRows(t, from, []abiRow{{5, 1, "{}"}, {25, 1, "{}"}})
	writeRows(t, dir, []abiRow{{5, 1, "{}"}, {15, 1, "{}"}})
	if err := Extend(dir, from, 10); err == nil {
		t.Fatal("extended a cache that already holds entries above the boundary")
	}
}
