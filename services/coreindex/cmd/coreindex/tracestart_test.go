package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/tracereader"
)

func writeTraceIndex(t *testing.T, dir string, lo, hi uint32, blocks ...uint32) {
	t.Helper()
	b := new(bytes.Buffer)
	binary.Write(b, binary.LittleEndian, tracereader.HeaderVersion)
	for i, n := range blocks {
		b.WriteByte(0)
		var id [32]byte
		id[0] = byte(i)
		b.Write(id[:])
		binary.Write(b, binary.LittleEndian, n)
		binary.Write(b, binary.LittleEndian, uint64(i))
	}
	name := filepath.Join(dir, fmt.Sprintf("trace_index_%010d-%010d.log", lo, hi))
	if err := os.WriteFile(name, b.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestTraceStartErrorWhenFilesStartAboveResume(t *testing.T) {
	dir := t.TempDir()
	writeTraceIndex(t, dir, 298630000, 298640000, 298638565, 298638566)
	err := traceStartError(&tracereader.Config{Stride: 10000, Dir: dir}, 298638001)
	if err == nil {
		t.Fatal("no error for trace files that start above the resume block")
	}
	for _, want := range []string{dir, "298638565", "298638001"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
}

func TestTraceStartErrorSendsNewStoreToGenesis(t *testing.T) {
	dir := t.TempDir()
	writeTraceIndex(t, dir, 304830000, 304840000, 304835318, 304835319)
	err := traceStartError(&tracereader.Config{Stride: 10000, Dir: dir}, 2)
	if err == nil {
		t.Fatal("no error for a new store whose trace files start above block 2")
	}
	for _, want := range []string{dir, "304835318", "starts from genesis", "genesis.json"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
	if strings.Contains(err.Error(), "snapshot") {
		t.Errorf("error %q sends a new store to a snapshot", err)
	}
}

func TestConfigRefusesStartBlock(t *testing.T) {
	t.Chdir(t.TempDir())
	if _, err := loadConfig([]string{"--start-block=304835318"}); err == nil {
		t.Fatal("--start-block accepted; a new store starts from genesis")
	}
	if err := os.WriteFile("config.ini", []byte("start-block = 304835318\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(nil); err == nil {
		t.Fatal("start-block in config.ini accepted; a new store starts from genesis")
	}
}

func TestTraceStartErrorNamesOtherStride(t *testing.T) {
	dir := t.TempDir()
	writeTraceIndex(t, dir, 20000, 30000, 25001)
	err := traceStartError(&tracereader.Config{Stride: 500, Dir: dir}, 25001)
	if err == nil || !strings.Contains(err.Error(), "stride 10000") {
		t.Fatalf("err = %v, want one naming stride 10000", err)
	}
}

func TestTraceStartErrorNilWhenFilesHoldResume(t *testing.T) {
	dir := t.TempDir()
	writeTraceIndex(t, dir, 20000, 30000, 25000, 25001)
	if err := traceStartError(&tracereader.Config{Stride: 10000, Dir: dir}, 25002); err != nil {
		t.Fatalf("err = %v for files that start below the resume block", err)
	}
	if err := traceStartError(&tracereader.Config{Stride: 10000, Dir: t.TempDir()}, 25002); err != nil {
		t.Fatalf("err = %v for an empty trace directory", err)
	}
}
