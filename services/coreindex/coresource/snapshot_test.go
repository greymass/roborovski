package coresource

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"strings"
	"testing"
)

type snapSection struct {
	name string
	data []byte
}

func snapshotBytes(sections ...snapSection) []byte {
	le := binary.LittleEndian
	out := le.AppendUint32(nil, 0x30510550)
	out = le.AppendUint32(out, 1)
	for _, s := range sections {
		out = le.AppendUint64(out, uint64(8+len(s.name)+1+len(s.data)))
		out = le.AppendUint64(out, 1)
		out = append(append(out, s.name...), 0)
		out = append(out, s.data...)
	}
	return le.AppendUint64(out, math.MaxUint64)
}

// makeSnapshot builds the parts of a version 8 snapshot that name its chain and block, with one producer in the proposed schedule.
func makeSnapshot(chain, id [32]byte) []byte {
	state := append([]byte{0, 1}, id[:]...)
	state = append(state, 0xaa, 0xbb)
	props := []byte{1, 9, 0, 0, 0}
	props = append(props, 1, 0, 0, 0, 1)
	props = append(props, make([]byte, 8)...)
	props = append(props, 0, 1, 0, 0, 0, 1, 0)
	props = append(props, make([]byte, 33+2)...)
	props = append(props, bytes.Repeat([]byte{7}, 72)...)
	props = append(props, chain[:]...)
	props = append(props, make([]byte, 44)...)
	return snapshotBytes(
		snapSection{"eosio::chain::chain_snapshot_header", []byte{8, 0, 0, 0}},
		snapSection{"eosio::chain::block_state", state},
		snapSection{"eosio::chain::account_object", bytes.Repeat([]byte{1}, 300000)},
		snapSection{"eosio::chain::global_property_object", props},
	)
}

func TestReadSnapshotInfo(t *testing.T) {
	chain, id := [32]byte{1, 2, 3}, [32]byte{0, 0, 0x27, 0x10, 5}
	data := makeSnapshot(chain, id)
	info, err := ReadSnapshotInfo(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if info.ChainID != chain || info.BlockID != id || info.Block != 10000 {
		t.Fatalf("got %+v", info)
	}
	for _, cut := range []int{4, 100, 1000, len(data) - 1} {
		if _, err := ReadSnapshotInfo(bytes.NewReader(data[:cut])); err == nil {
			t.Fatalf("accepted a snapshot cut at byte %d", cut)
		}
	}
	if _, err := ReadSnapshotInfo(strings.NewReader("not a snapshot at all")); err == nil {
		t.Fatal("accepted a file that is no snapshot")
	}
}

// The expected values are the ones in the file's name and Jungle4's published chain ID.
func TestReadRealSnapshot(t *testing.T) {
	path := os.Getenv("ROBOUTIL_JUNGLE4_SNAPSHOT")
	if path == "" {
		t.Skip("ROBOUTIL_JUNGLE4_SNAPSHOT names no snapshot at block 245349448")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := ReadSnapshotInfo(f)
	if err != nil {
		t.Fatal(err)
	}
	if want := "of chain 73e4385a2708e6d7048834fbc1079f2fabb17b3c125b146af438971e90716c4d"; info.Block != 245349448 || !strings.HasSuffix(info.String(), want) {
		t.Fatalf("got %s", info)
	}
}
