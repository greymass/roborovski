package internal

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/corereader"
)

// replaceActionData returns the block payload with data entry idx replaced, following the layout bytesToSyncBlockBlob reads.
func replaceActionData(t *testing.T, payload []byte, idx int, data []byte) []byte {
	t.Helper()
	r := bytes.NewReader(payload)
	pos := func() int { return len(payload) - r.Len() }
	uv := func() uint64 {
		v, err := binary.ReadUvarint(r)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	skip := func(n int) { r.Seek(int64(n), 1) }
	skip(4 + 4 + 32 + 8)
	uv()
	trxs := int(uv())
	skip(32 * trxs)
	for i := 0; i < trxs; i++ {
		skip(1 + 4)
		uv()
		skip(4 + 2 + 4)
		for sigs := uv(); sigs > 0; sigs-- {
			skip(int(uv()))
		}
	}
	entries := int(uv())
	if idx >= entries {
		t.Fatalf("data index %d of %d", idx, entries)
	}
	for i := 0; i < idx; i++ {
		skip(int(uv()))
	}
	start := pos()
	skip(int(uv()))
	end := pos()
	out := append([]byte{}, payload[:start]...)
	out = binary.AppendUvarint(out, uint64(len(data)))
	out = append(out, data...)
	return append(out, payload[end:]...)
}

func rewriteActionData(t *testing.T, store string, block uint32, idx int, data []byte) {
	t.Helper()
	dir := filepath.Join(store, "history_0000000001-0000010000")
	index, err := LoadBlockIndex(filepath.Join(dir, "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := openStoreSlice(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range index.GetAllEntries() {
		if e.BlockNum != block {
			continue
		}
		payload, _, err := s.payload(e)
		s.file.Close()
		if err != nil {
			t.Fatal(err)
		}
		rewriteRecord(t, dir, i, replaceActionData(t, payload, idx, data))
		return
	}
	s.file.Close()
	t.Fatalf("block %d not in the fixture index", block)
}

func setabiData(t *testing.T, store string, block uint32, idx uint32) []byte {
	t.Helper()
	sr, err := corereader.NewSliceReader(store)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	blocks, err := sr.GetRawBlocksBatch(block, block)
	if err != nil {
		t.Fatal(err)
	}
	raw := corereader.ParseRawBlockWithData(blocks[0].Data, block)
	return append([]byte{}, raw.GetActionData(idx)...)
}

func withAccount(data []byte, account string) []byte {
	out := append([]byte{}, data...)
	binary.LittleEndian.PutUint64(out, chain.StringToName(account))
	return out
}

func TestLiveProbeABIExpectationsFromStoredBlocks(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	copyTree(t, fixtureSlices, store)

	// Fixture setabi blocks: 5, 12 (token, msig, wrap at data 6, sudo, rex), 14, 26, 27 (msig at data 18), 29, 30.
	wrapAsToken := withAccount(setabiData(t, store, 12, 6), "eosio.token")
	rewriteActionData(t, store, 12, 6, wrapAsToken)
	clearMsig := binary.LittleEndian.AppendUint64(nil, chain.StringToName("eosio.msig"))
	rewriteActionData(t, store, 27, 18, append(clearMsig, 0))
	garbage := binary.LittleEndian.AppendUint64(nil, chain.StringToName("eosio.reserv"))
	rewriteActionData(t, store, 30, 1, append(garbage, 4, 0xff, 0xff, 0xff, 0xff))

	_, wrapABI, err := abicache.ParseSetabi(wrapAsToken)
	if err != nil {
		t.Fatal(err)
	}

	p := NewLiveProbe(ProbeConfig{DataPath: store, CoreindexURL: "http://127.0.0.1:1", LateAfter: time.Second, MissingAfter: time.Minute, MinObservations: 1})
	p.begin(5)
	sr, err := corereader.NewSliceReader(store)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	if err := p.readLocal(sr, 5, 30); err != nil {
		t.Fatal(err)
	}

	name := chain.StringToName
	b5, b12, b14, b27, b30 := p.blocks[5], p.blocks[12], p.blocks[14], p.blocks[27], p.blocks[30]
	if len(b5.abiExpect) != 1 || b5.abiExpect[name("eosio")] == nil {
		t.Fatalf("block 5: expectations %d, want eosio's ABI", len(b5.abiExpect))
	}
	if exp := b14.abiExpect[name("eosio")]; exp == nil || bytes.Equal(exp, b5.abiExpect[name("eosio")]) {
		t.Fatalf("block 14: eosio's replacement ABI missing or equal to block 5's")
	}
	if len(b12.abiExpect) != 4 {
		t.Fatalf("block 12: %d accounts, want 4 (eosio.token twice, msig, sudo, rex)", len(b12.abiExpect))
	}
	for _, acct := range []string{"eosio.msig", "eosio.sudo", "eosio.rex"} {
		if b12.abiExpect[name(acct)] == nil {
			t.Fatalf("block 12: no ABI expected for %s", acct)
		}
	}
	if got := b12.abiExpect[name("eosio.token")]; !bytes.Equal(got, canonicalABI(wrapABI)) {
		t.Fatalf("block 12: eosio.token expects %.80s, want the later setabi", got)
	}
	if exp, ok := b27.abiExpect[name("eosio.msig")]; !ok || exp != nil || len(b27.abiExpect) != 1 {
		t.Fatalf("block 27: want a single clear for eosio.msig, got %d expectations", len(b27.abiExpect))
	}
	if len(b30.abiExpect) != 0 || len(b30.abiErrors) != 0 || len(b30.abiSkipped) != 1 || !strings.HasPrefix(b30.abiSkipped[0], "eosio.reserv at") {
		t.Fatalf("block 30: expectations %d errors %v skipped %v, want one undecodable setabi for eosio.reserv", len(b30.abiExpect), b30.abiErrors, b30.abiSkipped)
	}

	now := time.Now().UnixMicro()
	p.mu.Lock()
	for _, b := range p.blocks {
		b.notifiedUs = now
		for _, path := range []string{PathLocal, PathHTTP, PathABI} {
			b.seen[path] = now + 1000
		}
	}
	p.mu.Unlock()
	p.finalize(true)
	r := p.buildReport()
	if r.SetabiBlocks != 7 {
		t.Fatalf("setabi blocks %d, want 7", r.SetabiBlocks)
	}
	abi := r.Paths[PathABI]
	if abi.Undecodable != 1 || abi.Status != PathQualified || abi.Eligible != 6 || r.Status != "passed" {
		t.Fatalf("abi undecodable %d status %s eligible %d, run %s %v; want 1, qualified, 6, passed", abi.Undecodable, abi.Status, abi.Eligible, r.Status, r.Failures)
	}
	if len(r.Undecodable) != 1 || !strings.HasPrefix(r.Undecodable[0], "block 30: eosio.reserv at") {
		t.Fatalf("undecodable %v", r.Undecodable)
	}
	if r.Paths[PathLocal].Status != PathQualified {
		t.Fatalf("local path %s, want qualified", r.Paths[PathLocal].Status)
	}
}

func TestLiveProbeFailsSetabiWithoutActionData(t *testing.T) {
	p := NewLiveProbe(ProbeConfig{DataPath: "unused", CoreindexURL: "http://127.0.0.1:1", LateAfter: time.Second, MissingAfter: time.Minute, MinObservations: 1})
	p.begin(10)
	eosio := chain.StringToName("eosio")
	raw := corereader.RawBlock{BlockNum: 10, Actions: []corereader.CanonicalAction{
		{ReceiverUint64: eosio, ContractUint64: eosio, ActionUint64: chain.StringToName("setabi")},
	}}
	p.decoded(&raw, 0)
	now := time.Now().UnixMicro()
	b := p.blocks[10]
	b.notifiedUs = now
	b.seen[PathLocal], b.seen[PathHTTP] = now+1000, now+1000
	p.finalize(true)
	r := p.buildReport()
	if r.Status != "failed" || r.Paths[PathABI].Status != PathFailed || len(r.Failures) != 1 || !strings.Contains(r.Failures[0], "action data was not loaded") {
		t.Fatalf("status %s abi %s failures %v", r.Status, r.Paths[PathABI].Status, r.Failures)
	}
}
