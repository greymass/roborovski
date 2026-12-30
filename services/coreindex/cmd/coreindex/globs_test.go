package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/corestream"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
)

const globsFixture = "../../../../libraries/corereader/testdata/slices"

type globsFixtureCoverage struct {
	trxIndex, dataIndex, receiverIndex, ramDeltas, multiAuth bool
}

func openGlobsFixture(t *testing.T) (*appendlog.SliceStore, *corereader.SliceReader) {
	t.Helper()
	core := t.TempDir()
	if err := os.CopyFS(core, os.DirFS(globsFixture)); err != nil {
		t.Fatal(err)
	}
	store, err := appendlog.NewSliceStore(core, appendlog.SliceStoreOptions{BlocksPerSlice: 10000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	local, err := corereader.NewSliceReader(globsFixture)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { local.Close() })
	return store, local
}

func pickFixtureGlobs(t *testing.T, store *appendlog.SliceStore) []uint64 {
	t.Helper()
	var globs []uint64
	var cov globsFixtureCoverage
	for blockNum := store.GetHead(); blockNum >= 2 && len(globs) < maxGlobsPerLookup-6; blockNum-- {
		data, err := store.GetBlock(blockNum)
		if err != nil {
			continue
		}
		blob := bytesToBlockBlob(data)
		for i, cat := range blob.Cats {
			interesting := cat.TrxIDIndex > 0 || cat.DataIndex > 0 || cat.ReceiverIndex > 0 || len(cat.AccountRAMDeltas) > 0 || len(cat.Auths) > 1
			if !interesting && (blockNum%250 != 0 || i > 0) {
				continue
			}
			cov.trxIndex = cov.trxIndex || cat.TrxIDIndex > 0
			cov.dataIndex = cov.dataIndex || cat.DataIndex > 0
			cov.receiverIndex = cov.receiverIndex || cat.ReceiverIndex > 0
			cov.ramDeltas = cov.ramDeltas || len(cat.AccountRAMDeltas) > 0
			cov.multiAuth = cov.multiAuth || len(cat.Auths) > 1
			globs = append(globs, cat.GlobalSequence)
			if len(globs) == maxGlobsPerLookup-6 {
				break
			}
		}
	}
	present := make(map[uint64]bool)
	var last uint64
	for blockNum := uint32(2); blockNum <= 200; blockNum++ {
		data, err := store.GetBlock(blockNum)
		if err != nil {
			continue
		}
		for _, cat := range bytesToBlockBlob(data).Cats {
			present[cat.GlobalSequence] = true
			last = max(last, cat.GlobalSequence)
		}
	}
	absent := 0
	for glob := uint64(1); glob < last && absent < 5; glob++ {
		if _, err := store.GetBlockByGlob(glob); err == nil && !present[glob] {
			globs = append(globs, glob)
			absent++
		}
	}
	if absent == 0 {
		t.Fatal("fixture has no sequence that maps to a block without holding an action")
	}
	if len(globs) < 100 {
		t.Fatalf("fixture gave only %d globs", len(globs))
	}
	t.Logf("picked %d globs, coverage %+v", len(globs), cov)
	if !cov.trxIndex || !cov.dataIndex || !cov.receiverIndex || !cov.ramDeltas {
		t.Fatalf("fixture globs miss a record shape: %+v", cov)
	}
	return append(globs, globs[len(globs)/2])
}

func serveGlobsFixture(t *testing.T, store appendlog.StoreInterface) (httpURL, streamSock string) {
	t.Helper()
	cfg := &server.Config{AcceptHTTP: true}
	httpServer := httptest.NewServer(rpcMux(func(w http.ResponseWriter, r *http.Request) {
		doHandleRPC(cfg, store, nil, w, r)
	}))
	t.Cleanup(httpServer.Close)

	dir, err := os.MkdirTemp("/tmp", "coreindex-globs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	streamSock = filepath.Join(dir, "s.sock")
	streamServer := corestream.NewServer(&streamBlockProvider{store: store}, corestream.ServerConfig{MaxClients: 4, HeartbeatInterval: time.Second})
	if err := streamServer.Listen(streamSock); err != nil {
		t.Fatal(err)
	}
	streamServer.SetLiveMode(true)
	t.Cleanup(func() { streamServer.Close() })
	return httpServer.URL, streamSock
}

func TestRemoteGlobLookupsMatchLocal(t *testing.T) {
	store, local := openGlobsFixture(t)
	globs := pickFixtureGlobs(t, store)
	want, _, err := local.GetActionsByGlobalSeqs(globs)
	if err != nil {
		t.Fatal(err)
	}
	httpURL, streamSock := serveGlobsFixture(t, store)

	httpReader, err := corereader.NewHTTPReader(httpURL+"/", false)
	if err != nil {
		t.Fatal(err)
	}
	defer httpReader.Close()
	streamReader, err := corereader.NewStreamReader("stream://"+streamSock, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer streamReader.Close()
	if err := streamReader.Connect(store.GetLIB()); err != nil {
		t.Fatal(err)
	}

	for name, reader := range map[string]corereader.BaseReader{"HTTP": httpReader, "stream": streamReader} {
		got, _, err := reader.GetActionsByGlobalSeqs(globs)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(got) != len(want) {
			t.Fatalf("%s: got %d actions, want %d", name, len(got), len(want))
		}
		mismatches := 0
		for i := range want {
			if !reflect.DeepEqual(got[i], want[i]) {
				mismatches++
				if mismatches <= 3 {
					t.Errorf("%s: glob %d:\n got %+v\nwant %+v", name, globs[i], got[i], want[i])
				}
			}
		}
		if mismatches > 0 {
			t.Errorf("%s: %d of %d actions differ from local core storage", name, mismatches, len(want))
		}
	}
}

func TestRemoteGlobLookupErrors(t *testing.T) {
	store, _ := openGlobsFixture(t)
	httpURL, streamSock := serveGlobsFixture(t, store)
	httpReader, err := corereader.NewHTTPReader(httpURL, false)
	if err != nil {
		t.Fatal(err)
	}
	defer httpReader.Close()
	streamReader, err := corereader.NewStreamReader(streamSock, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer streamReader.Close()
	if err := streamReader.Connect(store.GetLIB()); err != nil {
		t.Fatal(err)
	}

	resp, err := http.Post(httpURL+"/v1/history/get_actions_by_globs_binary", "application/json", strings.NewReader(`{"global_seqs":[999999999999]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("missing glob answered %d, want 404", resp.StatusCode)
	}
	tooMany := `{"global_seqs":[` + strings.Repeat("1,", maxGlobsPerLookup) + `1]}`
	resp, err = http.Post(httpURL+"/v1/history/get_actions_by_globs_binary", "application/json", strings.NewReader(tooMany))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("%d globs answered %d, want 400", maxGlobsPerLookup+1, resp.StatusCode)
	}

	for name, reader := range map[string]corereader.BaseReader{"HTTP": httpReader, "stream": streamReader} {
		for _, glob := range []uint64{0, 30958, 999999999999} {
			if _, _, err := reader.GetActionsByGlobalSeqs([]uint64{glob}); !errors.Is(err, corereader.ErrSequenceNotFound) {
				t.Errorf("%s: missing glob %d err = %v, want ErrSequenceNotFound", name, glob, err)
			}
		}
		got, _, err := reader.GetActionsByGlobalSeqs(nil)
		if err != nil || len(got) != 0 {
			t.Errorf("%s: empty lookup = %v, %v", name, got, err)
		}
	}
}

func TestResolveActionReindexesNames(t *testing.T) {
	blk := &blockData{
		BlockTime:      chain.Uint32ToTime(10),
		NamesInBlock:   []uint64{100, 200, 300, 400, 500},
		TrxIDInBlock:   [][32]byte{{1}, {2}},
		TrxMetaInBlock: []trxMeta{{CpuUsageUs: 1}, {CpuUsageUs: 2, NetUsageWords: 3}},
		DataInBlock:    [][]byte{{0xaa}, {0xbb, 0xcc}},
	}
	cat := &compressedActionTrace{
		GlobalSequence: 7, ActionOrdinal: 2, CreatorAO: 1, ClosestUAAO: 1, CodeSequence: 3, AbiSequence: 4,
		ReceiverIndex: 3, ContractNameIndex: 4, ActionNameIndex: 1, TrxIDIndex: 1, DataIndex: 1,
		Auths:            []authTriple{{AccountIndex: 4, PermissionIndex: 2, Seq: 9}},
		AccountRAMDeltas: []accountDelta{{AccountIndex: 3, Delta: -5}},
	}
	action, err := resolveAction(blk, cat, 50, 10)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{400, 500, 200, 300}; !reflect.DeepEqual(action.Names, want) {
		t.Errorf("names = %v, want %v", action.Names, want)
	}
	if action.TrxID != blk.TrxIDInBlock[1] || action.CpuUsageUs != 2 || action.NetUsageWords != 3 || string(action.Data) != "\xbb\xcc" {
		t.Errorf("transaction or data not resolved: %+v", action)
	}
	got := catFromBytes(action.Record)
	wantCat := *cat
	wantCat.ReceiverIndex, wantCat.ContractNameIndex, wantCat.ActionNameIndex = 0, 1, 2
	wantCat.TrxIDIndex, wantCat.DataIndex = 0, 0
	wantCat.Auths = []authTriple{{AccountIndex: 1, PermissionIndex: 3, Seq: 9}}
	wantCat.AccountRAMDeltas = []accountDelta{{AccountIndex: 0, Delta: -5}}
	if !reflect.DeepEqual(*got, wantCat) {
		t.Errorf("record = %+v, want %+v", *got, wantCat)
	}

	cat.DataIndex = 9
	if _, err := resolveAction(blk, cat, 50, 10); err == nil {
		t.Error("expected error for a data index past the block")
	}
}
