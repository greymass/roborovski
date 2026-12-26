package internal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/corestream"
)

type fakeCore struct {
	mu     sync.Mutex
	blocks map[uint32][]byte
	lib    uint32
}

func (f *fakeCore) GetBlock(n uint32) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b, ok := f.blocks[n]; ok && n <= f.lib {
		return b, nil
	}
	return nil, errors.New("not found")
}

func (f *fakeCore) GetBlockByGlob(uint64) (uint32, error) { return 0, errors.New("not supported") }

func (f *fakeCore) GetActionsByGlobs([]uint64) ([]corestream.ResolvedAction, error) {
	return nil, errors.New("not supported")
}

func (f *fakeCore) GetLIB() uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lib
}

func (f *fakeCore) GetHead() uint32 { return f.GetLIB() }

func (f *fakeCore) commit(blocks map[uint32][]byte, lib uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for n, b := range blocks {
		f.blocks[n] = b
	}
	f.lib = lib
}

func serveCore(t *testing.T, core *fakeCore) (*corestream.Server, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "sc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	addr := filepath.Join(dir, "core.sock")
	srv := corestream.NewServer(core, corestream.ServerConfig{MaxClients: 4, HeartbeatInterval: 50 * time.Millisecond})
	srv.SetLiveMode(true)
	if err := srv.Listen(addr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	return srv, addr
}

func fixturePayloads(t *testing.T, n int) (uint32, map[uint32][]byte) {
	t.Helper()
	dir := filepath.Join(fixtureSlices, "history_0000000001-0000010000")
	s, err := openStoreSlice(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.file.Close()
	nums := make([]uint32, 0, len(s.entries))
	for bn := range s.entries {
		nums = append(nums, bn)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	out := make(map[uint32][]byte, n)
	for i := 0; i < n; i++ {
		if i > 0 && nums[i] != nums[i-1]+1 {
			t.Fatalf("fixture blocks are not contiguous at %d", nums[i])
		}
		p, _, err := s.payload(s.entries[nums[i]])
		if err != nil {
			t.Fatal(err)
		}
		out[nums[i]] = p
	}
	return nums[0], out
}

func copyPayloads(in map[uint32][]byte) map[uint32][]byte {
	out := make(map[uint32][]byte, len(in))
	for n, b := range in {
		out[n] = append([]byte(nil), b...)
	}
	return out
}

func changeActionData(t *testing.T, payloads map[uint32][]byte) uint32 {
	t.Helper()
	nums := make([]uint32, 0, len(payloads))
	for n := range payloads {
		nums = append(nums, n)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	for _, bn := range nums {
		p := payloads[bn]
		raw := corereader.ParseRawBlockWithData(p, bn)
		for _, act := range raw.Actions {
			data := raw.GetActionData(act.DataIndex)
			if len(data) < 4 || bytes.Count(p, data) != 1 {
				continue
			}
			p[bytes.Index(p, data)+len(data)-1] ^= 0xff
			return bn
		}
	}
	t.Fatal("no block with uniquely located action data in the fixture range")
	return 0
}

func runStreamCompare(t *testing.T, cfg StreamCompareConfig) (*CompareReport, error) {
	t.Helper()
	cfg.OutputJSON = true
	cfg.PollInterval = 10 * time.Millisecond
	cfg.ConnectRetry = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return NewStreamComparer(cfg).Run(ctx)
}

func TestStreamCompareMatchingBlocks(t *testing.T) {
	first, payloads := fixturePayloads(t, 300)
	last := first + 299
	_, addrA := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})
	_, addrB := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})

	report, err := runStreamCompare(t, StreamCompareConfig{StoreAddress: addrA, CompareAddress: addrB, StartBlock: first, EndBlock: last})
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != "passed" || report.TotalDifferences != 0 {
		t.Fatalf("want passed with no differences, got %s %v %v", report.Status, report.Differences, report.Issues)
	}
	if report.BlocksCompared != 300 || report.EndBlock != last || report.ActionsCompared == 0 {
		t.Errorf("want 300 blocks to %d with actions, got %d to %d with %d actions", last, report.BlocksCompared, report.EndBlock, report.ActionsCompared)
	}
}

func TestStreamCompareDifferingBlock(t *testing.T) {
	first, payloads := fixturePayloads(t, 300)
	last := first + 299
	changed := copyPayloads(payloads)
	bn := changeActionData(t, changed)
	_, addrA := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})
	_, addrB := serveCore(t, &fakeCore{blocks: changed, lib: last})

	for _, opts := range []struct {
		name                 string
		ignoreElapsed, stale bool
	}{{"exact", false, false}, {"ignore-elapsed", true, false}, {"stale-empty-data", true, true}} {
		report, err := runStreamCompare(t, StreamCompareConfig{
			StoreAddress: addrA, CompareAddress: addrB, StartBlock: first, EndBlock: last,
			IgnoreElapsed: opts.ignoreElapsed, StaleEmptyData: opts.stale,
		})
		if err != nil {
			t.Fatal(err)
		}
		if report.Status != "failed" || report.BlocksCompared != 300 || len(report.Issues) == 0 {
			t.Fatalf("%s: want a failed run over 300 blocks, got %s over %d", opts.name, report.Status, report.BlocksCompared)
		}
		for _, issue := range report.Issues {
			if issue.BlockNum != bn {
				t.Errorf("%s: want differences only at block %d, got %s at %d", opts.name, bn, issue.Type, issue.BlockNum)
			}
		}
	}
}

func TestStreamCompareIgnoresElapsedOnlyWhenAsked(t *testing.T) {
	first, payloads := fixturePayloads(t, 300)
	last := first + 299
	changed := copyPayloads(payloads)
	var bn uint32
	for n := first; n <= last && bn == 0; n++ {
		raw := corereader.ParseRawBlockWithData(changed[n], n)
		if p := withElapsed(changed[n], len(raw.Actions), 7); len(raw.Actions) >= 2 && p != nil {
			changed[n], bn = p, n
		}
	}
	if bn == 0 {
		t.Fatal("no block with two or more actions in the fixture range")
	}
	_, addrA := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})
	_, addrB := serveCore(t, &fakeCore{blocks: changed, lib: last})

	report, err := runStreamCompare(t, StreamCompareConfig{StoreAddress: addrA, CompareAddress: addrB, StartBlock: first, EndBlock: last})
	if err != nil {
		t.Fatal(err)
	}
	if report.Differences[DiffPayloadMismatch] != 1 || report.Issues[0].BlockNum != bn {
		t.Errorf("without --ignore-elapsed: want one payload difference at %d, got %v", bn, report.Issues)
	}

	report, err = runStreamCompare(t, StreamCompareConfig{StoreAddress: addrA, CompareAddress: addrB, StartBlock: first, EndBlock: last, IgnoreElapsed: true})
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != "passed" || report.ElapsedDiffs != 1 {
		t.Errorf("with --ignore-elapsed: want passed with one elapsed difference, got %s %d %v", report.Status, report.ElapsedDiffs, report.Issues)
	}
}

func TestStreamCompareWaitsForLaggingServer(t *testing.T) {
	first, payloads := fixturePayloads(t, 300)
	last := first + 299
	_, addrA := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})
	lagging := &fakeCore{blocks: map[uint32][]byte{}, lib: first - 1}
	srvB, addrB := serveCore(t, lagging)

	type result struct {
		report *CompareReport
		err    error
	}
	done := make(chan result, 1)
	go func() {
		r, err := runStreamCompare(t, StreamCompareConfig{StoreAddress: addrA, CompareAddress: addrB, StartBlock: first, EndBlock: last})
		done <- result{r, err}
	}()

	partial := make(map[uint32][]byte)
	for n := first; n < first+100; n++ {
		partial[n] = append([]byte(nil), payloads[n]...)
	}
	time.Sleep(100 * time.Millisecond)
	lagging.commit(partial, first+99)

	time.Sleep(300 * time.Millisecond)
	select {
	case r := <-done:
		t.Fatalf("comparer finished before the lagging server reached the end block: %+v %v", r.report, r.err)
	default:
	}

	rest := make(map[uint32][]byte)
	for n := first + 100; n <= last; n++ {
		rest[n] = append([]byte(nil), payloads[n]...)
	}
	lagging.commit(rest, last)
	for n := first + 100; n <= last; n++ {
		srvB.Broadcast(n, rest[n])
	}

	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.report.Status != "passed" || r.report.BlocksCompared != 300 || r.report.BlocksPresentCompare != 300 {
		t.Errorf("want 300 matching blocks once the lagging server caught up, got %s %d %v", r.report.Status, r.report.BlocksCompared, r.report.Issues)
	}
}
