package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/fcraw"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/libraries/tracereader"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
	"github.com/greymass/roborovski/services/coreindex/internal/preflight"
	"github.com/greymass/roborovski/services/coreindex/internal/publish"
)

const traceSample = "../../../../libraries/fcraw/testdata/trace_sample.bin"

type realTrace struct {
	id  tracereader.BlockIdentity
	raw []byte
}

// realTraces splits the trace_api sample into its whole block entries: blocks 2 to 11 of one chain.
func realTraces(t *testing.T) []realTrace {
	t.Helper()
	b, err := os.ReadFile(traceSample)
	if err != nil {
		t.Fatal(err)
	}
	var out []realTrace
	for off := 0; off < len(b); {
		d := fcraw.NewSliceDecoder(b[off:])
		if d.ReadVariantIndex() != 2 {
			break
		}
		if !decodes(d) {
			break
		}
		n := len(b[off:]) - d.Remaining()
		raw := append([]byte(nil), b[off:off+n]...)
		id, err := tracereader.ParseBlockIdentity(raw)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, realTrace{id: id, raw: raw})
		off += n
	}
	if len(out) != 10 || out[0].id.Number != 2 {
		t.Fatalf("sample holds %d whole blocks", len(out))
	}
	return out
}

func decodes(d *fcraw.SliceDecoder) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	_, err := fcraw.DecodeBlockTraceV2Slice(d, fcraw.NewBlockDecodeBuffers())
	return err == nil
}

// writeTraces writes blocks as trace_api's stride 0 to 500 files, with a LIB entry at the last block.
func writeTraces(t *testing.T, dir string, blocks []realTrace) {
	t.Helper()
	writeTraceStrides(t, dir, 500, blocks)
}

// writeTraceStrides writes blocks, in order, into trace_api's files of the given stride, with a LIB entry at the highest block in the last stride.
func writeTraceStrides(t *testing.T, dir string, stride uint32, blocks []realTrace) {
	t.Helper()
	type files struct{ index, data *bytes.Buffer }
	byStride := map[uint32]files{}
	var top uint32
	for _, b := range blocks {
		lb := b.id.Number - b.id.Number%stride
		f, ok := byStride[lb]
		if !ok {
			f = files{new(bytes.Buffer), new(bytes.Buffer)}
			binary.Write(f.index, binary.LittleEndian, tracereader.HeaderVersion)
			byStride[lb] = f
		}
		f.index.WriteByte(0)
		f.index.Write(b.id.ID[:])
		binary.Write(f.index, binary.LittleEndian, b.id.Number)
		binary.Write(f.index, binary.LittleEndian, uint64(f.data.Len()))
		f.data.Write(b.raw)
		if b.id.Number > top {
			top = b.id.Number
		}
	}
	last := byStride[top-top%stride]
	last.index.WriteByte(1)
	binary.Write(last.index, binary.LittleEndian, top)
	for lb, f := range byStride {
		name := fmt.Sprintf("%010d-%010d.log", lb, lb+stride)
		if err := os.WriteFile(filepath.Join(dir, "trace_index_"+name), f.index.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "trace_"+name), f.data.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
}

// otherHistory returns blocks as another history at the same heights: each ID differs, and the first block follows no block in blocks.
func otherHistory(blocks []realTrace) []realTrace {
	out := make([]realTrace, len(blocks))
	for i, b := range blocks {
		prev := b.id.Previous
		prev[31] ^= 0xff
		o := withParent(b, prev)
		o.id.ID[31] ^= 0xff
		copy(o.raw[1:33], o.id.ID[:])
		out[i] = o
	}
	return out
}

// withParent returns a copy of b whose previous ID is prev.
func withParent(b realTrace, prev [32]byte) realTrace {
	raw := append([]byte(nil), b.raw...)
	copy(raw[37:69], prev[:])
	b.raw = raw
	b.id.Previous = prev
	return b
}

type traceStore struct {
	core, abi string
	traces    *tracereader.Config
}

func newTraceStore(t *testing.T) traceStore {
	t.Helper()
	root := t.TempDir()
	traces := filepath.Join(root, "traces")
	if err := os.Mkdir(traces, 0755); err != nil {
		t.Fatal(err)
	}
	core := filepath.Join(root, "core")
	return traceStore{core: core, abi: filepath.Join(core, "abis"), traces: &tracereader.Config{Stride: 500, Dir: traces}}
}

// ingest runs trace ingestion from the committed head to end as coreindex does, and returns the committed head after it.
func (ts traceStore) ingest(t *testing.T, end uint32) (uint32, error) {
	t.Helper()
	pub, err := publish.Open(publish.Config{CoreRoot: ts.core, ABIRoot: ts.abi, SliceSpan: helperSpan, HeadID: blockIDFromBlob})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	if err := pub.Prepare(); err != nil {
		t.Fatal(err)
	}
	s, err := appendlog.NewSliceStore(ts.core, appendlog.SliceStoreOptions{BlocksPerSlice: helperSpan})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetCommittedHead(pub.Manifest().Head); err != nil {
		t.Fatal(err)
	}
	w, err := abicache.NewWriter(ts.abi)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	commit := func() error {
		_, err := pub.Commit(s, w)
		return err
	}
	start := pub.Manifest().Head + 1
	if start < 2 {
		start = 2
	}
	parent, err := storedParent(s, start)
	if err != nil {
		t.Fatal(err)
	}
	syncErr := syncFromTraceFiles(t.Context(), &server.Config{PrintSyncEvery: 1000}, ts.traces, 1, 1, s, w, commit, start, end, parent, nil, time.Hour)
	return pub.Manifest().Head, syncErr
}

// seed commits blocks 2 to head with the given IDs, as another writer would have.
func (ts traceStore) seed(t *testing.T, head uint32, id func(uint32) [32]byte) {
	t.Helper()
	pub, err := publish.Open(publish.Config{CoreRoot: ts.core, ABIRoot: ts.abi, SliceSpan: helperSpan, HeadID: blockIDFromBlob})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	if err := pub.Prepare(); err != nil {
		t.Fatal(err)
	}
	s, err := appendlog.NewSliceStore(ts.core, appendlog.SliceStoreOptions{BlocksPerSlice: helperSpan})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w, err := abicache.NewWriter(ts.abi)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var batch []appendlog.BlockEntry
	for n := uint32(2); n <= head; n++ {
		b := testBlock(n)
		bid := id(n)
		copy(b[8:40], bid[:])
		batch = append(batch, appendlog.BlockEntry{BlockNum: n, Data: b})
	}
	if err := s.AppendBlockBatch(batch); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Commit(s, w); err != nil {
		t.Fatal(err)
	}
}

func (ts traceStore) preflight() *preflight.Report {
	return preflight.Run(preflight.Options{
		Target:     preflight.TargetTrace,
		CoreRoot:   ts.core,
		ABIRoot:    ts.abi,
		HeadID:     blockIDFromBlob,
		TraceBlock: traceBlockReader(ts.traces),
	})
}

func traceCheck(t *testing.T, r *preflight.Report, name string) preflight.Check {
	t.Helper()
	for _, c := range r.Checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no %q check in %+v", name, r.Checks)
	return preflight.Check{}
}

func TestReverseHandoffFollowsStoredHead(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	writeTraces(t, ts.traces.Dir, blocks[:5])
	if head, err := ts.ingest(t, 6); err != nil || head != 6 {
		t.Fatalf("first ingestion: head %d, err %v", head, err)
	}

	writeTraces(t, ts.traces.Dir, blocks)
	r := ts.preflight()
	if r.Result != preflight.ResultReady || traceCheck(t, r, "trace identity").Status != preflight.Pass {
		t.Fatalf("preflight %s: %+v", r.Result, r.Checks)
	}
	head, err := ts.ingest(t, 11)
	if err != nil || head != 11 {
		t.Fatalf("resumed ingestion: head %d, err %v", head, err)
	}
}

func TestTraceIngestionRefusesAnotherChain(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	ts.seed(t, 6, func(n uint32) [32]byte {
		id := blocks[n-2].id.ID
		id[31] ^= 0xff
		return id
	})
	writeTraces(t, ts.traces.Dir, blocks)

	r := ts.preflight()
	c := traceCheck(t, r, "trace identity")
	if r.Result != preflight.ResultBlocked || c.Status != preflight.Fail || !strings.Contains(c.Detail, "another chain or branch") {
		t.Fatalf("preflight %s: %+v", r.Result, c)
	}
	refused(t, ts, 6)
}

func TestTraceIngestionStopsWorkersOnRefusal(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	ts.seed(t, 6, func(n uint32) [32]byte { return blocks[n-2].id.ID })
	blocks[5] = withParent(blocks[5], [32]byte{})
	writeTraces(t, ts.traces.Dir, blocks)

	synctest.Test(t, func(t *testing.T) {
		head, err := ts.ingest(t, 20*ts.traces.Stride)
		var identity *traceIdentityError
		if !errors.As(err, &identity) || identity.block != 7 || head != 6 {
			t.Fatalf("head %d, error %v, want refusal at block 7 with head 6", head, err)
		}
	})
}

func TestTraceIngestionRefusesInputChangedAfterPreflight(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	writeTraces(t, ts.traces.Dir, blocks[:5])
	if head, err := ts.ingest(t, 6); err != nil || head != 6 {
		t.Fatalf("first ingestion: head %d, err %v", head, err)
	}
	writeTraces(t, ts.traces.Dir, blocks)
	if r := ts.preflight(); r.Result != preflight.ResultReady {
		t.Fatalf("preflight %s: %v", r.Result, r.Blockers)
	}

	branch := append([]realTrace(nil), blocks...)
	other := blocks[4].id.ID
	other[31] ^= 0xff
	branch[5] = withParent(blocks[5], other)
	writeTraces(t, ts.traces.Dir, branch)
	refused(t, ts, 6)
}

// refused requires trace ingestion to stop with a trace identity error and leave the store at head.
func refused(t *testing.T, ts traceStore, head uint32) {
	t.Helper()
	before := storeFiles(t, ts.core)
	got, err := ts.ingest(t, 11)
	var ie *traceIdentityError
	if !errors.As(err, &ie) || ie.block != head+1 {
		t.Fatalf("ingestion err %v, want a trace identity error at block %d", err, head+1)
	}
	if !strings.Contains(err.Error(), ts.traces.Dir) || !strings.Contains(err.Error(), "nothing was appended") {
		t.Fatalf("error %q does not name the trace directory and the outcome", err)
	}
	if got != head {
		t.Fatalf("committed head %d after a refused ingestion, want %d", got, head)
	}
	after := storeFiles(t, ts.core)
	for path, size := range before {
		if after[path] != size {
			t.Errorf("%s changed size from %d to %d", path, size, after[path])
		}
	}
}

func storeFiles(t *testing.T, root string) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && !strings.Contains(path, "control") && !strings.HasSuffix(path, ".lock") {
			out[path] = info.Size()
		}
		return nil
	})
	return out
}

func TestTraceIngestionStopsAtBreakInsideStride(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	writeTraces(t, ts.traces.Dir, append(append([]realTrace(nil), blocks...), otherHistory(blocks[5:])...))
	stoppedAt(t, ts, 7, blocks[4].id.ID)
}

func TestTraceIngestionStopsAtBreakAcrossStrides(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	ts.traces.Stride = 5
	writeTraceStrides(t, ts.traces.Dir, 5, append(append([]realTrace(nil), blocks[:3]...), otherHistory(blocks[3:])...))
	stoppedAt(t, ts, 5, blocks[2].id.ID)
}

func TestTraceIngestionLinksCleanStrides(t *testing.T) {
	blocks := realTraces(t)
	ts := newTraceStore(t)
	ts.traces.Stride = 5
	writeTraceStrides(t, ts.traces.Dir, 5, blocks)
	if head, err := ts.ingest(t, 11); err != nil || head != 11 {
		t.Fatalf("ingestion: head %d, err %v", head, err)
	}
}

// stoppedAt requires ingestion from an empty store to stop at block brk, which follows the other history's block instead of want, with every block before it committed.
func stoppedAt(t *testing.T, ts traceStore, brk uint32, want [32]byte) {
	t.Helper()
	follows := want
	follows[31] ^= 0xff
	head, err := ts.ingest(t, 11)
	var ie *traceIdentityError
	if !errors.As(err, &ie) || ie.block != brk || ie.inStore || ie.want != want || ie.follows != follows {
		t.Fatalf("ingestion err %v, want a break at block %d following %x instead of %x", err, brk, follows, want)
	}
	if msg := err.Error(); !strings.Contains(msg, ts.traces.Dir) || !strings.Contains(msg, fmt.Sprintf("nothing from block %d on was appended", brk)) {
		t.Fatalf("error %q does not name the trace directory and the outcome", msg)
	}
	if head != brk-1 {
		t.Fatalf("committed head %d, want %d", head, brk-1)
	}
	if again, err := ts.ingest(t, 11); !errors.As(err, &ie) || ie.block != brk || again != brk-1 {
		t.Fatalf("resumed ingestion: head %d, err %v, want the same break at block %d", again, err, brk)
	}
}
