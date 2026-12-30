package internal

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/corestream"
)

const actionFixture = "../../../libraries/corereader/testdata/slices"

func lookupAction(reader corereader.Reader, seq uint64) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/action/"+strconv.FormatUint(seq, 10), nil)
	HandleAction(&Config{}, reader, nil, rec, req)
	return rec
}

func TestActionLookupMissingSequence(t *testing.T) {
	reader, err := corereader.NewSliceReader(actionFixture)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	stored := make(map[uint64]bool)
	for block := uint32(17); block <= 23; block++ {
		_, meta, _, _, err := reader.GetNotificationsWithActionMetadata(block)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range meta {
			stored[m.GlobalSeq] = true
		}
	}

	missing := 0
	for seq := uint64(95); seq <= 683; seq++ {
		rec := lookupAction(lookupReader{lookups: reader}, seq)
		if stored[seq] {
			if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"block_num":0`) {
				t.Fatalf("stored sequence %d answered %d %s", seq, rec.Code, rec.Body)
			}
			continue
		}
		missing++
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"not_found"`) {
			t.Fatalf("missing sequence %d answered %d %s; want 404 not_found", seq, rec.Code, rec.Body)
		}
	}
	if missing != 42 {
		t.Fatalf("fixture has %d missing sequences in blocks 17 to 23, want 42", missing)
	}

	for _, seq := range []uint64{0, 30958, 1 << 62} {
		rec := lookupAction(lookupReader{lookups: reader}, seq)
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"not_found"`) {
			t.Errorf("sequence %d outside the store answered %d %s; want 404 not_found", seq, rec.Code, rec.Body)
		}
	}
}

type lookupReader struct {
	corereader.Reader
	lookups corereader.BaseReader
}

func (r lookupReader) GetActionsByGlobalSeqs(seqs []uint64) ([]chain.ActionTrace, *corereader.FetchTimings, error) {
	return r.lookups.GetActionsByGlobalSeqs(seqs)
}

func TestActionLookupMissingSequenceOverHTTP(t *testing.T) {
	coreindex := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "[125]") {
			w.Write(corestream.EncodeGetActionsByGlobsResponse(&corestream.GetActionsByGlobsResponse{Actions: []corestream.ResolvedAction{{GlobalSeq: 125}}}))
			return
		}
		http.Error(w, "glob 30958 not found: entry not found", http.StatusNotFound)
	}))
	defer coreindex.Close()
	remote, err := corereader.NewHTTPReader(coreindex.URL, false)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	for _, seq := range []uint64{125, 30958} {
		rec := lookupAction(lookupReader{lookups: remote}, seq)
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"not_found"`) {
			t.Errorf("sequence %d answered %d %s; want 404 not_found", seq, rec.Code, rec.Body)
		}
	}
}

type failingLookupReader struct {
	corereader.Reader
	err error
}

func (r failingLookupReader) GetActionsByGlobalSeqs([]uint64) ([]chain.ActionTrace, *corereader.FetchTimings, error) {
	return nil, nil, r.err
}

func TestActionLookupReadFailureStaysInternalError(t *testing.T) {
	for _, err := range []error{errors.New("failed to read block 17"), errors.New("glob 5 not found in slice 0 (reload failed: input/output error)")} {
		rec := lookupAction(failingLookupReader{err: err}, 5)
		if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), `"internal_error"`) {
			t.Errorf("%v answered %d %s; want 500 internal_error", err, rec.Code, rec.Body)
		}
	}
}
