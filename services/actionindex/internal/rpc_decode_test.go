package internal

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
)

type liveIndexer struct{ ActionIndexer }

func (liveIndexer) IsBulkMode() bool { return false }

func boundStore(t *testing.T) (core, abi string, coreUUID [16]byte) {
	t.Helper()
	dir := t.TempDir()
	core, abi = filepath.Join(dir, "core"), filepath.Join(dir, "abis")
	if err := os.MkdirAll(core, 0755); err != nil {
		t.Fatal(err)
	}
	w, err := abicache.NewWriter(abi)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(10, 7, []byte(`{"version":"eosio::abi/1.1"}`)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	coreUUID, _ = coremanifest.NewUUID()
	abiUUID, _ := coremanifest.NewUUID()
	b := coremanifest.Binding{Role: coremanifest.RoleCore, CoreUUID: coreUUID, ABIUUID: abiUUID, SliceSpan: 10000}
	if err := coremanifest.WriteBinding(core, &b); err != nil {
		t.Fatal(err)
	}
	b.Role = coremanifest.RoleABI
	if err := coremanifest.WriteBinding(abi, &b); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(abi, "abis.dat"))
	if err != nil {
		t.Fatal(err)
	}
	m := &coremanifest.Manifest{CoreUUID: coreUUID, ABIUUID: abiUUID, Epoch: 1, Head: 100, ABIIndexLen: 1, ABIDataEnd: uint64(st.Size())}
	if err := coremanifest.WriteManifest(core, m); err != nil {
		t.Fatal(err)
	}
	if err := coremanifest.WritePublished(core, m); err != nil {
		t.Fatal(err)
	}
	return core, abi, coreUUID
}

func getActionsDecode(t *testing.T, abis *abicache.Verified) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/history/get_actions", strings.NewReader(`{"account_name":"alice","decode":true}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	HandleGetActions(&Config{}, nil, liveIndexer{}, nil, abis, rec, req)
	return rec
}

func TestGetActionsExplicitDecodeNamesRefusedCache(t *testing.T) {
	coreA, _, uuidA := boundStore(t)
	_, abiB, uuidB := boundStore(t)
	abis := abicache.NewVerified(coreA, abiB, nil)
	defer abis.Close()

	rec := getActionsDecode(t, abis)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d; want 503: %s", rec.Code, rec.Body)
	}
	for _, want := range []string{coreA, abiB, coremanifest.FormatUUID(uuidA), coremanifest.FormatUUID(uuidB)} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("response %s does not name %s", rec.Body, want)
		}
	}
}

func TestGetActionsExplicitDecodeWithoutCache(t *testing.T) {
	rec := getActionsDecode(t, nil)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "not available") {
		t.Fatalf("status %d body %s; want 400 not available", rec.Code, rec.Body)
	}
}

func TestGetActionsExplicitDecodeWithUncheckableSource(t *testing.T) {
	_, abi, _ := boundStore(t)
	manifestless := t.TempDir()
	for _, core := range []string{"", manifestless} {
		abis := abicache.NewVerified(core, abi, nil)
		rec := getActionsDecode(t, abis)
		abis.Close()
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "local history source") {
			t.Fatalf("core %q: status %d body %s; want 400 naming the local history source", core, rec.Code, rec.Body)
		}
	}
}

func TestExplicitDecodeQuery(t *testing.T) {
	core, _, _ := boundStore(t)
	_, abi, _ := boundStore(t)
	for _, tc := range []struct {
		root   string
		status int
	}{
		{"", 400}, {t.TempDir(), 400}, {core, 503},
	} {
		abis := abicache.NewVerified(tc.root, abi, nil)
		for _, path := range []string{"/action/42?decode=true", "/v1/history/get_actions?account_name=alice&decode=true", "/account/alice/activity?decode=true"} {
			r := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			switch {
			case strings.HasPrefix(path, "/action/"):
				HandleAction(&Config{}, nil, abis, rec, r)
			case strings.HasPrefix(path, "/v1/"):
				HandleGetActions(&Config{}, nil, liveIndexer{}, nil, abis, rec, r)
			default:
				HandleAccountActivity(&Config{}, nil, liveIndexer{}, stateReader{}, abis, rec, r)
			}
			if rec.Code != tc.status || !strings.Contains(rec.Body.String(), "decode_unavailable") {
				t.Errorf("%s: got %d %s, want %d decode_unavailable", path, rec.Code, rec.Body, tc.status)
			}
		}
		abis.Close()
	}
	req, err := parseGetActionsRequest(httptest.NewRequest(http.MethodGet, "/v1/history/get_actions?account_name=alice&decode=false", nil))
	if err != nil || req.Decode || !req.DecodeExplicit {
		t.Fatalf("decode=false: %+v, %v", req, err)
	}
}
