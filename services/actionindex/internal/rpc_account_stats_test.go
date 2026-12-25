package internal

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/greymass/roborovski/libraries/chain"
)

func getAccountStats(t *testing.T, idx *Indexes, account string) AccountStatsResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/account/"+account+"/stats", nil)
	HandleAccountStats(idx, rec, req)
	if rec.Code != 200 {
		t.Fatalf("stats status = %d, body %s", rec.Code, rec.Body.String())
	}
	var resp AccountStatsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return resp
}

func TestAccountStats_LastActionInsideLastChunk(t *testing.T) {
	tmpDir := t.TempDir()
	db, err := pebble.Open(filepath.Join(tmpDir, "test.db"), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	idx, err := NewIndexes(db, tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	account := chain.StringToName("fnd.shipload")
	contract := chain.StringToName("eon.shipload")
	action := chain.StringToName("resolve")

	firstTime := uint32(1_000_000_000)
	lastTime := firstTime + 3*7200
	for seq := uint64(1000); seq < 1100; seq++ {
		bt := firstTime
		if seq >= 1050 {
			bt = lastTime
		}
		idx.Add(account, contract, action, seq, bt)
	}
	idx.RecordBlockTime(firstTime, 1000, 1049)
	idx.RecordBlockTime(lastTime, 1050, 1099)
	if err := idx.Commit(100, 100); err != nil {
		t.Fatal(err)
	}
	idx.SetBulkMode(false)

	resp := getAccountStats(t, idx, "fnd.shipload")
	if resp.TotalActions != 100 {
		t.Errorf("total_actions = %d, want 100", resp.TotalActions)
	}
	if resp.FirstActionSeq != 1000 {
		t.Errorf("first_action_seq = %d, want 1000", resp.FirstActionSeq)
	}
	if resp.LastActionSeq != 1099 {
		t.Errorf("last_action_seq = %d, want 1099", resp.LastActionSeq)
	}
	if want := hourToDateString(BlockTimeToHour(firstTime)); resp.FirstActionDate != want {
		t.Errorf("first_action_date = %s, want %s", resp.FirstActionDate, want)
	}
	if want := hourToDateString(BlockTimeToHour(lastTime)); resp.LastActionDate != want {
		t.Errorf("last_action_date = %s, want %s", resp.LastActionDate, want)
	}

	walTime := lastTime + 7200
	idx.Add(account, contract, action, 1200, walTime)
	idx.Add(account, contract, action, 1201, walTime)
	idx.RecordBlockTime(walTime, 1200, 1201)
	if err := idx.Commit(101, 101); err != nil {
		t.Fatal(err)
	}

	resp = getAccountStats(t, idx, "fnd.shipload")
	if resp.TotalActions != 102 {
		t.Errorf("with WAL: total_actions = %d, want 102", resp.TotalActions)
	}
	if resp.LastActionSeq != 1201 {
		t.Errorf("with WAL: last_action_seq = %d, want 1201", resp.LastActionSeq)
	}
	if want := hourToDateString(BlockTimeToHour(walTime)); resp.LastActionDate != want {
		t.Errorf("with WAL: last_action_date = %s, want %s", resp.LastActionDate, want)
	}
}
