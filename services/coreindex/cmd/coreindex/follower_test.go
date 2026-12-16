package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/coreindex/internal/follower"
)

func TestFollowerRefusesWriterFlags(t *testing.T) {
	cfg := &Config{RepairSlice: -1}
	if got := refusedFollowerFlags(cfg); len(got) != 0 {
		t.Fatalf("defaults refused: %v", got)
	}
	cfg = &Config{Replay: true, RepairSlice: 3, RebuildABIs: true, StartBlock: 5, TraceCleanupMode: "delete", SliceDownloadURL: "http://x"}
	got := strings.Join(refusedFollowerFlags(cfg), " ")
	for _, flag := range []string{"--replay", "--repair-slice", "--rebuild-abis", "--start-block", "--trace-cleanup-mode", "--slice-download-url"} {
		if !strings.Contains(got, flag) {
			t.Errorf("%s not refused (refused: %s)", flag, got)
		}
	}
}

func TestFollowerGetInfoBeforeFirstManifest(t *testing.T) {
	store := follower.NewStore(t.TempDir(), corereader.QueryReaderOptions(), follower.Hooks{})
	if err := store.Poll(); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	cfg := &server.Config{AcceptHTTP: true}
	doHandleRPC(cfg, store, nil, rec, httptest.NewRequest("GET", "/v1/history/get_info", nil))
	if rec.Code != 503 {
		t.Fatalf("get_info status %d, want 503", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["state"] != "not_ready" || body["error"] != "no published view" {
		t.Fatalf("get_info body %v", body)
	}

	rec = httptest.NewRecorder()
	doHandleRPC(cfg, store, nil, rec, httptest.NewRequest("GET", "/abi/eosio", nil))
	if rec.Code != 503 {
		t.Fatalf("/abi status %d, want 503", rec.Code)
	}
}

func TestFollowerProfile(t *testing.T) {
	if root := os.Getenv("COREINDEX_TEST_PROFILE_STORE"); root != "" {
		os.Args = []string{"coreindex", "--read-only", "--index-storage=" + root, "--http-listen=none", "--http-socket=none", "--stream-enabled=false", "--profile", "--profile-interval=1", "--log-filter=startup"}
		main()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFollowerProfile$")
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), "COREINDEX_TEST_PROFILE_STORE="+cmd.Dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(out)
	var log strings.Builder
	stopped := false
	for scanner.Scan() {
		line := scanner.Text()
		log.WriteString(line + "\n")
		if !stopped && strings.Contains(line, "File: coreindex") {
			stopped = true
			if err := cmd.Process.Signal(os.Interrupt); err != nil {
				t.Error(err)
			}
		}
	}
	if err := cmd.Wait(); err != nil || !stopped || !strings.Contains(log.String(), "Stopped periodic CPU profiling") {
		t.Fatalf("follower profile: %v\n%s", err, log.String())
	}
}
