package internal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/coremanifest"
)

func noopTrace() chain.ActionTrace {
	return chain.ActionTrace{
		Act: chain.Action{
			Account:       "greymassnoop",
			Name:          "noop",
			Authorization: []chain.PermissionLevel{{Actor: "greymassfuel", Permission: "cosign"}},
			Data:          "",
		},
	}
}

func TestActionToMapAlwaysSetsHexDataWithoutABIReader(t *testing.T) {
	s := &RPCServer{}
	actMap := s.actionToMap(noopTrace(), 100)["act"].(map[string]any)
	hexData, ok := actMap["hex_data"]
	if !ok {
		t.Fatal("hex_data missing")
	}
	if hexData != "" {
		t.Fatalf("hex_data = %#v, want empty string", hexData)
	}
	if actMap["data"] != "" {
		t.Fatalf("data = %#v, want raw hex when no ABI reader", actMap["data"])
	}
}

func TestActionToMapAlwaysSetsHexDataWhenDecodeFails(t *testing.T) {
	core, abi := filepath.Join(t.TempDir(), "core"), filepath.Join(t.TempDir(), "abis")
	if err := os.MkdirAll(core, 0755); err != nil {
		t.Fatal(err)
	}
	w, err := abicache.NewWriter(abi)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	coreUUID, _ := coremanifest.NewUUID()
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
	m := &coremanifest.Manifest{CoreUUID: coreUUID, ABIUUID: abiUUID, Epoch: 1, Head: 100, ABIDataEnd: uint64(st.Size())}
	if err := coremanifest.WriteManifest(core, m); err != nil {
		t.Fatal(err)
	}
	if err := coremanifest.WritePublished(core, m); err != nil {
		t.Fatal(err)
	}
	abis := abicache.NewVerified(core, abi, nil)
	defer abis.Close()
	if abis.Reader() == nil {
		t.Fatalf("empty cache not served: %v", abis.Err())
	}

	s := &RPCServer{abis: abis}
	trace := noopTrace()
	trace.Act.Data = "deadbeef"
	actMap := s.actionToMap(trace, 100)["act"].(map[string]any)
	if actMap["hex_data"] != "deadbeef" {
		t.Fatalf("hex_data = %#v, want raw hex even when ABI decode fails", actMap["hex_data"])
	}
	if actMap["data"] != "deadbeef" {
		t.Fatalf("data = %#v, want raw hex fallback", actMap["data"])
	}
}
