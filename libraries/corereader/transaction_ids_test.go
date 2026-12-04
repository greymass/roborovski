package corereader

import (
	"slices"
	"testing"
)

func TestTransactionIDsIncludeOnblock(t *testing.T) {
	reader, err := NewSliceReader("testdata/slices")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	actions, _, err := reader.GetActionsByGlobalSeqs([]uint64{1260})
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].Act.Account != "eosio" || actions[0].Act.Name != "onblock" {
		t.Fatalf("expected onblock fixture, got %v", actions)
	}
	ids, _, _, err := reader.GetTransactionIDsOnly(500)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ids, actions[0].TrxID) {
		t.Fatalf("onblock transaction %s missing from %v", actions[0].TrxID, ids)
	}
}
