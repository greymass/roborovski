package tracereader

import (
	"encoding/binary"
	"testing"
)

func TestParseBlockIdentity(t *testing.T) {
	raw := make([]byte, identitySize+10)
	raw[0] = 2
	raw[1] = 0xaa
	binary.LittleEndian.PutUint32(raw[33:37], 7)
	raw[37] = 0xbb
	b, err := ParseBlockIdentity(raw)
	if err != nil || b.Number != 7 || b.ID[0] != 0xaa || b.Previous[0] != 0xbb {
		t.Fatalf("identity %+v, err %v", b, err)
	}
	if _, err := ParseBlockIdentity(raw[:identitySize-1]); err == nil {
		t.Fatal("no error for a truncated header")
	}
	raw[0] = 3
	if _, err := ParseBlockIdentity(raw); err == nil {
		t.Fatal("no error for an unknown variant")
	}
}
