package corereader

import (
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/greymass/roborovski/libraries/corestream"
)

func unresolvedGlobsAnswer(lib uint32) []byte {
	out := binary.LittleEndian.AppendUint32(nil, lib)
	out = binary.LittleEndian.AppendUint32(out, lib+10)
	out = binary.LittleEndian.AppendUint32(out, 1)
	record := []byte{0xd0, 0x40, 0, 1, 0xe8, 0x07, 0, 0, 0}
	out = binary.LittleEndian.AppendUint64(out, 1000)
	out = binary.LittleEndian.AppendUint32(out, 500)
	out = binary.LittleEndian.AppendUint32(out, 1700000000)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(record)))
	return append(out, record...)
}

func TestHTTPReaderRejectsUnresolvedGlobsAnswer(t *testing.T) {
	for _, lib := range []uint32{99000, 0x0102} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Write(unresolvedGlobsAnswer(lib))
		}))
		hr, err := NewHTTPReader(server.URL, false)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = hr.GetActionsByGlobalSeqs([]uint64{1000})
		hr.Close()
		server.Close()
		if err == nil {
			t.Fatalf("LIB %#x: decoded an unresolved answer without error", lib)
		}
		if byte(lib) != corestream.GlobsAnswerFormat && !errors.Is(err, corestream.ErrGlobsAnswerFormat) {
			t.Errorf("LIB %#x: err = %v, want ErrGlobsAnswerFormat", lib, err)
		}
		t.Logf("LIB %#x: %v", lib, err)
	}
}
