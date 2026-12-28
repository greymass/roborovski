package internal

import (
	"bytes"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/logger"
)

func TestReportsCarryTheBuildVersion(t *testing.T) {
	const want = "v9.8.7-test"
	previous := Version
	Version = want
	t.Cleanup(func() { Version = previous })

	t.Run("validate", func(t *testing.T) {
		root, _ := committedStore(t)
		if got := validate(t, root).Version; got != want {
			t.Errorf("report version = %q, want %q", got, want)
		}
	})

	t.Run("compare", func(t *testing.T) {
		if got := newFixture(t, baseABIs, baseABIs).compare(t, 0, 0).Version; got != want {
			t.Errorf("report version = %q, want %q", got, want)
		}
	})

	t.Run("stream compare", func(t *testing.T) {
		first, payloads := fixturePayloads(t, 10)
		last := first + 9
		_, addrA := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})
		_, addrB := serveCore(t, &fakeCore{blocks: copyPayloads(payloads), lib: last})
		report, err := runStreamCompare(t, StreamCompareConfig{StoreAddress: addrA, CompareAddress: addrB, StartBlock: first, EndBlock: last})
		if err != nil {
			t.Fatal(err)
		}
		if report.Version != want {
			t.Errorf("report version = %q, want %q", report.Version, want)
		}
	})

	t.Run("banner", func(t *testing.T) {
		root, _ := committedStore(t)
		var out bytes.Buffer
		logger.SetOutput(&out)
		defer logger.SetOutput(nil)
		if _, err := NewValidator(root, 2, 1000, false, false, 0, false, false).ValidateStorage(); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), "coreverify "+want) {
			t.Errorf("banner does not name %s:\n%s", want, out.String())
		}
	})
}
