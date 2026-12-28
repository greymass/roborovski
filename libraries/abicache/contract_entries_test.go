package abicache

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

type indexFixture struct {
	dir   string
	index []byte
	data  []byte
	block uint32
	rng   *rand.Rand
}

func newIndexFixture(t *testing.T, seed int64) *indexFixture {
	t.Helper()
	f := &indexFixture{dir: t.TempDir(), rng: rand.New(rand.NewSource(seed))}
	f.add(t, 40)
	return f
}

func (f *indexFixture) add(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		f.block += uint32(f.rng.Intn(3))
		contract := uint64(f.rng.Intn(12))
		body := fmt.Sprintf(`{"version":"%d"}`, f.rng.Int63())
		if f.rng.Intn(8) == 0 {
			body = ""
		}
		entry := binary.LittleEndian.AppendUint32(nil, f.block)
		entry = binary.LittleEndian.AppendUint64(entry, contract)
		record := binary.LittleEndian.AppendUint32(append([]byte(nil), entry...), uint32(len(body)))
		f.index = binary.LittleEndian.AppendUint64(append(f.index, entry...), uint64(len(f.data)))
		f.data = append(append(f.data, record...), body...)
	}
	f.write(t)
}

func (f *indexFixture) write(t *testing.T) {
	t.Helper()
	for name, content := range map[string][]byte{"abis.dat": f.data, "abis.index": f.index} {
		file, err := os.OpenFile(filepath.Join(f.dir, name), os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(content, 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Truncate(int64(len(content))); err != nil {
			t.Fatal(err)
		}
		file.Close()
	}
}

func (f *indexFixture) cut(entries int) {
	last := f.index[(entries-1)*indexEntrySize:]
	f.block = binary.LittleEndian.Uint32(last)
	f.data = f.data[:binary.LittleEndian.Uint64(f.index[entries*indexEntrySize+12:])]
	f.index = f.index[:entries*indexEntrySize]
}

// walk finds a contract's ABI by reading every visible entry in order.
func (f *indexFixture) walk(contract uint64, atBlock uint32, limit int) (string, bool) {
	body, found := "", false
	for i := 0; i < min(limit, len(f.index)/indexEntrySize); i++ {
		e := f.index[i*indexEntrySize:]
		if binary.LittleEndian.Uint32(e) > atBlock || binary.LittleEndian.Uint64(e[4:]) != contract {
			continue
		}
		offset := binary.LittleEndian.Uint64(e[12:])
		size := binary.LittleEndian.Uint32(f.data[offset+12:])
		body, found = string(f.data[offset+16:offset+16+uint64(size)]), size > 0
	}
	return body, found
}

func (f *indexFixture) check(t *testing.T, r *Reader, limit int, step string) {
	t.Helper()
	for contract := uint64(0); contract < 13; contract++ {
		for block := uint32(0); block <= f.block+1; block++ {
			want, found := f.walk(contract, block, limit)
			got, err := r.Get(contract, block)
			if (err == nil) != found || string(got) != want {
				t.Fatalf("%s: contract %d at block %d: got %q, %v; want %q, found=%v", step, contract, block, got, err, want, found)
			}
		}
	}
}

func TestGetMatchesFullWalk(t *testing.T) {
	const all = 1 << 30
	for seed := int64(1); seed <= 5; seed++ {
		f := newIndexFixture(t, seed)
		r, err := NewReader(f.dir)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		f.check(t, r, all, "opened")

		f.add(t, 25)
		f.check(t, r, all, "grown")

		limit := 30
		if err := r.SetLimit(func() (uint32, bool) { return uint32(limit), true }); err != nil {
			t.Fatal(err)
		}
		for _, limit = range []int{30, 0, 50, 10, 65, 100} {
			f.check(t, r, limit, fmt.Sprintf("limit %d", limit))
		}
		f.add(t, 20)
		f.check(t, r, limit, "grown under a limit")

		f.cut(35)
		if err := ReplaceIndex(f.dir, 35); err != nil {
			t.Fatal(err)
		}
		f.check(t, r, limit, "replaced by a shorter index")
		f.add(t, 60)
		f.check(t, r, limit, "grown past its old length after the replacement")

		f.cut(20)
		f.write(t)
		f.check(t, r, limit, "shortened in place")
		f.add(t, 15)
		f.check(t, r, limit, "grown after shortening")
	}
}
