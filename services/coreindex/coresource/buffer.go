package coresource

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"regexp"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

// NoBuffer as a BufferDir says that no nodeos continues from its own state on this store.
const NoBuffer = "none"

const (
	segmentMagic      = "RBBUFSEG"
	segmentVersion    = 1
	segmentHeaderSize = 64
)

var segmentName = regexp.MustCompile(`^segment-\d{10}\.log$`)

// nodeosBuffer holds the blocks that nodeos has applied and its writer plugin has not committed.
// The plugin removes a segment that names an older epoch than the store and refuses one that names a newer epoch.
type nodeosBuffer struct {
	dir   string
	store [16]byte
}

type bufferSegment struct {
	path   string
	header [segmentHeaderSize]byte
}

func (s *bufferSegment) epoch() uint64 { return binary.LittleEndian.Uint64(s.header[32:40]) }

func segmentChecksum(header []byte) uint32 {
	return crc32.Checksum(header[:60], crc32.MakeTable(crc32.Castagnoli))
}

// segments leaves out files whose header the plugin does not accept.
func (b *nodeosBuffer) segments() ([]*bufferSegment, error) {
	entries, err := os.ReadDir(b.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var found []*bufferSegment
	for _, e := range entries {
		if !segmentName.MatchString(e.Name()) {
			continue
		}
		s := &bufferSegment{path: filepath.Join(b.dir, e.Name())}
		f, err := os.OpenFile(s.path, os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		_, err = f.ReadAt(s.header[:], 0)
		f.Close()
		if err != nil || string(s.header[:8]) != segmentMagic || binary.LittleEndian.Uint32(s.header[60:]) != segmentChecksum(s.header[:]) {
			continue
		}
		if v := binary.LittleEndian.Uint32(s.header[8:12]); v != segmentVersion {
			return nil, fmt.Errorf("%s has version %d and this roboutil knows version %d", s.path, v, segmentVersion)
		}
		if id := [16]byte(s.header[16:32]); id != b.store {
			return nil, fmt.Errorf("%s belongs to store %s, not %s", s.path, coremanifest.FormatUUID(id), coremanifest.FormatUUID(b.store))
		}
		found = append(found, s)
	}
	return found, nil
}

// holdsBlocks reports whether nodeos would find blocks here under the store's epoch.
func (b *nodeosBuffer) holdsBlocks(epoch uint64) (bool, error) {
	segments, err := b.segments()
	for _, s := range segments {
		if s.epoch() == epoch || s.epoch() == epoch+1 { // the next epoch after an interrupted run
			return true, err
		}
	}
	return false, err
}

// carry moves the blocks to the store's next epoch. It runs before the manifest changes, so an interruption loses none.
func (b *nodeosBuffer) carry(next uint64) error {
	segments, err := b.segments()
	if err != nil {
		return err
	}
	for _, s := range segments {
		if s.epoch() != next-1 {
			continue
		}
		binary.LittleEndian.PutUint64(s.header[32:40], next)
		binary.LittleEndian.PutUint32(s.header[60:], segmentChecksum(s.header[:]))
		f, err := os.OpenFile(s.path, os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteAt(s.header[:], 0)
		if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
	}
	return nil
}
