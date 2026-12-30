package coresource

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
)

const (
	snapshotMagic      = 0x30510550
	snapshotVersion    = 8
	zstdMagic          = "\x28\xb5\x2f\xfd"
	maxSnapshotSection = 1 << 20
)

type SnapshotInfo struct {
	Version uint32
	ChainID [32]byte
	Block   uint32
	BlockID [32]byte
}

type byteWalker struct {
	b   []byte
	err error
}

func (w *byteWalker) take(n int) []byte {
	if w.err == nil && (n < 0 || n > len(w.b)) {
		w.err = io.ErrUnexpectedEOF
	}
	if w.err != nil {
		return make([]byte, min(max(n, 0), 64))
	}
	out := w.b[:n]
	w.b = w.b[n:]
	return out
}

func (w *byteWalker) u8() byte    { return w.take(1)[0] }
func (w *byteWalker) u32() uint32 { return binary.LittleEndian.Uint32(w.take(4)) }

func (w *byteWalker) varuint() uint64 {
	v, n := binary.Uvarint(w.b)
	if n <= 0 {
		w.take(len(w.b) + 1)
		return 0
	}
	w.take(n)
	return v
}

func (w *byteWalker) publicKey() {
	switch kind := w.varuint(); kind {
	case 0, 1:
		w.take(33)
	case 2: // WebAuthn: key, user presence, relying party ID
		w.take(34)
		w.take(int(w.varuint()))
	default:
		if w.err == nil {
			w.err = fmt.Errorf("unknown public key type %d", kind)
		}
	}
}

func (w *byteWalker) producerSchedule() {
	w.u32()
	for n := w.varuint(); n > 0 && w.err == nil; n-- {
		w.take(8)
		w.varuint()
		w.u32()
		for k := w.varuint(); k > 0 && w.err == nil; k-- {
			w.publicKey()
			w.take(2)
		}
	}
}

// ReadSnapshotInfo reads a nodeos snapshot to its end and returns its chain and block.
func ReadSnapshotInfo(r io.Reader) (*SnapshotInfo, error) {
	br := bufio.NewReaderSize(r, 1<<20)
	var head [8]byte
	if _, err := io.ReadFull(br, head[:]); err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	if binary.LittleEndian.Uint32(head[:4]) != snapshotMagic {
		if string(head[:4]) == zstdMagic {
			return nil, errors.New("the snapshot is compressed and nodeos cannot read it; decompress it with zstd -d")
		}
		return nil, errors.New("the file is not a nodeos snapshot")
	}
	info := &SnapshotInfo{}
	for {
		var size [8]byte
		if _, err := io.ReadFull(br, size[:]); err != nil {
			return nil, fmt.Errorf("the snapshot is cut short: %w", err)
		}
		n := binary.LittleEndian.Uint64(size[:])
		if n == math.MaxUint64 {
			break
		}
		if n < 9 || n > math.MaxInt64 {
			return nil, fmt.Errorf("snapshot section has size %d", n)
		}
		if err := readSnapshotSection(io.LimitReader(br, int64(n)), int64(n), info); err != nil {
			return nil, err
		}
	}
	if info.Version == 0 || info.Block == 0 || info.ChainID == [32]byte{} {
		return nil, errors.New("the snapshot does not name its chain and block")
	}
	return info, nil
}

func readSnapshotSection(r io.Reader, size int64, info *SnapshotInfo) error {
	br := bufio.NewReader(r)
	if _, err := br.Discard(8); err != nil {
		return fmt.Errorf("the snapshot is cut short: %w", err)
	}
	name, err := br.ReadBytes(0)
	if err != nil {
		return fmt.Errorf("snapshot section name: %w", err)
	}
	rest := size - 8 - int64(len(name))
	name = bytes.TrimSuffix(name, []byte{0})
	var parse func(*byteWalker)
	switch string(name) {
	case "eosio::chain::chain_snapshot_header":
		parse = func(w *byteWalker) {
			if info.Version = w.u32(); info.Version != snapshotVersion && w.err == nil {
				w.err = fmt.Errorf("snapshot has version %d and roboutil reads version %d", info.Version, snapshotVersion)
			}
		}
	case "eosio::chain::block_state":
		parse = func(w *byteWalker) {
			if w.u8() != 0 || w.u8() != 1 {
				if w.err == nil {
					w.err = errors.New("snapshot is from before the chain's switch to Savanna consensus, which roboutil does not read")
				}
				return
			}
			copy(info.BlockID[:], w.take(32))
			info.Block = binary.BigEndian.Uint32(info.BlockID[:4])
		}
	case "eosio::chain::global_property_object":
		parse = func(w *byteWalker) {
			if w.u8() == 1 {
				w.u32()
			}
			w.producerSchedule()
			w.take(72) // chain_config
			copy(info.ChainID[:], w.take(32))
		}
	}
	if parse != nil {
		if rest > maxSnapshotSection {
			return fmt.Errorf("snapshot section %s holds %d bytes", name, rest)
		}
		data := make([]byte, rest)
		if _, err := io.ReadFull(br, data); err != nil {
			return fmt.Errorf("the snapshot is cut short: %w", err)
		}
		w := &byteWalker{b: data}
		if parse(w); w.err != nil {
			return fmt.Errorf("%s: %w", name, w.err)
		}
		return nil
	}
	n, err := io.Copy(io.Discard, br)
	if err == nil && n != rest {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return fmt.Errorf("the snapshot is cut short: %w", err)
	}
	return nil
}

func (s *SnapshotInfo) String() string {
	return fmt.Sprintf("block %d (%s) of chain %s", s.Block, hex.EncodeToString(s.BlockID[:]), hex.EncodeToString(s.ChainID[:]))
}
