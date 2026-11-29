package tracereader

import (
	"encoding/binary"
	"fmt"
)

// BlockIdentity is the header every block trace variant begins with.
type BlockIdentity struct {
	Number   uint32
	ID       [32]byte
	Previous [32]byte
}

const identitySize = 1 + 32 + 4 + 32

// ParseBlockIdentity reads the ID, number and previous ID from one block trace entry.
func ParseBlockIdentity(raw []byte) (BlockIdentity, error) {
	var b BlockIdentity
	if len(raw) < identitySize {
		return b, fmt.Errorf("block trace is %d bytes, too short for its header", len(raw))
	}
	if raw[0] > 2 {
		return b, fmt.Errorf("block trace variant %d is unknown", raw[0])
	}
	copy(b.ID[:], raw[1:33])
	b.Number = binary.LittleEndian.Uint32(raw[33:37])
	copy(b.Previous[:], raw[37:69])
	return b, nil
}

// GetBlockIdentity returns the identity of the entry for blockNum that GetRawBlocksWithMetadata reads.
func GetBlockIdentity(blockNum uint32, conf *Config) (BlockIdentity, error) {
	blocks, err := GetRawBlocksWithMetadata(blockNum, 1, conf)
	if err != nil {
		return BlockIdentity{}, err
	}
	if len(blocks) == 0 {
		return BlockIdentity{}, ErrNotFound
	}
	b, err := ParseBlockIdentity(blocks[0].RawBytes)
	if err != nil {
		return b, fmt.Errorf("block %d: %w", blockNum, err)
	}
	if b.Number != blockNum {
		return b, fmt.Errorf("trace entry for block %d holds block %d", blockNum, b.Number)
	}
	return b, nil
}
