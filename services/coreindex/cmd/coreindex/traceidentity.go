package main

import (
	"fmt"

	"github.com/greymass/roborovski/libraries/tracereader"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
)

type traceIdentityError struct {
	dir     string
	block   uint32
	start   uint32
	follows [32]byte
	want    [32]byte
	inStore bool
	cause   error
}

func (e *traceIdentityError) Error() string {
	outcome := "nothing was appended"
	if e.block > e.start {
		outcome = fmt.Sprintf("nothing from block %d on was appended", e.block)
	}
	switch {
	case e.cause != nil:
		return fmt.Sprintf("cannot read trace block %d in %s, so its link to the block before it is unchecked; %s: %v", e.block, e.dir, outcome, e.cause)
	case e.inStore:
		return fmt.Sprintf("trace block %d in %s follows block ID %x, and core storage holds %x at block %d; the trace files are from another chain or branch, and %s",
			e.block, e.dir, e.follows, e.want, e.block-1, outcome)
	default:
		return fmt.Sprintf("trace block %d in %s follows block ID %x, and trace block %d before it has ID %x; two histories wrote into the trace directory, and %s",
			e.block, e.dir, e.follows, e.block-1, e.want, outcome)
	}
}

// storedParent returns the ID of the stored block that trace block start must follow, or nil when the store holds no block start-1.
func storedParent(store appendlog.StoreInterface, start uint32) (*[32]byte, error) {
	if start < 3 || store.GetHead() < start-1 {
		return nil, nil
	}
	data, err := store.GetBlock(start - 1)
	if err != nil {
		return nil, fmt.Errorf("read stored block %d to check trace continuity: %w", start-1, err)
	}
	id, err := blockIDFromBlob(data)
	if err != nil {
		return nil, fmt.Errorf("stored block %d: %w", start-1, err)
	}
	return &id, nil
}

// linkStride reads the identity of each entry in raw, which holds blocks from start on, and returns the first block's identity, the last block's ID and the first block that is not the height it was read for or does not follow the block before it.
func linkStride(dir string, raw []tracereader.RawBlockData, start uint32) (first tracereader.BlockIdentity, last [32]byte, brk *traceIdentityError) {
	for i := range raw {
		n := start + uint32(i)
		id, err := tracereader.ParseBlockIdentity(raw[i].RawBytes)
		if err != nil {
			return first, last, &traceIdentityError{dir: dir, block: n, cause: err}
		}
		if id.Number != n {
			return first, last, &traceIdentityError{dir: dir, block: n, cause: fmt.Errorf("trace entry holds block %d", id.Number)}
		}
		if i == 0 {
			first = id
		} else if id.Previous != last {
			return first, last, &traceIdentityError{dir: dir, block: n, follows: id.Previous, want: last}
		}
		last = id.ID
	}
	return first, last, nil
}

// checkStrideStart checks that the stride's first block follows want, the ID of the block written before it, when one is known.
func checkStrideStart(dir string, ps *processedStride, start uint32, want *[32]byte, inStore bool) error {
	b := ps.blocks[0].BlockNum
	if ps.brk != nil && ps.brk.block == b {
		return ps.brk
	}
	if want != nil && ps.first.Previous != *want {
		return &traceIdentityError{dir: dir, block: b, start: start, follows: ps.first.Previous, want: *want, inStore: inStore}
	}
	return nil
}
