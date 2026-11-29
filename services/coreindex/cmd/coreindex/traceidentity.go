package main

import (
	"fmt"

	"github.com/greymass/roborovski/libraries/tracereader"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
)

type traceIdentityError struct {
	dir     string
	block   uint32
	follows [32]byte
	stored  [32]byte
	cause   error
}

func (e *traceIdentityError) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("cannot read the parent of trace block %d in %s, so its continuity with core storage is unchecked; nothing was appended: %v", e.block, e.dir, e.cause)
	}
	return fmt.Sprintf("trace block %d in %s follows block ID %x, and core storage holds %x at block %d; the trace files are from another chain or branch, and nothing was appended",
		e.block, e.dir, e.follows, e.stored, e.block-1)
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

func checkTraceParent(dir string, ps *processedStride, parent [32]byte) error {
	b := ps.blocks[0].BlockNum
	if ps.firstErr != nil {
		return &traceIdentityError{dir: dir, block: b, cause: ps.firstErr}
	}
	if ps.first.Number != b {
		return &traceIdentityError{dir: dir, block: b, cause: fmt.Errorf("trace entry holds block %d", ps.first.Number)}
	}
	if ps.first.Previous != parent {
		return &traceIdentityError{dir: dir, block: b, follows: ps.first.Previous, stored: parent}
	}
	return nil
}

func firstTraceIdentity(raw []tracereader.RawBlockData) (tracereader.BlockIdentity, error) {
	if len(raw) == 0 {
		return tracereader.BlockIdentity{}, nil
	}
	return tracereader.ParseBlockIdentity(raw[0].RawBytes)
}
