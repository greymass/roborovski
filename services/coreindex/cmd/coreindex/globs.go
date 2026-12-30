package main

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/greymass/roborovski/libraries/corestream"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
)

const maxGlobsPerLookup = 1000

var errGlobNotFound = errors.New("not found")

func resolveActionsByGlobs(store appendlog.StoreInterface, globalSeqs []uint64) ([]corestream.ResolvedAction, error) {
	byBlock := make(map[uint32]map[uint64][]int)
	for i, glob := range globalSeqs {
		blockNum, err := store.GetBlockByGlob(glob)
		if errors.Is(err, appendlog.ErrNotFound) {
			return nil, fmt.Errorf("glob %d %w: %v", glob, errGlobNotFound, err)
		}
		if err != nil {
			return nil, fmt.Errorf("failed to look up glob %d: %w", glob, err)
		}
		if byBlock[blockNum] == nil {
			byBlock[blockNum] = make(map[uint64][]int)
		}
		byBlock[blockNum][glob] = append(byBlock[blockNum][glob], i)
	}

	results := make([]corestream.ResolvedAction, len(globalSeqs))
	for blockNum, wanted := range byBlock {
		blockBytes, err := store.GetBlock(blockNum)
		if err != nil {
			return nil, fmt.Errorf("failed to read block %d: %w", blockNum, err)
		}
		if len(blockBytes) < 8 {
			return nil, fmt.Errorf("block %d is %d bytes", blockNum, len(blockBytes))
		}
		blob := bytesToBlockBlob(blockBytes)
		blockTime := binary.LittleEndian.Uint32(blockBytes[4:8])
		for _, cat := range blob.Cats {
			positions, ok := wanted[cat.GlobalSequence]
			if !ok {
				continue
			}
			action, err := resolveAction(blob.Block, cat, blockNum, blockTime)
			if err != nil {
				return nil, err
			}
			for _, i := range positions {
				results[i] = action
			}
			delete(wanted, cat.GlobalSequence)
		}
		for glob, positions := range wanted {
			for _, i := range positions {
				results[i] = corestream.ResolvedAction{GlobalSeq: glob}
			}
		}
	}
	return results, nil
}

func resolveAction(blk *blockData, cat *compressedActionTrace, blockNum, blockTime uint32) (corestream.ResolvedAction, error) {
	var names []uint64
	positions := make(map[uint32]uint32, 4)
	bad := false
	reindex := func(i uint32) uint32 {
		if p, ok := positions[i]; ok {
			return p
		}
		if int(i) >= len(blk.NamesInBlock) {
			bad = true
			return 0
		}
		p := uint32(len(names))
		positions[i] = p
		names = append(names, blk.NamesInBlock[i])
		return p
	}

	r := *cat
	r.ReceiverIndex = reindex(cat.ReceiverIndex)
	r.ContractNameIndex = reindex(cat.ContractNameIndex)
	r.ActionNameIndex = reindex(cat.ActionNameIndex)
	r.Auths = make([]authTriple, len(cat.Auths))
	for i, auth := range cat.Auths {
		r.Auths[i] = authTriple{AccountIndex: reindex(auth.AccountIndex), PermissionIndex: reindex(auth.PermissionIndex), Seq: auth.Seq}
	}
	r.AccountRAMDeltas = make([]accountDelta, len(cat.AccountRAMDeltas))
	for i, delta := range cat.AccountRAMDeltas {
		r.AccountRAMDeltas[i] = accountDelta{AccountIndex: reindex(delta.AccountIndex), Delta: delta.Delta}
	}
	r.TrxIDIndex = 0
	r.DataIndex = 0

	if bad || int(cat.TrxIDIndex) >= len(blk.TrxIDInBlock) || int(cat.TrxIDIndex) >= len(blk.TrxMetaInBlock) || int(cat.DataIndex) >= len(blk.DataInBlock) {
		return corestream.ResolvedAction{}, fmt.Errorf("action %d in block %d refers past its block's names, transactions or data", cat.GlobalSequence, blockNum)
	}
	meta := &blk.TrxMetaInBlock[cat.TrxIDIndex]
	return corestream.ResolvedAction{
		GlobalSeq:       cat.GlobalSequence,
		BlockNum:        blockNum,
		BlockTime:       blockTime,
		ProducerBlockID: blk.ProducerBlockID,
		TrxID:           blk.TrxIDInBlock[cat.TrxIDIndex],
		CpuUsageUs:      meta.CpuUsageUs,
		NetUsageWords:   meta.NetUsageWords,
		Names:           names,
		Data:            blk.DataInBlock[cat.DataIndex],
		Record:          r.Bytes(),
	}, nil
}
