package corereader

import (
	"fmt"
	"strings"

	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/corestream"
)

// lookupError types coreindex's "glob N not found" answer, which arrives as text over HTTP and the stream.
func lookupError(answer string, err error) error {
	if strings.HasPrefix(answer, "glob ") && strings.Contains(answer, " not found") {
		return fmt.Errorf("%w: %w", err, ErrSequenceNotFound)
	}
	return err
}

func resolvedActionTraces(globalSeqs []uint64, actions []corestream.ResolvedAction) ([]chain.ActionTrace, error) {
	if len(actions) != len(globalSeqs) {
		return nil, fmt.Errorf("coreindex answered %d actions for %d global sequences", len(actions), len(globalSeqs))
	}
	results := make([]chain.ActionTrace, len(actions))
	for i := range actions {
		if actions[i].GlobalSeq != globalSeqs[i] {
			return nil, fmt.Errorf("coreindex answered global sequence %d in place of %d", actions[i].GlobalSeq, globalSeqs[i])
		}
		at, err := resolvedActionTrace(&actions[i])
		if err != nil {
			return nil, err
		}
		results[i] = *at
	}
	return results, nil
}

func resolvedActionTrace(a *corestream.ResolvedAction) (*chain.ActionTrace, error) {
	// An empty record answers a sequence its block does not hold, which the local reader returns as a zero action.
	if len(a.Record) == 0 {
		return &chain.ActionTrace{}, nil
	}
	cat := catFromBytes(a.Record)
	names := uint32(len(a.Names))
	ok := cat.ReceiverIndex < names && cat.ContractNameIndex < names && cat.ActionNameIndex < names &&
		cat.TrxIDIndex == 0 && cat.DataIndex == 0
	for _, auth := range cat.Auths {
		ok = ok && auth.AccountIndex < names && auth.PermissionIndex < names
	}
	for _, delta := range cat.AccountRAMDeltas {
		ok = ok && delta.AccountIndex < names
	}
	if !ok {
		return nil, fmt.Errorf("resolved action %d refers to names, a transaction or data that coreindex did not send", a.GlobalSeq)
	}
	blk := &blockData{
		BlockNum:        a.BlockNum,
		BlockTime:       chain.Uint32ToTime(a.BlockTime),
		BlockTimeUint32: a.BlockTime,
		ProducerBlockID: a.ProducerBlockID,
		TrxIDInBlock:    [][32]byte{a.TrxID},
		TrxMetaInBlock:  []trxMeta{{CpuUsageUs: a.CpuUsageUs, NetUsageWords: a.NetUsageWords}},
		DataInBlock:     [][]byte{a.Data},
		NamesInBlock:    a.Names,
	}
	return cat.At(blk, a.BlockNum, a.GlobalSeq), nil
}
