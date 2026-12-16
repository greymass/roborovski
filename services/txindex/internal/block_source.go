package internal

import (
	"time"

	"github.com/greymass/roborovski/libraries/corereader"
)

type BlockData struct {
	BlockNum uint32
	TrxIDs   []string
}

type BlockSource interface {
	GetNextBlockWithTimeout(timeout time.Duration) (*BlockData, error)
	GetStateProps() (head, lib uint32, err error)
	Close() error
}

type transactionStream interface {
	NextBlockTrxIDsWithTimeout(time.Duration) (uint32, []string, error)
	GetStateProps(bool) (uint32, uint32, error)
	Close() error
}

type streamBlockSource struct {
	reader transactionStream
}

func (s *streamBlockSource) GetNextBlockWithTimeout(timeout time.Duration) (*BlockData, error) {
	num, ids, err := s.reader.NextBlockTrxIDsWithTimeout(timeout)
	if err != nil || num == 0 {
		return nil, err
	}
	return &BlockData{BlockNum: num, TrxIDs: ids}, nil
}

func (s *streamBlockSource) GetStateProps() (uint32, uint32, error) {
	return s.reader.GetStateProps(true)
}

func (s *streamBlockSource) Close() error {
	return s.reader.Close()
}

type PollingBlockSource struct {
	reader       corereader.Reader
	currentBlock uint32
}

func NewPollingBlockSource(reader corereader.Reader, startBlock uint32) *PollingBlockSource {
	return &PollingBlockSource{
		reader:       reader,
		currentBlock: startBlock,
	}
}

func (p *PollingBlockSource) GetNextBlock() (*BlockData, error) {
	_, lib, err := p.reader.GetStateProps(true)
	if err != nil {
		return nil, err
	}

	if p.currentBlock > lib {
		return nil, nil
	}

	trxIDs, _, _, err := p.reader.GetTransactionIDsOnly(p.currentBlock)
	if err != nil {
		return nil, err
	}

	block := &BlockData{
		BlockNum: p.currentBlock,
		TrxIDs:   trxIDs,
	}
	p.currentBlock++
	return block, nil
}

func (p *PollingBlockSource) GetNextBlockWithTimeout(timeout time.Duration) (*BlockData, error) {
	block, err := p.GetNextBlock()
	if err != nil {
		return nil, err
	}
	if block == nil {
		time.Sleep(timeout)
	}
	return block, nil
}

func (p *PollingBlockSource) GetStateProps() (head, lib uint32, err error) {
	return p.reader.GetStateProps(true)
}

func (p *PollingBlockSource) Close() error {
	return nil
}

var _ BlockSource = (*PollingBlockSource)(nil)
