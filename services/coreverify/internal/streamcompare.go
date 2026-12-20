package internal

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/corestream"
	"github.com/greymass/roborovski/libraries/logger"
)

const ModeStreamCompare = "STREAM_COMPARE"

type StreamCompareConfig struct {
	StoreAddress    string
	CompareAddress  string
	StartBlock      uint32
	EndBlock        uint32
	SummaryInterval time.Duration
	PollInterval    time.Duration
	ConnectRetry    time.Duration
	IgnoreElapsed   bool
	StaleEmptyData  bool
	OutputJSON      bool
}

type StreamComparer struct {
	cfg StreamCompareConfig
	cmp *Comparer

	received  [2]int
	clients   [2]*corestream.Client
	started   time.Time
	lastAt    time.Time
	lastCount int
}

func NewStreamComparer(cfg StreamCompareConfig) *StreamComparer {
	if cfg.SummaryInterval <= 0 {
		cfg.SummaryInterval = time.Minute
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	if cfg.ConnectRetry <= 0 {
		cfg.ConnectRetry = 5 * time.Second
	}
	return &StreamComparer{
		cfg: cfg,
		cmp: NewComparer(CompareConfig{
			StorePath:      cfg.StoreAddress,
			ComparePath:    cfg.CompareAddress,
			StartBlock:     cfg.StartBlock,
			EndBlock:       cfg.EndBlock,
			OutputJSON:     cfg.OutputJSON,
			IgnoreElapsed:  cfg.IgnoreElapsed,
			StaleEmptyData: cfg.StaleEmptyData,
		}),
	}
}

// Run compares both streams block for block from StartBlock until EndBlock, or until ctx ends when EndBlock is 0.
func (s *StreamComparer) Run(ctx context.Context) (*CompareReport, error) {
	if s.cfg.StartBlock <= genesisBlock {
		return nil, fmt.Errorf("start block must be above the genesis block")
	}
	if s.cfg.EndBlock != 0 && s.cfg.EndBlock < s.cfg.StartBlock {
		return nil, fmt.Errorf("end block %d is before start block %d", s.cfg.EndBlock, s.cfg.StartBlock)
	}
	c := s.cmp
	c.report = &CompareReport{
		Version:        "1.0.0",
		Mode:           ModeStreamCompare,
		StorePath:      s.cfg.StoreAddress,
		ComparePath:    s.cfg.CompareAddress,
		StartBlock:     s.cfg.StartBlock,
		Timestamp:      time.Now(),
		Differences:    make(map[string]int),
		Issues:         make([]ValidationIssue, 0),
		IgnoreElapsed:  s.cfg.IgnoreElapsed,
		StaleEmptyData: s.cfg.StaleEmptyData,
	}
	if s.cfg.StaleEmptyData {
		c.report.StaleEmptyActions = make(map[string]int)
	}
	if !s.cfg.OutputJSON {
		c.onIssue = func(i ValidationIssue) {
			logger.Printf("error", "%s block %d - %s", i.Type, i.BlockNum, i.Message)
		}
		logger.Printf("info", "Stream compare: %s against %s from block %d", s.cfg.StoreAddress, s.cfg.CompareAddress, s.cfg.StartBlock)
	}
	s.started = time.Now()
	s.lastAt = s.started

	for i, addr := range []string{s.cfg.StoreAddress, s.cfg.CompareAddress} {
		client, err := s.connect(ctx, addr)
		if err != nil {
			s.close()
			return nil, err
		}
		s.clients[i] = client
	}
	defer s.close()

	names := [2]string{"store", "compare"}
	var pending [2][]byte
	next := s.cfg.StartBlock
	summaryAt := time.Now()
	for (s.cfg.EndBlock == 0 || next <= s.cfg.EndBlock) && ctx.Err() == nil {
		for i, client := range s.clients {
			if pending[i] != nil {
				continue
			}
			bn, data, err := client.NextBlockWithTimeout(s.cfg.PollInterval)
			if err != nil {
				return nil, fmt.Errorf("%s stream: %w", names[i], err)
			}
			if data == nil {
				continue
			}
			if bn != next {
				return nil, fmt.Errorf("%s stream sent block %d where block %d was expected", names[i], bn, next)
			}
			pending[i] = data
			s.received[i]++
		}
		if pending[0] != nil && pending[1] != nil {
			s.compareBlock(next, pending[0], pending[1])
			pending = [2][]byte{}
			next++
		}
		if time.Since(summaryAt) >= s.cfg.SummaryInterval {
			s.summary(next - 1)
			summaryAt = time.Now()
		}
	}

	r := c.report
	r.EndBlock = next - 1
	r.BlocksRequested = r.BlocksCompared
	r.BlocksPresentStore, r.BlocksPresentCompare = s.received[0], s.received[1]
	for _, n := range r.Differences {
		r.TotalDifferences += n
	}
	r.Status = "passed"
	if r.TotalDifferences > 0 {
		r.Status = "failed"
	}
	r.DurationSeconds = time.Since(s.started).Seconds()
	return r, nil
}

func (s *StreamComparer) PrintReport(report *CompareReport) {
	s.cmp.PrintReport(report)
}

func (s *StreamComparer) connect(ctx context.Context, addr string) (*corestream.Client, error) {
	for {
		client := corestream.NewClient(addr, corestream.DefaultClientConfig())
		err := client.Connect(s.cfg.StartBlock)
		if err == nil {
			return client, nil
		}
		client.Close()
		logger.Printf("warning", "Stream %s from block %d: %v; retrying in %v", addr, s.cfg.StartBlock, err, s.cfg.ConnectRetry)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(s.cfg.ConnectRetry):
		}
	}
}

func (s *StreamComparer) close() {
	for _, client := range s.clients {
		if client != nil {
			client.Close()
		}
	}
}

func (s *StreamComparer) compareBlock(bn uint32, pa, pb []byte) {
	c := s.cmp
	sliceNum := (bn - 1) / 10000
	ra := corereader.ParseRawBlockWithData(pa, bn)
	rb := corereader.ParseRawBlockWithData(pb, bn)
	stale := false
	if s.cfg.StaleEmptyData {
		var actsA, actsB []corereader.CanonicalAction
		actsA, actsB, stale = c.staleEmptyData(sliceNum, &ra, &rb, pa, pb)
		if stale {
			c.compareBlockFields(sliceNum, &ra, &rb, actsA, actsB)
		}
	}
	c.comparePayload(sliceNum, bn, pa, pb, nil, nil, stale)
	c.mu.Lock()
	c.report.BlocksCompared++
	c.report.ActionsCompared += len(ra.Actions)
	c.mu.Unlock()
}

func (s *StreamComparer) summary(last uint32) {
	if s.cfg.OutputJSON {
		return
	}
	c := s.cmp
	c.mu.Lock()
	r := c.report
	compared := r.BlocksCompared
	total := 0
	var kinds []string
	for k, n := range r.Differences {
		total += n
		kinds = append(kinds, fmt.Sprintf("%s %d", k, n))
	}
	extra := ""
	if r.IgnoreElapsed {
		extra += fmt.Sprintf(" | elapsed excluded %d", r.ElapsedDiffs)
	}
	if r.StaleEmptyData {
		extra += fmt.Sprintf(" | stale blocks %d layout blocks %d", r.StaleEmptyBlocks, r.StaleLayoutBlocks)
	}
	c.mu.Unlock()
	sort.Strings(kinds)
	diffs := fmt.Sprintf("%d", total)
	if len(kinds) > 0 {
		diffs += " (" + strings.Join(kinds, ", ") + ")"
	}

	now := time.Now()
	rate := float64(compared-s.lastCount) / now.Sub(s.lastAt).Seconds()
	s.lastAt, s.lastCount = now, compared

	side := func(i int) string {
		cl := s.clients[i]
		if cl == nil {
			return "not connected"
		}
		state := ""
		if !cl.IsConnected() {
			state = " (reconnecting)"
		}
		return fmt.Sprintf("head %d lib %d%s", cl.GetHEAD(), cl.GetLIB(), state)
	}
	lastText := "none"
	if compared > 0 {
		lastText = fmt.Sprintf("%d", last)
	}
	logger.Printf("summary", "Stream compare: last block %s | compared %d | differences %s%s | store %s | compare %s | %.1f blocks/s",
		lastText, compared, diffs, extra, side(0), side(1), rate)
}
