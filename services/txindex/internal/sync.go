package internal

import (
	"context"
	"fmt"

	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/logger"
)

func (idx *TrxIndex) OpenBlockSource(ctx context.Context, cfg *Config) (BlockSource, error) {
	return idx.openBlockSource(ctx, cfg, func(address string, start uint32) (transactionStream, error) {
		opts := corereader.DefaultOpenConfig()
		opts.StartBlock = start
		return corereader.OpenStream(address, opts)
	})
}

func (idx *TrxIndex) openBlockSource(ctx context.Context, cfg *Config, openStream func(string, uint32) (transactionStream, error)) (BlockSource, error) {
	meta := idx.GetMeta()
	if meta.Mode == "bulk" && (cfg.SyncSource == "" || meta.BulkRunCount > 0) {
		bulk := NewBulkIndexer(idx, idx.reader, cfg)
		if cfg.SyncSource == "" {
			if err := bulk.catchUp(ctx); err != nil {
				return nil, err
			}
		}
		if err := bulk.Finalize(); err != nil {
			return nil, fmt.Errorf("finalize bulk sync: %w", err)
		}
		logger.Printf("startup", "Bulk sync complete, switching to live mode")
	}

	start := max(2, idx.LastIndexedBlock()+1)
	var source BlockSource
	if cfg.SyncSource != "" {
		stream, err := openStream(cfg.SyncSource, start)
		if err != nil {
			return nil, fmt.Errorf("open --sync-source: %w", err)
		}
		source = &streamBlockSource{reader: stream}
		logger.Printf("startup", "Using stream sync from block %d", start)
	} else {
		idx.reader.SetCurrentBlock(start)
		source = NewPollingBlockSource(idx.reader, start)
		logger.Printf("startup", "Using polling sync (100ms interval)")
	}

	if idx.GetMeta().Mode == "bulk" {
		idx.SetMode("live")
		if err := idx.SaveMeta(); err != nil {
			source.Close()
			return nil, err
		}
	}
	return source, nil
}

func (b *BulkIndexer) catchUp(ctx context.Context) error {
	_, lib, err := b.reader.GetStateProps(true)
	if err != nil {
		return fmt.Errorf("get chain state: %w", err)
	}
	logger.Printf("startup", "Chain state: LIB=%d", lib)
	start := max(b.idx.LastIndexedBlock(), b.lastBlock) + 1
	if start == 1 {
		start = 2
		if first, ok := b.reader.FindFirstAvailableBlock(start); ok {
			start = max(start, first)
		}
	}
	if err := b.ProcessRange(ctx, start, lib); err != nil {
		return fmt.Errorf("bulk sync: %w", err)
	}
	if ctx.Err() != nil {
		if err := b.idx.SaveMeta(); err != nil {
			return err
		}
		return ctx.Err()
	}
	return nil
}
