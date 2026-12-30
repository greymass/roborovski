// Package coresource publishes core storage to a source and restores it from one. FORMAT.md defines the files.
package coresource

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"time"

	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
)

const (
	CatalogFormat   = 1
	CatalogName     = "catalog.json"
	DefaultSource   = "https://downloads.roborovski.io"
	sliceSpan       = appendlog.DefaultBlocksPerSlice
	slicesInArchive = 100
)

// Catalog lists every file of one chain's published core storage. Files are in block order and leave no gap.
type Catalog struct {
	Format      int            `json:"format"`
	Chain       string         `json:"chain"`
	ChainID     string         `json:"chain_id"`
	Updated     time.Time      `json:"updated"`
	SliceBlocks uint32         `json:"slice_blocks"`
	LastBlock   uint32         `json:"last_block"`
	Files       []File         `json:"files"`
	ABICache    *ABICache      `json:"abi_cache,omitempty"`
	Snapshot    *Snapshot      `json:"snapshot,omitempty"`
	Publisher   PublisherState `json:"publisher"`
}

// File is one slice or one archive of slices. URL is absolute or relative to the catalog's own address.
type File struct {
	URL        string  `json:"url"`
	FirstBlock uint32  `json:"first_block"`
	LastBlock  uint32  `json:"last_block"`
	Bytes      int64   `json:"bytes"`
	SHA256     string  `json:"sha256"`
	Slices     []Slice `json:"slices"`
}

// Slice is one slice's part of a file: a zstd frame that a restore reads on its own.
type Slice struct {
	Offset      int64  `json:"offset"`
	Bytes       int64  `json:"bytes"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	LastBlockID string `json:"last_block_id"`
}

type ABICache struct {
	URL       string `json:"url"`
	LastBlock uint32 `json:"last_block"`
	Bytes     int64  `json:"bytes"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
}

type Snapshot struct {
	URL     string `json:"url"`
	Block   uint32 `json:"block"`
	BlockID string `json:"block_id"`
	Bytes   int64  `json:"bytes"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

// PublisherState is what the next publish needs to know. A restore ignores it.
type PublisherState struct {
	Remove          []Removal `json:"remove,omitempty"`
	SnapshotChecked time.Time `json:"snapshot_checked,omitzero"`
	SnapshotWaiting *Snapshot `json:"snapshot_waiting,omitempty"`
}

type Removal struct {
	URL   string    `json:"url"`
	After time.Time `json:"after"`
}

var chainName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

func checkChainName(name string) error {
	if !chainName.MatchString(name) {
		return fmt.Errorf("chain name %q: use lowercase letters, digits, dots and dashes", name)
	}
	return nil
}

func ParseCatalog(data []byte) (*Catalog, error) {
	var head struct {
		Format int `json:"format"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return nil, fmt.Errorf("catalog: %w", err)
	}
	if head.Format != CatalogFormat {
		return nil, fmt.Errorf("catalog has format %d and this roboutil reads format %d; install the current release", head.Format, CatalogFormat)
	}
	c := &Catalog{}
	if err := json.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("catalog: %w", err)
	}
	return c, c.check()
}

func (c *Catalog) check() error {
	if c.SliceBlocks != sliceSpan {
		return fmt.Errorf("catalog lists %d-block slices, core storage uses %d", c.SliceBlocks, sliceSpan)
	}
	if _, err := parseHash(c.ChainID); err != nil {
		return fmt.Errorf("catalog chain ID: %w", err)
	}
	next := uint32(1)
	for _, f := range c.Files {
		if f.FirstBlock != next {
			return fmt.Errorf("catalog has no file for block %d", next)
		}
		if len(f.Slices) == 0 || f.LastBlock != f.FirstBlock+uint32(len(f.Slices))*sliceSpan-1 {
			return fmt.Errorf("catalog lists %d slices for %s, blocks %d to %d", len(f.Slices), f.URL, f.FirstBlock, f.LastBlock)
		}
		end := int64(0)
		for i, s := range f.Slices {
			if s.Offset != end || s.Bytes <= 0 || s.Size <= 0 {
				return fmt.Errorf("catalog places slice %d of %s at byte %d, expected %d", i, f.URL, s.Offset, end)
			}
			end += s.Bytes
			for _, h := range []string{s.SHA256, s.LastBlockID} {
				if _, err := parseHash(h); err != nil {
					return fmt.Errorf("catalog entry %d of %s: %w", i, f.URL, err)
				}
			}
		}
		next = f.LastBlock + 1
	}
	if c.LastBlock != next-1 {
		return fmt.Errorf("catalog says it ends at block %d, its files end at %d", c.LastBlock, next-1)
	}
	if c.LastBlock > 0 && (c.ABICache == nil || c.ABICache.LastBlock != c.LastBlock) {
		return errors.New("catalog's ABI cache does not end with its last slice")
	}
	return nil
}

func (c *Catalog) sliceCount() uint32 { return c.LastBlock / sliceSpan }

// find returns the file that holds slice num and the slice's entry in it.
func (c *Catalog) find(num uint32) (*File, *Slice) {
	first := num*sliceSpan + 1
	for i := range c.Files {
		if f := &c.Files[i]; first >= f.FirstBlock && first <= f.LastBlock {
			return f, &f.Slices[(first-f.FirstBlock)/sliceSpan]
		}
	}
	return nil, nil
}

func parseHash(s string) (h [32]byte, err error) {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return h, fmt.Errorf("%q is not 64 hex characters", s)
	}
	copy(h[:], b)
	return h, nil
}

const fileSuffix = ".tar.zst"

func rangeName(first, last uint32) string { return fmt.Sprintf("%010d-%010d", first, last) }

// nextName names a corrected copy: 0000000001-0000010000.tar.zst is followed by 0000000001-0000010000.2.tar.zst.
func nextName(url string, first, last uint32) string {
	base := rangeName(first, last)
	revision := 1
	name := path.Base(url)
	if len(name) > len(base)+len(fileSuffix) {
		if n, err := strconv.Atoi(name[len(base)+1 : len(name)-len(fileSuffix)]); err == nil {
			revision = n
		}
	}
	return fmt.Sprintf("%s.%d%s", base, revision+1, fileSuffix)
}
