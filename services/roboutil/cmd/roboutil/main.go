package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/services/coreindex/coresource"
)

var Version = "dev"

const usage = `roboutil works on Roborovski's data files.

  roboutil core restore --chain jungle4   Download core storage and a nodeos snapshot
  roboutil core publish --chain jungle4   Upload core storage for others to restore

Each command lists its options with --help. roboutil --version prints the version.
`

type restoreConfig struct {
	Chain           string   `name:"chain" required:"true" help:"Chain to restore, by the name its publisher uses, such as jungle4"`
	Source          string   `name:"source" default:"https://downloads.roborovski.io" help:"Web address or folder of the publisher"`
	IndexStorage    string   `name:"index-storage" default:"./coreindex.db" help:"Core storage directory to create or bring up to date"`
	ABISource       string   `name:"abi-source" help:"ABI cache directory (default: abis in the core storage directory)"`
	SnapshotDir     string   `name:"snapshot-dir" default:"./snapshots" help:"Directory for the nodeos snapshot"`
	Snapshot        string   `name:"snapshot" help:"Your own nodeos snapshot file, in place of the one the publisher names"`
	ReplaceSlice    []string `name:"replace-slice" help:"Download these slices again and change nothing else, by the numbers coreverify --full reports (comma-separated)"`
	BufferDir       string   `name:"buffer-dir" help:"The roborovski-writer-buffer-dir of nodeos (default: buffer in the core storage directory); none when nodeos will not continue from its own state"`
	Downloads       int      `name:"downloads" default:"64" min:"1" max:"256" help:"Downloads at the same time"`
	IgnoreFreeSpace bool     `name:"ignore-free-space" help:"Restore although the disk has less free space than the files need, for a compressed file system"`
}

type publishConfig struct {
	Chain         string   `name:"chain" required:"true" help:"Name of the chain at the source, such as jungle4"`
	IndexStorage  string   `name:"index-storage" default:"./coreindex.db" help:"Core storage directory to publish"`
	ABISource     string   `name:"abi-source" help:"ABI cache directory (default: abis in the core storage directory)"`
	CatalogTarget string   `name:"catalog-target" required:"true" help:"Where the catalog goes: a folder, or a file with S3 settings"`
	FilesTarget   string   `name:"files-target" help:"Where archives, slices and the ABI cache go (default: the catalog target)"`
	FilesURL      string   `name:"files-url" help:"Web address that serves the files target, when that is a folder"`
	SnapshotURL   string   `name:"snapshot-url" help:"Address that redirects to the newest nodeos snapshot, checked once a day"`
	Uploads       int      `name:"uploads" default:"8" min:"1" max:"64" help:"Uploads at the same time"`
	UploadLimit   int      `name:"upload-limit" default:"0" min:"0" help:"Highest upload speed in MB/s for all uploads together (0 = no limit)"`
	UploadAgain   []string `name:"upload-again" help:"Upload these files again under new names, by the file names a restore reported (comma-separated)"`
}

func main() {
	config.CheckVersion(Version)
	logger.RegisterCategories("info", "error")
	args := os.Args[1:]
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Print(usage)
		return
	}
	command := strings.Join(args[:min(len(args), 2)], " ")
	run := map[string]func(context.Context, []string) error{"core restore": restore, "core publish": publish}[command]
	if run == nil {
		fmt.Fprintf(os.Stderr, "roboutil has no command %q\n\n%s", command, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, args[2:])
	interrupted := ctx.Err() != nil
	stop()
	var bad usageError
	switch {
	case errors.As(err, &bad):
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	case err != nil && interrupted:
		fmt.Fprintf(os.Stderr, "Stopped: %v\n", err)
		os.Exit(1)
	case err != nil:
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

type usageError struct{ error }

func load(cfg any, args []string) error {
	for i := 0; i < len(args); i++ {
		if !strings.HasPrefix(args[i], "-") {
			return usageError{fmt.Errorf("unexpected argument %q", args[i])}
		}
		if name := strings.TrimLeft(args[i], "-"); !strings.Contains(name, "=") && name != "ignore-free-space" {
			i++
		}
	}
	if err := config.LoadWithOptions(cfg, args, &config.LoadOptions{ConfigFlag: "config", StrictINI: true, SkipAutoConfig: true}); err != nil {
		return usageError{err}
	}
	return nil
}

func logf(format string, args ...any) { logger.Printf("info", format, args...) }

func restore(ctx context.Context, args []string) error {
	var cfg restoreConfig
	if err := load(&cfg, args); err != nil {
		return err
	}
	o := coresource.RestoreOptions{
		Chain: cfg.Chain, Source: cfg.Source, CoreRoot: cfg.IndexStorage, ABIRoot: cfg.ABISource, SnapshotDir: cfg.SnapshotDir, Snapshot: cfg.Snapshot, BufferDir: cfg.BufferDir,
		Downloads: cfg.Downloads, IgnoreFreeSpace: cfg.IgnoreFreeSpace, Agent: "roboutil/" + Version, Log: logf,
	}
	for _, text := range cfg.ReplaceSlice {
		n, err := strconv.ParseUint(strings.TrimSpace(text), 10, 32)
		if err != nil {
			return usageError{fmt.Errorf("--replace-slice takes slice numbers, not %q", text)}
		}
		o.ReplaceSlices = append(o.ReplaceSlices, uint32(n))
	}
	res, err := coresource.Restore(ctx, o)
	if err != nil {
		return err
	}
	fmt.Print(restoreSummary(cfg, res))
	return nil
}

func restoreSummary(cfg restoreConfig, res *coresource.RestoreResult) string {
	var b strings.Builder
	core, err := filepath.Abs(cfg.IndexStorage)
	if err != nil {
		core = cfg.IndexStorage
	}
	if len(cfg.ReplaceSlice) > 0 {
		fmt.Fprintf(&b, "\nReplaced %d slices in %s. If actionindex or txindex read the damaged slices, rebuild that index.\n", res.Downloaded, core)
	} else {
		fmt.Fprintf(&b, "\n%s holds blocks through %d.\n", core, res.Head)
		if res.SnapshotPath != "" {
			fmt.Fprintf(&b, "The nodeos snapshot at block %d is %s.\n", res.Snapshot.Block, res.SnapshotPath)
		}
	}
	if res.KeptThrough > 0 {
		fmt.Fprintf(&b, "This run did not check the slices that were already here. This checks them:\n\n  coreverify --full --data-path %s\n", core)
	}
	b.WriteString("\nStart the services in this order: ")
	if res.SnapshotPath != "" {
		fmt.Fprintf(&b, "nodeos with --snapshot %s, ", res.SnapshotPath)
	} else {
		b.WriteString("nodeos, ")
	}
	b.WriteString("coreindex, actionindex, txindex.\n")
	if len(cfg.ReplaceSlice) > 0 {
		if !res.KeptBuffer {
			fmt.Fprintf(&b, "If nodeos writes this store, start it this once with --replay-blockchain and --snapshot, on a snapshot at or below block %d. This run did not keep its buffer.\n", res.Head)
		}
	} else if res.KeptThrough > 0 && res.SnapshotPath != "" {
		b.WriteString("Leave --snapshot out if nodeos already has chain state; it then continues from its own last block.\n")
	}
	return b.String()
}

func publish(ctx context.Context, args []string) error {
	var cfg publishConfig
	if err := load(&cfg, args); err != nil {
		return err
	}
	return coresource.Publish(ctx, coresource.PublishOptions{
		Chain: cfg.Chain, CoreRoot: cfg.IndexStorage, ABIRoot: cfg.ABISource, CatalogTarget: cfg.CatalogTarget, FilesTarget: cfg.FilesTarget, FilesURL: cfg.FilesURL,
		SnapshotURL: cfg.SnapshotURL, UploadAgain: cfg.UploadAgain, Uploads: cfg.Uploads, UploadLimit: int64(cfg.UploadLimit) * 1_000_000, Agent: "roboutil/" + Version, Log: logf,
	})
}
