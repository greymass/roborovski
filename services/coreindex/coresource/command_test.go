package coresource

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The two programs as an operator runs them: roboutil restores, and coreverify reads every block of the result.
func TestRestoredStorePassesCoreverify(t *testing.T) {
	t.Parallel()
	bin := t.TempDir()
	out, err := exec.Command("go", "build", "-o", bin, "../../roboutil/cmd/roboutil", "../../coreverify/cmd/coreverify").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	run := func(want int, name string, args ...string) string {
		t.Helper()
		cmd := exec.Command(filepath.Join(bin, name), args...)
		out, err := cmd.CombinedOutput()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != want {
			t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	root, store := published(t)
	mirror := t.TempDir()
	run(0, "roboutil", "core", "publish", "--chain", "jungle4", "--index-storage", store, "--catalog-target", mirror)
	for name, source := range map[string]string{"with an archive": root, "slices only": mirror} {
		core := filepath.Join(t.TempDir(), "coreindex.db")
		text := run(0, "roboutil", "core", "restore", "--chain", "jungle4", "--source", source, "--index-storage", core, "--snapshot-dir", t.TempDir())
		if !strings.Contains(text, "holds blocks through 50000") || !strings.Contains(text, "nodeos, coreindex, actionindex, txindex") {
			t.Fatalf("%s: %s", name, text)
		}
		run(0, "coreverify", "--full", "--data-path", core)
	}

	core := makeStore(t, storeSpec{head: 25500, writer: 2})
	run(0, "roboutil", "core", "restore", "--chain", "jungle4", "--source", root, "--index-storage", core)
	run(0, "coreverify", "--full", "--data-path", core)

	damage(t, core, 1)
	run(2, "coreverify", "--full", "--data-path", core)
	replace := []string{"core", "restore", "--chain", "jungle4", "--source", root, "--index-storage", core, "--replace-slice", "1"}
	if text := run(1, "roboutil", replace...); !strings.Contains(text, "--buffer-dir none") {
		t.Fatalf("a store without a buffer: %s", text)
	}
	run(0, "roboutil", append(replace, "--buffer-dir", "none")...)
	run(0, "coreverify", "--full", "--data-path", core)

	if _, err := os.Stat("snapshots"); err == nil {
		t.Fatal("a source without a snapshot still made a snapshots folder")
	}
	run(2, "roboutil", "core", "restore")
	run(1, "roboutil", "core", "restore", "--chain", "vaulta", "--source", root, "--index-storage", filepath.Join(t.TempDir(), "core"))
}
