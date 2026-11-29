package coremanifest

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMkdirAllDurable(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a", "b", "c")
	if err := MkdirAllDurable(dir); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		t.Fatalf("%s was not created: %v", dir, err)
	}
	if err := MkdirAllDurable(dir + string(filepath.Separator)); err != nil {
		t.Fatalf("existing directory: %v", err)
	}
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := MkdirAllDurable(filepath.Join(file, "sub")); err == nil {
		t.Fatal("created a directory under a regular file")
	}
}
