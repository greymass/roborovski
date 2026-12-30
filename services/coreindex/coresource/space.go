package coresource

import (
	"os"
	"path/filepath"
	"syscall"
)

// freeSpace is what the file system that holds path, or its nearest existing parent, has left.
func freeSpace(path string) (uint64, error) {
	path = existing(path)
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}

func existing(path string) string {
	for {
		if _, err := os.Stat(path); err == nil || filepath.Dir(path) == path {
			return path
		}
		path = filepath.Dir(path)
	}
}

func sameFileSystem(a, b string) bool {
	var sa, sb syscall.Stat_t
	if syscall.Stat(existing(a), &sa) != nil || syscall.Stat(existing(b), &sb) != nil {
		return true
	}
	return sa.Dev == sb.Dev
}
