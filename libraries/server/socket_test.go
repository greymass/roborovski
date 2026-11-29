package server

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func shortSocketDir(t *testing.T) string {
	dir, err := os.MkdirTemp("/tmp", "sock")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func TestListenUnixRefusesLiveSocket(t *testing.T) {
	path := filepath.Join(shortSocketDir(t), "a.sock")
	first, err := ListenUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	second, err := ListenUnix(path)
	if err == nil {
		second.Close()
		t.Fatal("second listener took a socket another listener holds")
	}
	if !errors.Is(err, ErrSocketInUse) {
		t.Fatalf("err = %v, want ErrSocketInUse", err)
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("first listener lost its socket: %v", err)
	}
	conn.Close()
}

func TestListenUnixReplacesStaleSocket(t *testing.T) {
	path := filepath.Join(shortSocketDir(t), "a.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	ln.Close()
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("stale socket missing before the test: %v", err)
	}

	again, err := ListenUnix(path)
	if err != nil {
		t.Fatalf("stale socket was not replaced: %v", err)
	}
	defer again.Close()
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}

func TestListenUnixKeepsNonSocketFile(t *testing.T) {
	path := filepath.Join(shortSocketDir(t), "a.sock")
	if err := os.WriteFile(path, []byte("keep"), 0644); err != nil {
		t.Fatal(err)
	}
	if ln, err := ListenUnix(path); err == nil {
		ln.Close()
		t.Fatal("listened over a regular file")
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != "keep" {
		t.Fatalf("regular file changed: %q %v", b, err)
	}
}

func TestListenUnixCreatesMissingSocket(t *testing.T) {
	path := filepath.Join(shortSocketDir(t), "a.sock")
	ln, err := ListenUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}
