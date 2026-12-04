package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProfileStartup(t *testing.T) {
	if path := os.Getenv("APIPROXY_PROFILE_TEST_CONFIG"); path != "" {
		os.Args = []string{"apiproxy", "--config", path}
		main()
		return
	}
	for _, interval := range []int{1, 2} {
		t.Run(fmt.Sprint(interval), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.ini")
			data := fmt.Sprintf("http-listen=none\nhttp-socket=none\nprofile=true\nprofile-interval=%d\nlog-filter=startup,profiler\n[route]\npath=/test\nbackend=http://localhost:1\n", interval)
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProfileStartup$")
			cmd.Env = append(os.Environ(), "APIPROXY_PROFILE_TEST_CONFIG="+path)
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = cmd.Stdout
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			var output strings.Builder
			scanner := bufio.NewScanner(out)
			stopped := false
			for scanner.Scan() {
				line := scanner.Text()
				output.WriteString(line + "\n")
				if strings.Contains(line, "File: apiproxy") && !stopped {
					stopped = true
					if err := cmd.Process.Signal(os.Interrupt); err != nil {
						t.Error(err)
					}
				}
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("startup: %v\n%s", err, output.String())
			}
			for _, want := range []string{fmt.Sprintf("every %ds", interval), "File: apiproxy", "Stopped periodic CPU profiling", "Server stopped"} {
				if !strings.Contains(output.String(), want) {
					t.Errorf("missing %q in output:\n%s", want, output.String())
				}
			}
		})
	}
}
