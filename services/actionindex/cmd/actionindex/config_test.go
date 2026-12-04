package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIgnoredActions(t *testing.T) {
	for _, entry := range []string{
		"alice@eosio.token::transfer", "alice@eosio.token::*", "alice@*::transfer",
		"alice@*::*", "alice@eosio.token", "alice@", "@eosio", "alice @ eosio :: onblock",
		"eosio::onblock", "eosio", "eosio::*", "*::onblock",
	} {
		t.Run(entry, func(t *testing.T) {
			for _, source := range []string{"flag", "ini"} {
				t.Run(source, func(t *testing.T) {
					args := []string{"--history-source=/tmp/core", "--ignored-actions=" + entry}
					if source == "ini" {
						path := filepath.Join(t.TempDir(), "config.ini")
						if err := os.WriteFile(path, []byte("history-source=/tmp/core\nignored-actions="+entry+"\n"), 0600); err != nil {
							t.Fatal(err)
						}
						args = []string{"--config", path}
					}
					_, err := loadConfig(args)
					if strings.Contains(entry, "@") {
						if err == nil || !strings.Contains(err.Error(), entry) {
							t.Fatalf("expected error naming %q, got %v", entry, err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}
