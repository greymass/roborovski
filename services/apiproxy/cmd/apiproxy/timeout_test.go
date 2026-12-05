package main

import (
	"testing"
	"time"
)

func TestWriteTimeoutOutlastsTheLongestRoute(t *testing.T) {
	cfg := &Config{GlobalTimeout: 30, Routes: []RouteConfig{{Timeout: 30}, {Timeout: 90}, {Timeout: 10}}}
	if got := cfg.WriteTimeout(); got != 95*time.Second {
		t.Fatalf("WriteTimeout = %v, want 95s", got)
	}
}
