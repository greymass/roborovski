package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
	"golang.org/x/sync/singleflight"
)

type Outcome int

const (
	OutcomeSuccess Outcome = iota
	OutcomeIgnored
	OutcomeFailure
	OutcomeSuspect
)

const (
	probeTimeout       = 2 * time.Second
	recoverySuccesses  = 2
	defaultProbeGap    = time.Second
	healthPath         = "/health"
	circuitLogCategory = "circuit"
)

type CircuitSettings struct {
	Threshold    int
	OpenDuration time.Duration
}

type Circuit struct {
	name         string
	threshold    int
	openDuration time.Duration
	probeGap     time.Duration
	probe        func(ctx context.Context) error

	mu         sync.Mutex
	failures   int
	pending    int
	confirming bool
	open       bool
	openUntil  time.Time

	probes singleflight.Group
}

func NewCircuit(name string, settings CircuitSettings, probe func(ctx context.Context) error) *Circuit {
	metrics.CircuitBreakerOpen.WithLabelValues(name).Set(0)
	return &Circuit{
		name:         name,
		threshold:    settings.Threshold,
		openDuration: settings.OpenDuration,
		probeGap:     defaultProbeGap,
		probe:        probe,
	}
}

func (c *Circuit) Allow() (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.open {
		return 0, true
	}
	return time.Until(c.openUntil), false
}

func (c *Circuit) IsOpen() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.open
}

func (c *Circuit) Record(o Outcome) {
	switch o {
	case OutcomeSuccess:
		c.mu.Lock()
		if !c.open {
			c.failures = 0
			c.pending = 0
		}
		c.mu.Unlock()
	case OutcomeFailure:
		c.mu.Lock()
		c.recordFailuresLocked(1)
		c.mu.Unlock()
	case OutcomeSuspect:
		c.Confirm()
	}
}

func (c *Circuit) Confirm() {
	c.confirm(false)
}

func (c *Circuit) confirm(async bool) {
	c.mu.Lock()
	if c.open {
		c.mu.Unlock()
		return
	}
	c.pending++
	if c.confirming {
		c.mu.Unlock()
		return
	}
	c.confirming = true
	c.mu.Unlock()
	if async {
		go c.finishConfirmation()
	} else {
		c.finishConfirmation()
	}
}

func (c *Circuit) finishConfirmation() {
	err := c.runProbe()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.confirming = false
	if err != nil && c.pending > 0 {
		c.recordFailuresLocked(c.pending)
	}
	c.pending = 0
}

func (c *Circuit) recordFailuresLocked(count int) {
	if c.open {
		return
	}
	c.failures += count
	if c.failures < c.threshold {
		return
	}
	c.open = true
	c.pending = 0
	c.failures = 0
	c.openUntil = time.Now().Add(c.openDuration)
	metrics.CircuitBreakerOpen.WithLabelValues(c.name).Set(1)
	logger.Printf(circuitLogCategory, "Circuit for %s opened for %s", c.name, c.openDuration)
	go c.recover()
}

func (c *Circuit) recover() {
	for {
		c.mu.Lock()
		wait := time.Until(c.openUntil)
		c.mu.Unlock()
		if wait > 0 {
			time.Sleep(wait)
		}

		successes := 0
		for successes < recoverySuccesses {
			if err := c.runProbe(); err != nil {
				logger.Printf(circuitLogCategory, "Circuit for %s stays open: probe failed: %v", c.name, err)
				c.mu.Lock()
				c.openUntil = time.Now().Add(c.openDuration)
				c.mu.Unlock()
				break
			}
			successes++
			if successes < recoverySuccesses {
				time.Sleep(c.probeGap)
			}
		}

		if successes == recoverySuccesses {
			c.mu.Lock()
			c.open = false
			c.failures = 0
			metrics.CircuitBreakerOpen.WithLabelValues(c.name).Set(0)
			c.mu.Unlock()
			logger.Printf(circuitLogCategory, "Circuit for %s closed", c.name)
			return
		}
	}
}

func (c *Circuit) runProbe() error {
	_, err, _ := c.probes.Do("probe", func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
		defer cancel()
		err := c.probe(ctx)
		result := "ok"
		if err != nil {
			result = "fail"
		}
		metrics.BackendProbesTotal.WithLabelValues(c.name, result).Inc()
		return nil, err
	})
	return err
}

func healthProbe(client *http.Client, baseURL string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+healthPath, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return err
		}
		if resp.StatusCode >= http.StatusInternalServerError {
			return fmt.Errorf("health returned %d", resp.StatusCode)
		}
		return nil
	}
}

func classifyError(ctx context.Context, err error) Outcome {
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return OutcomeIgnored
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return OutcomeSuspect
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return OutcomeSuspect
	}
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ENOENT) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return OutcomeFailure
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return OutcomeFailure
	}
	return OutcomeSuspect
}

func classifyStatus(status int) Outcome {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return OutcomeSuspect
	}
	return OutcomeSuccess
}
