package main

import (
	"errors"
	"fmt"
	"time"
)

func atLeast[T int | time.Duration](name string, value, min T) error {
	if value < min {
		return fmt.Errorf("invalid value for %s: %v (must be at least %v)", name, value, min)
	}
	return nil
}

func validateOptions(workers, batchSize, maxBlocks int) error {
	return errors.Join(
		atLeast("workers", workers, 1),
		atLeast("batch-size", batchSize, 1),
		atLeast("max-blocks", maxBlocks, 0),
	)
}

func validateProbeOptions(duration, poll, late, missing, behind, grace time.Duration, minObservations int) error {
	return errors.Join(
		atLeast("duration", duration, 0),
		atLeast("poll-interval", poll, time.Millisecond),
		atLeast("late-after", late, time.Millisecond),
		atLeast("missing-after", missing, time.Millisecond),
		atLeast("behind-after", behind, time.Millisecond),
		atLeast("restart-grace", grace, 0),
		atLeast("min-observations", minObservations, 1),
	)
}
