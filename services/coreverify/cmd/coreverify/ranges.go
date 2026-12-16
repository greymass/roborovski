package main

import (
	"errors"
	"fmt"
	"math"
	"time"
)

func atLeast[T int | time.Duration](name string, value, min T) error {
	if value < min {
		return fmt.Errorf("invalid value for %s: %v (must be at least %v)", name, value, min)
	}
	return nil
}

func validateOptions(workers, batchSize, maxBlocks int) error {
	if maxBlocks > 0 {
		if err := checkBlock("max-blocks", uint64(maxBlocks)); err != nil {
			return err
		}
	}
	return errors.Join(
		atLeast("workers", workers, 1),
		atLeast("batch-size", batchSize, 1),
		atLeast("max-blocks", maxBlocks, 0),
	)
}

func checkBlock(name string, n uint64) error {
	if n > math.MaxUint32 {
		return fmt.Errorf("invalid value for %s: %d (must be at most %d)", name, n, uint64(math.MaxUint32))
	}
	return nil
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
