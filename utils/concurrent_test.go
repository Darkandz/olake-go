package utils

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// concurrencyProbe records how many executions run at once and which ones ran.
type concurrencyProbe struct {
	mu           sync.Mutex
	active, peak int
	ran          []int
}

func (p *concurrencyProbe) run(one int, hold time.Duration) {
	p.mu.Lock()
	p.active++
	p.peak = max(p.peak, p.active)
	p.mu.Unlock()

	time.Sleep(hold)

	p.mu.Lock()
	p.active--
	p.ran = append(p.ran, one)
	p.mu.Unlock()
}

func sequence(n int) []int {
	out := make([]int, n)
	for i := range n {
		out[i] = i
	}
	return out
}

func TestConcurrentAllRespectsLimit(t *testing.T) {
	testCases := []struct {
		name         string
		elements     int
		concurrency  int
		expectedPeak int
	}{
		{name: "concurrency below 1 runs one at a time", elements: 4, concurrency: 0, expectedPeak: 1},
		{name: "concurrency 1 runs one at a time", elements: 4, concurrency: 1, expectedPeak: 1},
		{name: "concurrency caps the executions in flight", elements: 6, concurrency: 2, expectedPeak: 2},
		{name: "concurrency above the element count", elements: 3, concurrency: 8, expectedPeak: 3},
		{name: "no elements", elements: 0, concurrency: 2, expectedPeak: 0},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			probe := &concurrencyProbe{}
			err := ConcurrentAll(sequence(tc.elements), tc.concurrency, func(one int, _ int) error {
				probe.run(one, 30*time.Millisecond)
				return nil
			})

			require.NoError(t, err)
			assert.ElementsMatch(t, sequence(tc.elements), probe.ran)
			assert.Equal(t, tc.expectedPeak, probe.peak)
		})
	}
}

// With the limit at the element count every execution must be in flight together: each one waits
// until all of them have started, so the test fails unless they overlap.
func TestConcurrentAllOverlaps(t *testing.T) {
	const n = 4
	var started sync.WaitGroup
	started.Add(n)
	allStarted := make(chan struct{})
	go func() {
		started.Wait()
		close(allStarted)
	}()

	err := ConcurrentAll(sequence(n), n, func(int, int) error {
		started.Done()
		select {
		case <-allStarted:
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("executions did not overlap")
		}
	})
	require.NoError(t, err)
}

// A failure neither cancels nor skips anything: every element runs, including those scheduled after
// the failure, and every error comes back joined, in array order.
func TestConcurrentAllRunsAllAndJoinsErrors(t *testing.T) {
	errFirst := errors.New("element 1 failed")
	errSecond := errors.New("element 3 failed")
	failures := map[int]error{1: errFirst, 3: errSecond}

	for _, concurrency := range []int{1, 2, 5} {
		t.Run(fmt.Sprintf("concurrency %d", concurrency), func(t *testing.T) {
			probe := &concurrencyProbe{}
			executionNumbers := make([]int, 5)
			err := ConcurrentAll(sequence(5), concurrency, func(one int, executionNumber int) error {
				executionNumbers[one] = executionNumber
				probe.run(one, 5*time.Millisecond)
				return failures[one]
			})

			assert.ElementsMatch(t, sequence(5), probe.ran, "every element runs despite the failures")
			assert.Equal(t, sequence(5), executionNumbers, "each execution gets its element's index")
			require.Error(t, err)
			assert.ErrorIs(t, err, errFirst)
			assert.ErrorIs(t, err, errSecond)
			assert.Equal(t, errors.Join(errFirst, errSecond).Error(), err.Error(), "errors are joined in array order")
		})
	}
}
