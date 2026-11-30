//go:build scenario

package scenario

import (
	"testing"
	"time"
)

// poll calls probe every interval until it reports done, and returns what it found then. Once
// within has passed, it fails the test with the message that failure makes of the last value found.
func poll[T any](t *testing.T, within, interval time.Duration, probe func() (T, bool), failure func(last T) string) T {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		found, done := probe()
		if done {
			return found
		}
		if time.Now().After(deadline) {
			t.Fatal(failure(found))
		}
		time.Sleep(interval)
	}
}
