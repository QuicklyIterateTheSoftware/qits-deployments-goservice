package domain

import (
	"testing"
	"time"
)

func TestRedeployBackoffDoublesUpToItsMaximum(t *testing.T) {
	for earlier, want := range map[int]time.Duration{0: 15 * time.Minute, 1: 30 * time.Minute, 5: 8 * time.Hour, 500: 8 * time.Hour} {
		if got := RedeployBackoff(RefusedRedeployRetry, earlier); got != want {
			t.Errorf("after %d: %s, want %s", earlier, got, want)
		}
	}
}
