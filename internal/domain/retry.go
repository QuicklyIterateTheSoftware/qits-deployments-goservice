package domain

import "time"

const (
	// RefusedRedeployRetry is the wait before a rollout asks again after a redeploy that came to
	// nothing. It is longer than a redeploy waits for the git host.
	RefusedRedeployRetry = 15 * time.Minute
	redeployRetryMax     = 8 * time.Hour
)

// RedeployBackoff is base doubled for each earlier try, up to eight hours.
func RedeployBackoff(base time.Duration, earlier int) time.Duration {
	return min(base<<min(earlier, 10), redeployRetryMax)
}
