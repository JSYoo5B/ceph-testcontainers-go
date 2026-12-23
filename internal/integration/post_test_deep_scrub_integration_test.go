//go:build all || (integration && (!ci || (ci_recovery && (!ci_batch || ci_batch_scrub_inconsistency))))

//ci: timeout=20m job-timeout=30 image-roles=essential,client

package integration_test

import "testing"

func TestPostTestDeepScrub(t *testing.T) {
	testPostTestDeepScrub(t)
}
