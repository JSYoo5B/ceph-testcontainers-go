//go:build all || (integration && (!ci || (ci_recovery && (!ci_batch || ci_batch_osd_backoff))))

//ci: timeout=20m job-timeout=35 image-roles=essential,client

package integration_test

import "testing"

func TestPausedClientOSDMapCatchUp(t *testing.T) {
	testPausedClientOSDMapCatchUp(t)
}
