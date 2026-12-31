package multisite

import (
	"encoding/json"
	"strconv"
	"testing"
)

// SyncObservationFixture gives external tests the existing CLI fixture so
// both observations get their private epoch through the normal read path.
func SyncObservationFixture(t *testing.T, epoch uint64, bucketOutput string) (*Fixture, *SyncGroup) {
	t.Helper()
	f, cli, group := newRGWSyncBucketStatusFixture(t)
	cli.current["epoch"] = json.Number(strconv.FormatUint(epoch, 10))
	cli.metadataOutput, cli.humanOutput = rgwReadyMetadata, rgwReadyText
	if bucketOutput != "" {
		cli.bucketStatusOutput = bucketOutput
	}
	return f, group
}
