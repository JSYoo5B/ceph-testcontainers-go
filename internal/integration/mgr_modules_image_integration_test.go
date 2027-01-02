package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMGRImageOfficialSlot(t *testing.T) {
	testgate.Docker(t)
	testMGRImageOfficialSlot(t)
}

func TestMGRImageWithoutEssentialManager(t *testing.T) {
	testgate.Docker(t)
	testMGRImageWithoutEssentialManager(t)
}

func TestMGRImageConsumerModule(t *testing.T) {
	testgate.Docker(t)
	testMGRImageConsumerModule(t)
}

func TestMGRImageOtherReleaseNeverStarts(t *testing.T) {
	testgate.Docker(t)
	testMGRImageOtherReleaseNeverStarts(t)
}
