package harness

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// SeparateRoleImages is IntegrationImageSet for a test about what an image of
// one role lacks. One image of every role lacks nothing.
func SeparateRoleImages(t *testing.T) ceph.ImageSet {
	t.Helper()
	images := IntegrationImageSet(t)
	if images.All != "" || images.Essential == images.Client {
		t.Skip("not applicable: one image has the tools of every role")
	}
	return images
}
