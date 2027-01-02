package override

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// terminatedError returns the error that a public read of the terminated
// cluster c reports, without a native command.
func terminatedError(t *testing.T, c *ceph.Container) error {
	t.Helper()
	observer, err := ceph.Observe(c)
	if err != nil {
		t.Fatal(err)
	}
	_, err = observer.HealthDetails(t.Context())
	if !errors.Is(err, ceph.ErrInvalidRequest) || err.Error() != "ceph cluster is terminated" {
		t.Fatalf("a public read of a terminated cluster returned %v", err)
	}
	return err
}
