package mirror

import (
	"errors"
	"testing"

	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

func TestMirrorObservationGuard(t *testing.T) {
	query := cephFSObserveQuery("query", errors.New("transport"))
	mixed := errors.Join(query, cephFSObserveGuard("identity"))
	for _, check := range []func(error) bool{IsObservationGuard, rbdmirror.IsObservationGuard} {
		if check(nil) || check(query) || !check(mixed) {
			t.Fatal("inconsistent mirror observation classification")
		}
	}
}
