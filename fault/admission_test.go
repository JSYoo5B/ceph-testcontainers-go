package fault

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

// closingTarget is a caller-owned target whose network inspection overlaps
// a Terminate: the cluster closes between the admission and the reservation.
type closingTarget struct {
	contextLockClient
	c *ceph.Container
}

func (target closingTarget) Networks(context.Context) ([]string, error) {
	view := testhelper.TestState(target.c)
	view.Mutex.Lock()
	testhelper.TestSetClosed(target.c, true)
	view.Mutex.Unlock()
	facts, err := ceph.FactsOf(target.c)
	return []string{facts.NetworkName}, err
}

func TestNetworkProfileReservationRefusesClusterClosedDuringAdmission(t *testing.T) {
	c := testhelper.TestCluster(nil, testhelper.TestConfig{NetworkName: "public"})
	_, terminated := faulthook.Terminated()
	name, err := admitNetworkProfileTarget(t.Context(), c, closingTarget{c: c}, ceph.PublicNetworkPlane)
	var token faulthook.Token
	if err == nil {
		token, err = reserveNetworkProfile(t.Context(), c, name, "osd-0")
	}
	if !errors.Is(err, terminated) || token != (faulthook.Token{}) || len(testhelper.TestFaults(c, faulthook.NetworkProfile)) != 0 {
		t.Fatalf("a profile was reserved on a cluster closed meanwhile: %v", err)
	}
}

func TestClosedClusterRefusesNetworkProfileReservation(t *testing.T) {
	c := testhelper.TestCluster(nil, testhelper.TestConfig{Closed: true})
	_, terminated := faulthook.Terminated()
	if _, err := admitNetworkProfileTarget(t.Context(), c, contextLockClient{}, ceph.PublicNetworkPlane); !errors.Is(err, terminated) {
		t.Fatalf("closed cluster admitted a profile: %v", err)
	}
}
