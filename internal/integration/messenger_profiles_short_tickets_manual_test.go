package integration_test

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// MON tickets of 1.5 seconds and service tickets of 12 seconds, with a
// one-second MON tick. With MON tickets this short, Ceph can abort a MGR that
// renews late while it loads its modules, so the profile runs only on
// request. It checks the bootstrap, the lifetimes the daemons and a client
// run with, and a MON and a MGR command; Ceph does not keep MGR commands
// working for long with these lifetimes (see the Messenger client fixtures
// guide). Run it by name after a change of the ticket lifetimes in
// ceph.AuthConfig, and read a failure of the MGR in its log before blaming the
// change.
func TestMessengerClientProfileShortTickets(t *testing.T) {
	testgate.Manual(t)
	harness.ParallelWhenEnabled(t)
	testMessengerClientTicketProfile(t, 1500*time.Millisecond, 12*time.Second, "[global]\nmon_tick_interval = 1\n",
		map[string]float64{"mon_tick_interval": 1})
}
