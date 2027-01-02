package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Four native ceph commands are refused for four reasons, a wrong key, an
// unknown entity, no common authentication method and a command beyond the
// entity's caps, and the MON log lines that each attempt produced classify
// each refusal by its own cause; a command that succeeds establishes none.
func TestAuthFailureCauses(t *testing.T) {
	testgate.Docker(t)
	testAuthFailureCauses(t)
}
