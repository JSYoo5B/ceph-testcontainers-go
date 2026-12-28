package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestECFourTwoAdmissionBoundaries(t *testing.T) {
	testgate.Docker(t)
	for _, policy := range []struct {
		name    string
		minSize int
	}{{"default", 0}, {"permissive", 4}} {
		t.Run(policy.name, func(t *testing.T) { testECFourTwoAdmission(t, policy.minSize) })
	}
}
