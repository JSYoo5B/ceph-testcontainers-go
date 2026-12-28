package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestPreflightBlockIOMatchesOperation(t *testing.T) {
	testgate.Manual(t)
	testPreflightBlockIOMatchesOperation(t)
}
