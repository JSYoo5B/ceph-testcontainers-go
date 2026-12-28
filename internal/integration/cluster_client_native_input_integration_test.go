package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A worker under RunNativeCommand gets binary records on its standard input
// in separate phases, and then the end of input.
func TestNativeCommandInput(t *testing.T) {
	testgate.Docker(t)
	testNativeCommandInput(t)
}

// Canceling a call once the supervisor took input for a command that does not
// read stops the command, and every later write fails as closed input.
func TestNativeCommandInputCancellation(t *testing.T) {
	testgate.Docker(t)
	testNativeCommandInputCancellation(t)
}
