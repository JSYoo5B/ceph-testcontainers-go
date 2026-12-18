//go:build all || integration

package harness

import (
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

// KernelGateUnavailable reports a conclusive refusal for the specified prerequisite.
func KernelGateUnavailable(err error, key kernelclient.GateKey) bool {
	gate, ok := errors.AsType[*kernelclient.GateError](err)
	return ok && gate.Key == key && gate.State == kernelclient.GateUnavailable && errors.Is(err, ceph.ErrEnvironmentUnavailable)
}
