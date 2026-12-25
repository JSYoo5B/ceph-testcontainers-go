package kernelclient

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// ClusterFSID reads the canonical cluster identity before creating the helper.
func ClusterFSID(ctx context.Context, operation string, command func(context.Context, ...string) ([]byte, error)) (string, error) {
	data, err := command(ctx, "fsid", "--format", "json")
	if err != nil {
		return "", fmt.Errorf("%s: read the cluster FSID: %w", operation, err)
	}
	var out struct {
		FSID string `json:"fsid"`
	}
	if err := strictjson.Decode(data, &out, strictjson.Options{RejectNull: true}); err != nil || !naming.ValidUUID(out.FSID, naming.CanonicalUUID) {
		return "", fmt.Errorf("%s: invalid cluster FSID output", operation)
	}
	return out.FSID, nil
}

// Admit requires every gate in the fixture's helper to be observed before
// mapping or mounting. Preflight reports individual gates separately.
func (client Client) Admit(ctx context.Context, operation string, helper testcontainers.Container) error {
	var label, action string
	switch client {
	case RBD:
		label, action = "kernel RBD probe", "mapped"
	case CephFS:
		label, action = "kernel CephFS probe", "mounted"
	default:
		return fmt.Errorf("%s: unknown kernel client %q", operation, client)
	}
	result, err := supervised.Command(ctx, helper, label, 30*time.Second, 64<<10, 8<<10, ProbeCommand(client)...)
	if err != nil {
		return kernelowner.Classify(ctx, operation, err)
	}
	raw, err := result.HelperLine("the kernel client probe", servicehook.NativeFailure)
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	parsed, err := Parse(client, raw)
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	for _, gate := range parsed.Gates {
		if gate.State != Observed {
			kind := ceph.ErrNativeFailure
			if gate.State == Unavailable {
				kind = ceph.ErrEnvironmentUnavailable
			}
			failure := &kernelclient.GateError{Key: client.Public(gate.Key), State: kernelclient.GateState(gate.State), Cause: string(gate.Cause)}
			return &ceph.OperationError{Kind: kind, Op: operation, Capability: string(failure.Key), Err: fmt.Errorf("%w; nothing was %s and no module was requested", failure, action)}
		}
	}
	return nil
}
