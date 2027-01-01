package blockio

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

func TestRunClassifiesAnUnreachableEngine(t *testing.T) {
	engine := errors.New("engine is gone")
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b, err := runWithDocker(ctx, HelperImage, func(context.Context) (*testcontainers.DockerClient, error) {
			if canceled {
				cancel()
			}
			return nil, engine
		}, nil)
		if b == nil || !errors.Is(err, engine) || errors.Is(err, context.Canceled) != canceled || errors.Is(err, ceph.ErrEnvironmentUnavailable) == canceled {
			t.Fatalf("canceled %v: backend %v, %v", canceled, b, err)
		}
	}
}
