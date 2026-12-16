//go:build all || (integration && features)

package harness

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

func FencingExec(t *testing.T, ctx context.Context, client testcontainers.Container, command []string) []byte {
	t.Helper()
	return mustExec(t, ctx, client, 4*time.Minute, command...)
}
