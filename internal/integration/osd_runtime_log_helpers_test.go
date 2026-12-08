//go:build all || integration

package integration_test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func readOSDLog(ctx context.Context, osd *ceph.OSDContainer) (string, error) {
	reader, err := osd.Logs(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(io.LimitReader(reader, 256<<20))
	return string(data), err
}

func osdLogLength(t *testing.T, ctx context.Context, osd *ceph.OSDContainer) int {
	t.Helper()
	log, err := readOSDLog(ctx, osd)
	if err != nil {
		t.Fatal(err)
	}
	return len(log)
}

// observeOSDLog waits for Docker to expose the daemon's log after the command
// has returned. Only bytes after the pre-operation mark can prove this effect;
// an older matching line is not evidence for the current operation. It only
// repeats the log read, never the injected operation.
func observeOSDLog(ctx context.Context, osd *ceph.OSDContainer, mark int, needle string) (harness.Observation[int], error) {
	return harness.Observe(ctx, 30*time.Second, 15*time.Second, 100*time.Millisecond, func(probeCtx context.Context) (int, bool, error) {
		log, err := readOSDLog(probeCtx, osd)
		if err != nil {
			return 0, false, err
		}
		if len(log) < mark {
			return 0, false, fmt.Errorf("the OSD log shrank from %d to %d bytes", mark, len(log))
		}
		return len(log) - mark, strings.Contains(log[mark:], needle), nil
	})
}

func waitOSDLog(t *testing.T, ctx context.Context, osd *ceph.OSDContainer, mark int, needle string) {
	t.Helper()
	seen, err := observeOSDLog(ctx, osd, mark, needle)
	if err != nil {
		t.Fatalf("OSD log did not show %q after %d reads in %s (%d new bytes): %v", needle, seen.Attempts, seen.Elapsed.Round(time.Millisecond), seen.Value, err)
	}
}
