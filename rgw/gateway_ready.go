package rgw

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go/wait"
)

// A shared host port could already serve another RGW. Verify that the daemon
// in this container owns the listening socket before accepting an HTTP reply.
const rgwOwnsListener = `porthex=$(printf '%04X' "$1")
for inode in $(awk -v port="$porthex" '$4 == "0A" && $2 ~ (":" port "$") {print $10}' /proc/net/tcp /proc/net/tcp6 2>/dev/null); do
    for fd in /proc/1/fd/*; do
        if [ "$(readlink "$fd" 2>/dev/null)" = "socket:[$inode]" ]; then
            exit 0
        fi
    done
done
exit 1
`

const rgwHTTPReady = `import sys, urllib.error, urllib.request
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
try:
    with opener.open(sys.argv[1], timeout=2) as response:
        status = response.status
except urllib.error.HTTPError as response:
    status = response.code
sys.exit(0 if status in (200, 403) else 1)
`

func hostReadiness(c *ceph.Container, port int, endpoint string) *wait.NopStrategy {
	return wait.ForNop(func(ctx context.Context, target wait.StrategyTarget) error {
		ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
		defer cancel()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		var lastHTTPError error
		for {
			state, err := target.State(ctx)
			if err != nil {
				return fmt.Errorf("inspect RGW startup: %w", err)
			}
			if state == nil || !state.Running {
				return errors.New("RGW stopped before owning its host listener")
			}
			code, output, err := target.Exec(ctx, []string{"/bin/sh", "-c", rgwOwnsListener, "rgw-listener", strconv.Itoa(port)})
			if err != nil {
				return fmt.Errorf("inspect RGW host listener: %w", err)
			}
			if output != nil {
				if _, err := io.Copy(io.Discard, output); err != nil {
					return fmt.Errorf("read RGW listener probe: %w", err)
				}
			}
			if code == 0 {
				_, lastHTTPError = servicehook.Command(ctx, servicehook.CLI(c), "python3", "-c", rgwHTTPReady, "http://"+endpoint+"/")
				if lastHTTPError == nil {
					return nil
				}
			}
			select {
			case <-ctx.Done():
				return errors.Join(fmt.Errorf("wait for RGW host listener: %w", ctx.Err()), lastHTTPError)
			case <-ticker.C:
			}
		}
	}).WithStartupTimeout(servicehook.StartupTimeout(c))
}
