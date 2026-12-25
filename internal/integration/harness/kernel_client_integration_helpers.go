//go:build all || integration

package harness

import (
	"context"
	"fmt"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

// Helpers shared by the kernel RBD fixture and filesystem tests and the
// kernel client tests, which run in separate CI batches.

// KernelClientWatcher reads the watchers of image in pool and returns the
// one whose global ID is the kernel client ID clientID (client<global ID>,
// as a kernel RBD mapping reports it), or nil, together with every watcher
// the read returned. A failed read fails the test.
func KernelClientWatcher(t *testing.T, ctx context.Context, cluster *ceph.Container, pool, image, clientID string) (*rbd.ImageWatcher, []rbd.ImageWatcher) {
	t.Helper()
	status, err := rbd.ImageClients(ctx, cluster, pool, "", image)
	if err != nil {
		t.Fatalf("read the watchers of %s/%s: %v", pool, image, err)
	}
	for i, w := range status.Watchers {
		if fmt.Sprintf("client%d", w.ClientID) == clientID {
			return &status.Watchers[i], status.Watchers
		}
	}
	return nil, status.Watchers
}

// FillPool sets the object quota of pool to one object and waits until the
// cluster reports the pool full: writes to it then wait, while reads go on.
// The returned function lifts the quota and waits until the pool is no
// longer full.
func FillPool(t *testing.T, ctx context.Context, admin testcontainers.Container, pool string) func() {
	t.Helper()
	setQuota := func(limit string) {
		t.Helper()
		ExecOutput(t, ctx, admin, "sh", "-c", poolQuotaScript, "quota", pool, limit)
	}
	setQuota("1")
	return func() {
		t.Helper()
		setQuota("0")
	}
}

// Read the command status before selecting the pool. Missing evidence is
// an error in either direction, especially when waiting for full to clear.
const poolQuotaScript = `set -e
ceph osd pool set-quota "$1" max_objects "$2"
for i in $(seq 120); do
    detail=$(ceph osd pool ls detail)
    row=$(printf '%s\n' "$detail" | grep -F "'$1'")
    case " $row " in
        *" full "*|*" full,"*|*",full "*|*",full,"*) full=1 ;;
        *) full=0 ;;
    esac
    if [ "$full" = "$2" ]; then exit 0; fi
    sleep 1
done
exit 1`
