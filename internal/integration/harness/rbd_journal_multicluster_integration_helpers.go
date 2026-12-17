//go:build all || (integration && multicluster)

package harness

import (
	"context"
	"fmt"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
)

func RBDJournalRunLink(t *testing.T, ctx context.Context, source, destination *ceph.Container, pool, sourceSite, destinationSite string) *rbdmirror.Container {
	t.Helper()
	return runRBDLink(t, ctx, source, destination, pool, sourceSite, destinationSite, rbdmirror.ModeJournal)
}

func runRBDLink(t *testing.T, ctx context.Context, source, destination *ceph.Container, pool, sourceSite, destinationSite string, mode rbdmirror.Mode) *rbdmirror.Container {
	t.Helper()
	image := StaticFacts(source).Images.RBDAux
	link, err := rbdmirror.Run(ctx, NativeMirrorImage(t, "rbd-aux", image), rbdmirror.WithConfig(rbdmirror.Config{
		Source: source, Destination: destination, Pool: pool,
		SourceSite: sourceSite, DestinationSite: destinationSite, Mode: mode,
	}))
	if link != nil {
		t.Cleanup(func() {
			ReleaseAfterDiagnostics(t, 2*time.Minute, func(ctx context.Context) {
				if link.Container != nil {
					MultiClusterLogContainer(t, ctx, link.Container)
				}
			}, func(ctx context.Context) {
				if err := link.Terminate(ctx); err != nil {
					t.Errorf("terminate RBD link: %v", err)
				}
			})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	return link
}

func RBDJournalWrite(t *testing.T, ctx context.Context, client testcontainers.Container, fsid, pool, image string, offset int, data []byte) {
	t.Helper()
	const path = "/tmp/rbd-journal-write"
	if err := client.CopyToContainer(ctx, data, path, 0o600); err != nil {
		t.Fatal(err)
	}
	code, output, err := RBDMultiClusterExec(ctx, client, "python3", "-c", RBDJournalIOScript, "write", fsid, pool, image, fmt.Sprint(offset), path)
	if err != nil || code != 0 {
		t.Fatalf("native journal image write failed: exit=%d error=%v output=%s", code, err, output)
	}
}

func RBDJournalRead(t *testing.T, ctx context.Context, client testcontainers.Container, fsid, pool, image string, expected []byte) {
	t.Helper()
	const path = "/tmp/rbd-journal-expected"
	if err := client.CopyToContainer(ctx, expected, path, 0o600); err != nil {
		t.Fatal(err)
	}
	code, output, err := RBDMultiClusterExec(ctx, client, "python3", "-c", RBDJournalIOScript, "read", fsid, pool, image, "0", path)
	if err != nil || code != 0 {
		t.Fatalf("fresh native journal image read differs: exit=%d error=%v output=%s", code, err, output)
	}
}

func RBDJournalWaitBytes(t *testing.T, parent context.Context, client testcontainers.Container, fsid, pool, image string, expected []byte) {
	t.Helper()
	RBDScopeWaitBytes(t, parent, client, fsid, pool, "", image, expected)
}

// Each invocation creates a new librados/librbd session and disables its image
// cache. The expected file is a fixture comparator; only mode=write modifies an
// RBD image. Replication is exclusively performed by the rbd-mirror daemon.
const RBDJournalIOScript = `import hashlib, json, os, rados, rbd, sys, threading
deadline = threading.Timer(30, lambda: os._exit(124))
deadline.daemon = True
deadline.start()
mode, fsid, pool, *spec = sys.argv[1:]
namespace, name, offset, path = spec if len(spec) == 4 else ["", *spec]
with open(path, "rb") as fixture:
    expected = fixture.read()
try:
    with rados.Rados(conffile="/etc/ceph/ceph.conf", conf={
        "keyring": "/etc/ceph/ceph.client.admin.keyring",
        "rados_mon_op_timeout": "15", "rados_osd_op_timeout": "15", "rbd_cache": "false",
    }) as cluster:
        assert cluster.get_fsid() == fsid, "native client reached another cluster"
        with cluster.open_ioctx(pool) as ioctx:
            if namespace: ioctx.set_namespace(namespace)
            with rbd.Image(ioctx, name, read_only=(mode == "read")) as image:
                if mode == "write":
                    written = image.write(expected, int(offset))
                    assert written == len(expected), "short native write"
                    image.flush()
                    actual = image.read(int(offset), len(expected))
                elif mode == "read":
                    assert image.size() == len(expected), "replica size mismatch"
                    actual = image.read(0, len(expected))
                else:
                    raise ValueError("unexpected fixture mode")
                assert actual == expected, "native image bytes differ: sha256=" + hashlib.sha256(actual).hexdigest()
                print(json.dumps({"fsid": cluster.get_fsid(), "namespace": namespace, "bytes": len(actual), "sha256": hashlib.sha256(actual).hexdigest(), "mode": mode}))
finally:
    deadline.cancel()
`
