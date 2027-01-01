package harness

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

// RBDClientFeatures is the fixture state of the native librbd client
// scenarios: a replicated pool with an isolated namespace, a principal
// limited to it, and a client container running as that principal. Client
// operations stay in the consumer's native librbd; each phase is a Python
// script that ends with one JSON proof line.
type RBDClientFeatures struct {
	Cluster   *ceph.Container
	Admin     testcontainers.Container
	Client    testcontainers.Container
	Identity  *ceph.ClientConfig
	Pool      string
	Namespace string
	FSID      string
	PoolID    int64
}

// NewRBDClientFeatures starts the cluster, pool, namespaces, principal and
// client container, and seeds the foreign and default namespace sentinels
// that Finish verifies.
func NewRBDClientFeatures(t *testing.T, ctx context.Context, opts ...testcontainers.ContainerCustomizer) *RBDClientFeatures {
	t.Helper()
	opts = append([]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}, opts...)
	cluster, admin := NewServiceCluster(t, opts...)
	const pool, namespace = "tc-rbd-client-features", "consumer"
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 8, Replicas: 1, MinSize: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := rbd.CreateNamespace(ctx, cluster, pool, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err := rbd.CreateNamespace(ctx, cluster, pool, "foreign"); err != nil {
		t.Fatal(err)
	}
	if err := ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := ObserveCluster(cluster).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	state, err := PoolHandle(t, ctx, cluster, pool).Status(ctx)
	if err != nil || state.ID <= 0 || state.Type != "replicated" || state.Size != 1 || state.MinSize != 1 {
		t.Fatalf("native RBD metadata pool: %+v error=%v", state, err)
	}
	identity, err := cluster.CreateClient(ctx, "rbd-features", ceph.ClientCaps{
		Mon: "profile rbd",
		MGR: "profile rbd pool=" + pool + " namespace=" + namespace,
		OSD: "profile rbd pool=" + pool + " namespace=" + namespace,
	})
	if err != nil {
		t.Fatal(err)
	}
	image, _ := IntegrationImages(t)
	if custom := os.Getenv("CEPH_TEST_RBD_CLIENT_IMAGE"); custom != "" {
		image = custom
	}
	client, err := testcontainers.Run(ctx, NativeClientImage(t, image), identity.WithIdentity(),
		ceph.WithIdleEntrypoint(),
		clusterutil.WaitReady(servicehook.StartupTimeout(cluster), wait.ForExec([]string{"python3", "-c", "import rados, rbd"})))
	if client != nil {
		testcontainers.CleanupContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("native RBD client image=%s; encryption-rekey requires cryptsetup in this image", image)
	// Namespace-wide trash purge is safe here because the namespace is a
	// fresh fixture. Expired foreign/default trash must survive the purge.
	ExecCommand(t, ctx, admin, "python3", "-c", rbdClientFeatureSentinelScript, pool, "seed")
	return &RBDClientFeatures{Cluster: cluster, Admin: admin, Client: client, Identity: identity, Pool: pool, Namespace: namespace, FSID: status.FSID, PoolID: state.ID}
}

// Phase runs one phase of script as a subtest and requires its JSON proof to
// name the phase, the cluster and the pool. after, when given, runs inside
// the subtest once the phase passed. A false result means the phase failed:
// it may leave owned partial images or trash, so the caller stops there and
// lets the cluster cleanup remove them instead of cascading failures.
func (f *RBDClientFeatures) Phase(t *testing.T, ctx context.Context, script, phase string, after ...func(t *testing.T)) bool {
	return t.Run(phase, func(t *testing.T) {
		args := []string{"python3", "-c", `import subprocess, sys
phase = sys.argv[2]
try:
    result = subprocess.run([sys.executable, "-c", sys.argv[1], *sys.argv[2:]], timeout=180, check=False, stderr=subprocess.PIPE)
except subprocess.TimeoutExpired:
    print('native phase timeout: phase=' + phase + ' exit=124', file=sys.stderr)
    sys.exit(124)
if result.returncode != 0:
    print('native phase failed: phase=' + phase + ' exit=' + str(result.returncode), file=sys.stderr)
    if result.stderr:
        # Expected lock/key denials also log on native stderr. Only failed
        # phases forward a bounded tail; successful stdout stays exact JSON.
        sys.stderr.write(result.stderr[-8192:].decode('utf-8', errors='replace'))
sys.exit(result.returncode)`,
			script, phase, f.Pool, f.Namespace, f.Identity.Name(), f.Identity.KeyringPath(), f.FSID, fmt.Sprint(f.PoolID)}
		code, reader, err := f.Client.Exec(ctx, args, tcexec.Multiplexed())
		if err != nil {
			t.Fatal(err)
		}
		output, err := io.ReadAll(reader)
		if err != nil || code != 0 {
			t.Fatalf("native %s exit=%d error=%v:\n%s", phase, code, err, output)
		}
		var result struct {
			Phase  string `json:"phase"`
			FSID   string `json:"fsid"`
			PoolID int64  `json:"pool_id"`
		}
		if err := json.Unmarshal(output, &result); err != nil || result.Phase != phase || result.FSID != f.FSID || result.PoolID != f.PoolID {
			t.Fatalf("unexpected native proof: %s error=%v", output, err)
		}
		t.Logf("native proof: %s", output)
		for _, step := range after {
			step(t)
		}
	})
}

// Backup archives source with the fixture's own credentials and restores it
// as target, both in the client namespace.
func (f *RBDClientFeatures) Backup(t *testing.T, ctx context.Context, source, target string) {
	t.Helper()
	var archive bytes.Buffer
	if err := rbd.ExportBackup(ctx, f.Admin, f.Pool+"/"+f.Namespace+"/"+source, &archive); err != nil {
		t.Fatal(err)
	}
	if err := rbd.RestoreBackup(ctx, f.Admin, f.Pool+"/"+f.Namespace+"/"+target, &archive); err != nil {
		t.Fatal(err)
	}
}

// Finish verifies that the other namespaces' sentinels and the pool identity
// are unchanged.
func (f *RBDClientFeatures) Finish(t *testing.T, ctx context.Context) {
	t.Helper()
	ExecCommand(t, ctx, f.Admin, "python3", "-c", rbdClientFeatureSentinelScript, f.Pool, "verify-and-remove")
	after, err := PoolHandle(t, ctx, f.Cluster, f.Pool).Status(ctx)
	if err != nil || after.ID != f.PoolID {
		t.Fatalf("native pool identity changed: before=%d after=%+v error=%v", f.PoolID, after, err)
	}
}

const rbdClientFeatureSentinelScript = `import rados, rbd, sys
pool, phase = sys.argv[1:]
with rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_mon_op_timeout": "10", "rados_osd_op_timeout": "10"}) as cluster:
    with cluster.open_ioctx(pool) as io:
        api = rbd.RBD()
        for namespace in ["", "foreign"]:
            io.set_namespace(namespace)
            expected = ("untouched-namespace:" + namespace).encode() * 4096
            if phase == "seed":
                api.create(io, "sentinel", 8 << 20, old_format=False, features=rbd.RBD_FEATURE_LAYERING)
                with rbd.Image(io, "sentinel") as image:
                    assert image.write(expected, 0) == len(expected)
                    image.flush()
                    original_id = image.id()
                api.trash_move(io, "sentinel", delay=0)
                assert api.trash_get(io, original_id)["name"] == "sentinel"
            else:
                entries = list(api.trash_list(io))
                assert len(entries) == 1 and entries[0]["name"] == "sentinel", "purge crossed namespaces"
                original_id = entries[0]["id"]
                api.trash_restore(io, original_id, "sentinel")
                with rbd.Image(io, "sentinel") as image:
                    assert image.id() == original_id
                    assert image.read(0, len(expected)) == expected, "foreign sentinel bytes changed"
                api.remove(io, "sentinel")
print("foreign/default expired trash and exact bytes preserved")
`

// RBDClientFeaturePrelude starts every phase script: arguments, the shared
// payloads and the session, image and key-denial helpers. A phase chain that
// follows it begins with "if phase == ..." and ends with
// RBDClientFeatureEpilogue.
//
//go:embed scripts/rbd_client_features_prelude.py
var RBDClientFeaturePrelude string

// RBDClientFeatureEpilogue rejects an unknown phase, requires the namespace
// to hold only the images the phase named in retained, and prints the proof.
const RBDClientFeatureEpilogue = `
else:
    raise AssertionError("unknown probe phase: " + phase)

with session() as (_, io):
    assert sorted(api.list(io)) == sorted(retained) and list(api.trash_list(io)) == [], "client probe left images/trash behind"
print(json.dumps(proof, sort_keys=True))
`
