package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const upgradeAdminPath = "/etc/ceph/ceph.client.admin.keyring"

// Only the reply is simulated. Docker has written the actual staged file.
// Include the credential in the synthetic error to exercise redaction.
type lostAdminCopyReply struct {
	testcontainers.Container
	staged string
}

func (m *lostAdminCopyReply) CopyToContainer(ctx context.Context, data []byte, path string, mode int64) error {
	if err := m.Container.CopyToContainer(ctx, data, path, mode); err != nil {
		return err
	}
	m.staged = path
	return errors.New("lost copy reply " + string(data))
}

func interruptAdminCopy(t *testing.T, ctx context.Context, c *ceph.Container, entry []byte, images ceph.ImageSet) {
	t.Helper()
	mgrs, err := c.Managers(ctx)
	if err != nil || len(mgrs) != 1 {
		t.Fatal("expected one upgraded manager")
	}
	mgr := mgrs[0]
	probe := &lostAdminCopyReply{Container: mgr.Container}
	mgr.Container = probe
	defer func() { mgr.Container = probe.Container }()
	err = c.AdoptAdminKeyring(ctx, entry, images)
	if !strings.HasPrefix(probe.staged, upgradeAdminPath+".tc-") || !errors.Is(err, ceph.ErrEnvironmentUnavailable) || !strings.Contains(err.Error(), "refresh mgr.") || strings.Contains(err.Error(), adminValue(t, entry)) {
		t.Fatal("expected a redacted interruption after staging the manager file")
	}
	harness.ExecCommand(t, ctx, probe.Container, "test", "!", "-e", probe.staged)
}

func adminValue(t *testing.T, entry []byte) string {
	t.Helper()
	key := clusterutil.KeyringKey(entry, "client.admin")
	if key == "" {
		t.Fatal("missing admin key")
	}
	return key
}

func checkUpgradeAdminFile(t *testing.T, ctx context.Context, ctr testcontainers.Container, want string) {
	t.Helper()
	code, out, err := harness.SessionExec(ctx, ctr, "sh", "-ec", `for f in /tmp/tc-admin-* /etc/ceph/ceph.client.admin.keyring.tc-*; do test ! -e "$f"; done; cat "$1"`, "sh", upgradeAdminPath)
	if err != nil || code != 0 || adminValue(t, []byte(out)) != want {
		t.Fatal("wrong admin file or staged keyring residue")
	}
}

// The MONs precede the interrupted MGR copy. OSDs follow it.
func checkUpgradeAdmin(t *testing.T, ctx context.Context, c *ceph.Container, monKey, otherKey string) [2]string {
	t.Helper()
	snapshot, err := c.ConnectionConfig(ctx)
	if err != nil || adminValue(t, snapshot.Keyring) != monKey {
		t.Fatal("wrong bootstrap generation")
	}
	mons, err := c.Monitors(ctx)
	if err != nil || len(mons) != 3 {
		t.Fatal("missing monitors")
	}
	for _, m := range mons {
		checkUpgradeAdminFile(t, ctx, m, monKey)
	}
	mgrs, err := c.Managers(ctx)
	if err != nil || len(mgrs) != 1 {
		t.Fatal("missing manager")
	}
	checkUpgradeAdminFile(t, ctx, mgrs[0], otherKey)
	osds, err := c.OSDs(ctx)
	if err != nil || len(osds) != 3 {
		t.Fatal("missing OSDs")
	}
	for _, o := range osds {
		checkUpgradeAdminFile(t, ctx, o, otherKey)
	}
	control, err := c.ControlContainer(ctx)
	if err != nil {
		t.Fatal("missing control")
	}
	client := harness.ToolkitContainer(t, c)
	checkUpgradeAdminFile(t, ctx, control, monKey)
	checkUpgradeAdminFile(t, ctx, client, monKey)
	ids := [2]string{control.GetContainerID(), client.GetContainerID()}
	// Adoption keeps the layout that the cluster started with. The roles of an
	// upstream run share one image, and then one container serves both.
	source := harness.StaticFacts(c).Images
	if split := source.Client != source.Essential; split != (ids[0] != ids[1]) {
		t.Fatalf("split client image: %v, control and client containers: %q", split, ids)
	}
	return ids
}

func checkAdminRemoved(t *testing.T, ctx context.Context, d *mobycl.Client, ids [2]string, owner string) {
	t.Helper()
	listed, err := d.ContainerList(ctx, mobycl.ContainerListOptions{All: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range listed.Items {
		if item.ID == ids[0] || item.ID == ids[1] || owner != "" && item.Labels[clusterutil.OwnerLabel] == owner {
			t.Fatal("retired cluster container still present")
		}
	}
}

func checkNewAdminClient(t *testing.T, ctx context.Context, c *ceph.Container, image, key string) {
	t.Helper()
	client, err := testcontainers.Run(ctx, image, c.WithClient(), ceph.WithIdleEntrypoint())
	if client != nil {
		defer func() {
			if err := client.Terminate(ctx); err != nil {
				t.Error("new client cleanup failed")
			}
		}()
	}
	if err != nil {
		t.Fatal("new client failed")
	}
	checkUpgradeAdminFile(t, ctx, client, key)
	harness.ExecCommand(t, ctx, client, "ceph", "status")
	u := upgradeRun{cluster: c, client: harness.ToolkitContainer(t, c)}
	u.write(t, ctx, "admin-retry", nil)
	u.client = client
	if u.readback(t, ctx, "new client") != 8 {
		t.Fatal("incomplete admin retry write batch")
	}
}
