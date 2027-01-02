package integration_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

// TestRollingUpgradeSquidToUmbrella upgrades across two releases, the widest gap
// Ceph accepts, in the order and with the checks of
// TestRollingUpgradeSquidToTentacle. The cluster never runs Tentacle.
func TestRollingUpgradeSquidToUmbrella(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+21")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	upgradeDaemons(t, ctx, older, newer, false, nil)
}

// TestRollingUpgradeTentacleToUmbrella upgrades between the two newest releases
// with the checks of TestRollingUpgradeSquidToTentacle.
func TestRollingUpgradeTentacleToUmbrella(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "20+21")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	upgradeDaemons(t, ctx, older, newer, false, nil)
}

// TestRollingUpgradeTentaclePatch upgrades within one release line. The release
// names stay "tentacle" throughout, so the evidence is the exact version that
// each daemon reports.
func TestRollingUpgradeTentaclePatch(t *testing.T) {
	testgate.Docker(t)
	// 20.2.3 is the last Tentacle patch without the aes256k key type.
	older, newer := harness.ReleasePair(t, "20.2.3+20")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	upgradeDaemons(t, ctx, older, newer, false, nil)
}

// TestRollingUpgradeRefusesThreeReleases replaces one MON of a Reef cluster with
// Umbrella, one release more than Ceph accepts. The new MON must refuse the
// store for that reason, which its log states, and Replace must return the
// error with a handle. The other two MONs keep serving on the unchanged monmap,
// and the refused store stays usable: Replace on that handle with Tentacle, two
// releases from Reef, rejoins the MON on the same volume and address.
func TestRollingUpgradeRefusesThreeReleases(t *testing.T) {
	testgate.Docker(t)
	// 18.2.8 is the newest Reef, three releases from the refused one.
	older, newer := harness.ReleasePair(t, "18.2.8+20")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := docker.Close(); err != nil {
			t.Error("close Docker client", err)
		}
	})
	u := startUpgradeCluster(t, ctx, older, newer, false, nil)
	identity := monmapMembers(t, ctx, u.cluster)
	monitors, err := u.cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d monitors: %v", len(monitors), err)
	}
	old := monitors[1]
	volume := monStoreMount(t, ctx, docker.Client, old)

	refused, err := old.Replace(ctx, ceph.DaemonOptions{}.WithImage(harness.RefusedUpgradeImage))
	if err == nil {
		t.Fatalf("mon.%s started three releases ahead of its store", old.DaemonName)
	}
	if refused == nil || refused.GetContainerID() == "" || refused.GetContainerID() == old.GetContainerID() {
		t.Fatalf("the refused replacement returned no new handle: %v", err)
	}
	t.Logf("refused mon.%s replacement: %v", old.DaemonName, err)
	state, err := refused.State(ctx)
	if err != nil || state.Running {
		t.Fatalf("the refused MON is still running: %+v, %v", state, err)
	}
	lines := harness.ContainerLogLines(t, ctx, refused.Container)
	at := slices.IndexFunc(lines, func(line string) bool {
		return strings.Contains(line, "you can only upgrade 2 releases at a time")
	})
	if at < 0 {
		t.Fatalf("the MON exited with %d, but not for the version gap:\n%s", state.ExitCode, strings.Join(lines[max(0, len(lines)-20):], "\n"))
	}
	t.Logf("REFUSED_UPGRADE_RECEIPT %s", mustMarshal(map[string]any{"from": u.from.Release, "to": harness.RefusedUpgradeImage, "exit_code": state.ExitCode, "log": lines[at]}))

	u.waitQuorum(t, ctx, "a", "c")
	if got := monmapMembers(t, ctx, u.cluster); got != identity {
		t.Fatalf("the refused replacement changed the monmap:\n%s\n%s", identity, got)
	}
	u.write(t, ctx, "mon-refused", nil)

	recovered, err := refused.Replace(ctx, ceph.DaemonOptions{}.WithImage(u.to.Images.Essential))
	if err != nil {
		t.Fatalf("replace the refused MON on %s: %v", u.to.Release, err)
	}
	if v, err := recovered.Version(ctx); err != nil || v != u.to.Release {
		t.Fatalf("mon.%s reports %q: %v", recovered.DaemonName, v, err)
	}
	if got := monStoreMount(t, ctx, docker.Client, recovered); got != volume {
		t.Fatalf("mon.%s store volume %s, was %s", recovered.DaemonName, got, volume)
	}
	u.waitQuorum(t, ctx, "a", "b", "c")
	if got := monmapMembers(t, ctx, u.cluster); got != identity {
		t.Fatalf("the recovery changed the monmap:\n%s\n%s", identity, got)
	}
	u.step(t, ctx, "mon-recovered", u.layout([2]int{2, 1}, [2]int{1, 0}, [2]int{3, 0}))
}
