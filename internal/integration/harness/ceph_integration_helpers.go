//go:build all || integration

package harness

import (
	"context"
	"regexp"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/testcontainers/testcontainers-go"
)

// CheckQuincyPatch compares the selected tag with the bootstrap, live
// daemon inventory and the binary in the client or service container.
func CheckQuincyPatch(t *testing.T, ctx context.Context, cluster *ceph.Container, ctr testcontainers.Container, binary string) {
	t.Helper()
	image := IntegrationImageSet(t)
	tag := image.All
	if tag == "" {
		tag = image.Essential
	}
	m := regexp.MustCompile(`:(?:v|official-)(17\.2\.[0-8])$`).FindStringSubmatch(tag)
	if m == nil {
		return
	}
	want := m[1]
	if got := StaticFacts(cluster).CephVersion; got != want {
		t.Fatalf("%s bootstrapped %s", tag, got)
	}
	data, err := cluster.Ceph(ctx, "versions", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	if err := UniformRelease(data, want); err != nil {
		t.Fatal(err)
	}
	output := mustExec(t, ctx, ctr, time.Minute, binary, "--version")
	if got := DaemonVersionPattern.FindSubmatch(output); len(got) != 2 || string(got[1]) != want {
		t.Fatalf("%s --version = %q, want %s", binary, output, want)
	}
	t.Logf("%s: bootstrap, daemon inventory and %s agree on %s", tag, binary, want)
}

func LogStatus(t *testing.T, ctx context.Context, cluster *ceph.Container, stage string) {
	t.Helper()
	s, err := ObserveCluster(cluster).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: health=%s osds=%d up=%d in=%d PGs=%d states=%+v", stage,
		s.Health.Status, s.OSDMap.NumOSDs, s.OSDMap.NumUpOSDs, s.OSDMap.NumInOSDs, s.PGMap.NumPGs, s.PGMap.PGsByState)
}

func CephCommand(t *testing.T, ctx context.Context, cluster *ceph.Container, args ...string) {
	t.Helper()
	if _, err := cluster.Ceph(ctx, args...); err != nil {
		t.Fatal(err)
	}
}

func ExecCommand(t *testing.T, ctx context.Context, ctr testcontainers.Container, args ...string) {
	t.Helper()
	mustExec(t, ctx, ctr, 4*time.Minute, args...)
}

func OSDContainers(t testing.TB, cluster *ceph.Container) []testcontainers.Container {
	var result []testcontainers.Container
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		result = append(result, osd.Container)
	}
	return result
}
