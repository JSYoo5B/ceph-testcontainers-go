package gwbase

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// Release is the Ceph release of the programs in one container, such as
// 19.2.8, with any build suffix. It is empty for a build whose version text names no release; such a
// build is taken for the newest one.
type Release string

// Before reports whether the release is older than major.
func (r Release) Before(major int) bool {
	recorded, _, _ := strings.Cut(string(r), ".")
	value, err := strconv.Atoi(recorded)
	return err == nil && value < major
}

var releasePattern = regexp.MustCompile(`^ceph version (\d+\.\d+\.\d+\S*)(?:\s|$)`)

// Releases reads the release of each container once. The image, and so the
// release, of a container is fixed: a restart keeps it and a replacement is
// another container. The zero value is ready to use.
type Releases struct {
	mu   sync.Mutex
	byID map[string]Release
}

// Read returns the release that program, run in ctr, reports. A failed read is
// not kept.
func (r *Releases) Read(ctx context.Context, ctr testcontainers.Container, program string) (Release, error) {
	if servicehook.DiagnosticHandle(ctr) == nil {
		return "", servicehook.Invalid(fmt.Errorf("read the Ceph release of %s: its container is unavailable", program))
	}
	if err := clusterutil.LockMutex(ctx, &r.mu); err != nil {
		return "", err
	}
	defer r.mu.Unlock()
	id := ctr.GetContainerID()
	if release, known := r.byID[id]; known {
		return release, nil
	}
	output, err := servicehook.Command(ctx, ctr, program, "--version")
	if err != nil {
		return "", fmt.Errorf("read the Ceph release of %s: %w", program, err)
	}
	var release Release
	if match := releasePattern.FindSubmatch(output); match != nil {
		release = Release(match[1])
	}
	if r.byID == nil {
		r.byID = make(map[string]Release)
	}
	r.byID[id] = release
	return release, nil
}

// GatewayRelease returns the release of the gateway container ctr of cluster,
// which can differ from the release that the cluster started with. Every
// feature package shares one read for each container. Without a cluster the
// release is read and not kept.
func GatewayRelease(ctx context.Context, cluster *ceph.Container, ctr testcontainers.Container) (Release, error) {
	if cluster == nil {
		return new(Releases).Read(ctx, ctr, "radosgw")
	}
	return servicehook.Extension(cluster, "rgw/gateway-releases", func() any { return new(Releases) }).(*Releases).Read(ctx, ctr, "radosgw")
}

// Release returns the release of the gateway's binaries, radosgw and
// radosgw-admin.
func (c *Core) Release(ctx context.Context) (Release, error) {
	return GatewayRelease(ctx, c.cluster, c.Container())
}

// Lacks is the kind refusal of a request that needs capability, which the
// gateway's release does not have.
func (c *Core) Lacks(kind error, release Release, capability string, err error) error {
	return &ceph.OperationError{Kind: kind, Target: "gateway " + c.name, Version: string(release), Capability: capability, Err: err}
}
