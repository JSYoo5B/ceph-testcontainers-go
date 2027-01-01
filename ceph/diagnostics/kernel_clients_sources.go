package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidencehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/containerd/errdefs"
	dockerclient "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// helperState is the Docker state of a fixture's helper container.
type helperState struct {
	exists  bool
	running bool
	status  string
	label   string
}

// kernelSources reads what CollectKernelClients reports. Every method only
// reads; the native implementation uses the cluster, the Docker engine and
// the fixtures' helpers, and tests supply a small fake.
//
//testdouble:dependency-port
type kernelSources interface {
	secrets(ctx context.Context) ([]string, error)
	engine(ctx context.Context) (KernelEngine, error)
	clusterFSID(ctx context.Context) (string, error)
	inspect(ctx context.Context, image string) (*kernelclient.Inventory, error)
	helper(ctx context.Context, id string) (helperState, error)
	observe(ctx context.Context, helper testcontainers.Container, record string, lockWait time.Duration) (kernelowner.Reply, error)
	imageClients(ctx context.Context, pool, namespace, image string) (*rbd.ImageClientStatus, error)
	// sessions lists the MDS sessions of the cluster's tracked filesystem
	// name, with the sessions read before a failure.
	sessions(ctx context.Context, name string) ([]session.Session, error)
}

// kernelDocker is the part of the Docker client that the native sources use.
type kernelDocker interface {
	Info(context.Context, dockerclient.InfoOptions) (dockerclient.SystemInfoResult, error)
	ContainerInspect(context.Context, string, dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error)
}

type nativeKernelSources struct {
	cluster   *ceph.Container
	docker    kernelDocker
	dockerErr error
	closer    func() error
}

func newNativeKernelSources(ctx context.Context, cluster *ceph.Container) *nativeKernelSources {
	sources := &nativeKernelSources{cluster: cluster}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		sources.dockerErr = fmt.Errorf("connect to the Docker engine: %w", err)
		return sources
	}
	sources.docker, sources.closer = docker, docker.Close
	return sources
}

func (s *nativeKernelSources) close() {
	if s.closer != nil {
		_ = s.closer()
	}
}

func (s *nativeKernelSources) secrets(ctx context.Context) ([]string, error) {
	inv, err := evidencehook.Inventory(ctx, s.cluster)
	return inv.Secrets, err
}

func (s *nativeKernelSources) engine(ctx context.Context) (KernelEngine, error) {
	if s.docker == nil {
		return KernelEngine{}, s.dockerErr
	}
	info, err := s.docker.Info(ctx, dockerclient.InfoOptions{})
	if err != nil {
		return KernelEngine{}, err
	}
	return KernelEngine{KernelVersion: info.Info.KernelVersion, Architecture: info.Info.Architecture, ServerVersion: info.Info.ServerVersion}, nil
}

func (s *nativeKernelSources) clusterFSID(ctx context.Context) (string, error) {
	data, err := s.cluster.Ceph(ctx, "fsid", "--format", "json")
	if err != nil {
		return "", err
	}
	var out struct {
		FSID string `json:"fsid"`
	}
	if err := json.Unmarshal(data, &out); err != nil || !naming.ValidUUID(out.FSID, naming.CanonicalUUID) {
		return "", errors.New("invalid ceph fsid output")
	}
	return out.FSID, nil
}

func (s *nativeKernelSources) inspect(ctx context.Context, image string) (*kernelclient.Inventory, error) {
	return kernelclient.Inspect(ctx, image)
}

func (s *nativeKernelSources) helper(ctx context.Context, id string) (helperState, error) {
	if s.docker == nil {
		return helperState{}, s.dockerErr
	}
	inspection, err := s.docker.ContainerInspect(ctx, id, dockerclient.ContainerInspectOptions{})
	if errdefs.IsNotFound(err) {
		return helperState{}, nil
	}
	if err != nil {
		return helperState{}, err
	}
	state := helperState{exists: true}
	if c := inspection.Container; c.State != nil {
		state.running, state.status = c.State.Running && !c.State.Paused, string(c.State.Status)
	}
	if c := inspection.Container; c.Config != nil {
		state.label = c.Config.Labels[kernelowner.HelperLabel]
	}
	return state, nil
}

func (s *nativeKernelSources) observe(ctx context.Context, helper testcontainers.Container, record string, lockWait time.Duration) (kernelowner.Reply, error) {
	limit := time.Until(deadlineOf(ctx, time.Minute))
	return kernelowner.Run(ctx, helper, "observe kernel client record", limit, "observe", record, fmt.Sprintf("%.0f", lockWait.Seconds()))
}

func (s *nativeKernelSources) imageClients(ctx context.Context, pool, namespace, image string) (*rbd.ImageClientStatus, error) {
	return rbd.ImageClients(ctx, s.cluster, pool, namespace, image)
}

func (s *nativeKernelSources) sessions(ctx context.Context, name string) ([]session.Session, error) {
	for _, fs := range cephfs.Filesystems(s.cluster) {
		if fs.FilesystemName == name {
			return session.List(ctx, fs)
		}
	}
	return nil, unavailable(fmt.Sprintf("the cluster tracks no filesystem %q", name))
}

func deadlineOf(ctx context.Context, fallback time.Duration) time.Time {
	if deadline, ok := ctx.Deadline(); ok {
		return deadline
	}
	return time.Now().Add(fallback)
}
