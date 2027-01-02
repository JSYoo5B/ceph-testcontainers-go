package fault

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/imageexec"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// netemCommandTimeout bounds each command in a netem helper.
const netemCommandTimeout = 20 * time.Second

// netemBackend runs the Docker and helper operations of a profile; tests
// replace it with a model of namespaces and qdiscs.
//
//testdouble:dependency-port
type netemBackend interface {
	// target inspects id and its endpoint on network. A removed container
	// returns an error for which errdefs.IsNotFound is true.
	target(ctx context.Context, id, network string) (nshelper.Target, error)
	// endpoints maps every address of the running containers attached to
	// network to the container's ID.
	endpoints(ctx context.Context, network string) (map[netip.Addr]string, error)
	// startHelper starts an idle helper from image in networkMode with only
	// NET_ADMIN. A non-nil helper returned with an error must be removed.
	startHelper(ctx context.Context, image string, networkMode container.NetworkMode) (testcontainers.Container, error)
	// helper reports whether helper still runs, and its image ID.
	helper(ctx context.Context, helper testcontainers.Container) (bool, string, error)
	removeHelper(ctx context.Context, helper testcontainers.Container) error
	run(ctx context.Context, helper testcontainers.Container, label string, argv ...string) (supervised.Report, error)
	cancel(ctx context.Context, helper testcontainers.Container, label, marker string) error
}

// preflightNetem checks the helper image, NET_ADMIN and the kernel's netem,
// for a Rate also netem's rate in tc and the kernel, for faults (netem
// keywords) those packet faults in tc and the kernel, and for a profile with
// peers also the kernel's prio qdisc and u32 classifier, in a helper without
// a network, and returns the helper's image ID.
func preflightNetem(ctx context.Context, backend netemBackend, image string, preflight netem.Preflight) (string, error) {
	helper, err := backend.startHelper(ctx, image, "none")
	if err != nil {
		return "", errors.Join(classifyNetemStart(ctx, "start the netem preflight helper", err), removeNetemHelper(ctx, backend, helper))
	}
	imageID, err := func() (string, error) {
		_, imageID, err := backend.helper(ctx, helper)
		if err != nil {
			return "", fmt.Errorf("inspect the netem preflight helper: %w", faulthook.ClassifyDocker(ctx, err))
		}
		report, err := runNetemScript(ctx, backend, helper, "check the netem helper", preflight.Args()...)
		if err != nil {
			return "", err
		}
		if err := preflight.Check(report); err != nil {
			return "", err
		}
		return imageID, nil
	}()
	return imageID, errors.Join(err, removeNetemHelper(ctx, backend, helper))
}

// classifyNetemStart keeps a proven missing entrypoint an image refusal.
func classifyNetemStart(ctx context.Context, label string, err error) error {
	classified := netem.StartError(ctx, err)
	if errors.Is(classified, netem.ErrImageUnsupported) {
		return fmt.Errorf("%s: %w", label, classified)
	}
	return faulthook.ClassifyDocker(ctx, fmt.Errorf("%s: %w", label, err))
}

// runNetemScript runs netem.Script in helper.
func runNetemScript(ctx context.Context, backend netemBackend, helper testcontainers.Container, label string, args ...string) (netem.Report, error) {
	return netem.RunScript(ctx, func(ctx context.Context, label string, argv ...string) (supervised.Report, error) {
		return backend.run(ctx, helper, label, argv...)
	}, label, args...)
}

// startNetemHelper starts a helper from image, an image ID, in networkMode,
// and checks that it runs that image.
func startNetemHelper(ctx context.Context, backend netemBackend, image string, networkMode container.NetworkMode) (testcontainers.Container, error) {
	helper, err := backend.startHelper(ctx, image, networkMode)
	if err != nil {
		return nil, errors.Join(classifyNetemStart(ctx, "start the netem helper", err), removeNetemHelper(ctx, backend, helper))
	}
	if _, started, err := backend.helper(ctx, helper); err != nil || started != image {
		return nil, errors.Join(fmt.Errorf("the netem helper runs image %q instead of %s", started, image), faulthook.ClassifyDocker(ctx, err),
			removeNetemHelper(ctx, backend, helper))
	}
	return helper, nil
}

// inspectNetem reads the namespace, interface and qdiscs that helper sees,
// selecting the interface as netem.Script's args say.
func inspectNetem(ctx context.Context, backend netemBackend, helper testcontainers.Container, args ...string) (netem.Report, error) {
	report, err := runNetemScript(ctx, backend, helper, "inspect the shaped interface", args...)
	if err == nil && report.Error != "" {
		err = fmt.Errorf("inspect the shaped interface: %s", report.Error)
	}
	return report, err
}

// removeNetemHelper removes helper, also after ctx ended: a helper of a
// canceled call has no lease that could remove it later. A cluster's helper
// that it cannot remove keeps the cluster's label, so Terminate removes it.
// An ApplyLinkProfile helper has no cluster and no such label: only the
// testcontainers session reaper removes it.
func removeNetemHelper(ctx context.Context, backend netemBackend, helper testcontainers.Container) error {
	if helper == nil {
		return nil
	}
	removal, cancel := context.WithTimeout(context.WithoutCancel(ctx), netemCommandTimeout)
	defer cancel()
	if err := backend.removeHelper(removal, helper); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("remove the netem helper: %w", servicehook.ClassifyExec(ctx, err))
	}
	return nil
}

// dockerNetemBackend runs helpers as owned containers of a cluster, or
// without a cluster's label for ApplyLinkProfile.
type dockerNetemBackend struct {
	label testcontainers.CustomizeRequestOption
}

func (dockerNetemBackend) target(ctx context.Context, id, network string) (nshelper.Target, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nshelper.Target{}, err
	}
	defer func() { _ = docker.Close() }()
	return nshelper.Inspect(ctx, docker, id, network)
}

func (dockerNetemBackend) endpoints(ctx context.Context, network string) (map[netip.Addr]string, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = docker.Close() }()
	inspection, err := docker.NetworkInspect(ctx, network, mobycl.NetworkInspectOptions{})
	if err != nil {
		return nil, err
	}
	addresses := map[netip.Addr]string{}
	for id, endpoint := range inspection.Network.Containers {
		for _, prefix := range []netip.Prefix{endpoint.IPv4Address, endpoint.IPv6Address} {
			if prefix.IsValid() {
				addresses[prefix.Addr()] = id
			}
		}
	}
	return addresses, nil
}

// netemHelperOptions are netem.HelperOptions.
func netemHelperOptions(networkMode container.NetworkMode) []testcontainers.ContainerCustomizer {
	return netem.HelperOptions(networkMode)
}

func (b dockerNetemBackend) startHelper(ctx context.Context, image string, networkMode container.NetworkMode) (testcontainers.Container, error) {
	options := netemHelperOptions(networkMode)
	if b.label != nil {
		options = append(options, b.label)
	}
	helper, err := testcontainers.Run(ctx, image, options...)
	if helper == nil {
		return nil, err
	}
	return helper, err
}

func (dockerNetemBackend) helper(ctx context.Context, helper testcontainers.Container) (bool, string, error) {
	inspection, err := helper.Inspect(ctx)
	if err != nil {
		return false, "", err
	}
	running := inspection.State != nil && inspection.State.Running && !inspection.State.Paused
	return running, inspection.Image, nil
}

func (dockerNetemBackend) removeHelper(ctx context.Context, helper testcontainers.Container) error {
	return helper.Terminate(ctx, testcontainers.StopTimeout(0))
}

func (dockerNetemBackend) run(ctx context.Context, helper testcontainers.Container, label string, argv ...string) (supervised.Report, error) {
	report, err := supervised.Run(ctx, helper, label, netemCommandTimeout, 1<<20, 64<<10, argv...)
	if err != nil && imageexec.ContainerFailure(ctx, helper) {
		return report, fmt.Errorf("%w: the helper image cannot run its entrypoint", netem.ErrImageUnsupported)
	}
	return report, err
}

func (dockerNetemBackend) cancel(ctx context.Context, helper testcontainers.Container, label, marker string) error {
	return supervised.Cancel(ctx, helper, label, marker)
}
