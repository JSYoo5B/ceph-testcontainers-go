package krbd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/krbdconfig"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
)

// checkRegistration refuses an engine kernel without the selected filesystem type
// before anything is created: a mount of an unregistered type would ask the
// kernel for a module.
func (c *Container) checkRegistration(ctx context.Context, kind string, clone bool) error {
	result, err := supervised.Command(ctx, c.Container, kind+" probe", 30*time.Second, 64<<10, 8<<10, krbdconfig.RegistrationProbe(kind, clone)...)
	if err != nil {
		return kernelowner.Classify(ctx, operation, err)
	}
	registered, err := krbdconfig.Registered(kind, result.ExitCode, result.Stdout)
	if err != nil {
		return fmt.Errorf("%s: %s probe: %w", operation, kind, servicehook.NativeFailure("cat", result.ExitCode, nil, result.Stderr))
	}
	if registered {
		return nil
	}
	if kind == "btrfs" && clone {
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Err: errors.New("Btrfs or temporary FSID support unavailable; nothing was created")}
	}
	return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Err: fmt.Errorf("the engine kernel has no %s filesystem type registered; nothing was created and no module was requested", kind)}
}

// mount mounts the filesystem of the owned device through owner.py and
// confirms it in the engine daemon's mount namespace.
func (c *Container) mount(ctx context.Context, spec map[string]any) error {
	const op = "mount the filesystem"
	f := c.plan
	spec["fstype"] = f.kind
	if f.kind == "xfs" && f.Source != nil {
		spec["clone"] = true
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait+kernelowner.ReleaseBound(c.config.Timeout)+time.Minute, "fsmount", c.RecordID, string(encoded),
		seconds(lockWait))
	if err != nil {
		return errors.Join(kernelowner.Classify(ctx, op, err), errors.New("the outcome of the mount is unknown; Terminate decides by the owner record"))
	}
	switch reply.Status {
	case kernelowner.StatusOK:
	case kernelowner.StatusFailed:
		return kernelFailure(op, "%s; nothing is mounted", reply.Message)
	case kernelowner.StatusRefused:
		return kernelowner.Refusal(op, reply)
	default:
		return fmt.Errorf("%s: %s", op, reply.Message)
	}
	var mounted struct {
		Native     kernelowner.RBDMount `json:"native"`
		OwnerError string               `json:"owner_error"`
	}
	if err := reply.Decode(&mounted); err != nil {
		return fmt.Errorf("%s: decode the mount: %w", op, err)
	}
	c.Mount, c.mounted = kernelclient.RBDMount(mounted.Native), true
	if mounted.OwnerError != "" {
		return kernelFailure(op, "the filesystem is mounted, but its root directory's owner and mode were not set: %s", mounted.OwnerError)
	}
	return nil
}

// requireMount refuses op while the fixture holds no confirmed filesystem
// mount. The caller holds c.mu.
func (c *Container) requireMount(op string) error {
	if !c.mounted || c.released || c.helperOff {
		return invalidRequest(op, "the fixture holds no confirmed filesystem mount")
	}
	return nil
}

// WithMount hands the mounted filesystem of a filesystem fixture to a
// separately started consumer container at target: a bind mount whose
// source is the mount point in the engine daemon's mount namespace, so the
// consumer needs no Ceph or filesystem tool, credential, device or
// privilege. Run the consumer as the configured UID to write to the root
// directory. The consumer's bind keeps the filesystem mounted and the
// device mapped: Terminate the consumer before the fixture, and before
// Remount.
//
//purpose:handoff
func (c *Container) WithMount(target string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		const op = "hand off the RBD filesystem"
		if err := c.requireMount(op); err != nil {
			return err
		}
		if !path.IsAbs(target) {
			return invalidRequest(op, "target %q is not absolute", target)
		}
		bind := mount.Mount{Type: mount.TypeBind, Source: c.Mount.MountPoint, Target: target,
			BindOptions: &mount.BindOptions{Propagation: mount.PropagationRPrivate}}
		return testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.Mounts = append(host.Mounts, bind)
		})(req)
	}
}

// Remount unmounts the filesystem of a filesystem fixture and mounts the
// same device again, without formatting it: the mount is refused unless the
// device still carries the filesystem UUID of the confirmed mount. A test
// uses it to detach and reattach the SUT's data. While a consumer holds the
// mount, the unmount is refused with an error that matches
// kernelclient.ErrUnresolved and nothing changes. On success Mount
// describes the new mount. If the unmount succeeds but the next mount
// fails, only Terminate remains. Remount cannot retry without a confirmed
// mount.
//
//purpose:condition,lifetime
func (c *Container) Remount(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return err
	}
	defer c.mu.Unlock()
	const op = "remount the RBD filesystem"
	if err := c.requireMount(op); err != nil {
		return err
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait+kernelowner.ReleaseBound(c.config.Timeout), "fsumount", c.RecordID, seconds(lockWait))
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelowner.Refusal(op, reply)
	}
	var result kernelowner.Verdict
	if err := reply.Decode(&result); err != nil {
		return err
	}
	if kernelclient.Outcome(result.Outcome) != kernelclient.OutcomeReleased {
		mounted, device := c.Mount, c.Device
		return &kernelclient.UnresolvedError{Op: op, Resources: []kernelclient.Resource{{ID: c.RecordID, Kind: kernelclient.KindRBDMapping,
			Outcome: kernelclient.Outcome(result.Outcome), Detail: result.Detail, RBDMapping: &device, RBDMount: &mounted, Holders: holders(result.Holders)}}}
	}
	c.mounted = false
	return c.mount(ctx, map[string]any{"uuid": c.Mount.UUID})
}

// ObserveMount reads the filesystem mount of a filesystem fixture again
// from the engine daemon's mount namespace, with every other mount of its
// superblock, such as a consumer's bind of it. It fails with
// ceph.ErrInvalidRequest when the mount is gone, was moved from its point
// or is under another mount there.
//
//purpose:observation,native
func (c *Container) ObserveMount(ctx context.Context) (*kernelclient.RBDMount, []kernelclient.Holder, error) {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return nil, nil, err
	}
	defer c.mu.Unlock()
	const op = "observe the RBD filesystem mount"
	if err := c.requireMount(op); err != nil {
		return nil, nil, err
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "observe", c.RecordID, seconds(lockWait))
	if err != nil {
		return nil, nil, kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return nil, nil, kernelowner.Refusal(op, reply)
	}
	var observed kernelowner.Observation
	if err := reply.Decode(&observed); err != nil {
		return nil, nil, err
	}
	if observed.FS == nil {
		return nil, nil, invalidRequest(op, "the owner record holds no confirmed filesystem mount")
	}
	if observed.FS.State != "present" || observed.FS.Current == nil {
		return nil, holders(observed.FS.Holders), invalidRequest(op, "the mount at %s is %s", c.Mount.MountPoint, observed.FS.State)
	}
	current := kernelclient.RBDMount(*observed.FS.Current)
	current.MountPoint, current.UUID = c.Mount.MountPoint, c.Mount.UUID
	return &current, holders(observed.FS.Holders), nil
}
