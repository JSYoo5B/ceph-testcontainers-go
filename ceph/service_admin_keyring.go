package ceph

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

type serviceAdminRegistry interface {
	AdminTarget(string) testcontainers.Container
}

// Guarded by the topology mutex. A service may skip several rotations.
// Remember only fingerprints of files supplied by the fixture.
type adminGeneration struct {
	ready bool
	known map[[sha256.Size]byte]bool
}

func (c *Container) serviceAdminGeneration() *adminGeneration {
	return (serviceHooks{}).Extension(c, "core.admin", func() any { return &adminGeneration{} }).(*adminGeneration)
}

func (g *adminGeneration) begin(old, next []byte) {
	g.ready = false
	if g.known == nil {
		g.known = make(map[[sha256.Size]byte]bool)
	}
	g.known[sha256.Sum256(old)] = true
	g.known[sha256.Sum256(next)] = true
}

// RefreshServiceAdminKeyring installs the last successfully adopted client.admin
// file in one running owned service. Pass "mds."+mds.DaemonName or "rgw."+gateway.DaemonName
// (including "rgw.default"). Quiesce service operations and file changes first.
// Removed or edited handles, stopped containers, custom admin files and images
// unable to authenticate with the new key are refused. No service is restarted.
// Restart RGW to reload client.admin. MDS retains its own daemon key.
//
// After a failed adoption finish AdoptAdminKeyring first. After interruption
// retry the same target before resuming clients. The rename may have completed
// even if its acknowledgement was lost. Other services are independent.
//
//purpose:condition,handoff
func (c *Container) RefreshServiceAdminKeyring(ctx context.Context, name string) error {
	if c == nil {
		return invalidRequest("missing cluster")
	}
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.closed {
		return errClusterTerminated
	}
	g := c.serviceAdminGeneration()
	if !g.ready {
		return invalidRequest("complete AdoptAdminKeyring before refreshing services")
	}
	for _, r := range extensionsWith[serviceAdminRegistry](c) {
		if ctr := r.AdminTarget(name); ctr != nil {
			ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
			defer cancel()
			_, entry := c.bootstrap.clones()
			if err := g.install(ctx, ctr, entry); err != nil {
				return fmt.Errorf("refresh %s: %w", name, err)
			}
			return nil
		}
	}
	return invalidRequest("expected a registered MDS or RGW with its original container")
}

const serviceAdminPath = "/etc/ceph/ceph.client.admin.keyring"

// Never retain Docker diagnostics or native output from credential operations.
func serviceAdminError(ctx context.Context, err error) error {
	return redactAdminError(ctx, classifyDocker(ctx, err))
}

func dispatchedAdminError(ctx context.Context, err error) error {
	return redactAdminError(ctx, classifyDispatched(ctx, err))
}

func redactAdminError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	if errors.Is(err, ErrInvalidRequest) {
		return ErrInvalidRequest
	}
	if errors.Is(err, ErrEnvironmentUnavailable) {
		return ErrEnvironmentUnavailable
	}
	if err != nil {
		return errors.New("admin command outcome unknown")
	}
	return nil
}

func (g *adminGeneration) install(ctx context.Context, ctr testcontainers.Container, entry []byte) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !g.known[sha256.Sum256(entry)] {
		return invalidRequest("unknown admin generation")
	}
	code, out, err := ctr.Exec(ctx, []string{"sh", "-ec", `test -f "$1" && test ! -L "$1" && cat "$1"`, "sh", serviceAdminPath}, tcexec.Multiplexed())
	if err := serviceAdminError(ctx, err); err != nil {
		return fmt.Errorf("read running service admin file: %w", err)
	}
	if code != 0 || out == nil {
		return invalidRequest("missing or nonregular admin file")
	}
	data, err := io.ReadAll(io.LimitReader(out, 1<<20))
	if err := serviceAdminError(ctx, err); err != nil {
		return fmt.Errorf("read admin file: %w", err)
	}
	if !g.known[sha256.Sum256(data)] {
		return invalidRequest("refusing custom admin file")
	}
	path := "/etc/ceph/.tc-admin-" + uuid.NewString()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyRotationCleanupTimeout)
		defer cancel()
		if err := serviceAdminExec(cleanup, ctr, "rm", "-f", path); err != nil {
			result = errors.Join(result, fmt.Errorf("remove staged admin file %s: %w", path, err))
		}
	}()
	if err := dispatchedAdminError(ctx, ctr.CopyToContainer(ctx, entry, path, 0600)); err != nil {
		return fmt.Errorf("stage admin file: %w", err)
	}
	if err := serviceAdminExec(ctx, ctr, "ceph", "--connect-timeout", "5", "--keyring", path, "status"); err != nil {
		return fmt.Errorf("authenticate staged admin file: %w", err)
	}
	if err := serviceAdminExec(ctx, ctr, "mv", "-fT", path, serviceAdminPath); err != nil {
		return fmt.Errorf("install admin file: %w", err)
	}
	return nil
}

func serviceAdminExec(ctx context.Context, ctr testcontainers.Container, args ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	code, _, err := ctr.Exec(ctx, args)
	if err := dispatchedAdminError(ctx, err); err != nil {
		return err
	}
	return adminExecError(ctx, args[0], code, nil)
}
