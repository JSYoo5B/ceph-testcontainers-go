package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// The dashboard module reads its certificate, key and listener options when a
// manager loads it, and keeps them until the manager loads it again. Without
// a complete pair it waits and rereads them until it can serve. A listener
// that already serves therefore needs a restart of its manager to present
// another certificate. A membership change of the module restarts every
// manager, standbys included, so the fixture disables and enables the module
// instead of failing over the active manager alone.

const (
	certificateKey = "mgr/dashboard/crt"
	privateKeyKey  = "mgr/dashboard/key"
)

// priorListener is what Start found on the cluster: whether the module was
// enabled, and whether a certificate and a key were stored, which the module
// serves as soon as it is loaded.
type priorListener struct {
	enabled, stored bool
}

// readPriorListener reads the state without changing it. It refuses a
// certificate or key stored for one registered manager alone: that manager
// prefers it to the cluster-wide pair that Start installs.
func readPriorListener(ctx context.Context, c *ceph.Container, observer *ceph.Observer) (priorListener, error) {
	var prior priorListener
	modules, err := observer.MGRModules(ctx)
	if err != nil {
		return prior, err
	}
	prior.enabled = slices.ContainsFunc(modules, func(module ceph.MGRModuleState) bool {
		return module.Name == "dashboard" && module.Enabled
	})
	status, err := observer.ManagerStatus(ctx)
	if err != nil {
		return prior, err
	}
	data, err := c.Ceph(ctx, "config-key", "ls", "--format", "json")
	if err != nil {
		return prior, err
	}
	var keys []string
	if err := json.Unmarshal(data, &keys); err != nil {
		return prior, fmt.Errorf("decode config-key names: %w", err)
	}
	managers := []string{status.ActiveName}
	for _, standby := range status.Standbys {
		managers = append(managers, standby.Name)
	}
	for _, manager := range managers {
		for _, item := range []string{"crt", "key"} {
			if name := "mgr/dashboard/" + manager + "/" + item; slices.Contains(keys, name) {
				return prior, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "dashboard.Start",
					Err: fmt.Errorf("the cluster stores %s, which mgr.%s uses instead of the certificate of every manager; remove it first", name, manager)}
			}
		}
	}
	prior.stored = slices.Contains(keys, certificateKey) && slices.Contains(keys, privateKeyKey)
	return prior, nil
}

// claim takes the lease on the module's membership before Start changes
// anything that a listener loads, and fails while another handle holds it:
// restoring that handle would make the listeners load the fixture's values.
// A module that already waits for a certificate keeps running. Every other
// module is held disabled until serve has replaced a stored pair.
func (s *state) claim(ctx context.Context, prior priorListener) error {
	if prior.enabled && !prior.stored {
		return s.enable(ctx)
	}
	return s.suspend(ctx)
}

// serve installs the certificate and enables the claimed module so that every
// listener presents the installed certificate. A stored pair is replaced
// while the module is disabled, because a manager that loads the module
// serves that pair at once. Without a stored pair the module's own commands
// install the certificate, and the waiting module serves it without a restart.
func (s *state) serve(ctx context.Context, prior priorListener, write inputCommand) error {
	if s.suspended != nil {
		if prior.stored {
			if err := s.installCertificate(ctx, write, storeCommands); err != nil {
				return err
			}
		}
		// Until enable holds the module again, another handle can enable it.
		s.reload = true
		if err := s.resume(ctx); err != nil {
			return err
		}
		if err := s.enable(ctx); err != nil {
			return err
		}
	}
	if err := waitCommands(ctx, s.cluster); err != nil {
		return err
	}
	if prior.stored {
		return nil
	}
	s.reload = true
	return s.installCertificate(ctx, write, moduleCommands)
}

// enable holds the module enabled until Restore.
func (s *state) enable(ctx context.Context) error {
	module, err := override.SetMGRModule(ctx, s.cluster, "dashboard", true)
	s.module = module
	return err
}

// suspend holds the module disabled. A module that is already disabled is
// held without a restart.
func (s *state) suspend(ctx context.Context) error {
	module, err := override.SetMGRModule(ctx, s.cluster, "dashboard", false)
	s.suspended = module
	if err != nil {
		return fmt.Errorf("hold the dashboard module disabled: %w", err)
	}
	return nil
}

// resume gives the module back the state it had before suspend, also after a
// suspend whose result is uncertain.
func (s *state) resume(ctx context.Context) error {
	if s.suspended == nil {
		return nil
	}
	if err := restoreModule(ctx, s.suspended); err != nil {
		return fmt.Errorf("release the dashboard module: %w", err)
	}
	s.suspended = nil
	return nil
}

// reloadPrior makes the listeners of a module that is still enabled drop the
// fixture's certificate. A disabled module has none and is not restarted. The
// caller has restored the stored values.
func (s *state) reloadPrior(ctx context.Context) error {
	if err := s.resume(ctx); err != nil {
		return err
	}
	if !s.reload {
		return nil
	}
	if err := s.suspend(ctx); err != nil {
		// A refused handle holds nothing; an uncertain one is resumed by the
		// next call, which then restarts the listeners again.
		return errors.Join(err, s.resume(ctx))
	}
	s.reload = false
	return s.resume(ctx)
}
