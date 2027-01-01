package dashboard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// Restore removes the gateway link of AddGateway, if any, deletes the owned
// account, puts the certificate and key that were stored before Start back
// (or removes them), and restores the module's enabled state and listener
// options. It removes the module's multi-cluster record only if it was absent
// at Start and now identifies the owned account in the current user and every
// cluster row.
//
// Restore waits for admitted observations and refuses new observations after
// successful restoration. It also stops an unconfirmed native probe before
// cleanup. A login without a definitive server response prevents restoration:
// stopping the HTTP client cannot prove that the server finished writing its
// multi-cluster record. Such uncertainty retains ownership and requires
// terminating the disposable cluster; Restore cannot clear server uncertainty.
// Retrying Restore retries command stopping, not the missing server response.
//
// For an interrupted account, TLS or gateway API key write, Restore confirms
// the command has stopped before using the resource's state to complete that step. It
// verifies the account's display name against the ownership marker set at
// creation. Keep the display name unchanged. If it differs, Restore
// preserves the account and returns ceph.ErrInvalidRequest.
// An outside change to a certificate, key, listener option or
// module state that would be overwritten is refused. External account
// changes must not race the native read and delete commands.
// Once observations are settled, Restore still attempts the listener options.
// It keeps the module enabled
// until the preceding steps succeed, retains the fixture slot on error, and
// retries unfinished steps on the next call. When it disables the module it
// waits for the MGR map to withdraw the service. A module that was enabled
// before Start is disabled and enabled once more after the other steps, which
// restarts every manager: its listeners then serve the certificate stored
// before Start, or wait for one if none was stored. Restore does not wait for
// those listeners to answer. A deleted account is not an
// error. The module's own records, such as its access database and
// session-token signing key, stay. Restore is idempotent.
//
//purpose:construction,handoff,lifetime
func (d *Dashboard) Restore(ctx context.Context) error {
	if d == nil || d.state == nil {
		return servicehook.Invalid(errors.New("dashboard is unavailable"))
	}
	return d.restore(ctx)
}

func (s *state) restore(ctx context.Context) error {
	if err := s.mu.write(ctx); err != nil {
		return err
	}
	defer s.mu.Unlock()
	if s.restored {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(s.cluster))
	defer cancel()
	if err := s.settleProbes(ctx); err != nil {
		return err
	}
	var errs []error
	if s.link != nil {
		if err := s.link.remove(ctx); err != nil {
			errs = append(errs, err)
		} else {
			s.link = nil
		}
	}
	// The dashboard commands need the module, so they run before the module
	// is restored.
	if s.accountMarker != "" {
		if err := s.deleteAccount(ctx); err != nil {
			errs = append(errs, err)
		} else {
			s.accountMarker = ""
		}
	}
	if s.multicluster != nil {
		if err := s.multicluster.restore(ctx, s.cluster, s.username); err != nil {
			errs = append(errs, err)
		} else {
			s.multicluster = nil
		}
	}
	for _, key := range []**configKey{&s.certificate, &s.privateKey} {
		if *key == nil {
			continue
		}
		if err := (*key).restore(ctx, s.cluster); err != nil {
			errs = append(errs, err)
		} else {
			*key = nil
		}
	}
	if len(errs) == 0 && s.module != nil {
		if err := restoreModule(ctx, s.module); err != nil {
			errs = append(errs, err)
		} else if err := waitServiceWithdrawn(ctx, s.cluster); err != nil {
			errs = append(errs, err)
		} else {
			s.module = nil
		}
	}
	for i := len(s.settings) - 1; i >= 0; i-- {
		if err := s.settings[i].Restore(ctx); err != nil {
			errs = append(errs, err)
		} else {
			s.settings = slices.Delete(s.settings, i, i+1)
		}
	}
	// The listeners read the restored values, so they restart last.
	if len(errs) == 0 {
		if err := s.reloadPrior(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("restore dashboard: %w", errors.Join(errs...))
	}
	s.restored = true
	s.release()
	return nil
}

// restoreModule restores the module's enabled state. Disabling or enabling a
// module makes every manager respawn, and the handle's readback fails while
// no manager is available, so a failure other than a refusal is retried
// until ctx ends; the handle reconciles an earlier uncertain restoration.
func restoreModule(ctx context.Context, module *override.MGRModuleHandle) error {
	return retry(ctx, 2*time.Second, func() (bool, error) {
		err := module.Restore(ctx)
		return errors.Is(err, ceph.ErrInvalidRequest), err
	})
}

// waitServiceWithdrawn waits, when the restored module is disabled, until
// the MGR map no longer advertises the dashboard service. The map keeps the
// service of a disabled module until the respawned active manager reports
// again, which takes seconds on Squid.
func waitServiceWithdrawn(ctx context.Context, c *ceph.Container) error {
	observer, err := ceph.Observe(c)
	if err != nil {
		return err
	}
	return retry(ctx, 2*time.Second, func() (bool, error) {
		modules, err := observer.MGRModules(ctx)
		if err != nil {
			return false, err
		}
		enabled := false
		for _, module := range modules {
			if module.Name == "dashboard" {
				enabled = module.Enabled
			}
		}
		if enabled {
			return false, nil
		}
		services, err := observer.ManagerServices(ctx)
		if err != nil {
			return false, err
		}
		if _, found := services["dashboard"]; found {
			return false, errors.New("the MGR map still advertises the dashboard service")
		}
		return false, nil
	})
}
