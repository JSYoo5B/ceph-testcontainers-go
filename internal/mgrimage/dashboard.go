// Package mgrimage shares the native image requirement checks of MGR-backed
// operations and image preflight. A running MGR supplies module metadata;
// a plain Python interpreter cannot substitute its native bindings.
package mgrimage

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// ModuleSource reads the metadata advertised by the active native MGR.
//
//testdouble:dependency-port
type ModuleSource interface {
	MGRModules(context.Context) ([]ceph.MGRModuleState, error)
}

// CheckDashboard is the Dashboard operation's image requirement: the active
// MGR must advertise a runnable dashboard module. Query failures are retained
// without treating them as evidence that the image lacks the module.
func CheckDashboard(ctx context.Context, source ModuleSource) error {
	modules, err := source.MGRModules(ctx)
	if err != nil {
		return err
	}
	for _, module := range modules {
		if module.Name != "dashboard" {
			continue
		}
		if !module.Available || !module.CanRun {
			return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: "dashboard module", Target: "active manager", Capability: "dashboard",
				Err: fmt.Errorf("the dashboard module cannot run: %s", module.ErrorString)}
		}
		return nil
	}
	return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: "dashboard module", Target: "active manager", Capability: "dashboard",
		Err: errors.New("the active manager's image does not ship the dashboard module; select an image with it, such as the official image, with ceph.ImageSet.MGR")}
}
