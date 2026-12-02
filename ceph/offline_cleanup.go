package ceph

import (
	"context"
	"errors"
)

// closeOfflineOSDResources settles every retained-store writer before the
// owned volume is released. Container.terminate holds the topology lock.
func (c *Container) closeOfflineOSDResources(ctx context.Context) error {
	var errs []error
	for detached := range c.fleet.osdHandles.eachDetached() {
		if tool := detached.offlineTool; tool != nil {
			if err := tool.closeLocked(ctx); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		if checkpoint := detached.checkpoint; checkpoint != nil {
			if err := checkpoint.cleanupLocked(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
