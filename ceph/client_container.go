package ceph

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
)

// ClientContainer returns the owned userspace toolkit executor. It starts
// lazily for a separate client image; aggregate images reuse the control-plane executor.
//
// Run rados, rbd and the Python client bindings there. The first attachment is
// serialized with MON topology changes and honours cancellation, and the
// cluster owns the container's partial or successful teardown. After a failed
// start the next call removes any partial container before retrying. RBD and CephFS
// operations, ObjectWatchers and PGInconsistencies use it, while daemon-local
// sockets and process observations stay on their daemon.
//
//purpose:handoff,native
func (c *Container) ClientContainer(ctx context.Context) (testcontainers.Container, error) {
	if c == nil {
		return nil, invalid(fmt.Errorf("ceph cluster is unavailable"))
	}

	// Initial attachment must observe one MON configuration: a concurrent
	// topology refresh cannot inventory a toolkit that has not been created yet.
	if images := c.staticFacts().Images; images.Client != "" && images.Client != images.Essential {
		if err := c.lockTopology(ctx); err != nil {
			return nil, err
		}
		defer c.mu.Unlock()
	}
	return c.featureClient().startedContainer(ctx)
}
