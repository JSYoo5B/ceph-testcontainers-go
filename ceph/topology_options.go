package ceph

import (
	"fmt"

	"github.com/testcontainers/testcontainers-go"
)

// A document carries both typed settings and caller-bound first-MON
// customizers. Keep the latter at the document's position in the variadic.
type topologyOption struct {
	settings Option
	raw      []testcontainers.ContainerCustomizer
}

func (o topologyOption) Customize(req *testcontainers.GenericContainerRequest) error {
	for _, c := range o.raw {
		if err := c.Customize(req); err != nil {
			return err
		}
	}
	return nil
}

// Go-only replaceable settings retain last-writer semantics.
// Grouped carriers already reject duplicates, regardless of source.
func (o *options) claimReplacement(kind string) error {
	if o.replacementOwners == nil {
		o.replacementOwners = make(map[string]bool)
	}
	if document, exists := o.replacementOwners[kind]; exists && (document || o.readingTopology) {
		return fmt.Errorf("cluster configuration: multiple owners for %s", kind)
	}
	o.replacementOwners[kind] = o.readingTopology
	return nil
}
