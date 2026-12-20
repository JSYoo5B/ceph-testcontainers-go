package ceph

import "fmt"

// Go-only auth and service selections retain last-writer semantics.
// Grouped carriers already reject duplicates, regardless of source.
func (o *options) claimReplacement(kind string) error {
	if o.replacementOwners == nil {
		o.replacementOwners = make(map[string]bool)
	}
	if document, exists := o.replacementOwners[kind]; exists && (document || o.readingTopology) {
		return fmt.Errorf("topology: multiple owners for %s", kind)
	}
	o.replacementOwners[kind] = o.readingTopology
	return nil
}
