package ceph

import "fmt"

// Topology preserves the origin of otherwise replaceable options during
// resolution. Only the internal document reader supplies these options.
func (serviceHooks) Topology(opts []Option) Option {
	return func(o *options) error {
		o.readingTopology = true
		defer func() { o.readingTopology = false }()
		for _, opt := range opts {
			if err := opt(o); err != nil {
				return fmt.Errorf("topology: %w", err)
			}
		}
		return nil
	}
}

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
