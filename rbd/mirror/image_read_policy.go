package mirror

import "context"

// imageReadPolicy keeps the original link and a retained namespace view
// separate while both use the same native source and destination reads.
type imageReadPolicy interface {
	admitSource(*rbdImageObservation, rbdObservedInfo) error
	// inTransition reports that a side is still being enabled or disabled, so
	// that the read ends without a replay status.
	inTransition(source, destination rbdObservedInfo) bool
	attribute(context.Context, *rbdImageObservation, *rbdObservedService) error
	allowsTransition(rbdObservedInfo, rbdObservedInfo) bool
	confirm(*rbdImageObservation) error
}

// originalImagePolicy expects the configured mode and follows the current roster.
type originalImagePolicy struct{}

func (originalImagePolicy) admitSource(*rbdImageObservation, rbdObservedInfo) error { return nil }

func (originalImagePolicy) inTransition(a, b rbdObservedInfo) bool {
	return a.State != "enabled" || b.State != "enabled"
}

func (originalImagePolicy) attribute(ctx context.Context, o *rbdImageObservation, s *rbdObservedService) error {
	return o.attributeOwned(ctx, s)
}

func (originalImagePolicy) allowsTransition(rbdObservedInfo, rbdObservedInfo) bool { return false }
func (originalImagePolicy) confirm(*rbdImageObservation) error                     { return nil }

// namespaceImagePolicy derives mode from the source and pins the bound cohort.
type namespaceImagePolicy struct {
	scope   *rbdReceiverScope
	witness *rbdReceiverWitness
}

func (p namespaceImagePolicy) admitSource(o *rbdImageObservation, source rbdObservedInfo) error {
	o.mode, o.result.Mode = source.Mode, source.Mode
	if p.scope.policies.source.selected.Mode == "pool" && o.mode != ModeJournal {
		return rbdImageGuardError("RBD pool-scoped image must use journal mirroring")
	}
	return nil
}

func (namespaceImagePolicy) inTransition(rbdObservedInfo, rbdObservedInfo) bool { return false }

func (namespaceImagePolicy) attribute(ctx context.Context, o *rbdImageObservation, s *rbdObservedService) error {
	return o.attributeScoped(ctx, s)
}

func (namespaceImagePolicy) allowsTransition(a, b rbdObservedInfo) bool {
	return a.ID == b.ID && a.GlobalID == b.GlobalID && a.Mode == b.Mode && a.Primary == b.Primary
}

func (p namespaceImagePolicy) confirm(o *rbdImageObservation) error {
	_, err := o.m.receiverWitness(p.scope, nil, p.witness)
	return err
}
