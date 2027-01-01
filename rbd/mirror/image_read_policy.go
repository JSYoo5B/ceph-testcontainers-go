package mirror

import "context"

// imageReadPolicy keeps the original link and a retained namespace view
// separate while both use the same native source and destination reads.
type imageReadPolicy interface {
	bound() bool
	prepare(*rbdImageObservation) error
	admitSource(*rbdImageObservation, rbdObservedInfo) error
	settled(rbdObservedInfo, rbdObservedInfo) bool
	attribute(context.Context, *rbdImageObservation, *rbdObservedService) error
	allowsTransition(rbdObservedInfo, rbdObservedInfo) bool
	confirm(*rbdImageObservation) error
}

// originalImagePolicy pins the configured mode and follows the current roster.
type originalImagePolicy struct{}

func (originalImagePolicy) bound() bool { return false }

func (originalImagePolicy) prepare(o *rbdImageObservation) error {
	mode, err := normalizeRBDMirrorMode(o.mode)
	if err != nil {
		return rbdImageGuardError("RBD mirror image mode is invalid")
	}
	o.mode, o.result.Mode = mode, mode
	return nil
}

func (originalImagePolicy) admitSource(*rbdImageObservation, rbdObservedInfo) error { return nil }

func (originalImagePolicy) settled(a, b rbdObservedInfo) bool {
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

func (namespaceImagePolicy) bound() bool                        { return true }
func (namespaceImagePolicy) prepare(*rbdImageObservation) error { return nil }

func (p namespaceImagePolicy) admitSource(o *rbdImageObservation, source rbdObservedInfo) error {
	o.mode, o.result.Mode = source.Mode, source.Mode
	if p.scope.policies.source.selected.Mode == "pool" && o.mode != ModeJournal {
		return rbdImageGuardError("RBD pool-scoped image must use journal mirroring")
	}
	return nil
}

func (namespaceImagePolicy) settled(rbdObservedInfo, rbdObservedInfo) bool { return false }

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
