package override

import (
	"context"
	"testing"
)

// The lifecycle of an applied and of a refused call both hold the protocol of
// their kind, which is what Restore reads.
func TestEveryLifecycleHoldsTheProtocolOfItsKind(t *testing.T) {
	kinds := map[string]protocol{
		"OSD flag": osdFlagProtocol, "blocklist": blocklistProtocol, "MGR module": mgrModuleProtocol,
		"full ratios": fullRatiosProtocol, "config": configProtocol,
	}
	lifecycleOf := func(handle restorer) *lifecycle {
		switch h := handle.(type) {
		case *OSDFlagHandle:
			return &h.state.lifecycle
		case *BlocklistHandle:
			return &h.state.lifecycle
		case *MGRModuleHandle:
			return &h.state.lifecycle
		case *FullRatiosHandle:
			return &h.state.lifecycle
		case *ConfigHandle:
			return &h.state.lifecycle
		}
		t.Fatalf("unexpected handle %T", handle)
		return nil
	}
	for name, setup := range topologyWaitCases(t) {
		t.Run(name, func(t *testing.T) {
			_, apply := setup()
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			refused, err := apply(canceled)
			if l := lifecycleOf(refused); err == nil || l.refused == nil || l.protocol != kinds[name] {
				t.Fatalf("refused call: protocol %+v, error %v", l.protocol, err)
			}
			applied, err := apply(t.Context())
			if l := lifecycleOf(applied); err != nil || l.refused != nil || l.protocol != kinds[name] {
				t.Fatalf("applied call: protocol %+v, error %v", l.protocol, err)
			}
			if err := applied.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
