package mirror

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// unconfirm gives m the state of a mirror whose setup did not finish.
func unconfirm(m *Container) {
	m.pair.poolIdentities, m.pair.policyIdentities = nil, nil
	m.receiver.setupConfirmed, m.receiver.clusters, m.receiver.peer = false, nil, nil
}

func TestObservationsRefuseAnUnusableMirror(t *testing.T) {
	checkpoint := SnapshotCheckpoint{Pool: "images", Name: "volume", GlobalID: "global", SourceImageID: "source", DestinationImageID: "destination", SourceMirrorUUID: receiverSourceUUID, SnapshotID: 1}
	view := func(m *Container) *Namespace {
		if m == nil {
			return nil
		}
		return &Namespace{owner: m, scope: rbdReceiverScope{selection: [3]string{"images", "", ""}, policies: m.pair.policyIdentities, binding: &rbdReceiverAuthority{owner: m}}}
	}
	calls := []struct {
		name string
		call func(context.Context, *Container) error
	}{
		{"PolicyStatus", func(ctx context.Context, m *Container) error { _, err := m.PolicyStatus(ctx); return err }},
		{"ImageStatus", func(ctx context.Context, m *Container) error { _, err := m.ImageStatus(ctx, "volume"); return err }},
		{"WaitReplayReady", func(ctx context.Context, m *Container) error { _, err := m.WaitReplayReady(ctx, "volume"); return err }},
		{"WatchImage", func(ctx context.Context, m *Container) error {
			_, err := m.WatchImage(ctx, ceph.WatchConfig{}, "volume")
			return err
		}},
		{"ImageCounters", func(ctx context.Context, m *Container) error { _, err := m.ImageCounters(ctx, "volume"); return err }},
		{"ReceiverStatus", func(ctx context.Context, m *Container) error { _, err := m.ReceiverStatus(ctx); return err }},
		{"WaitReceiverReady", func(ctx context.Context, m *Container) error { _, err := m.WaitReceiverReady(ctx); return err }},
		{"WatchReceivers", func(ctx context.Context, m *Container) error {
			_, err := m.WatchReceivers(ctx, ceph.WatchConfig{})
			return err
		}},
		{"SnapshotCheckpoint", func(ctx context.Context, m *Container) error {
			_, err := m.SnapshotCheckpoint(ctx, "volume", 1)
			return err
		}},
		{"SnapshotCopy", func(ctx context.Context, m *Container) error { _, err := m.SnapshotCopy(ctx, checkpoint); return err }},
		{"Namespace.ImageStatus", func(ctx context.Context, m *Container) error {
			_, err := view(m).ImageStatus(ctx, "volume")
			return err
		}},
		{"Namespace.WaitReplayReady", func(ctx context.Context, m *Container) error {
			_, err := view(m).WaitReplayReady(ctx, "volume")
			return err
		}},
		{"Namespace.WatchImage", func(ctx context.Context, m *Container) error {
			_, err := view(m).WatchImage(ctx, ceph.WatchConfig{}, "volume")
			return err
		}},
		{"Namespace.ReceiverStatus", func(ctx context.Context, m *Container) error { _, err := view(m).ReceiverStatus(ctx); return err }},
		{"Namespace.WaitReceiverReady", func(ctx context.Context, m *Container) error {
			_, err := view(m).WaitReceiverReady(ctx)
			return err
		}},
		{"Namespace.WatchReceivers", func(ctx context.Context, m *Container) error {
			_, err := view(m).WatchReceivers(ctx, ceph.WatchConfig{})
			return err
		}},
	}
	for _, state := range []string{"nil", "closed", "unconfirmed"} {
		for _, call := range calls {
			t.Run(state+"/"+call.name, func(t *testing.T) {
				h := newReceiverHarness(t, "", "", 1)
				m := h.m
				switch state {
				case "nil":
					m = nil
				case "closed":
					m.closed = true
				case "unconfirmed":
					unconfirm(m)
				}
				err := call.call(t.Context(), m)
				if !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("%v", err)
				}
				if n := len(h.source.calls) + len(h.destination.calls); n != 0 {
					t.Errorf("a refused call ran %d commands", n)
				}
			})
		}
	}
}

// Run captures the identities, so a fixture without one is a defect of Run
// that must refuse instead of skipping the check. Only PolicyStatus reads a
// fixture without policy identities, and only one whose Run failed.
func TestMirrorRefusesAMissingSetupIdentity(t *testing.T) {
	operations := map[string]func(context.Context, *Container) error{
		"EnableImage":     func(ctx context.Context, m *Container) error { return m.EnableImage(ctx, "volume") },
		"AddDaemon":       func(ctx context.Context, m *Container) error { _, err := m.AddDaemon(ctx, "new"); return err },
		"RebootstrapPeer": func(ctx context.Context, m *Container) error { _, err := m.RebootstrapPeer(ctx); return err },
		"PolicyStatus":    func(ctx context.Context, m *Container) error { _, err := m.PolicyStatus(ctx); return err },
	}
	for _, missing := range []struct {
		identity, refusal string
		remove            func(*Container)
	}{
		{"pool", "pools were not captured", func(m *Container) { m.pair.poolIdentities = nil }},
		{"policy", "policies were not confirmed", func(m *Container) { m.pair.policyIdentities = nil }},
		{"policy of a failed setup", "policies were not confirmed", func(m *Container) {
			m.pair.policyIdentities, m.receiver.setupConfirmed, m.receiver.peer = nil, false, nil
		}},
		{"cluster", "clusters were not captured", func(m *Container) { m.receiver.clusters = nil }},
	} {
		for name, call := range operations {
			t.Run(missing.identity+"/"+name, func(t *testing.T) {
				h := newReceiverHarness(t, "", "", 0)
				missing.remove(h.m)
				peer := h.m.receiver.peer
				err := call(t.Context(), h.m)
				if missing.identity == "policy of a failed setup" && name == "PolicyStatus" {
					if err != nil {
						t.Fatalf("the policies of a partial setup are unreadable: %v", err)
					}
				} else if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), missing.refusal) {
					t.Fatalf("not refused for the missing identity: %v", err)
				} else if n := len(h.source.calls) + len(h.destination.calls); n != 0 {
					t.Fatalf("a refused call ran %d commands", n)
				}
				if h.m.receiver.peer != peer || len(h.m.roster.daemons) != 0 {
					t.Fatal("a refused call changed the fixture")
				}
				if err := h.m.Terminate(t.Context()); err != nil {
					t.Fatalf("the fixture cannot be closed: %v", err)
				}
			})
		}
	}
}

func TestMonitorRefreshRefusesAChangedLinkWithoutCopying(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*rbdConnectionRefreshFixture)
		changed bool
	}{
		{"pool", func(f *rbdConnectionRefreshFixture) { f.source.poolID++ }, true},
		{"policy", func(f *rbdConnectionRefreshFixture) {
			policy := f.destination.policies["images/ns-b"]
			policy.MirrorUUID = testMirrorUUID("replacement")
			f.destination.policies["images/ns-b"] = policy
		}, true},
		{"site", func(f *rbdConnectionRefreshFixture) { f.source.site = "outside-site" }, true},
		{"malformed policy", func(f *rbdConnectionRefreshFixture) { f.destination.infoOverride = "{" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newRBDConnectionRefreshFixture(t, "ns-a", "ns-b")
			tc.change(fixture)
			copies := 0
			err := fixture.link.refreshRBDMirrorMonitorConfig(t.Context(), func(context.Context, *ceph.Container, testcontainers.Container) error {
				copies++
				return nil
			})
			if copies != 0 || !IsObservationGuard(err) || errors.Is(err, ceph.ErrInvalidRequest) != tc.changed {
				t.Fatalf("%d copies, %v", copies, err)
			}
		})
	}
}
