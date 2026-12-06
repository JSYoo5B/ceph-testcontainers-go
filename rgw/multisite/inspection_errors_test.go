package multisite

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/moby/moby/api/types/container"
)

// inspectionGatewayModel is a reloadGatewayModel whose read number failAt
// returns stateErr (after cancel, when set) or, without an error, no state.
type inspectionGatewayModel struct {
	*reloadGatewayModel
	failAt, reads int
	stateErr      error
	cancel        context.CancelFunc
}

func (m *inspectionGatewayModel) State(ctx context.Context) (*container.State, error) {
	m.reads++
	if m.reads != m.failAt {
		return m.reloadGatewayModel.State(ctx)
	}
	if m.cancel != nil {
		m.cancel()
	}
	if m.stateErr != nil {
		return nil, m.stateErr
	}
	return nil, nil
}

// inspectionPath runs one production path over gateway and returns its
// error.
type inspectionPath struct {
	name   string
	failAt int
	run    func(ctx context.Context, zone *rgwZoneState, topology *rgwZoneTopology) error
}

var inspectionPaths = []inspectionPath{
	{"detach", 1, func(ctx context.Context, zone *rgwZoneState, _ *rgwZoneTopology) error {
		return (&Fixture{}).detachZone(ctx, &rgwZoneState{}, zone)
	}},
	{"period_reload", 1, func(ctx context.Context, zone *rgwZoneState, topology *rgwZoneTopology) error {
		return topology.reloadZoneGateway(ctx, zone)
	}},
	{"metadata_bootstrap", 1, func(ctx context.Context, zone *rgwZoneState, _ *rgwZoneTopology) error {
		master := &rgwZoneState{Zone: Zone{Name: "master", ID: "master-id"}}
		return (&rgwRealmAccess{}).waitZoneMetadataBootstrap(ctx, master, []*rgwZoneState{master, zone})
	}},
	// The initial and stopped-state reads succeed; the read that confirms
	// the generation started after Start fails.
	{"confirm_started_generation", 3, func(ctx context.Context, zone *rgwZoneState, topology *rgwZoneTopology) error {
		if err := gwbase.LockCluster(ctx, zone.cluster); err != nil {
			return err
		}
		defer servicehook.Unlock(zone.cluster)
		return gwbase.RestartTarget{Cluster: zone.cluster, Container: zone.Gateway.Container}.Restart(ctx, gwbase.Restart{Owner: topology})
	}},
}

func inspectionZone(failAt int, stateErr error, cancel context.CancelFunc) (*inspectionGatewayModel, *rgwZoneState, *rgwZoneTopology) {
	m := &inspectionGatewayModel{reloadGatewayModel: &reloadGatewayModel{id: "owned", generation: "initial", running: true}, failAt: failAt, stateErr: stateErr, cancel: cancel}
	zone, topology := reloadZone(m.reloadGatewayModel)
	zone.ID = "zone-id"
	zone.Gateway = &rgw.Gateway{Container: m}
	zone.client = m
	return m, zone, topology
}

// checkInspectionAdmission requires a failed inspection to send no command
// after it, except the restart that already ran before its confirmation,
// which stays recorded for the retry.
func checkInspectionAdmission(t *testing.T, path inspectionPath, m *inspectionGatewayModel, zone *rgwZoneState) {
	t.Helper()
	if m.reads != path.failAt {
		t.Fatalf("reads=%d, want %d", m.reads, path.failAt)
	}
	if path.name == "confirm_started_generation" {
		if m.stops != 1 || m.starts != 1 || !pending(zone) {
			t.Fatalf("unconfirmed restart: stops=%d starts=%d pending=%v", m.stops, m.starts, pending(zone))
		}
		return
	}
	if m.stops != 0 || m.starts != 0 || pending(zone) {
		t.Fatalf("command after a failed inspection: stops=%d starts=%d", m.stops, m.starts)
	}
}

func TestRGWGatewayInspectionErrorsKeepTheirCause(t *testing.T) {
	transport := errors.New("state transport refused")
	causes := []struct {
		name   string
		err    error
		cancel bool
	}{
		{"canceled", context.Canceled, true},
		{"deadline", context.DeadlineExceeded, false},
		{"transport", transport, false},
	}
	for _, path := range inspectionPaths {
		for _, cause := range causes {
			t.Run(path.name+"/"+cause.name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var cancelAtRead context.CancelFunc
				if cause.cancel {
					cancelAtRead = cancel
				}
				m, zone, topology := inspectionZone(path.failAt, fmtStateError(cause.err), cancelAtRead)
				err := path.run(ctx, zone, topology)
				if !errors.Is(err, cause.err) {
					t.Fatalf("inspection cause lost: %v", err)
				}
				checkInspectionAdmission(t, path, m, zone)
			})
		}
	}
}

func fmtStateError(cause error) error {
	return fmt.Errorf("state transport: %w", cause)
}

// A state read without an error but without a usable state is refused as a
// validation failure that wraps no cause.
func TestRGWGatewayInspectionWithoutStateIsRefusedWithoutCause(t *testing.T) {
	for _, path := range inspectionPaths {
		t.Run(path.name, func(t *testing.T) {
			m, zone, topology := inspectionZone(path.failAt, nil, nil)
			err := path.run(t.Context(), zone, topology)
			if err == nil || errors.Unwrap(err) != nil {
				t.Fatalf("missing state: %v", err)
			}
			checkInspectionAdmission(t, path, m, zone)
		})
	}
	for _, unusable := range []string{"paused", "restarting"} {
		t.Run("period_reload/"+unusable, func(t *testing.T) {
			m, zone, topology := inspectionZone(0, nil, nil)
			zone.Gateway = &rgw.Gateway{Container: &unusableGatewayModel{inspectionGatewayModel: m, paused: unusable == "paused"}}
			err := topology.reloadZoneGateway(t.Context(), zone)
			if err == nil || errors.Unwrap(err) != nil {
				t.Fatalf("unusable state: %v", err)
			}
			if m.stops != 0 || m.starts != 0 {
				t.Fatalf("command after an unusable state: stops=%d starts=%d", m.stops, m.starts)
			}
		})
	}
}

// unusableGatewayModel reports a paused or restarting gateway.
type unusableGatewayModel struct {
	*inspectionGatewayModel
	paused bool
}

func (m *unusableGatewayModel) State(context.Context) (*container.State, error) {
	return &container.State{Running: true, Paused: m.paused, Restarting: !m.paused, StartedAt: m.generation}, nil
}
