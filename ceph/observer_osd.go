package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// Observer.OSDStates and the OSD watch compare the native OSDMap with the
// owned OSD registrations. ownedOSDSample takes the topology lock and the
// liveness check, reads one osd dump and copies the registrations under that
// lock; the resolution below runs on the copies without it, so the ownership
// rules can be driven by a decoded dump without a cluster.
// osdRegistry.ownedState and the OSD watch resolve through the same
// functions, so there is one rule for what makes an OSD "owned and
// unchanged".

// osdRegistration is the part of an owned OSD that the observation consults: the
// purge marker and the UUID that registration recorded.
type osdRegistration struct {
	purged     bool
	nativeUUID string
}

// registrationOf copies the registration fields; a nil container has no
// registration, which resolveOwnedOSDState reports as not owned.
func registrationOf(osd *OSDContainer) *osdRegistration {
	if osd == nil {
		return nil
	}
	return &osdRegistration{purged: osd.purged, nativeUUID: osd.nativeUUID}
}

var errUnreadableOSDUUID = errors.New("unreadable native OSD UUID")

// resolveOwnedOSDState returns the native state of one owned OSD. A missing or
// purged registration, an unusable registered UUID, an absent map entry and a
// replaced native UUID are all errors; none is decoded into an empty state.
func resolveOwnedOSDState(dump osdPolicySnapshot, id int, reg *osdRegistration) (OSDState, error) {
	if reg == nil || reg.purged {
		return OSDState{}, fmt.Errorf("osd.%d is not an active owned OSD", id)
	}
	expected, ok := naming.ParseUUID(reg.nativeUUID, naming.AnyNonNilUUID)
	if !ok {
		return OSDState{}, fmt.Errorf("osd.%d registration UUID is unavailable", id)
	}
	state, exists := dump.osds[id]
	if !exists {
		return OSDState{}, fmt.Errorf("owned osd.%d is missing from native OSDMap", id)
	}
	actual, ok := naming.ParseUUID(state.UUID, naming.AnyNonNilUUID)
	if !ok {
		return OSDState{}, fmt.Errorf("native osd.%d: %w", id, errUnreadableOSDUUID)
	}
	if actual != expected {
		return OSDState{}, fmt.Errorf("native osd.%d UUID no longer matches its owned registration", id)
	}
	return state, nil
}

// resolveOwnedOSDStates resolves every owned ID against one dump, sorted by
// native ID. The first unresolved ID fails the whole observation.
func resolveOwnedOSDStates(dump osdPolicySnapshot, owned map[int]*osdRegistration) ([]OSDState, error) {
	states := make([]OSDState, 0, len(owned))
	for id, reg := range owned {
		state, err := resolveOwnedOSDState(dump, id, reg)
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	slices.SortFunc(states, func(a, b OSDState) int { return a.ID - b.ID })
	return states, nil
}

// osdStates implements Observer.OSDStates.
func (c *Container) osdStates(ctx context.Context) ([]OSDState, error) {
	dump, owned, err := c.ownedOSDSample(ctx)
	if err != nil {
		return nil, err
	}
	return resolveOwnedOSDStates(dump, owned)
}

// ownedOSDSample runs one osd dump under the topology lock and copies the
// owned registrations that the same lock protects, so the dump and the
// registry describe one serialized observation. The lock is released before it
// returns; the caller resolves the copies without it.
func (c *Container) ownedOSDSample(ctx context.Context) (osdPolicySnapshot, map[int]*osdRegistration, error) {
	type sample struct {
		dump  osdPolicySnapshot
		owned map[int]*osdRegistration
	}
	s, err := lockedRead(ctx, c, func(ctx context.Context) (sample, error) {
		owned := make(map[int]*osdRegistration, c.fleet.osdHandles.count())
		for id, osd := range c.fleet.osdHandles.each() {
			owned[id] = registrationOf(osd)
		}
		dump, err := readOSDPolicyDump(ctx, c.conn().ceph)
		return sample{dump: dump, owned: owned}, err
	})
	if err != nil {
		return osdPolicySnapshot{}, nil, err
	}
	return s.dump, s.owned, nil
}

func readOSDPolicyDump(ctx context.Context, run cliQuery) (osdPolicySnapshot, error) {
	data, err := run(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return osdPolicySnapshot{osds: make(map[int]OSDState)}, err
	}
	return decodeOSDPolicyDump(data)
}

func readOSDFlags(ctx context.Context, run cliQuery) ([]OSDFlag, error) {
	dump, err := readOSDPolicyDump(ctx, run)
	if err != nil {
		return nil, err
	}
	flags := make([]OSDFlag, len(dump.flags))
	for i, flag := range dump.flags {
		flags[i] = OSDFlag(flag)
	}
	return flags, nil
}
