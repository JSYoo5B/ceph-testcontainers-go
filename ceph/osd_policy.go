package ceph

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// osdMap is the cluster's native OSD map view: the OSD dump and flags, the
// up/in wait, device classes and the cluster FSID the OSDs carry. It holds no
// state and takes no lock; callers keep the topology lock and the OSD registry.
type osdMap struct {
	conn cephConn
}

// OSDState reports authoritative OSDMap state for an owned OSD. Weight is the
// native map reweight in [0,1], not the CRUSH capacity weight. Out OSDs retain
// their containers, identities and data; absence or a replaced UUID is an error.
type OSDState struct {
	ID     int
	UUID   string
	Up, In bool
	Weight float64
}

// OSDFlag is a global OSDMap flag token such as "noout". The constants name
// the flags that override.SetOSDFlag can change. OSDFlags returns the flags that
// the cluster reports, which can include other tokens, so the type stays open: a
// value outside the constants is representable and override.SetOSDFlag refuses
// it at run time.
type OSDFlag string

// The reversible global OSD flags that override.SetOSDFlag accepts. Composite
// pause and irreversible compatibility flags are not among them.
const (
	OSDFlagNoUp        OSDFlag = "noup"
	OSDFlagNoDown      OSDFlag = "nodown"
	OSDFlagNoOut       OSDFlag = "noout"
	OSDFlagNoIn        OSDFlag = "noin"
	OSDFlagNoBackfill  OSDFlag = "nobackfill"
	OSDFlagNoRebalance OSDFlag = "norebalance"
	OSDFlagNoRecover   OSDFlag = "norecover"
	OSDFlagNoScrub     OSDFlag = "noscrub"
	OSDFlagNoDeepScrub OSDFlag = "nodeep-scrub"
	OSDFlagNoSnapTrim  OSDFlag = "nosnaptrim"
	OSDFlagNoAutoscale OSDFlag = "noautoscale"
)

// String returns the native flag token.
func (f OSDFlag) String() string { return string(f) }

type osdPolicySnapshot struct {
	// epoch is the native OSDMap epoch of the dump, 0 when the dump omits it.
	epoch uint64
	flags []string
	osds  map[int]OSDState
}

func (om osdMap) policyDump(ctx context.Context) (osdPolicySnapshot, error) {
	return readOSDPolicyDump(ctx, om.conn.ceph)
}

// decodeOSDPolicyDump decodes the flags and OSDs of the output of osd dump.
func decodeOSDPolicyDump(data []byte) (osdPolicySnapshot, error) {
	dump, err := decodeOSDMap(data)
	if err != nil {
		return osdPolicySnapshot{}, err
	}
	return dump.policy()
}

func (dump nativeOSDMap) policy() (osdPolicySnapshot, error) {
	result := osdPolicySnapshot{osds: make(map[int]OSDState)}
	if dump.Flags == nil || dump.OSDs == nil {
		return result, errors.New("decode native OSDMap state")
	}
	result.epoch = uint64(*dump.Epoch)
	if *dump.Flags != "" {
		result.flags = strings.Split(*dump.Flags, ",")
		for _, flag := range result.flags {
			if flag == "" || strings.TrimSpace(flag) != flag {
				return result, errors.New("invalid native OSDMap flag token")
			}
		}
		slices.Sort(result.flags)
		if len(slices.Compact(slices.Clone(result.flags))) != len(result.flags) {
			return result, errors.New("duplicate native OSDMap flag token")
		}
	}
	for _, osd := range dump.OSDs {
		if osd.ID == nil || *osd.ID < 0 || osd.Up == nil || osd.In == nil || osd.Weight == nil || (*osd.Up != 0 && *osd.Up != 1) || (*osd.In != 0 && *osd.In != 1) || math.IsNaN(*osd.Weight) || math.IsInf(*osd.Weight, 0) || *osd.Weight < 0 || *osd.Weight > 1 {
			return result, errors.New("invalid native OSDMap membership state")
		}
		if _, exists := result.osds[*osd.ID]; exists {
			return result, errors.New("duplicate native OSDMap OSD ID")
		}
		if osd.UUID == nil || *osd.UUID == "" {
			return result, errors.New("missing native OSDMap OSD UUID")
		}
		result.osds[*osd.ID] = OSDState{ID: *osd.ID, UUID: *osd.UUID, Up: *osd.Up == 1, In: *osd.In == 1, Weight: *osd.Weight}
	}
	return result, nil
}

// ownedState resolves id against a native snapshot and the registry.
// The caller holds Container.mu.
func (r *osdRegistry) ownedState(dump osdPolicySnapshot, id int) (OSDState, error) {
	return resolveOwnedOSDState(dump, id, registrationOf(r.get(id)))
}

// waitForPGClean implements the observer wait and is available to cluster startup.
func (c *Container) waitForPGClean(ctx context.Context) error {
	// Each observation is serialized with topology changes and termination
	// without holding the cluster lock across the recovery wait.
	return c.lockedPoll(ctx, func(ctx context.Context) (bool, error, error) {
		s, err := readStatus(ctx, c.conn().ceph)
		if err == nil {
			err = pgsNotClean(s)
		}
		return err == nil, err, nil
	})
}

// pgsNotClean returns why s does not show every PG as active+clean, or nil.
func pgsNotClean(s Status) error {
	if !s.MgrMap.Available {
		return errors.New("no manager is available")
	}
	if s.PGMap.NumPGs == 0 {
		return errors.New("the status has no PGs")
	}
	clean := 0
	for _, state := range s.PGMap.PGsByState {
		if state.StateName != "active+clean" || state.Count <= 0 {
			return fmt.Errorf("the status counts %d PGs as %s", state.Count, state.StateName)
		}
		clean += state.Count
	}
	if clean != s.PGMap.NumPGs {
		return fmt.Errorf("the status counts %d of %d PGs as active+clean", clean, s.PGMap.NumPGs)
	}
	return nil
}
