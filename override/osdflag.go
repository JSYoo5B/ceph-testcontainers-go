package override

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
)

// supportedOSDFlags are the reversible global flags that SetOSDFlag accepts:
// the ceph.OSDFlag constants. Composite pause and irreversible compatibility
// flags are not among them.
var supportedOSDFlags = []ceph.OSDFlag{
	ceph.OSDFlagNoUp, ceph.OSDFlagNoDown, ceph.OSDFlagNoOut, ceph.OSDFlagNoIn,
	ceph.OSDFlagNoBackfill, ceph.OSDFlagNoRebalance, ceph.OSDFlagNoRecover,
	ceph.OSDFlagNoScrub, ceph.OSDFlagNoDeepScrub, ceph.OSDFlagNoSnapTrim,
	ceph.OSDFlagNoAutoscale,
}

// OSDFlagHandle manages restoration of one global or individual OSDMap flag, retaining
// prior state and ownership even when application is uncertain. Copies share
// lifecycle state.
// Restore explicitly when the condition should end; termination disposes of
// the entire OSDMap. A non-nil handle returned with an error for an uncertain
// outcome remains tracked and must be restored or the cluster terminated.
// Unrelated flags are never changed.
//
// SetOSDFlag returns a non-nil handle for every outcome. A handle of a call
// that was refused or never applied owns nothing: its Restore returns nil,
// takes no lock and never reports a restoration. The zero value is
// unavailable, and its Restore returns an error.
type OSDFlagHandle struct {
	owner *ceph.Container
	flag  ceph.OSDFlag
	state *osdFlagState
}

type osdFlagState struct {
	target *individualOSD
	lifecycle
	previous, applied bool
}

// notAppliedOSDFlag returns the handle of a call that changed nothing.
func notAppliedOSDFlag(flag ceph.OSDFlag, cause error) (*OSDFlagHandle, error) {
	return &OSDFlagHandle{flag: flag, state: &osdFlagState{lifecycle: lifecycle{refused: cause}}}, cause
}

// SetOSDFlag changes one reversible global flag while remembering its
// prior state. Supported flags are the ceph.OSDFlag constants:
// ceph.OSDFlagNoUp, ceph.OSDFlagNoDown, ceph.OSDFlagNoOut, ceph.OSDFlagNoIn,
// ceph.OSDFlagNoBackfill, ceph.OSDFlagNoRebalance, ceph.OSDFlagNoRecover,
// ceph.OSDFlagNoScrub, ceph.OSDFlagNoDeepScrub, ceph.OSDFlagNoSnapTrim and
// ceph.OSDFlagNoAutoscale. Any other value, including an untyped string
// constant that names another flag, is refused with an error. Composite pause
// and irreversible compatibility flags are excluded. Overlapping handles for a
// flag are refused. External edits to the same flag must not race
// apply/restore: a boolean flag has no generation and Ceph provides no CAS.
//
// The handle is non-nil for every outcome. A refusal returns a not-applied
// handle whose Restore is a no-op (see OSDFlagHandle). A nil cluster is
// refused with ceph.ErrInvalidRequest and Op "override.SetOSDFlag". A
// handle returned together with an error for an uncertain outcome is real and
// keeps restoration ownership.
//
// Outcomes, as the handle it returns and the error:
//   - Flag set or cleared and read back: real handle; nil.
//   - Flag already in the requested state: real handle (a lease without a
//     write); nil.
//   - Nil cluster: not applied handle; ceph.ErrInvalidRequest, Op
//     override.SetOSDFlag.
//   - Unsupported flag: not applied handle; plain error.
//   - Context already ended, or ended while waiting for the topology lock: not
//     applied handle; the context error.
//   - Terminated cluster or no control container: not applied handle; the
//     cluster's own error.
//   - This flag is already held by another handle: not applied handle; plain
//     error.
//   - The native OSDMap cannot be read before the write: not applied handle
//     (reservation released); the native error.
//   - The write or the readback after it fails: real handle (uncertain); the
//     error.
//
//purpose:condition
func SetOSDFlag(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag, enabled bool) (*OSDFlagHandle, error) {
	const op = "override.SetOSDFlag"
	if c == nil {
		return notAppliedOSDFlag(flag, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the cluster is nil")})
	}

	if !slices.Contains(supportedOSDFlags, flag) {
		return notAppliedOSDFlag(flag, errors.New("unsupported reversible global OSD flag"))
	}
	return applyFlag(ctx, c, flag, enabled, nil)
}

func applyFlag(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag, enabled bool, target *individualOSD) (*OSDFlagHandle, error) {
	return applyOverride(ctx, c, func(err error) (*OSDFlagHandle, error) { return notAppliedOSDFlag(flag, err) },
		func() (*OSDFlagHandle, error) { return setOSDFlagLocked(ctx, c, flag, enabled, target) })
}

// setOSDFlagLocked runs the apply with the cluster mutex held.
func setOSDFlagLocked(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag, enabled bool, target *individualOSD) (*OSDFlagHandle, error) {
	key := string(flag)
	if target != nil {
		key = "osd." + strconv.Itoa(target.id) + "/" + key
	}
	return applyLocked(ctx, c, overridehook.OSDFlag, key,
		func(err error) (*OSDFlagHandle, error) { return notAppliedOSDFlag(flag, err) }, func(ctx context.Context, token overridehook.Token) (*OSDFlagHandle, func() error, error) {
			current, err := target.read(ctx, c, flag)
			if err != nil {
				return nil, nil, err
			}
			change := &OSDFlagHandle{owner: c, flag: flag, state: &osdFlagState{target: target, previous: current, applied: enabled, lifecycle: lifecycle{token: token}}}
			return change, func() error {
				if change.state.previous == enabled {
					return nil
				}
				if err := change.state.command.Record(target.write(ctx, c, flag, enabled)); err != nil {
					return err
				}
				current, err = target.read(ctx, c, flag)
				if err != nil {
					return err
				}
				if current != enabled {
					return errors.New("OSD flag readback differs from requested state")
				}
				return nil
			}, nil
		})
}

// Restore returns only this flag to its original state. It is idempotent and
// waits for earlier native completion before another mutation. A no-op
// lease refuses an outside change rather than overwriting it. Outside writes
// indistinguishable from applied/prior boolean states cannot be detected.
// A handle of a call that was not applied returns nil without taking a lock.
// A cluster that has been terminated refuses the restore with the error of an
// operation on a terminated cluster, and the flag stays registered. A context
// that ends before the topology lock is free returns the context error, and the
// flag stays registered.
//
// A canceled call leaves its native write running under a separate bounded
// wait. Restore waits for its terminal reply before reconciling state.
// If transport failure or that bound loses completion evidence, Restore keeps
// ownership and returns an error; terminate the disposable cluster in that case.
//
//purpose:condition,lifetime
func (change *OSDFlagHandle) Restore(ctx context.Context) error {
	if change == nil {
		return errors.New("OSD flag override is unavailable")
	}
	var l *lifecycle
	if change.state != nil {
		l = &change.state.lifecycle
	}
	return l.restore(ctx, change.owner, overridehook.OSDFlag, "OSD flag", change.restoreLocked)
}

func (change *OSDFlagHandle) restoreLocked(ctx context.Context, c *ceph.Container) error {
	return change.state.lifecycle.restoreLocked(ctx, c, "OSD flag", overridehook.OSDFlag, func(ctx context.Context) error {
		target := change.state.target
		current, err := target.read(ctx, c, change.flag)
		if err != nil {
			return err
		}

		if current == change.state.previous {
			return nil
		}
		if current != change.state.applied {
			return overridehook.Invalid(errors.New("OSD flag changed outside this override; refusing restoration"))
		}
		if err := change.state.command.Record(target.write(ctx, c, change.flag, change.state.previous)); err != nil {
			return err
		}
		current, err = target.read(ctx, c, change.flag)
		if err != nil {
			return err
		}
		if current != change.state.previous {
			return errors.New("OSD flag restoration readback differs from original state")
		}

		return nil
	})
}

// SetIndividualOSDNoOut leases the explicit noout bit on one owned OSD.
// It follows SetOSDFlag's refusal and cleanup rules. Restore verifies the
// cluster and OSD identity. Serialize external edits and replacements.
//
//purpose:condition
func SetIndividualOSDNoOut(ctx context.Context, c *ceph.Container, id int) (*OSDFlagHandle, error) {
	return setIndividualOSDFlag(ctx, c, id, ceph.OSDFlagNoOut)
}

// SetIndividualOSDFlag sets the explicit noout bit on one owned OSD.
// Only ceph.OSDFlagNoOut is supported. An existing bit is leased without
// writing. Global and inherited effects do not count as an explicit bit.
// The handle follows SetOSDFlag's refusal, uncertainty and cleanup rules.
// Restore checks the original FSID, ID and UUID before changing the bit.
// Serialize external edits and replacements with both operations. The
// monitor accepts a numeric ID without an expected UUID or generation.
//
// Deprecated: As of v1.3.0, use SetIndividualOSDNoOut.
//
//purpose:condition
func SetIndividualOSDFlag(ctx context.Context, c *ceph.Container, id int, flag ceph.OSDFlag) (*OSDFlagHandle, error) {
	return setIndividualOSDFlag(ctx, c, id, flag)
}
func setIndividualOSDFlag(ctx context.Context, c *ceph.Container, id int, flag ceph.OSDFlag) (*OSDFlagHandle, error) {
	if c == nil || id < 0 || flag != ceph.OSDFlagNoOut {
		return notAppliedOSDFlag(flag, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "override.SetIndividualOSDFlag", Err: errors.New("expected a cluster, an owned OSD ID and noout")})
	}
	return applyFlag(ctx, c, flag, true, &individualOSD{id: id})
}

type individualOSD struct {
	id         int
	fsid, uuid string
}

// A nil target selects the global flag.
func (target *individualOSD) read(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag) (bool, error) {
	if target == nil {
		flags, err := overridehook.OSDMapFlags(ctx, c)
		return slices.Contains(flags, string(flag)), err
	}
	fsid, uuid, set, err := overridehook.IndividualNoOut(ctx, c, target.id)
	if err != nil {
		return false, err
	}
	return set, target.bind(fsid, uuid)
}

func (target *individualOSD) bind(fsid, uuid string) error {
	if target.uuid != "" && (target.uuid != uuid || target.fsid != fsid) {
		return overridehook.Invalid(errors.New("individual noout target changed"))
	}
	target.uuid, target.fsid = uuid, fsid
	return nil
}

func (target *individualOSD) write(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag, enabled bool) error {
	if target == nil {
		return overridehook.SetOSDFlag(ctx, c, flag, enabled)
	}
	return overridehook.SetIndividualNoOut(ctx, c, target.id, enabled)
}
