package override

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
)

// BlocklistHandle owns one newly added exact client-session entry. Address
// includes a nonzero nonce, so two clients on one host remain distinct. Copies
// share restoration state. Removing the entry restores OSDMap admission; session
// recovery depends on the client library and callers may need to reconnect.
// External blocklist edits must not race helpers.
//
// AddBlocklist returns a non-nil handle for every outcome. A handle of a call
// that was refused or never applied owns nothing: its Restore returns nil, takes
// no lock and never reports a restoration. A handle returned together with an
// error for an uncertain outcome is real and keeps restoration ownership. The zero value
// is unavailable, and its Restore returns an error.
type BlocklistHandle struct {
	owner   *ceph.Container
	address string
	state   *blocklistState
}

type blocklistState struct {
	lifecycle
	until time.Time
	known bool
}

// Address returns the exact client session that the handle fences, as
// AddBlocklist canonicalized it: the IP, port and nonce without a protocol
// type. A call refused before the address was accepted returns the address as
// the caller passed it.
//
//purpose:observation
func (h *BlocklistHandle) Address() string {
	if h == nil {
		return ""
	}
	return h.address
}

// notApplied returns the handle of a call that changed nothing.
func notApplied(address string, cause error) (*BlocklistHandle, error) {
	return &BlocklistHandle{address: address, state: &blocklistState{lifecycle: lifecycle{refused: cause}}}, cause
}

// AddBlocklist fences a specific native session for a positive duration
// of at least one second. Use librados GetAddrs (or its equivalent) after connect.
// A v1/v2 address vector is accepted only when every entry denotes the same IP,
// port and nonce; otherwise select one address explicitly. Protocol types become
// native ANY entries. Bare IPs, CIDRs, nonce zero and existing entries are refused.
//
// The handle is non-nil for every outcome. A refusal returns a not-applied handle
// whose Restore is a no-op (see BlocklistHandle). A nil cluster is refused with
// ceph.ErrInvalidRequest and Op "override.AddBlocklist".
//
// The handle is retained on uncertain command/readback failure. Restore checks
// its captured expiration before removal, preserving outside renewal. An unknown
// readback cannot authorize removal of a present entry; inspect native state or
// terminate the disposable cluster. Natural expiry is reconciled as absence.
//
// Take the address from the client after it connects (librados rados_getaddrs,
// go-ceph Conn.GetAddrs), from ceph.Observer.ObjectWatchers, from an RBD lock
// owner (rbd.ImageClients) or from a CephFS session. An existing entry is
// never renewed or adopted. The fenced session's operations fail (ESHUTDOWN in
// librados) while another session from the same host keeps working;
// ceph.Observer.BlocklistEntries shows the entry and its expiry. With librados
// both the existing session and a new connection recover after Restore.
//
// Outcomes, as the handle it returns and the error:
//   - Entry added and read back: real handle; nil.
//   - Nil cluster: not applied handle; ceph.ErrInvalidRequest, Op
//     override.AddBlocklist.
//   - Invalid address: not applied handle; ceph.ErrInvalidRequest.
//   - Duration below one second: not applied handle; plain error.
//   - Context already ended, or ended while waiting for the topology lock: not
//     applied handle; the context error.
//   - Terminated cluster or no control container: not applied handle; the
//     cluster's own error.
//   - This session is already held by another handle: not applied handle;
//     plain error.
//   - The native blocklist cannot be read before the add: not applied handle
//     (reservation released); the native error.
//   - The session already has a native entry: not applied handle (reservation
//     released); ceph.ErrInvalidRequest.
//   - The add or the readback after it fails: real handle (uncertain); the
//     joined errors.
//   - The add succeeds but no entry is stored: real handle (uncertain); plain
//     error.
//
//purpose:condition
func AddBlocklist(ctx context.Context, c *ceph.Container, address string, duration time.Duration) (*BlocklistHandle, error) {
	const op = "override.AddBlocklist"
	if c == nil {
		return notApplied(address, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the cluster is nil")})
	}

	normalized, err := overridehook.NormalizeBlocklistSession(address)
	if err != nil {
		return notApplied(address, err)
	}
	address = normalized
	if duration < time.Second {
		return notApplied(address, errors.New("client blocklist duration must be at least one second"))
	}
	return applyOverride(ctx, c, func(err error) (*BlocklistHandle, error) { return notApplied(address, err) },
		func() (*BlocklistHandle, error) { return addBlocklistLocked(ctx, c, address, duration) })
}

// addBlocklistLocked runs the apply with the cluster mutex held.
func addBlocklistLocked(ctx context.Context, c *ceph.Container, address string, duration time.Duration) (*BlocklistHandle, error) {
	return applyLocked(ctx, c, protocol{kind: overridehook.Blocklist}, address,
		func(err error) (*BlocklistHandle, error) { return notApplied(address, err) }, func(ctx context.Context, token overridehook.Token) (*BlocklistHandle, func() error, error) {
			entries, err := overridehook.BlocklistEntries(ctx, c)
			if err != nil {
				return nil, nil, err
			}
			if findBlocklistEntry(entries, address) != nil {
				return nil, nil, overridehook.Invalid(errors.New("client session already has a native blocklist entry; refusing to renew or adopt it"))
			}
			handle := &BlocklistHandle{owner: c, address: address, state: &blocklistState{lifecycle: lifecycle{token: token}}}
			// Tracked before the command: an uncertain add still needs Restore.
			return handle, func() error {
				setErr := handle.state.command.Record(overridehook.BlocklistAdd(ctx, c, address, duration))
				return handle.state.readback(ctx, 5*time.Second, setErr, func(readCtx context.Context) error {
					entries, readErr := overridehook.BlocklistEntries(readCtx, c)
					if readErr == nil {
						if current := findBlocklistEntry(entries, address); current != nil {
							handle.state.until, handle.state.known = current.Until, true
						}
					}
					if setErr != nil || readErr != nil {
						return readErr
					}
					if !handle.state.known {
						return errors.New("client blocklist add returned success without a stored entry")
					}
					return nil
				})
			}, nil
		})
}

// Restore removes only this newly created exact entry. Prior native entries and
// ranges are preserved. A changed expiration is an outside edit and is refused.
// Lost removal replies can be retried; after confirmed absence copies are no-ops.
// A handle of a call that was not applied returns nil without taking a lock.
// A cluster that has been terminated refuses the restore with the error of an
// operation on a terminated cluster, and the entry stays registered. A context
// that ends before the topology lock is free returns the context error, and the
// entry stays registered.
//
// A canceled call leaves its native write running under a separate bounded
// wait. Restore waits for its terminal reply before reconciling state.
// If transport failure or that bound loses completion evidence, Restore keeps
// ownership and returns an error; terminate the disposable cluster in that case.
//
//purpose:condition,lifetime
func (h *BlocklistHandle) Restore(ctx context.Context) error {
	if h == nil {
		return errors.New("client blocklist override is unavailable")
	}
	var l *lifecycle
	if h.state != nil {
		l = &h.state.lifecycle
	}
	return l.restore(ctx, h.owner, protocol{kind: overridehook.Blocklist}, "client blocklist", h.restoreLocked)
}

func (h *BlocklistHandle) restoreLocked(ctx context.Context, c *ceph.Container) error {
	return h.state.lifecycle.restoreLocked(ctx, c, protocol{kind: overridehook.Blocklist}, "client blocklist", func(ctx context.Context) error {
		entries, err := overridehook.BlocklistEntries(ctx, c)
		if err != nil {
			return err
		}
		current := findBlocklistEntry(entries, h.address)
		if current == nil {
			return nil
		}
		if !h.state.known {
			return errors.New("client blocklist apply readback was unavailable; inspect native state or terminate the cluster")
		}
		if !current.Until.Equal(h.state.until) {
			return overridehook.Invalid(errors.New("client blocklist entry changed outside this override; refusing removal"))
		}
		if err := h.state.command.Record(overridehook.BlocklistRemove(ctx, c, h.address)); err != nil {
			return err
		}
		entries, err = overridehook.BlocklistEntries(ctx, c)
		if err != nil {
			return err
		}
		if findBlocklistEntry(entries, h.address) != nil {
			return errors.New("client blocklist removal readback still contains the entry")
		}

		return nil
	})
}

// BlocklistEntryState compares the native listing with the entry that a
// handle added.
type BlocklistEntryState string

const (
	// BlocklistEntryUnknown is the zero value, returned with every error: the
	// comparison established nothing, not even absence.
	BlocklistEntryUnknown BlocklistEntryState = ""
	// BlocklistEntryUnchanged means that the listing has the exact address
	// with the expiration read back after the add.
	BlocklistEntryUnchanged BlocklistEntryState = "unchanged"
	// BlocklistEntryAbsent means that the listing does not have the exact
	// address. It does not tell natural expiry from an explicit removal.
	BlocklistEntryAbsent BlocklistEntryState = "absent"
	// BlocklistEntryChanged means that the listing has the exact address with
	// another expiration: something outside the handle renewed or replaced it.
	BlocklistEntryChanged BlocklistEntryState = "changed"
)

// BlocklistStatus is one comparison of a handle's entry with the native
// listing. It is MON map evidence. It does not show that an OSD has received
// the map or why a client request failed.
type BlocklistStatus struct {
	State BlocklistEntryState
	// OriginalUntil is the MON's expiration read back after the add.
	OriginalUntil time.Time
	// CurrentUntil is the listed expiration of the exact address, and zero
	// while State is BlocklistEntryAbsent.
	CurrentUntil time.Time
}

// Status compares the entry that this handle added with a fresh listing of
// its cluster. Only the exact IP, port and nonce count: another nonce or a
// range that covers the address does not. An outside removal followed by an
// add with the same expiration cannot be told from the original entry. An add
// of an address that is still listed leaves its expiration as it is, so the
// entry stays unchanged.
//
// Status changes nothing. It keeps the reservation and the captured
// expiration, so Restore still refuses an entry that Status reports as
// changed, and an absent entry stays reserved until Restore.
//
// Every error comes with BlocklistEntryUnknown:
//   - A handle of a call that was not applied, or a handle or copy whose
//     Restore succeeded, is refused with ceph.ErrInvalidRequest. A restored
//     handle established absence only when it was restored; a later entry on
//     the same address is not its own.
//   - An add whose expiration was never read back has nothing to compare with.
//   - A canceled add that is still running is awaited while ctx allows. If its
//     completion evidence was lost, the error persists.
//   - A failed or malformed listing, a terminated cluster and an ended context
//     return their own errors.
//
// Waiting for the topology lock ends with ctx. The operation after it is also
// bounded by the cluster's startup timeout.
//
//purpose:observation
func (h *BlocklistHandle) Status(ctx context.Context) (BlocklistStatus, error) {
	if h == nil || h.state == nil {
		return BlocklistStatus{}, errors.New("client blocklist override is unavailable")
	}
	if h.state.refused != nil {
		return BlocklistStatus{}, overridehook.Invalid(errors.New("client blocklist was not applied; the handle has no entry to observe"))
	}
	if h.owner == nil {
		return BlocklistStatus{}, errors.New("client blocklist override is unavailable")
	}
	var status BlocklistStatus
	err := overridehook.WithTopology(ctx, h.owner, func() (err error) {
		status, err = h.statusLocked(ctx)
		return err
	})
	return status, err
}

// statusLocked runs the comparison with the cluster mutex held, as Restore
// does, so copies and a concurrent Restore see one ownership state.
func (h *BlocklistHandle) statusLocked(ctx context.Context) (BlocklistStatus, error) {
	if h.state.restored {
		return BlocklistStatus{}, overridehook.Invalid(errors.New("client blocklist was restored; the handle has no entry to observe"))
	}
	if err := overridehook.Ready(h.owner); err != nil {
		return BlocklistStatus{}, err
	}
	if !overridehook.Tracks(h.owner, h.state.token) {
		return BlocklistStatus{}, errors.New("client blocklist override is not tracked by this cluster")
	}
	ctx, cancel := operationDeadline(ctx, h.owner)
	defer cancel()
	if err := h.state.command.Wait(ctx); err != nil {
		return BlocklistStatus{}, err
	}
	if !h.state.known {
		return BlocklistStatus{}, errors.New("client blocklist apply readback was unavailable; there is no original expiration to compare")
	}
	entries, err := overridehook.BlocklistEntries(ctx, h.owner)
	if err != nil {
		return BlocklistStatus{}, err
	}
	status := BlocklistStatus{State: BlocklistEntryAbsent, OriginalUntil: h.state.until}
	if current := findBlocklistEntry(entries, h.address); current != nil {
		status.State, status.CurrentUntil = BlocklistEntryChanged, current.Until
		if current.Until.Equal(h.state.until) {
			status.State = BlocklistEntryUnchanged
		}
	}
	return status, nil
}

func findBlocklistEntry(entries []ceph.BlocklistEntry, address string) *ceph.BlocklistEntry {
	for _, entry := range entries {
		if !entry.Range && entry.Address == address {
			return &entry
		}
	}
	return nil
}
