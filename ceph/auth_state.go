package ceph

import (
	"maps"
	"slices"

	"github.com/testcontainers/testcontainers-go"
)

// authState holds the records that the calls changing an auth entry keep
// between calls, for clients and for daemons.
//
// The records have no lock of their own: Container.mu guards every part. The
// methods therefore say "mu held", and the caller either takes
// Container.mu itself or is a helper whose doc comment names that contract.
// The set of those helpers is pinned by the guards in auth_state_test.go, which
// also check that no field is used outside this type, that the methods call
// nothing that locks, and that the type adds no mutex.
//
// authFence values and clientRevocationState values are handed out as
// pointers, and the caller changes them in place under the same lock.
type authState struct {
	// fences records, per auth entity (a client or a daemon), what an
	// earlier RotateKey or client key change left uncertain.
	fences map[string]*authFence
	// secrets holds every client key that the module generated or confirmed,
	// old and attempted ones included, for diagnostics to redact.
	secrets map[string]bool
	// keys holds, per client identity that this cluster created, the key that
	// the module last confirmed for it. A descriptor with another key, or of a
	// deleted identity, is stale, also when it is a copy.
	keys map[string]string
	// strays holds, per control container, files with keys that earlier auth
	// calls could not remove for sure; later ones remove them. A file whose
	// copy failed stays listed, as true, because Docker may still write it.
	// The container is part of the record, because the first AddMonitor gives
	// the cluster another control container.
	strays map[testcontainers.Container]map[string]bool
	// revocations holds, per client entity, the state of the temporary
	// revocation that has removed it until its Restore.
	revocations map[string]*clientRevocationState
}

// fence returns the fence of entity, or nil. mu held.
func (a *authState) fence(entity string) *authFence { return a.fences[entity] }

// fenceFor returns the fence of entity and creates it when it is missing.
// mu held.
func (a *authState) fenceFor(entity string) *authFence {
	if a.fences == nil {
		a.fences = make(map[string]*authFence)
	}
	fence := a.fences[entity]
	if fence == nil {
		fence = &authFence{}
		a.fences[entity] = fence
	}
	return fence
}

// dropFence forgets the fence of entity. mu held.
func (a *authState) dropFence(entity string) { delete(a.fences, entity) }

// confirmedKey returns the key that the module last confirmed for the client
// identity, and whether the identity is known. mu held.
func (a *authState) confirmedKey(entity string) (string, bool) {
	key, ok := a.keys[entity]
	return key, ok
}

// confirmKey records the key that the module confirmed for a client identity,
// or "" for a deleted one. A key is also kept for redaction. mu held.
func (a *authState) confirmKey(entity, key string) {
	if key == "" {
		delete(a.keys, entity)
		return
	}
	if a.keys == nil {
		a.keys = make(map[string]string)
	}
	a.keys[entity] = key
	a.addSecret(key)
}

// addSecret keeps a client key for diagnostics to redact, also after the key
// was replaced or deleted, since copies of it may remain. mu held.
func (a *authState) addSecret(key string) {
	if key == "" {
		return
	}
	if a.secrets == nil {
		a.secrets = make(map[string]bool)
	}
	a.secrets[key] = true
}

// secretValues returns every kept client key, sorted. mu held.
func (a *authState) secretValues() []string { return slices.Sorted(maps.Keys(a.secrets)) }

// addStray records a file with a key in ctr for later removal; copying means
// that Docker may still write it. mu held.
func (a *authState) addStray(ctr testcontainers.Container, path string, copying bool) {
	if a.strays == nil {
		a.strays = make(map[testcontainers.Container]map[string]bool)
	}
	if a.strays[ctr] == nil {
		a.strays[ctr] = make(map[string]bool)
	}
	a.strays[ctr][path] = a.strays[ctr][path] || copying
}

// strayContainers returns the containers with files that earlier calls could
// not remove. mu held.
func (a *authState) strayContainers() []testcontainers.Container {
	return slices.Collect(maps.Keys(a.strays))
}

// strayPaths returns the files in ctr that earlier calls could not remove,
// sorted. mu held.
func (a *authState) strayPaths(ctr testcontainers.Container) []string {
	return slices.Sorted(maps.Keys(a.strays[ctr]))
}

// forgetRemovedStrays forgets the files in ctr that a removal confirmed, which
// are all but those whose copy may still complete. mu held.
func (a *authState) forgetRemovedStrays(ctr testcontainers.Container) {
	maps.DeleteFunc(a.strays[ctr], func(_ string, copying bool) bool { return !copying })
	if len(a.strays[ctr]) == 0 {
		delete(a.strays, ctr)
	}
}

// dropStrays forgets every file in ctr, which no longer exists. mu held.
func (a *authState) dropStrays(ctr testcontainers.Container) { delete(a.strays, ctr) }

// revocation returns the temporary revocation of entity, or nil. mu held.
func (a *authState) revocation(entity string) *clientRevocationState {
	return a.revocations[entity]
}

// setRevocation records the temporary revocation of entity. mu held.
func (a *authState) setRevocation(entity string, state *clientRevocationState) {
	if a.revocations == nil {
		a.revocations = make(map[string]*clientRevocationState)
	}
	a.revocations[entity] = state
}

// dropRevocation forgets the temporary revocation of entity. mu held.
func (a *authState) dropRevocation(entity string) { delete(a.revocations, entity) }

// dropRevocationIf forgets the revocation of entity when it is state. mu held.
func (a *authState) dropRevocationIf(entity string, state *clientRevocationState) {
	if a.revocations[entity] == state {
		delete(a.revocations, entity)
	}
}

// authLedger runs the native auth changes whose outcome the records track:
// the creation of a client identity, its key, caps, revocation, restoration
// and removal changes, their settling, and the daemon key rotation with its
// handoff to keyring files. It owns the records and the daemon exec runner
// (authLedgerState, held in Container.ledger) and binds them to the command
// transport; only its methods change the records.
//
// Every method needs Container.mu held, the lock that guards the records, for
// the whole call; the guards in auth_state_test.go prove that for each
// caller. A ledger is obtained only through Container.authLedger. Container
// and the descriptor methods keep what decides whether a call may run at all:
// the topology lock, the closed flag, the operation timeout and whether a
// descriptor or daemon handle is an active one of this cluster.
type authLedger struct {
	*authLedgerState
	conn cephConn
	// label names the supervised commands of the calls in errors.
	label string
}

// authLedgerState is the auth state that authLedger owns. Container holds it
// as the field ledger, whose whole value only authLedger's constructor names.
type authLedgerState struct {
	// authRecords holds the records of the calls that change an auth entry;
	// see authState for what guards them.
	authRecords authState
	// daemonExecs runs RotateKey's commands in daemon containers through the
	// Docker exec API; see daemonExecutor. It has no lock: it is set before
	// the cluster is shared and never changes.
	daemonExecs daemonExecutor
}

// addAuthStray records a file with a key in the container ctr that a caller
// outside the ledger could not remove for sure, so that later auth calls
// remove it; see authState.addStray. The caller holds c.mu.
func (c *Container) addAuthStray(ctr testcontainers.Container, path string, copying bool) {
	c.authLedger().authRecords.addStray(ctr, path, copying)
}

// authChangeLabel names the supervised commands of an auth change in errors.
// RotateKey replaces it with its own.
const authChangeLabel = "auth change"

// authLedger returns the ledger of the cluster's auth records. The caller
// holds c.mu while it uses the ledger.
func (c *Container) authLedger() authLedger {
	return authLedger{authLedgerState: &c.ledger, conn: c.conn(), label: authChangeLabel}
}
