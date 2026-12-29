// Package overridehook gives the override package the parts of a
// ceph.Container that are not public API: the cluster's registry of held
// overrides, its mutex and one typed operation per
// native command. Package ceph registers them in internal/hookreg when it is
// initialized.
//
// The seam is typed on purpose. It has no raw executor: there is no method
// that runs an arbitrary Ceph command, and none that returns the cluster
// mutex, the keyring, the configuration bytes or a control container.
//
// Lock rules: Reserve, Settle, Release, Tracks, Ready, MGRConfigTargets and
// the native operations need the cluster mutex, held through WithTopology,
// with two exceptions: OpenDebugTarget waits for the mutex itself and holds
// none when it returns, and a DebugTarget takes it for each of its methods.
// Terminated, StartupTimeout, CheckConfigAllowed, MessengerPolicySettings,
// DebugWindowRegistry and the pure checks and normalizations need none. A
// function passed to WithTopology must not call a public ceph.Container
// method that takes the cluster mutex and returns before the hook unlocks.
package overridehook

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
)

// Kind names one kind of override that a cluster tracks.
type Kind string

const (
	// Blocklist tracks one client blocklist entry per exact session. The
	// registry only records it for overlap and identity: Terminate does not
	// undo it, the entry ends with the cluster.
	Blocklist Kind = "Blocklist"
	// OSDFlag tracks global flags by token and individual flags by OSD ID
	// and token. A global and an individual flag can share the same token.
	// Terminate leaves both in place. The OSDMap ends with the cluster.
	OSDFlag Kind = "OSDFlag"
	// MGRModule tracks the override of one MGR module per module name. The
	// registry only records it for overlap and identity: Terminate does not
	// undo it, the module state ends with the cluster.
	MGRModule Kind = "MGRModule"
	// FullRatios tracks the one override of the three OSDMap thresholds. The
	// registry only records it for overlap and identity: Terminate does not
	// undo it.
	FullRatios Kind = "FullRatios"
	// Config tracks one central configuration database entry per section,
	// mask and option. The registry only records it for overlap and
	// identity: Terminate does not undo it, the database ends with the
	// cluster.
	Config Kind = "Config"
)

// Token identifies one reservation. Only the token that a key still maps to
// settles, releases or is tracked, so a stale handle cannot release its
// successor.
type Token struct{ entry any }

type hooks interface {
	WithTopology(ctx context.Context, c *ceph.Container, fn func() error) error
	Ready(c *ceph.Container) error
	StartupTimeout(c *ceph.Container) time.Duration
	Terminated() error
	Invalid(err error) error
	Reserve(ctx context.Context, c *ceph.Container, kind, key string) (any, error)
	Settle(c *ceph.Container, token any, handle any) (bool, error)
	Release(c *ceph.Container, token any) bool
	Tracks(c *ceph.Container, token any) bool
	NormalizeBlocklistSession(address string) (string, error)
	BlocklistEntries(ctx context.Context, c *ceph.Container) ([]ceph.BlocklistEntry, error)
	BlocklistAdd(ctx context.Context, c *ceph.Container, address string, duration time.Duration) error
	BlocklistRemove(ctx context.Context, c *ceph.Container, address string) error
	OpenDebugTarget(ctx context.Context, c *ceph.Container, daemon string) (any, error)
	DebugWindows(c *ceph.Container) any
	CheckDebugGeneration(gen hookreg.DebugGeneration, err error, wantIdentity, daemon string) (changed bool, _ error)
	IndividualNoOut(ctx context.Context, c *ceph.Container, id int) (string, string, bool, error)
	SetIndividualNoOut(ctx context.Context, c *ceph.Container, id int, enabled bool) error
	OSDMapFlags(ctx context.Context, c *ceph.Container) ([]string, error)
	SetOSDFlag(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag, enabled bool) error
	ValidMGRModuleName(name string) bool
	MGRModulesSnapshot(ctx context.Context, c *ceph.Container) ([]ceph.MGRModuleState, uint64, error)
	WaitMGRModuleMembership(ctx context.Context, c *ceph.Container, name string, enabled, alwaysOn bool, replaced uint64) error
	SetMGRModule(ctx context.Context, c *ceph.Container, name string, enabled bool) error
	ProtectMGRModule(ctx context.Context, c *ceph.Container, name string) error
	OpenFullRatios(ctx context.Context, c *ceph.Container) (any, error)
	NormalizeConfigSetting(setting ceph.ConfigSetting) (ceph.ConfigSetting, error)
	CheckConfigAllowed(c *ceph.Container, setting ceph.ConfigSetting) error
	ConfigKey(setting ceph.ConfigSetting) string
	ConfigWho(setting ceph.ConfigSetting) string
	ConfigEntries(ctx context.Context, c *ceph.Container, pendingName string) ([]ceph.ConfigEntry, error)
	ConfigSet(ctx context.Context, c *ceph.Container, setting ceph.ConfigSetting, value string) error
	ConfigSetEmpty(ctx context.Context, c *ceph.Container, setting ceph.ConfigSetting) error
	ConfigRemove(ctx context.Context, c *ceph.Container, setting ceph.ConfigSetting) error
	MGRConfigTargets(c *ceph.Container, section string) []string
	WaitMGRConfigDelivery(ctx context.Context, c *ceph.Container, name, key, value string) error
	MessengerPolicySettings(c *ceph.Container, policy ceph.MessengerPolicy) ([]ceph.ConfigSetting, error)
}

// fullRatiosSession is what the registered hooks return from OpenFullRatios.
type fullRatiosSession interface {
	FSID() string
	Read(ctx context.Context) (ceph.FullRatioSnapshot, error)
	SetRatio(ctx context.Context, name string, value float64) error
	CheckIdentity(ctx context.Context, fsid string) error
}

// FullRatiosSession is one captured control and bootstrap identity for the
// native steps of a full ratios override. Its methods run native commands; the
// caller holds the cluster mutex, taken through WithTopology, for the whole
// life of the session and never keeps it afterwards.
type FullRatiosSession struct{ session fullRatiosSession }

// FSID returns the bootstrap identity that the session captured.
func (s FullRatiosSession) FSID() string { return s.session.FSID() }

// Read reads the three thresholds and the map epoch, guarded by the captured
// identity before and after the read.
func (s FullRatiosSession) Read(ctx context.Context) (ceph.FullRatioSnapshot, error) {
	return s.session.Read(ctx)
}

// SetRatio sets one threshold: name is "nearfull", "backfillfull" or "full".
func (s FullRatiosSession) SetRatio(ctx context.Context, name string, value float64) error {
	return s.session.SetRatio(ctx, name, value)
}

// CheckIdentity refuses a cluster whose captured bootstrap identity is not
// fsid.
func (s FullRatiosSession) CheckIdentity(ctx context.Context, fsid string) error {
	return s.session.CheckIdentity(ctx, fsid)
}

func get() hooks {
	h, ok := hookreg.Override.(hooks)
	if !ok {
		panic("overridehook: package ceph did not register its override hooks")
	}
	return h
}

// WithTopology runs fn with the cluster mutex held, unless ctx ends first.
func WithTopology(ctx context.Context, c *ceph.Container, fn func() error) error {
	return get().WithTopology(ctx, c, fn)
}

// Ready refuses a terminated cluster or one without a control container. A
// terminated cluster returns the error that Terminated returns. The caller
// holds the mutex.
func Ready(c *ceph.Container) error { return get().Ready(c) }

// StartupTimeout bounds one fixture operation.
func StartupTimeout(c *ceph.Container) time.Duration { return get().StartupTimeout(c) }

// Terminated returns the error of an operation on a terminated cluster.
func Terminated() error { return get().Terminated() }

// Invalid classifies err as ceph.ErrInvalidRequest and keeps its text.
func Invalid(err error) error { return get().Invalid(err) }

// Reserve reserves key for an override of kind. The caller holds the mutex
// and has refused a closed cluster with Ready. A key that is reserved or held
// is refused with the kind's own text.
func Reserve(ctx context.Context, c *ceph.Container, kind Kind, key string) (Token, error) {
	entry, err := get().Reserve(ctx, c, string(kind), key)
	if err != nil {
		return Token{}, err
	}
	return Token{entry: entry}, nil
}

// Settle records handle for a reservation, or ends the reservation when
// handle is nil. It reports whether Terminate has started meanwhile. The
// caller holds the mutex.
func Settle(c *ceph.Container, token Token, handle any) (bool, error) {
	return get().Settle(c, token.entry, handle)
}

// Release forgets the override of token while its key still maps to it. The
// caller holds the mutex.
func Release(c *ceph.Container, token Token) bool { return get().Release(c, token.entry) }

// Tracks reports whether token is still the override of its key. The caller
// holds the mutex.
func Tracks(c *ceph.Container, token Token) bool { return get().Tracks(c, token.entry) }

// NormalizeBlocklistSession validates an exact client session address for
// fencing and returns its canonical form.
func NormalizeBlocklistSession(address string) (string, error) {
	return get().NormalizeBlocklistSession(address)
}

// BlocklistEntries reads the native blocklist. The caller holds the mutex.
func BlocklistEntries(ctx context.Context, c *ceph.Container) ([]ceph.BlocklistEntry, error) {
	return get().BlocklistEntries(ctx, c)
}

// BlocklistAdd adds one exact session to the native blocklist for duration.
// The caller holds the mutex.
func BlocklistAdd(ctx context.Context, c *ceph.Container, address string, duration time.Duration) error {
	return get().BlocklistAdd(ctx, c, address, duration)
}

// BlocklistRemove removes one exact session from the native blocklist. The
// caller holds the mutex.
func BlocklistRemove(ctx context.Context, c *ceph.Container, address string) error {
	return get().BlocklistRemove(ctx, c, address)
}

// DebugTarget reaches the admin socket of one owned OSD, MGR or MDS
// incarnation. A Set that issued nothing returns an error that has a
// Changed() bool method: Changed reports a terminal mismatch of the
// incarnation.
type DebugTarget interface {
	// Generation reports the daemon's current incarnation. An error means
	// that the incarnation could not be observed, which is no change of it.
	Generation(ctx context.Context) (hookreg.DebugGeneration, error)
	// Get reads the daemon's effective level of option name.
	Get(ctx context.Context, name string) (string, error)
	// Set issues the set only while the daemon runs generation identity. A
	// non-nil settle means that the set may still run; settle returns nil
	// once it can no longer.
	Set(ctx context.Context, identity, name, value string) (settle func(context.Context) error, err error)
}

// DebugWindows admits one debug level window per key. It has a lock of its
// own, so Release never waits behind the cluster mutex.
type DebugWindows interface {
	// Reserve admits owner for key, or refuses an open window with
	// ceph.ErrInvalidRequest.
	Reserve(key string, owner any) error
	// Release frees key while owner still holds it.
	Release(key string, owner any)
}

// OpenDebugTarget checks that daemon is an OSD, MGR or MDS that the cluster
// owns and can run, and returns the target of its admin socket. It waits for
// the topology lock under ctx and holds no lock when it returns. A terminated cluster
// returns the error of Terminated.
func OpenDebugTarget(ctx context.Context, c *ceph.Container, daemon string) (DebugTarget, error) {
	target, err := get().OpenDebugTarget(ctx, c, daemon)
	if err != nil {
		return nil, err
	}
	t, ok := target.(DebugTarget)
	if !ok {
		return nil, errors.New("overridehook: the debug target of package ceph has an unexpected shape")
	}
	return t, nil
}

// DebugWindowRegistry returns the cluster's registry of open debug level
// windows.
func DebugWindowRegistry(c *ceph.Container) DebugWindows {
	registry, ok := get().DebugWindows(c).(DebugWindows)
	if !ok {
		panic("overridehook: the debug window registry of package ceph has an unexpected shape")
	}
	return registry
}

// CheckDebugGeneration compares a daemon's reported generation with the one
// that a window is bound to, as the target's own Set does before it issues a
// command. changed is a terminal mismatch, and a non-nil error with changed
// false is a check that could not be completed or a paused daemon.
func CheckDebugGeneration(gen hookreg.DebugGeneration, err error, wantIdentity, daemon string) (changed bool, _ error) {
	return get().CheckDebugGeneration(gen, err, wantIdentity, daemon)
}

// OSDMapFlags reads the flag tokens of the native OSDMap, sorted. A dump that
// does not decode is an error. The caller holds the mutex.
func OSDMapFlags(ctx context.Context, c *ceph.Container) ([]string, error) {
	return get().OSDMapFlags(ctx, c)
}

// SetOSDFlag sets or unsets one global OSDMap flag. The caller holds the
// mutex.
func SetOSDFlag(ctx context.Context, c *ceph.Container, flag ceph.OSDFlag, enabled bool) error {
	return get().SetOSDFlag(ctx, c, flag, enabled)
}

// ValidMGRModuleName reports whether name can be a Ceph manager module name.
func ValidMGRModuleName(name string) bool { return get().ValidMGRModuleName(name) }

// MGRModulesSnapshot waits for a coherent active-MGR snapshot of the modules
// and returns it with the gid of the active MGR it came from. ctx carries the
// operation deadline. The caller holds the mutex.
func MGRModulesSnapshot(ctx context.Context, c *ceph.Container) ([]ceph.MGRModuleState, uint64, error) {
	return get().MGRModulesSnapshot(ctx, c)
}

// WaitMGRModuleMembership waits until the native listing shows the module in
// the requested state with the given always-on property, read through an
// available active MGR whose gid is not replaced: a membership change
// respawns the MGR, so the active MGR observed before the change is not the
// one that serves commands after it. The caller holds the mutex.
func WaitMGRModuleMembership(ctx context.Context, c *ceph.Container, name string, enabled, alwaysOn bool, replaced uint64) error {
	return get().WaitMGRModuleMembership(ctx, c, name, enabled, alwaysOn, replaced)
}

// SetMGRModule enables or disables one module with the native command. The
// caller holds the mutex.
func SetMGRModule(ctx context.Context, c *ceph.Container, name string, enabled bool) error {
	return get().SetMGRModule(ctx, c, name, enabled)
}

// ProtectMGRModule refuses to disable a module that configured or owned
// CephFS filesystems, or native filesystems and mirror policies, still need.
// The caller holds the mutex.
func ProtectMGRModule(ctx context.Context, c *ceph.Container, name string) error {
	return get().ProtectMGRModule(ctx, c, name)
}

// OpenFullRatios captures the control container and the original bootstrap
// identity once. It refuses a terminated cluster, a missing control container
// and an unconfirmed identity. The caller holds the mutex.
func OpenFullRatios(ctx context.Context, c *ceph.Container) (FullRatiosSession, error) {
	opened, err := get().OpenFullRatios(ctx, c)
	if err != nil {
		return FullRatiosSession{}, err
	}
	session, ok := opened.(fullRatiosSession)
	if !ok {
		panic("overridehook: package ceph returned a full ratios session of an unexpected type")
	}
	return FullRatiosSession{session: session}, nil
}

// NormalizeConfigSetting validates and canonicalizes one central
// configuration entry.
func NormalizeConfigSetting(setting ceph.ConfigSetting) (ceph.ConfigSetting, error) {
	return get().NormalizeConfigSetting(setting)
}

// CheckConfigAllowed refuses an option that the bootstrap messenger mode of
// the cluster fixes for every section and mask, with ceph.ErrInvalidRequest.
// It needs no lock.
func CheckConfigAllowed(c *ceph.Container, setting ceph.ConfigSetting) error {
	return get().CheckConfigAllowed(c, setting)
}

// ConfigKey returns the registry key of a normalized setting.
func ConfigKey(setting ceph.ConfigSetting) string { return get().ConfigKey(setting) }

// ConfigWho returns the native target (section and mask) of a normalized
// setting.
func ConfigWho(setting ceph.ConfigSetting) string { return get().ConfigWho(setting) }

// ConfigEntries reads the central configuration database under the cluster
// mutex. Pass the pending option name before a write, otherwise an empty string.
func ConfigEntries(ctx context.Context, c *ceph.Container, pendingName string) ([]ceph.ConfigEntry, error) {
	return get().ConfigEntries(ctx, c, pendingName)
}

// ConfigSet stores value for a normalized setting. The caller holds the
// mutex.
func ConfigSet(ctx context.Context, c *ceph.Container, setting ceph.ConfigSetting, value string) error {
	return get().ConfigSet(ctx, c, setting, value)
}

// ConfigSetEmpty stores an empty value for a normalized setting without
// option validation. The MGR applies an empty module option value as a
// removal. The caller holds the mutex.
func ConfigSetEmpty(ctx context.Context, c *ceph.Container, setting ceph.ConfigSetting) error {
	return get().ConfigSetEmpty(ctx, c, setting)
}

// ConfigRemove removes the entry of a normalized setting. The caller holds the
// mutex.
func ConfigRemove(ctx context.Context, c *ceph.Container, setting ceph.ConfigSetting) error {
	return get().ConfigRemove(ctx, c, setting)
}

// MGRConfigTargets returns owned manager names to which section can apply.
// The caller holds the cluster mutex.
func MGRConfigTargets(c *ceph.Container, section string) []string {
	return get().MGRConfigTargets(c, section)
}

// WaitMGRConfigDelivery waits until the daemon reports the given MON value
// or has stopped. The caller holds the cluster mutex.
func WaitMGRConfigDelivery(ctx context.Context, c *ceph.Container, name, key, value string) error {
	return get().WaitMGRConfigDelivery(ctx, c, name, key, value)
}

// MessengerPolicySettings returns the central configuration entries of a
// temporary messenger policy, or the refusal (ceph.ErrInvalidRequest) of an
// invalid mode list, a policy that selects no mode and a cluster whose
// bootstrap fixes every connection mode. It needs no lock.
func MessengerPolicySettings(c *ceph.Container, policy ceph.MessengerPolicy) ([]ceph.ConfigSetting, error) {
	return get().MessengerPolicySettings(c, policy)
}

// IndividualNoOut accesses only the explicit bit under the topology lock.
func IndividualNoOut(ctx context.Context, c *ceph.Container, id int) (string, string, bool, error) {
	return get().IndividualNoOut(ctx, c, id)
}

// SetIndividualNoOut accesses only the explicit bit under the topology lock.
func SetIndividualNoOut(ctx context.Context, c *ceph.Container, id int, enabled bool) error {
	return get().SetIndividualNoOut(ctx, c, id, enabled)
}
