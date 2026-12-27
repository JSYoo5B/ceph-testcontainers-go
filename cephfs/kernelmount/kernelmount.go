package kernelmount

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	probe "github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
)

const (
	defaultTimeout = 2 * time.Minute
	lockWait       = time.Minute
	operation      = "mount CephFS through the kernel"
	// keyTypeAES is the key type of a Cephx key in its first two bytes.
	keyTypeAES = 1
)

// Option carries the Config of a mount to Run. Its Customize does nothing, so
// it never reaches a container.
type Option struct{ config Config }

// Customize implements testcontainers.ContainerCustomizer.
func (Option) Customize(*testcontainers.GenericContainerRequest) error { return nil }

// WithConfig is the grouped option that carries config to Run. Run takes
// exactly one.
//
//purpose:construction
func WithConfig(config Config) Option { return Option{config: config} }

// Config selects the filesystem directory to mount and how.
type Config struct {
	// RecoverSession selects "no" or "clean" after eviction. Empty omits
	// the option. Applications must handle lost descriptors and locks.
	RecoverSession string
	// Filesystem is an existing filesystem of a running fixture cluster. It
	// is neither created nor removed here.
	Filesystem *cephfs.Filesystem
	// Client is the Cephx identity that mounts, from the filesystem's
	// cluster, such as subvolume.Authorization.Client. The kernel client
	// must support its key type.
	Client *ceph.ClientConfig
	// Root is the absolute directory of the filesystem to mount, such as a
	// subvolume's Path. Empty is /.
	Root string
	// ReadOnly mounts read-only; the hand-off is read-only too.
	ReadOnly bool
	// Timeout bounds the mount, and is the kernel client's mount_timeout and
	// osd_request_timeout: an OSD request that has not completed after
	// Timeout fails, which the consumer sees as an I/O error, so that an
	// unmount after the cluster is gone ends. Keep it longer than any fault
	// the test injects into the OSDs. The mount and the unmount each run
	// under a deadline of six times Timeout (in whole seconds) plus 30
	// seconds: a refused mount closes its sessions before it returns, and
	// each wait may last Timeout. At the deadline the command is killed and
	// given 10 more seconds to exit; one that has not exited then is pending
	// and keeps the engine lock. Zero is two minutes.
	Timeout time.Duration
	// HelperNetwork mounts from the network namespace of the fixture's helper,
	// which is attached to the cluster's public bridge, instead of the engine
	// daemon's. The kernel client then reaches the cluster from the helper's
	// endpoint address, which its MDS session reports. Its reconnects stay in
	// that namespace: while the helper's endpoint is cut they fail, and after a
	// cut of under a minute, as tested, the client resumed from the same address
	// with the same global ID and MDS session; a cut longer than the MDS session
	// timeout is not verified. A network fault on the helper's endpoint, such as
	// fault.InterruptNetwork with the fixture as the container, therefore
	// selects this mount alone, while the other kernel clients of the engine
	// keep their network. The client's network ends with the helper's endpoint:
	// restore a fault on it before Terminate, which unmounts before it removes
	// the helper. A mount whose helper is gone, such as after the loss of the
	// fixture's process, reaches no cluster: its unmount by kernelclient.Recover
	// waits for Timeout, as after the loss of the cluster, and the MDS keeps its
	// session until the session times out. A host-network cluster is refused
	// with ceph.ErrInvalidRequest: there the helper has no endpoint of its own.
	HelperNetwork bool
}

// Container is the mount fixture. The embedded container is its helper,
// whose main process holds the lease of the owner record for as long as it
// runs. The mount lives in the engine daemon's mount namespace, outlives the
// helper and reaches consumers through bind mounts; Terminate removes the
// helper only after the unmount.
type Container struct {
	testcontainers.Container
	// RecordID is the ID of the owner record of this mount on the engine
	// (see ceph/kernelclient).
	RecordID string
	// Mount is the mount that Run confirmed. Its fields are a description.
	Mount kernelclient.CephFSMount

	config Config
	// sessions lists the MDS sessions of the mounted filesystem.
	sessions  func(context.Context) ([]session.Session, error)
	mu        sync.Mutex
	confirmed bool
	released  bool
	helperOff bool
	// terminal is the unresolved outcome, an ambiguous mount, that the
	// Terminate which removed the helper reported. Every later Terminate
	// reports it again.
	terminal error
}

// Run mounts the configured directory with the kernel CephFS client of the
// engine that testcontainers selects and returns the fixture that owns the
// mount. img is the helper image that mounts, which needs python3, such as
// the cluster's client image (ceph.FactsOf). Pass the Config through
// exactly one WithConfig among opts; the other customizers apply to the
// helper and must keep it privileged, root and in the host PID namespace,
// which Run sets.
//
// Before starting the helper, Run checks the original filesystem handle
// and its native identity. A copied or edited descriptor, a removed or
// replaced filesystem, or a closed cluster yields ceph.ErrInvalidRequest.
// Run releases the cluster setup gate after this check so that an MDS can
// start while the mount waits. Session discovery takes the gate separately.
//
// Before it mounts, Run checks the kernel client prerequisites in the helper
// with the probe of ceph/preflight, so an engine without the ceph filesystem
// type is refused with ceph.ErrEnvironmentUnavailable before a mount could
// ask for a module. It refuses with kernelclient.ErrUnresolved while the
// engine has unresolved resources of an owner that is gone. It writes the
// owner record before it mounts, mounts type ceph with the client's key,
// noshare, ms_mode=prefer-crc and a unique host name from the engine daemon's
// mount and network namespaces (the helper's network namespace with
// Config.HelperNetwork) at kernelowner's mount point, and confirms the mount
// there. Errors and the fixture never carry the key. A refused mount
// is classified: a missing Root is ceph.ErrInvalidRequest, a key type the
// kernel client cannot decode (an aes256k key on a kernel without it, which
// the kernel refuses with ENOTSUPP) or a rejected recovery option
// ceph.ErrEnvironmentUnavailable, any other refusal, such as a denied grant
// (EACCES) whatever the key type, ceph.ErrNativeFailure. Run checks the effective policy
// and records the original MDS session ID and address by host name.
//
// When the outcome of the mount is not established, Run keeps the record
// instead of mounting again. The caller must Terminate a non-nil result, also
// with an error.
//
// A failed prerequisite wraps *kernelclient.GateError with Key (such as
// kernelclient.GateCephFSFilesystem, the key of the ceph/preflight check of the same
// prerequisite), State and Cause. An unavailable gate
// (kernelclient.GateUnavailable) is ceph.ErrEnvironmentUnavailable. Unknown
// evidence (kernelclient.GateUnknown) is ceph.ErrNativeFailure.
//
//purpose:construction,native
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Container, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", operation, err)
	}
	carrier, opts, err := multicluster.SplitConfig[Option]("CephFS kernel mount", "WithConfig", opts)
	if err != nil {
		return nil, err
	}
	config, err := validate(img, carrier.config)
	if err != nil {
		return nil, err
	}
	core := fsbase.Of(config.Filesystem)
	_, _, done, err := core.AdmitActive(ctx, true)
	if err != nil {
		return nil, err
	}
	// The mount may depend on ScaleMDS or a session override restoration.
	done()
	cluster := core.Cluster()
	if config.HelperNetwork {
		facts, err := ceph.FactsOf(cluster)
		if err != nil {
			return nil, err
		}
		if facts.UsesHostNetwork {
			return nil, invalid("HelperNetwork needs a bridge cluster: on a host network the helper has no endpoint of its own, and nothing was mounted")
		}
	}
	fsid, err := probe.ClusterFSID(ctx, operation, cluster.Ceph)
	if err != nil {
		return nil, err
	}
	record := uuid.NewString()
	helperOpts := append(append(slices.Clone(opts), config.Client.WithIdentity()), kernelowner.HelperOptions(record)...)
	helper, err := testcontainers.Run(ctx, img, helperOpts...)
	if helper == nil {
		return nil, kernelowner.StartError(ctx, operation, "kernel CephFS helper", err)
	}
	// Until lease acquisition succeeds no map or mount can have been
	// requested. Terminate only needs to remove the helper on early failure.
	c := &Container{Container: helper, released: true, RecordID: record, config: config,
		sessions: func(ctx context.Context) ([]session.Session, error) { return session.List(ctx, config.Filesystem) }}
	if err != nil {
		return c, kernelowner.StartError(ctx, operation, "kernel CephFS helper", err)
	}
	leaseCtx, cancel := context.WithTimeout(ctx, time.Minute)
	err = kernelowner.Leased(leaseCtx, helper, record)
	cancel()
	if err != nil {
		return c, kernelowner.Classify(ctx, operation, err)
	}
	c.released = false
	if err := probe.CephFS.Admit(ctx, operation, helper); err != nil {
		return c, err
	}
	spec := kernelowner.Spec{ClusterFSID: fsid, Client: config.Client.User(), ReadOnly: config.ReadOnly,
		Filesystem: core.Name(), Root: config.Root, Hostname: "ctg-kmount-" + record[:8],
		RecoverSession: config.RecoverSession, HelperNetwork: config.HelperNetwork}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return c, err
	}
	reply, err := kernelowner.Run(ctx, helper, operation, lockWait+kernelowner.ReleaseBound(config.Timeout)+time.Minute, "mount", record, string(encoded),
		seconds(lockWait), seconds(config.Timeout))
	if err != nil {
		return c, errors.Join(kernelowner.Classify(ctx, operation, err),
			errors.New("the outcome of the mount is unknown; Terminate keeps an unconfirmed mount for kernelclient.Recover"))
	}
	switch reply.Status {
	case kernelowner.StatusOK:
	case kernelowner.StatusRefused:
		return c, kernelowner.Refusal(operation, reply)
	case kernelowner.StatusFailed:
		return c, mountFailure(reply, config)
	default:
		return c, fmt.Errorf("%s: %s", operation, reply.Message)
	}
	var mounted struct {
		Native kernelowner.CephFSMount `json:"native"`
	}
	if err := reply.Decode(&mounted); err != nil {
		return c, fmt.Errorf("%s: decode the mount: %w", operation, err)
	}
	c.mu.Lock()
	c.Mount, c.confirmed = kernelclient.CephFSMount(mounted.Native), true
	c.mu.Unlock()
	if !policyMatches(config.RecoverSession, c.Mount.Options) {
		return c, &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Capability: "recover_session", Err: errors.New("mount options do not confirm the requested recovery policy")}
	}
	if err := c.locateSession(ctx); err != nil {
		return c, err
	}
	return c, nil
}

func invalid(format string, args ...any) error {
	return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation, Err: fmt.Errorf(format, args...)}
}

func validate(img string, config Config) (Config, error) {
	if config.Root == "" {
		config.Root = "/"
	}
	switch {
	case config.RecoverSession != "" && config.RecoverSession != "no" && config.RecoverSession != "clean":
		return config, invalid("invalid RecoverSession %q", config.RecoverSession)
	case img == "":
		return config, invalid("the helper image is required")
	case config.Filesystem == nil:
		return config, invalid("Config.Filesystem is required")
	case config.Client == nil:
		return config, invalid("Config.Client is required")
	case !path.IsAbs(config.Root) || path.Clean(config.Root) != config.Root || strings.ContainsAny(config.Root, ",: \t\n"):
		return config, invalid("Root %q must be a clean absolute directory without commas, colons or spaces", config.Root)
	case config.Timeout < 0:
		return config, invalid("Timeout must not be negative")
	}
	if config.Timeout == 0 {
		config.Timeout = defaultTimeout
	}
	return config, nil
}

// Linux errno values of the engine kernel, which need not be the host's.
const (
	errnoENOENT     = 2
	errnoEINVAL     = 22
	errnoEOPNOTSUPP = 95
	// errnoENOTSUPP is the kernel-internal ENOTSUPP, which reaches mount(2)
	// when libceph cannot parse a key of an unknown type. It is the only
	// errno recorded for a key type that the engine kernel lacks.
	errnoENOTSUPP = 524
)

func mountFailure(reply kernelowner.Reply, config Config) error {
	var failed struct {
		Errno   int `json:"errno"`
		KeyType int `json:"key_type"`
	}
	_ = reply.Decode(&failed)
	refused := fmt.Errorf("the kernel refused the mount of %s:%s with errno %d (%s); nothing is mounted",
		fsbase.Of(config.Filesystem).Name(), config.Root, failed.Errno, strings.TrimPrefix(reply.Message, "the kernel refused the mount: "))
	switch {
	case config.RecoverSession != "" && failed.KeyType == keyTypeAES && (failed.Errno == errnoEINVAL || failed.Errno == errnoEOPNOTSUPP):
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Capability: "recover_session", Err: refused}
	case failed.Errno == errnoENOENT:
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation, Err: fmt.Errorf("%w; Root does not exist", refused)}
	case failed.KeyType != keyTypeAES && failed.Errno == errnoENOTSUPP:
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Capability: "Cephx key type",
			Err: fmt.Errorf("%w; the client key is of type %d, not aes: a kernel client without that cipher refuses it; "+
				"use an aes key from a cluster with AuthConfig{KeyType: ceph.CipherAES}, or from ClientOptions.WithKeyType(ceph.CipherAES) "+
				"where the cluster's AllowedCiphers include aes", refused, failed.KeyType)}
	}
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: operation, Target: "kernel CephFS client", Err: refused}
}

func seconds(d time.Duration) string { return kernelowner.Seconds(d) }

// clients returns one session of each kernel client among sessions, ordered by
// rank: a client keeps its ID and address on every rank it has a session with,
// and its session with the lowest rank stands for it.
func clients(sessions []session.Session) []session.Session {
	type identity struct {
		id      uint64
		address string
	}
	ordered := slices.SortedStableFunc(slices.Values(sessions), func(a, b session.Session) int { return cmp.Compare(a.Rank, b.Rank) })
	seen := map[identity]bool{}
	return slices.DeleteFunc(ordered, func(s session.Session) bool {
		client := identity{s.ID, s.Address}
		known := seen[client]
		seen[client] = true
		return known
	})
}

// locateSession records the ID and address of the one kernel client whose MDS
// sessions report the mount's host name.
func (c *Container) locateSession(ctx context.Context) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		sessions, err := c.sessions(ctx)
		if err != nil {
			return fmt.Errorf("%s: locate the MDS session: %w", operation, err)
		}
		var found []session.Session
		for _, s := range sessions {
			if s.Hostname == c.Mount.Hostname {
				found = append(found, s)
			}
		}
		found = clients(found)
		if len(found) == 1 {
			encoded, _ := json.Marshal(map[string]any{"session_id": found[0].ID, "session_address": found[0].Address})
			reply, err := kernelowner.Run(ctx, c.Container, "annotate kernel CephFS mount", lockWait, "annotate", c.RecordID, string(encoded), seconds(lockWait))
			if err != nil {
				return kernelowner.Classify(ctx, operation, err)
			}
			if reply.Status != kernelowner.StatusOK {
				return kernelowner.Refusal(operation, reply)
			}
			c.mu.Lock()
			c.Mount.SessionID = found[0].ID
			c.Mount.SessionAddress = found[0].Address
			c.mu.Unlock()
			return nil
		}
		if len(found) > 1 || time.Now().After(deadline) {
			return fmt.Errorf("%s: the MDS sessions of %d clients report host name %s, want 1", operation, len(found), c.Mount.Hostname)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Observe reads the mount again from the engine daemon's mount namespace,
// with every other mount of its superblock, such as a consumer's bind of
// it. It fails with ceph.ErrInvalidRequest when the mount is gone, was moved
// from its point or is under another mount there. An owner record that
// cannot be read is ceph.ErrEnvironmentUnavailable. Its session fields
// describe the original connection. Use CurrentSession after eviction.
//
//purpose:observation,native
func (c *Container) Observe(ctx context.Context) (*kernelclient.CephFSMount, []kernelclient.Holder, error) {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return nil, nil, err
	}
	defer c.mu.Unlock()
	const op = "observe kernel CephFS mount"
	if !c.confirmed || c.released || c.helperOff {
		return nil, nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the fixture holds no confirmed mount")}
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "observe", c.RecordID, seconds(lockWait))
	if err != nil {
		return nil, nil, kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return nil, nil, kernelowner.Refusal(op, reply)
	}
	var observed kernelowner.Observation
	if err := reply.Decode(&observed); err != nil {
		return nil, nil, err
	}
	mounted, err := kernelowner.Identity[kernelowner.CephFSMount](observed.Current)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: decode the current mount: %w", op, err)
	}
	if observed.State != "present" || mounted == nil {
		return nil, holders(observed.Holders), &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: fmt.Errorf("the mount at %s is %s", c.Mount.MountPoint, observed.State)}
	}
	current := kernelclient.CephFSMount(*mounted)
	current.Hostname, current.SessionID = c.Mount.Hostname, c.Mount.SessionID
	current.SessionAddress = c.Mount.SessionAddress
	return &current, holders(observed.Holders), nil
}

// WithMount hands the mounted directory to a separately started consumer
// container at target: a bind mount whose source is the mount point in the
// engine daemon's mount namespace, so it works on a remote engine and inside
// a Docker Desktop VM. The consumer needs no Ceph tool, credential or
// privilege. A read-only mount is handed over read-only. The consumer's bind
// keeps the filesystem in use: Terminate the consumer before the fixture.
//
//purpose:handoff
func (c *Container) WithMount(target string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.confirmed || c.released || c.helperOff {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "hand off kernel CephFS mount", Err: errors.New("the fixture holds no confirmed mount")}
		}
		if !path.IsAbs(target) {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "hand off kernel CephFS mount", Err: fmt.Errorf("target %q is not absolute", target)}
		}
		bind := mount.Mount{Type: mount.TypeBind, Source: c.Mount.MountPoint, Target: target, ReadOnly: c.config.ReadOnly,
			BindOptions: &mount.BindOptions{Propagation: mount.PropagationRPrivate}}
		return testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.Mounts = append(host.Mounts, bind)
		})(req)
	}
}

// Terminate unmounts the filesystem in the engine daemon's mount namespace,
// confirms that no mount namespace still uses its superblock, retires the
// owner record and then removes the helper. A mount that a consumer still
// holds is not unmounted, lazily or otherwise: Terminate returns an error
// that matches kernelclient.ErrUnresolved and names the holders, keeps the
// helper and can be called again after the consumer is gone. A mount whose
// creation was never confirmed is not unmounted: Terminate removes the helper
// and returns such an error. Call it while the cluster still runs.
//
// A Terminate that removed the helper while it reported an ambiguous mount
// returns that error again on every later call: the outcome stays reported.
//
//purpose:lifetime
func (c *Container) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if c == nil {
		return nil
	}
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.helperOff {
		return c.terminal
	}
	var releaseErr error
	if !c.released && c.Container != nil {
		outcome, err := c.release(ctx)
		switch {
		case err != nil:
			return err
		case outcome.Outcome == kernelclient.OutcomeReleased:
			c.released = true
		case outcome.Outcome == kernelclient.OutcomeAmbiguous:
			releaseErr = &kernelclient.UnresolvedError{Op: "unmount kernel CephFS", Resources: []kernelclient.Resource{outcome}}
		default:
			return &kernelclient.UnresolvedError{Op: "unmount kernel CephFS", Resources: []kernelclient.Resource{outcome}}
		}
	}
	if c.Container == nil {
		return releaseErr
	}
	if err := c.Container.Terminate(ctx, opts...); err != nil {
		return errors.Join(releaseErr, err)
	}
	c.helperOff, c.terminal = true, releaseErr
	return releaseErr
}

func (c *Container) release(ctx context.Context) (kernelclient.Resource, error) {
	const op = "unmount kernel CephFS"
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait+kernelowner.ReleaseBound(c.config.Timeout), "umount", c.RecordID, seconds(lockWait))
	if err != nil {
		return kernelclient.Resource{}, kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelclient.Resource{}, kernelowner.Refusal(op, reply)
	}
	var result kernelowner.Verdict
	if err := reply.Decode(&result); err != nil {
		return kernelclient.Resource{}, err
	}
	mounted := c.Mount
	return kernelclient.Resource{ID: c.RecordID, Kind: kernelclient.KindCephFSMount, Outcome: kernelclient.Outcome(result.Outcome), Detail: result.Detail,
		CephFSMount: &mounted, Holders: holders(result.Holders)}, nil
}

// holders converts the holders that owner.py reported.
func holders(in []kernelowner.Holder) []kernelclient.Holder {
	return kernelowner.Each(in, func(h kernelowner.Holder) kernelclient.Holder { return kernelclient.Holder(h) })
}

func policyMatches(request, options string) bool {
	fields := strings.Split(options, ",")
	if !slices.Contains(fields, "rw") && !slices.Contains(fields, "ro") {
		return false
	}
	effective, seen := "no", false
	for _, field := range fields {
		if value, ok := strings.CutPrefix(field, "recover_session="); ok {
			if seen {
				return false
			}
			effective, seen = value, true
		}
	}
	return effective == "no" && (request == "" || request == "no") || effective == "clean" && request == "clean"
}

// CurrentSession reads the open MDS session of the one client that reports this
// mount's hostname. A client has a session with every MDS rank it uses, all with
// the same ID and Address; the one with the lowest rank is returned, and
// session.List returns them all. Compare Address (including nonce) with
// Mount.SessionAddress. Observe and the owner record keep the original session
// identity.
//
//purpose:observation,native
func (c *Container) CurrentSession(ctx context.Context) (session.Session, error) {
	mounted, _, err := c.Observe(ctx)
	if err != nil {
		return session.Session{}, err
	}
	sessions, err := c.sessions(ctx)
	if err != nil {
		return session.Session{}, err
	}
	var found []session.Session
	for _, s := range sessions {
		if s.Hostname == mounted.Hostname && s.State == "open" && s.Address != "" {
			found = append(found, s)
		}
	}
	found = clients(found)
	if len(found) != 1 {
		return session.Session{}, fmt.Errorf("found open sessions of %d clients for this mount, want one", len(found))
	}
	return found[0], nil
}
