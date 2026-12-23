package krbd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	probe "github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

const (
	defaultTimeout = 2 * time.Minute
	lockWait       = time.Minute
	operation      = "map kernel RBD image"
)

// Option carries the Config of a mapping to Run. Its Customize does nothing,
// so it never reaches a container.
type Option struct{ config Config }

// Customize implements testcontainers.ContainerCustomizer.
func (Option) Customize(*testcontainers.GenericContainerRequest) error { return nil }

// WithConfig is the grouped option that carries config to Run. Run takes
// exactly one.
//
//purpose:construction
func WithConfig(config Config) Option {
	if config.Filesystem != nil {
		if plan, err := filesystemOf(config.Filesystem); err == nil {
			config.Filesystem = plan.value
		}
	}
	return Option{config: config}
}

// Config selects the image to map and how.
type Config struct {
	// Cluster is the running fixture cluster that holds the image. It is
	// neither started nor stopped here.
	Cluster *ceph.Container
	// Client is the Cephx identity that maps, created by Cluster's
	// CreateClient. The kernel client must support its key type.
	Client *ceph.ClientConfig
	// Pool is the RBD pool, Namespace the optional RBD namespace and Image
	// the existing image. Neither pool nor namespace is created here; the
	// image is created only with Filesystem, and then must not exist yet.
	Pool, Namespace, Image string
	// Snapshot maps an existing snapshot of Image; it needs ReadOnly.
	Snapshot string
	// ReadOnly maps the device read-only; the hand-off is read-only too.
	ReadOnly bool
	// Exclusive maps with the exclusive option: the kernel client takes the
	// image's exclusive lock at map time and never hands it over. It needs a
	// writable mapping of an image with the exclusive-lock feature.
	Exclusive bool
	// Timeout bounds the map, and is the kernel client's mount_timeout and
	// osd_request_timeout: an OSD request that has not completed after Timeout
	// fails, which the consumer sees as an I/O error, and after the cluster is
	// gone the requests of an unmap fail. Keep it longer than any fault the
	// test injects into the OSDs. It bounds requests, not the unmap as a whole:
	// an unmap that waits for the image's watch to be registered again after a
	// watch error never ends when an OSD map that leaves the image's header
	// without an up OSD cancels the registration request in flight and no
	// later map places it again, as after the cluster is removed while that
	// registration is pending; release the mapping while the cluster serves it.
	// The unmap runs under a deadline of six times Timeout (in whole seconds)
	// plus 30 seconds; at the deadline it is killed and given 10 more seconds to
	// exit, and it is pending, keeping the engine lock, only if it has not
	// exited then. Zero is two minutes.
	Timeout time.Duration
	// HelperNetwork maps from the network namespace of the fixture's helper,
	// which is attached to the cluster's public bridge, instead of the engine
	// daemon's. The kernel client then reaches the cluster from the helper's
	// endpoint address, which the image's watcher reports. Its reconnects stay
	// in that namespace: while the helper's endpoint is cut they fail, and after
	// a cut of under a minute, as tested, the client resumed from the same
	// address with the same global ID and watcher; a longer cut is not verified.
	// A network fault on the helper's endpoint, such as fault.InterruptNetwork
	// with the fixture as the container, therefore selects this mapping alone,
	// while the other kernel clients of the engine keep their network. The
	// client's network ends with the helper's endpoint: restore a fault on it
	// before Terminate, which unmaps before it removes the helper. A mapping
	// whose helper is gone, such as after the loss of the fixture's process,
	// reaches no cluster: its unmap by kernelclient.Recover waits for its
	// requests to time out, as after the loss of the cluster. The unbounded
	// watch registration described at Timeout applies to it as well. A
	// host-network cluster is refused with ceph.ErrInvalidRequest: there the
	// helper has no endpoint of its own.
	HelperNetwork bool
	// Filesystem selects the filesystem mode with an Ext4, XFS or Btrfs value. Nil selects a raw mapping.
	// In filesystem mode, Run creates Image itself,
	// maps it and mounts its selected filesystem for WithMount, instead of
	// mapping an existing image. It excludes Snapshot and ReadOnly.
	Filesystem Filesystem
}

// Container is the mapping fixture. The embedded container is its helper,
// whose main process holds the lease of the owner record for as long as it
// runs; the mapping belongs to the engine kernel and outlives the helper,
// which Terminate removes only after the unmap.
type Container struct {
	testcontainers.Container
	// RecordID is the ID of the owner record of this mapping on the engine
	// (see ceph/kernelclient).
	RecordID string
	// Device is the mapping that Run confirmed. Its fields are a
	// description; the device numbers are reused after the unmap.
	Device kernelclient.RBDMapping

	// Prepared is the image that Run created in filesystem mode.
	Prepared PreparedImage
	// Mount is the filesystem mount that Run or Remount confirmed in
	// filesystem mode. Its fields are a description.
	Mount kernelclient.RBDMount

	config    Config
	mu        sync.Mutex
	confirmed bool
	released  bool
	helperOff bool
	// terminal is the unresolved outcome that the Terminate which removed
	// the helper reported: an ambiguous mapping or a retained image. Every
	// later Terminate reports it again.
	terminal error
	owned    ownedImage
	mounted  bool
	// formatters are formatter containers that are not removed yet; one
	// with the device holds it open.
	formatters []testcontainers.Container
	// runRBD, when set by a test, runs the rbd CLI in place of the helper.
	runRBD func(args []string) (supervised.Result, error)
}

// Run maps the configured image through the kernel RBD client of the engine
// that testcontainers selects and returns the fixture that owns the mapping.
// img is the helper image that maps, which needs python3 and the rbd CLI,
// such as the cluster's client image (ceph.FactsOf). Pass the Config through
// exactly one WithConfig among opts; the other customizers apply to the
// helper and must keep it privileged, root, in the host PID namespace and
// with the engine's /dev, which Run sets.
//
// Before it maps, Run checks the kernel client prerequisites in the helper
// with the probe of ceph/preflight, so an engine without the rbd driver is
// refused with ceph.ErrEnvironmentUnavailable before anything could ask for a
// module. It refuses with kernelclient.ErrUnresolved while the engine has
// unresolved resources of an owner that is gone. It writes the owner record
// before it maps, maps with noudev, noshare and ms_mode=prefer-crc from the
// engine daemon's network namespace, so the kernel client does not depend on
// the helper's network (Config.HelperNetwork maps from the helper's), and
// confirms the one new mapping of the image's
// cluster FSID, pool, namespace, name, snapshot and image ID. It never
// disables an image feature or falls back to librbd or NBD. A refused map is
// classified: unsupported image features are ceph.ErrUnsupported, a key type
// the kernel client cannot decode (an aes256k key on a kernel without it,
// which the kernel refuses with ENOTSUPP) ceph.ErrEnvironmentUnavailable with
// capability "Cephx key type", any other refusal ceph.ErrNativeFailure.
//
// When the outcome of the map is not established, Run keeps the record
// instead of mapping again. The caller must Terminate a non-nil result, also
// with an error.
//
// With Config.Filesystem, Run needs an unused destination name. It creates
// and formats a fresh image or clones a snapshot and preserves its filesystem.
// Use WithMount instead of WithDevice. Remove consumers before Terminate
// so it can unmount, unmap and remove the image it can prove it created.
// A partial failure can leave an image whose ownership is uncertain.
//
// A failed prerequisite wraps *kernelclient.GateError with Key (such as
// kernelclient.GateRBDDriver, the key of the ceph/preflight check of the same
// prerequisite), State and Cause. An unavailable gate
// (kernelclient.GateUnavailable) is ceph.ErrEnvironmentUnavailable. Unknown
// evidence (kernelclient.GateUnknown) is ceph.ErrNativeFailure.
//
//purpose:construction,native
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Container, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", operation, err)
	}
	carrier, opts, err := multicluster.SplitConfig[Option]("kernel RBD mapping", "WithConfig", opts)
	if err != nil {
		return nil, err
	}
	config, err := validate(img, carrier.config)
	if err != nil {
		return nil, err
	}
	if err := helperNetworkScope(config); err != nil {
		return nil, err
	}
	fsid, err := probe.ClusterFSID(ctx, operation, config.Cluster.Ceph)
	if err != nil {
		return nil, err
	}
	record := uuid.NewString()
	helperOpts := append(append(slices.Clone(opts), config.Client.WithIdentity()), kernelowner.HelperOptions(record)...)
	helper, err := testcontainers.Run(ctx, img, helperOpts...)
	if helper == nil {
		return nil, invalidOrEnvironment(err)
	}
	// Until lease acquisition succeeds no map or mount can have been
	// requested. Terminate only needs to remove the helper on early failure.
	c := &Container{Container: helper, released: true, RecordID: record, config: config}
	if err != nil {
		return c, &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Target: "kernel RBD helper", Err: err}
	}
	leaseCtx, cancel := context.WithTimeout(ctx, time.Minute)
	err = kernelowner.Leased(leaseCtx, helper, record)
	cancel()
	if err != nil {
		return c, kernelowner.Classify(ctx, operation, err)
	}
	c.released = false
	if err := probe.RBD.Admit(ctx, operation, helper); err != nil {
		return c, err
	}
	if config.Filesystem != nil {
		if err := c.prepareImage(ctx); err != nil {
			return c, err
		}
		config.Image = c.Prepared.Name
	}
	imageID, err := imageIdentity(ctx, helper, config)
	if err != nil {
		return c, err
	}
	if config.Filesystem != nil && imageID != c.Prepared.ID {
		return c, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation,
			Err: fmt.Errorf("image %s now has ID %s, not the ID %s of the image Run created: it was replaced, and nothing was mapped", config.Image, imageID, c.Prepared.ID)}
	}
	spec := kernelowner.Spec{ClusterFSID: fsid, Client: config.Client.User(), ReadOnly: config.ReadOnly, Pool: config.Pool,
		Namespace: config.Namespace, Image: config.Image, Snapshot: config.Snapshot, ImageID: imageID, Exclusive: config.Exclusive,
		HelperNetwork: config.HelperNetwork}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return c, err
	}
	reply, err := kernelowner.Run(ctx, helper, operation, lockWait+config.Timeout+time.Minute, "map", record, string(encoded),
		seconds(lockWait), seconds(config.Timeout))
	if err != nil {
		return c, errors.Join(kernelowner.Classify(ctx, operation, err),
			errors.New("the outcome of the map is unknown; Terminate keeps an unconfirmed mapping for kernelclient.Recover"))
	}
	switch reply.Status {
	case kernelowner.StatusOK:
	case kernelowner.StatusRefused:
		return c, kernelowner.Refusal(operation, reply)
	case kernelowner.StatusFailed:
		return c, mapFailure(reply)
	default:
		return c, fmt.Errorf("%s: %s", operation, reply.Message)
	}
	var mapped struct {
		Native kernelowner.Mapping `json:"native"`
	}
	if err := reply.Decode(&mapped); err != nil {
		return c, fmt.Errorf("%s: decode the mapping: %w", operation, err)
	}
	c.mu.Lock()
	c.Device, c.confirmed = kernelclient.RBDMapping(mapped.Native), true
	c.mu.Unlock()
	if mapped.Native.ImageID != imageID {
		return c, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation,
			Err: fmt.Errorf("the mapped image ID %q is not the image's %q: the image was replaced while it was mapped", mapped.Native.ImageID, imageID)}
	}
	if config.Filesystem != nil {
		return c, c.prepareFilesystem(ctx)
	}
	return c, nil
}

// helperNetworkScope refuses HelperNetwork on a host-network cluster, where
// the helper shares the engine's network namespace.
func helperNetworkScope(config Config) error {
	if !config.HelperNetwork {
		return nil
	}
	facts, err := ceph.FactsOf(config.Cluster)
	if err != nil {
		return err
	}
	if facts.UsesHostNetwork {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation,
			Err: errors.New("HelperNetwork needs a bridge cluster: on a host network the helper has no endpoint of its own, and nothing was mapped")}
	}
	return nil
}

func validate(img string, config Config) (Config, error) {
	invalid := func(format string, args ...any) error {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation, Err: fmt.Errorf(format, args...)}
	}
	switch {
	case img == "":
		return config, invalid("the helper image is required")
	case config.Cluster == nil:
		return config, invalid("Config.Cluster is required")
	case config.Client == nil:
		return config, invalid("Config.Client is required")
	case !naming.ExistingPool.MatchString(config.Pool):
		return config, invalid("invalid pool name %q", config.Pool)
	case config.Namespace != "" && !naming.PoolResource.MatchString(config.Namespace):
		return config, invalid("invalid namespace name %q", config.Namespace)
	case !naming.PoolResource.MatchString(config.Image):
		return config, invalid("invalid image name %q", config.Image)
	case config.Snapshot != "" && !naming.PoolResource.MatchString(config.Snapshot):
		return config, invalid("invalid snapshot name %q", config.Snapshot)
	case config.Snapshot != "" && !config.ReadOnly:
		return config, invalid("a snapshot is mapped read-only; set ReadOnly")
	case config.Exclusive && config.ReadOnly:
		return config, invalid("the exclusive option needs a writable mapping")
	case config.Timeout < 0:
		return config, invalid("Timeout must not be negative")
	}
	if config.Timeout == 0 {
		config.Timeout = defaultTimeout
	}
	if config.Filesystem != nil {
		if err := validateFilesystem(config); err != nil {
			return config, invalid("%w", err)
		}
	}
	return config, nil
}

func invalidOrEnvironment(err error) error {
	var classified *ceph.OperationError
	if errors.As(err, &classified) || errors.Is(err, ceph.ErrInvalidRequest) {
		return err
	}
	return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Target: "kernel RBD helper", Err: err}
}

// imageIdentity reads the ID of the image, and checks the snapshot, with the
// mapping identity.
func imageIdentity(ctx context.Context, helper testcontainers.Container, config Config) (string, error) {
	spec := config.Pool + "/" + config.Image
	if config.Namespace != "" {
		spec = config.Pool + "/" + config.Namespace + "/" + config.Image
	}
	user := config.Client.User()
	info, err := supervised.Command(ctx, helper, "rbd info", time.Minute, 1<<20, 8<<10, "rbd", "--id", user, "info", "--format", "json", spec)
	if err != nil {
		return "", kernelowner.Classify(ctx, operation, err)
	}
	if info.ExitCode != 0 {
		return "", &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: operation, Err: fmt.Errorf("rbd info %s exited %d: %s", spec, info.ExitCode, lastLine(info.Stderr))}
	}
	var image struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(info.Stdout, &image); err != nil || image.ID == "" {
		return "", fmt.Errorf("%s: invalid rbd info output", operation)
	}
	if config.Snapshot == "" {
		return image.ID, nil
	}
	snaps, err := supervised.Command(ctx, helper, "rbd snap ls", time.Minute, 1<<20, 8<<10, "rbd", "--id", user, "snap", "ls", "--format", "json", spec)
	if err != nil {
		return "", kernelowner.Classify(ctx, operation, err)
	}
	var list []struct {
		Name string `json:"name"`
	}
	if snaps.ExitCode != 0 || json.Unmarshal(snaps.Stdout, &list) != nil {
		return "", &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: operation, Err: fmt.Errorf("rbd snap ls %s failed: %s", spec, lastLine(snaps.Stderr))}
	}
	if !slices.ContainsFunc(list, func(s struct {
		Name string `json:"name"`
	}) bool {
		return s.Name == config.Snapshot
	}) {
		return "", &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: operation, Err: fmt.Errorf("image %s has no snapshot %q", spec, config.Snapshot)}
	}
	return image.ID, nil
}

const (
	// enxio is Linux's ENXIO.
	enxio = 6
	// enotsupp is the kernel-internal ENOTSUPP. rbd device map prints it in
	// full and exits with its low byte.
	enotsupp = 524
	// keyTypeAES is the key type of a Cephx key in its first two bytes.
	keyTypeAES = 1
)

// mapErrno matches the last line of a failed rbd device map,
// "rbd: map failed: (N) ...", which carries the errno in full.
var mapErrno = regexp.MustCompile(`^rbd: map failed: \((\d+)\) `)

func mapFailure(reply kernelowner.Reply) error {
	var failed struct {
		Code    int    `json:"code"`
		Error   string `json:"error"`
		KeyType *int   `json:"key_type"`
	}
	_ = reply.Decode(&failed)
	last := lastLine([]byte(failed.Error))
	errno := 0
	if m := mapErrno.FindStringSubmatch(last); m != nil {
		errno, _ = strconv.Atoi(m[1])
	}
	refused := fmt.Errorf("rbd device map exited %d: %s; nothing was mapped", failed.Code, last)
	switch {
	case failed.KeyType != nil && *failed.KeyType != keyTypeAES && errno == enotsupp:
		// A kernel client without the cipher of the key refuses the map
		// with ENOTSUPP.
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Capability: "Cephx key type",
			Err: fmt.Errorf("%w; the client key is of type %d, not aes: a kernel client without that cipher refuses it; "+
				"use an aes key from a cluster with AuthConfig{KeyType: ceph.CipherAES}, or from ClientOptions.WithKeyType(ceph.CipherAES) "+
				"where the cluster's AllowedCiphers include aes", refused, *failed.KeyType)}
	case failed.Code == enxio:
		// The kernel refuses an image with features it does not support with
		// ENXIO, which rbd device map returns as its exit code; the reason is
		// only in the kernel log.
		return &ceph.OperationError{Kind: ceph.ErrUnsupported, Op: operation, Target: "kernel RBD client", Err: refused}
	}
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: operation, Target: "kernel RBD client", Err: refused}
}

func lastLine(b []byte) string {
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	return lines[len(lines)-1]
}

func seconds(d time.Duration) string { return kernelowner.Seconds(d) }

// ErrMappingLost means a confirmed mapping disappeared or its device was
// reused by another mapping. It also matches ceph.ErrInvalidRequest.
var ErrMappingLost = fmt.Errorf("confirmed kernel RBD mapping lost: %w", ceph.ErrInvalidRequest)

// Observe reads the mapping again from the engine kernel. It returns an
// error matching ErrMappingLost when the mapping is absent or replaced. An
// owner record that cannot be read is ceph.ErrEnvironmentUnavailable, not a
// lost mapping: the mapping may still exist.
//
//purpose:observation,native
func (c *Container) Observe(ctx context.Context) (*kernelclient.RBDMapping, error) {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if !c.confirmed || c.released || c.helperOff {
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "observe kernel RBD mapping", Err: errors.New("the fixture holds no confirmed mapping")}
	}
	reply, err := kernelowner.Run(ctx, c.Container, "observe kernel RBD mapping", lockWait, "observe", c.RecordID, seconds(lockWait))
	if err != nil {
		return nil, kernelowner.Classify(ctx, "observe kernel RBD mapping", err)
	}
	if reply.Status != kernelowner.StatusOK {
		return nil, kernelowner.Refusal("observe kernel RBD mapping", reply)
	}
	var observed kernelowner.Observation
	if err := reply.Decode(&observed); err != nil {
		return nil, err
	}
	current, err := kernelowner.Identity[kernelowner.Mapping](observed.Current)
	if err != nil {
		return nil, fmt.Errorf("observe kernel RBD mapping: decode the current mapping: %w", err)
	}
	if observed.State == "absent" || observed.State == "replaced" {
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "observe kernel RBD mapping", Err: fmt.Errorf("the mapping of device %s is %s: %w", c.Device.Device, observed.State, ErrMappingLost)}
	}
	if observed.State != "present" || current == nil {
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "observe kernel RBD mapping",
			Err: fmt.Errorf("the mapping of device %s is %s", c.Device.Device, observed.State)}
	}
	mapping := kernelclient.RBDMapping(*current)
	return &mapping, nil
}

// WithDevice hands the mapped block device to a separately started
// consumer container at path, such as /dev/xvdb: Docker resolves the device
// node on the engine host, so the consumer needs no Ceph tool, credential
// or privilege. A read-only mapping is handed over with read-only device
// access. Terminate the consumer before the fixture; while it holds the
// device open, the unmap is refused and the mapping retained.
//
//purpose:handoff
func (c *Container) WithDevice(path string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.confirmed || c.released || c.helperOff {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "hand off kernel RBD device", Err: errors.New("the fixture holds no confirmed mapping")}
		}
		if c.config.Filesystem != nil {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "hand off kernel RBD device",
				Err: errors.New("the device of a filesystem fixture carries its mounted filesystem; hand it off with WithMount")}
		}
		if !strings.HasPrefix(path, "/dev/") {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "hand off kernel RBD device", Err: fmt.Errorf("device path %q is not under /dev", path)}
		}
		permissions := "rwm"
		if c.config.ReadOnly || c.Device.ReadOnly {
			permissions = "rm"
		}
		device := container.DeviceMapping{PathOnHost: c.Device.Path, PathInContainer: path, CgroupPermissions: permissions}
		return testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.Devices = append(host.Devices, device)
		})(req)
	}
}

// Terminate unmaps the device, confirms in sysfs that the mapping with the
// recorded client and image identity is gone, retires the owner record and
// then removes the helper. A device number that now maps another image is
// left alone. While a consumer holds the device open the unmap is refused:
// Terminate returns an error that matches kernelclient.ErrUnresolved, keeps
// the helper and can be called again after the consumer is gone. A mapping
// whose creation was never confirmed is not unmapped: Terminate removes the
// helper and returns such an error, and kernelclient.Recover reports the
// record as ambiguous. Call it while the cluster still runs.
//
// In filesystem mode Terminate first removes a formatter container that an
// earlier removal left, then unmounts the filesystem, which a consumer's
// bind of it holds just as an open device does, then unmaps the device and
// removes the image that Run created, by its image ID: an image that
// replaced it under the same name is left alone and reported. Without an
// established image ID, as after a create whose outcome was lost, it
// removes only an image under the fixture's reserved name that a create
// which reported success made. An image that it cannot tie to its own
// create or trash move stays, and Terminate reports it with an error that
// matches kernelclient.ErrUnresolved.
//
// A Terminate that removed the helper while it reported an unresolved
// outcome, an ambiguous mapping or a retained image, returns that error
// again on every later call: the outcome stays reported.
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
	// A formatter left by a failed removal holds the device open: it goes
	// before the device.
	if err := c.dropFormatters(ctx); err != nil {
		return err
	}
	var releaseErr error
	if !c.released && c.Container != nil {
		outcome, err := c.release(ctx)
		switch {
		case err != nil:
			return err
		case outcome.Outcome == kernelclient.OutcomeReleased:
			c.released, c.mounted = true, false
		case outcome.Outcome == kernelclient.OutcomeAmbiguous:
			releaseErr = &kernelclient.UnresolvedError{Op: "unmap kernel RBD device", Resources: []kernelclient.Resource{outcome}}
		default:
			return &kernelclient.UnresolvedError{Op: "unmap kernel RBD device", Resources: []kernelclient.Resource{outcome}}
		}
	}
	if c.Container == nil {
		return releaseErr
	}
	if c.released {
		// An image is removed only after its mapping is gone.
		if err := c.removeImage(ctx); err != nil {
			if !errors.Is(err, kernelclient.ErrUnresolved) {
				return errors.Join(releaseErr, err)
			}
			// A retained image stays reported: no retry can tie it to the
			// fixture, so the helper goes.
			releaseErr = errors.Join(releaseErr, err)
		}
	} else if c.owned.started && !c.owned.removed {
		releaseErr = errors.Join(releaseErr, fmt.Errorf("the image %s that Run created stays while its mapping is unresolved", c.Prepared.ID))
	}
	if err := c.Container.Terminate(ctx, opts...); err != nil {
		return errors.Join(releaseErr, err)
	}
	c.helperOff, c.terminal = true, releaseErr
	return releaseErr
}

func (c *Container) release(ctx context.Context) (kernelclient.Resource, error) {
	reply, err := kernelowner.Run(ctx, c.Container, "unmap kernel RBD device", lockWait+kernelowner.ReleaseBound(c.config.Timeout), "unmap", c.RecordID,
		seconds(lockWait))
	if err != nil {
		return kernelclient.Resource{}, kernelowner.Classify(ctx, "unmap kernel RBD device", err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelclient.Resource{}, kernelowner.Refusal("unmap kernel RBD device", reply)
	}
	var result kernelowner.Verdict
	if err := reply.Decode(&result); err != nil {
		return kernelclient.Resource{}, err
	}
	device := c.Device
	resource := kernelclient.Resource{ID: c.RecordID, Kind: kernelclient.KindRBDMapping, Outcome: kernelclient.Outcome(result.Outcome), Detail: result.Detail,
		RBDMapping: &device, Candidates: kernelowner.Each(result.Candidates, func(m kernelowner.Mapping) kernelclient.RBDMapping { return kernelclient.RBDMapping(m) }),
		Holders: holders(result.Holders)}
	if c.mounted {
		mount := c.Mount
		resource.RBDMount = &mount
	}
	return resource, nil
}

// holders converts the holders that owner.py reported.
func holders(in []kernelowner.Holder) []kernelclient.Holder {
	return kernelowner.Each(in, func(h kernelowner.Holder) kernelclient.Holder { return kernelclient.Holder(h) })
}

func init() { hookreg.KRBD = (*Container).recordedMapping }

// recordedMapping copies both identities at the same point in a remount.
func (c *Container) recordedMapping(ctx context.Context) (kernelclient.RBDMapping, kernelclient.RBDMount, error) {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return kernelclient.RBDMapping{}, kernelclient.RBDMount{}, err
	}
	defer c.mu.Unlock()
	return c.Device, c.Mount, nil
}
