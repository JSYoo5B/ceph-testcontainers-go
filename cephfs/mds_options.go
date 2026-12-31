package cephfs

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// MDSOptions is the configuration of one MDS that Filesystem.AddMDS or
// MDS.StartReplacement starts. It is a plain value with chainable,
// value-returning methods. It applies to that daemon only and never changes
// the cluster's settings or any other daemon. The zero value changes nothing.
//
//	standby, err := fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(image))
//
// Within one value a later call of the same method replaces the earlier one. A
// field set by two values is refused with ceph.ErrInvalidRequest, even when
// they agree.
type MDSOptions struct {
	image    string
	imageSet bool
}

// WithImage starts the one new MDS from image, with the semantics of
// ceph.DaemonOptions.WithImage. The image must contain ceph-mds and the tools
// that the fixture's startup script and MDS.AdminSocket use, as the cephfs
// role image does. Nothing here checks that the image exists, its release or
// its compatibility with the running cluster and filesystem, and no
// mixed-version combination is claimed to work.
//
// It takes precedence over an image that a container customizer of Start
// selects for every MDS of the filesystem. The other customizers still apply.
//
// The override belongs to that daemon: Stop and Start keep the container, and
// MDS.Image reports it. The cluster's CephFS image, ceph.ClusterFacts and the
// other MDSs do not change.
//
// The reference must be non-empty and free of whitespace and control
// characters. A refusal matches ceph.ErrInvalidRequest and happens before any
// lock is taken and any daemon name, key or container is created.
//
//purpose:construction
func (o MDSOptions) WithImage(image string) MDSOptions {
	o.image, o.imageSet = image, true
	return o
}

// resolveMDSOptions merges and validates configs without touching any
// cluster state.
func resolveMDSOptions(configs []MDSOptions) (MDSOptions, error) {
	var resolved MDSOptions
	for i, config := range configs {
		if !config.imageSet {
			continue
		}
		if resolved.imageSet {
			return MDSOptions{}, servicehook.Invalid(errors.New("MDS image set by more than one MDSOptions"))
		}
		if err := clusterutil.ValidateImageReference(config.image); err != nil {
			return MDSOptions{}, servicehook.Invalid(fmt.Errorf("MDS options %d: %w", i, err))
		}
		resolved = config
	}
	return resolved, nil
}

// imageOr returns the selected image, or image when none was selected.
func (o MDSOptions) imageOr(image string) string {
	if o.imageSet {
		return o.image
	}
	return image
}

// settleImage is the last customizer of an MDS start. The filesystem's own
// customizers run before it and may select an image too: one selected in o
// wins over theirs, and image receives the one the container starts from.
func (o MDSOptions) settleImage(image *string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		if o.imageSet {
			req.Image, req.FromDockerfile = o.image, testcontainers.FromDockerfile{}
		}
		*image = req.Image
		return nil
	}
}

// AddMDS starts one more MDS for this filesystem, waits until it is ready and
// returns it. The active ranks do not change, so the new daemon becomes a
// standby, or a journal follower with Config.StandbyReplay. It starts from the
// cluster's CephFS image unless MDSOptions.WithImage names another one.
//
// The requested standby count becomes the number of owned MDSs beyond the
// active ranks: AddMDS raises it by one, or fills the place of a daemon that
// MDS.RemoveStopped retired. ScaleMDS can change the counts afterward. The
// MDSs that ScaleMDS starts use the cluster's CephFS image, and when it
// retires standbys it takes the newest first, whatever their image.
//
// Every owned MDS must run and be active or a registered standby, as for
// ScaleMDS. A filesystem created with NoInitialMDS gets its first MDS from
// ScaleMDS. Run it without concurrent failure injection or FSMap edits. When
// the start fails, a non-nil MDS stays owned by the cluster and counted for
// cleanup. A nil MDS leaves the counts as they were.
//
//purpose:construction,condition
func (fs *Filesystem) AddMDS(ctx context.Context, opts ...MDSOptions) (*MDS, error) {
	if fs == nil || fs.base().Cluster() == nil {
		return nil, errNilCluster
	}
	options, err := resolveMDSOptions(opts)
	if err != nil {
		return nil, err
	}
	fleet := fs.fleet()
	return fleet.addMDS(ctx, options, fleet.startService)
}

// addMDS is AddMDS for resolved options.
func (f mdsFleet) addMDS(ctx context.Context, options MDSOptions, start mdsStarter) (*MDS, error) {
	c := f.core.Cluster()
	release, err := lockSetupThenTopology(ctx, c)
	if err != nil {
		return nil, err
	}
	defer release()
	err = f.checkScaleOwner()
	active := f.config.ActiveMDS
	servicehook.Unlock(c)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	status, err := f.checkScalable(ctx)
	if err != nil {
		return nil, err
	}
	if status.MaxMDS != active {
		return nil, servicehook.Invalid(fmt.Errorf("cephfs has max_mds %d, not the requested %d; finish ScaleMDS before adding an MDS", status.MaxMDS, active))
	}
	if f.mds.replayPaused {
		if err := f.restoreStandbyReplay(ctx); err != nil {
			return nil, err
		}
	}
	standby := 0
	published := func(*MDS) {
		standby = f.mds.roster.count() - active
		f.config.StandbyMDS = standby
	}
	daemon, err := f.startMDSWithAdmission(ctx, start, options, nil, published)
	if err != nil {
		return daemon, fmt.Errorf("add cephfs MDS: %w", err)
	}
	if daemon == nil {
		return nil, errors.New("MDS service returned no owned handle")
	}
	if err := f.setMDSCounts(ctx, active, active, standby); err != nil {
		return daemon, err
	}
	return daemon, f.waitReady(ctx)
}

// clusterImage is the image of every MDS that selects none.
func (f mdsFleet) clusterImage() string {
	return servicehook.ServiceImage(f.core.Cluster(), "cephfs")
}

// Image returns the image this MDS container was started from: the
// MDSOptions.WithImage override, the image that a container customizer of Start
// selected, or the cluster's CephFS image, ceph.ClusterFacts.Images.CephFS. It
// is empty when such a customizer builds the image instead. A replacement that selects no image reports
// the image of the MDS it replaces.
//
//purpose:observation
func (daemon *MDS) Image() string {
	if daemon == nil || daemon.identity == nil {
		return ""
	}
	return daemon.identity.image
}

// Version returns the release that this running MDS reports itself, such as
// "20.2.4", from its own admin socket. It does not use
// ceph.ClusterFacts.CephVersion, which describes the first MON and the CLI.
// It works under the same conditions as AdminSocket, and a stopped daemon, a
// stale handle or an unrecognized reply returns an error.
//
//purpose:observation
func (daemon *MDS) Version(ctx context.Context) (string, error) {
	output, err := daemon.AdminSocket(ctx, "version")
	if err != nil {
		return "", err
	}
	version, err := clusterutil.ParseDaemonVersion(output)
	if err != nil {
		return "", fmt.Errorf("version of mds.%s: %w", daemon.identity.name, err)
	}
	return version, nil
}
