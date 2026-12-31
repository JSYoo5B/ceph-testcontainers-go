package ceph

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/testcontainers/testcontainers-go"
)

// DaemonOptions is the configuration of one daemon that AddMonitor or AddManager
// creates, or that MonitorContainer.Replace starts again (AddOSD takes
// OSDOptions). It is a plain value with chainable,
// value-returning methods. It applies to that daemon only and never changes the
// cluster's settings or any other daemon. The zero value changes nothing.
//
//	mon, err := cluster.AddMonitor(ctx, "b", ceph.DaemonOptions{}.WithImage(image))
//
// Within one value a later call of the same method replaces the earlier one. A
// field set by two values is refused with ErrInvalidRequest, even when they
// agree.
type DaemonOptions struct {
	image    string
	imageSet bool
	clock    bool
}

// WithImage starts the one new daemon from image instead of the cluster's
// image for that daemon: the essential image for a MON, the MGR image of the
// cluster's ImageSet (Essential unless the set's MGR selects another) for a
// MGR. It takes precedence over that selection for this daemon only. The image
// must contain the daemon's binary and the tools the fixture's startup scripts
// use, as the essential image does. A joining host-network MON needs python3
// to read its TCP listeners from /proc, even without a store volume.
// Nothing here checks the image's release or compatibility with the running cluster.
//
// The override belongs to that daemon: Stop and Start keep the container, and
// the daemon's handle reports it with Image. It does not change ClusterFacts,
// which describes the cluster's own settings and its first MON, and a CLI,
// client or helper container still uses the cluster's images.
//
// The image reference must be non-empty and free of whitespace and control
// characters. A refusal matches ErrInvalidRequest and happens before the
// topology lock and before any daemon identity, key or container is created;
// nothing checks that the image exists. MGR containers are never recreated, so
// their image does not change for their lifetime; a MON keeps its image unless
// MonitorContainer.Replace starts it from another one.
// ClusterFacts.Images and ClusterFacts.CephVersion, and the images recorded in
// a finalization manifest or verification report, keep describing the cluster
// and its first MON; the diagnostics archive records each container's image
// from Docker. A client container, and a MGR started from the cluster's MGR
// image, are still refused when their release differs from
// ClusterFacts.CephVersion. This is a building block: no mixed-version or
// upgrade combination is claimed to work.
//
//purpose:construction
func (o DaemonOptions) WithImage(image string) DaemonOptions {
	o.image, o.imageSet = image, true
	return o
}

// resolveDaemonOptions merges and validates configs without touching any
// cluster state.
func resolveDaemonOptions(configs []DaemonOptions) (DaemonOptions, error) {
	var resolved DaemonOptions
	clock := false
	for i, config := range configs {
		if config.clock {
			if clock {
				return DaemonOptions{}, invalidRequest("clock instrumentation set by more than one DaemonOptions")
			}
			clock = true
		}
		if !config.imageSet {
			continue
		}
		if resolved.imageSet {
			return DaemonOptions{}, invalidRequest("daemon image set by more than one DaemonOptions")
		}
		if err := validateImageReference(config.image); err != nil {
			return DaemonOptions{}, invalid(fmt.Errorf("daemon options %d: %w", i, err))
		}
		resolved = config
	}
	resolved.clock = clock
	return resolved, nil
}

// monitorImage returns the image a new MON starts from: its override, or the
// cluster's essential image.
func (o options) monitorImage(daemon DaemonOptions) string {
	if daemon.imageSet {
		return daemon.image
	}
	return o.essentialImage
}

// managerLaunch is the image a new MGR starts from and the release its
// ceph-mgr must report. An empty release checks nothing.
type managerLaunch struct {
	image, release string
}

// managerLaunch resolves the image of a new MGR. The precedence is the
// DaemonOptions.WithImage override, then the cluster's MGR image, which is the
// essential image unless ImageSet.MGR selects another. The override is an
// explicit mixed-version building block and is never release-checked; a
// cluster MGR image other than the essential image must report the release of
// the first MON.
func (c *Container) managerLaunch(daemon DaemonOptions) managerLaunch {
	if daemon.imageSet {
		return managerLaunch{image: daemon.image}
	}
	image := c.settings.effectiveImages().MGR
	if image == "" || image == c.settings.essentialImage {
		return managerLaunch{image: c.settings.essentialImage}
	}
	return managerLaunch{image: image, release: c.staticFacts().CephVersion}
}

// runDaemon starts the container of a new MON or MGR from image.
func (c *Container) runDaemon(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	if c.daemonRunner != nil {
		return c.daemonRunner(ctx, image, opts...)
	}
	return runContainer(ctx, image, opts...)
}

// Image returns the image this MON container was started from: the
// DaemonOptions.WithImage override, or the cluster's essential image.
//
//purpose:observation
func (m *MonitorContainer) Image() string {
	if m == nil {
		return ""
	}
	return m.image
}

// Image returns the image this MGR container was started from: the
// DaemonOptions.WithImage override, or the cluster's MGR image,
// ClusterFacts.Images.MGR, as the reference it was requested by. A MGR of a
// cluster MGR image other than the essential image runs the image ID that its
// release check accepted, which the reference may no longer name.
//
//purpose:observation
func (m *ManagerContainer) Image() string {
	if m == nil {
		return ""
	}
	return m.image
}

// Image returns the image this OSD container was started from: the
// OSDOptions.WithImage override, or the cluster's essential image. DetachedOSD.Reopen
// starts the OSD from the same image again.
//
//purpose:observation
func (o *OSDContainer) Image() string {
	if o == nil {
		return ""
	}
	return o.image
}

// Image returns the image the detached OSD ran from, which DetachedOSD.Reopen
// uses again.
//
//purpose:observation
func (d *DetachedOSD) Image() string {
	if d == nil {
		return ""
	}
	return d.image
}

// validateImageField validates the image reference of one option field
// named field. A blank value keeps the refusal it always had; any other
// value passes validateImageReference.
func validateImageField(field, image string) error {
	if strings.TrimSpace(image) == "" {
		return fmt.Errorf("%s must not be blank", field)
	}
	if err := validateImageReference(image); err != nil {
		return fmt.Errorf("%s: %w", field, err)
	}
	return nil
}

// validateImageReference is the one validation of an image reference: every
// image field of ImageSet, ImageOptions, ZoneConfig, ClockConfig,
// DaemonOptions and OSDOptions passes it before Run or the operation creates
// anything. A reference with whitespace or a control character is not a
// valid Docker reference and would fail only after networks exist. Each
// caller names the image in its error.
func validateImageReference(image string) error {
	if image == "" {
		return fmt.Errorf("image reference must not be empty")
	}
	if strings.ContainsFunc(image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return fmt.Errorf("image reference must not contain whitespace or control characters")
	}
	return nil
}
