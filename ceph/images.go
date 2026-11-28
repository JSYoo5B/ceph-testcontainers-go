package ceph

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
)

// ImageSet selects the roles runtime contract. All explicitly supplies every
// role from one image. Otherwise Essential is required and optional roles are
// required when their feature is used; there is no fallback to Essential.
//
// MGR is the one role with a default: the image of every manager the cluster
// starts, the initial active and standby candidates of Run as well as those
// that AddManager adds later. Left empty it is Essential (with All, the All
// image), so a set without MGR runs managers as before. All may be combined
// with MGR, which then replaces only the MGR role. The image is a whole MGR
// container image, not a sidecar, and must ship the ceph-mgr daemon and its
// modules of the cluster's Ceph release: when MGR is not Essential, each
// manager start first runs ceph-mgr --version in a short-lived probe container
// of the image and fails, before the manager's identity, key or container
// exists, when it reports another release than ClusterFacts.CephVersion.
// DaemonOptions.WithImage of one AddManager call takes precedence over MGR.
// After successful startup, [FactsOf] returns the resolved MGR image
// in the snapshot’s Images.MGR field.
type ImageSet struct {
	Essential string
	Client    string
	CephFS    string
	RBDAux    string
	RGW       string
	MGR       string
	All       string
}

func (s ImageSet) normalized() (ImageSet, error) {
	for _, role := range []struct{ name, image string }{
		{"essential", s.Essential}, {"client", s.Client}, {"CephFS", s.CephFS}, {"RBD auxiliary", s.RBDAux},
		{"RGW", s.RGW}, {"MGR", s.MGR}, {"all", s.All},
	} {
		if role.image == "" {
			continue
		}
		if err := validateImageReference(role.image); err != nil {
			return s, fmt.Errorf("%s image: %w", role.name, err)
		}
	}
	if s.All != "" {
		if s.Essential != "" || s.Client != "" || s.CephFS != "" || s.RBDAux != "" || s.RGW != "" {
			return s, fmt.Errorf("all cannot be combined with role images other than MGR")
		}
		s.Essential, s.Client, s.CephFS, s.RBDAux, s.RGW = s.All, s.All, s.All, s.All, s.All
		s.All = ""
	}
	if s.Essential == "" {
		return s, fmt.Errorf("essential image is required")
	}
	// The MGR default rule: managers use Essential unless MGR selects
	// another image. No other role defaults to Essential.
	if s.MGR == "" {
		s.MGR = s.Essential
	}
	return s, nil
}

// ImageOptions is the image group of the Ceph configuration: a plain value with
// chainable, value-returning methods. It is not a customizer. Pass it to Run
// through its one grouped option function, WithImageOptions, which Run applies
// and validates like any Option before it creates a resource. The zero value
// changes nothing.
//
//	cluster, err := ceph.Run(ctx, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
//
// Each method sets one field. Within one value a later call of the same method
// replaces the earlier one. Run refuses a field that two WithImageOptions
// options both set, even when they agree, so argument order never decides a
// conflict. The pattern for every configuration group, and the composition
// rules, are in docs/contributing/configuration-composition.md.
type ImageOptions struct {
	images            ImageSet
	imagesSet         bool
	cephfs, rgw       string
	cephfsSet, rgwSet bool
}

// WithImageOptions is the grouped option function that carries an ImageOptions
// to Run. Like every Option it changes the cluster settings only and never
// reaches a container request.
//
//purpose:construction
func WithImageOptions(config ImageOptions) Option {
	return func(o *options) error { return config.apply(o) }
}

// WithImageSet selects explicit role images. The set is the one authoritative
// image configuration: Essential starts the MON and OSD daemons, and the MGR
// daemons unless the set's MGR selects another image, so the image argument of
// Run must be empty or equal to Essential and is not a second input. An All set
// supplies every role. A role that a requested feature needs and the set leaves
// empty is refused; there is no fallback to Essential, except the documented
// MGR default of ImageSet. An
// explicit empty set is refused, not read as unspecified. WithCephFSImage and
// WithRGWImage replace the matching role of the set. The ImageSet is copied.
//
//purpose:construction
func (o ImageOptions) WithImageSet(images ImageSet) ImageOptions {
	o.images, o.imagesSet = images, true
	return o
}

// WithCephFSImage selects the image of the CephFS role: every metadata server
// of the cluster, those started by Run with cephfs.WithFilesystems as well as
// those started later. Without it MDS daemons use the CephFS role of the
// cluster's images, which is the Run image unless WithImageSet selects another.
// The CephFS role in ClusterFacts.Images is the usual image argument of
// cephfs/mirror.Run. With WithImageSet it replaces the set's CephFS role. Use matching
// Ceph versions. A blank image is refused.
//
//purpose:construction
func (o ImageOptions) WithCephFSImage(image string) ImageOptions {
	o.cephfs, o.cephfsSet = image, true
	return o
}

// WithRGWImage selects the image of the RGW role: every gateway of the cluster,
// those started by Run with rgw.WithGateways as well as those started later
// with rgw.Start. Without it gateways use the RGW role of the cluster's images,
// which is the Run image unless WithImageSet selects another.
// Multisite setup clients use the RGW role recorded in ClusterFacts.Images.
// Multisite gateways use the image passed to multisite.Run. With
// WithImageSet it replaces the set's RGW role. Use matching Ceph versions. A
// blank image is refused.
//
//purpose:construction
func (o ImageOptions) WithRGWImage(image string) ImageOptions {
	o.rgw, o.rgwSet = image, true
	return o
}

// apply validates the fields o set and, only if all are valid, writes them to
// the settings. It refuses a field that an earlier WithImageOptions already set.
func (o ImageOptions) apply(settings *options) error {
	if o.imagesSet && settings.imageSet != nil {
		return fmt.Errorf("image set selected twice")
	}
	if o.cephfsSet && settings.cephfsOverride != "" {
		return fmt.Errorf("CephFS image selected twice")
	}
	if o.rgwSet && settings.rgwOverride != "" {
		return fmt.Errorf("RGW image selected twice")
	}
	if o.cephfsSet {
		if err := validateImageField("CephFS image", o.cephfs); err != nil {
			return err
		}
	}
	if o.rgwSet {
		if err := validateImageField("RGW image", o.rgw); err != nil {
			return err
		}
	}
	var normalized ImageSet
	if o.imagesSet {
		var err error
		if normalized, err = o.images.normalized(); err != nil {
			return err
		}
		settings.imageSet = &normalized
	}
	if o.cephfsSet {
		settings.cephfsOverride = o.cephfs
	}
	if o.rgwSet {
		settings.rgwOverride = o.rgw
	}
	return nil
}

func configureImages(o *options) error {
	if o.imageSet == nil {
		images := o.defaultImages()
		o.imageSet = &images
	}
	s := o.imageSet
	// With an image set, the Run image is not a second input: empty or the set's
	// essential image.
	if o.essentialImage == "" {
		o.essentialImage = s.Essential
	}
	if o.essentialImage != s.Essential {
		return fmt.Errorf("Run image %q must be empty or equal the essential image %q of the image set", o.essentialImage, s.Essential)
	}
	// WithCephFSImage and WithRGWImage replace their role of the image set.
	if o.cephfsOverride != "" {
		s.CephFS = o.cephfsOverride
	}
	if o.rgwOverride != "" {
		s.RGW = o.rgwOverride
	}
	for _, service := range o.services {
		switch service.Kind() {
		case "rbd":
			if s.Client == "" {
				return fmt.Errorf("client image is required by initial RBD services")
			}
		case "cephfs":
			if s.CephFS == "" || s.Client == "" {
				return fmt.Errorf("cephfs and client images are required by initial CephFS services")
			}
		case "rgw":
			if s.RGW == "" {
				return fmt.Errorf("rgw image is required by initial gateways")
			}
		}
	}
	return nil
}

// ClientContainer returns the owned userspace toolkit executor. It starts
// lazily for a separate client image; aggregate images reuse the control-plane executor.
//
// Run rados, rbd and the Python client bindings there. The first attachment is
// serialized with MON topology changes and honours cancellation, and the
// cluster owns the container's partial or successful teardown. RBD and CephFS
// operations, ObjectWatchers and PGInconsistencies use it, while daemon-local
// sockets and process observations stay on their daemon.
//
//purpose:handoff,native
func (c *Container) ClientContainer(ctx context.Context) (testcontainers.Container, error) {
	if c == nil {
		return nil, fmt.Errorf("ceph cluster is unavailable")
	}

	// Initial attachment must observe one MON configuration: a concurrent
	// topology refresh cannot inventory a toolkit that has not been created yet.
	if images := c.staticFacts().Images; images.Client != "" && images.Client != images.Essential {
		if err := c.lockTopology(ctx); err != nil {
			return nil, err
		}
		defer c.mu.Unlock()
	}
	return c.featureClient().startedContainer(ctx)
}
