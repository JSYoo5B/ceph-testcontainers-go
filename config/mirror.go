package config

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	fsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	mobycl "github.com/moby/moby/client"
)

// MirrorBindings names caller-owned storage clusters and optional CephFS
// process observers. Decoding selects handles and callbacks without using them.
// The mirror owns each Docker client returned by a selected factory.
type MirrorBindings struct {
	Clusters                       map[string]*ceph.Container
	OriginalProcessClientFactories map[string]func(context.Context) (*mobycl.Client, error)
}

type rbdDocument struct {
	Version                                                int
	Source, Destination, Pool, SourceSite, DestinationSite string
	SourceNamespace, DestinationNamespace                  string
	Scope                                                  rbdmirror.Scope
	Mode                                                   rbdmirror.Mode
	Timing                                                 struct{ JournalPolling bool }
	DaemonCount                                            int
	NoInitialDaemons                                       bool
}

type fsDocument struct {
	Version                                                                       int
	Source, Destination, SourceFilesystem, DestinationFilesystem, DestinationSite string
	Directories                                                                   []string
	DaemonCount                                                                   int
	NoInitialDaemons                                                              bool
	OriginalProcessClientFactory                                                  *string
}

func refusal(root, field string, reason string) error {
	return servicehook.Invalid(fmt.Errorf("%s.%s: %s", root, field, reason))
}

func (b MirrorBindings) pair(root, source, destination string, count int, none bool) (*ceph.Container, *ceph.Container, error) {
	if _, err := multicluster.NormalizeInitialMirrorDaemonCount(count, none); err != nil {
		return nil, nil, refusal(root, "DaemonCount", err.Error())
	}
	src, dst := b.Clusters[source], b.Clusters[destination]
	if source == "" || src == nil {
		return nil, nil, refusal(root, "Source", "expected bound cluster")
	}
	if destination == "" || dst == nil || dst == src {
		return nil, nil, refusal(root, "Destination", "expected distinct bound cluster")
	}
	return src, dst, nil
}

// DecodeRBDMirror binds a version 1 RBD mirror document for rbd/mirror.Run.
// Pass the daemon image and raw customizers directly to Run. Run checks the
// live pools and namespaces. Decode errors match ceph.ErrInvalidRequest.
//
//purpose:construction
func DecodeRBDMirror(data []byte, b MirrorBindings) (rbdmirror.Option, error) {
	d, root, err := read[rbdDocument](data)
	if err != nil {
		return rbdmirror.Option{}, servicehook.Invalid(err)
	}
	src, dst, err := b.pair(root, d.Source, d.Destination, d.DaemonCount, d.NoInitialDaemons)
	if err != nil {
		return rbdmirror.Option{}, err
	}
	if err := d.validate(root); err != nil {
		return rbdmirror.Option{}, err
	}
	return rbdmirror.WithConfig(rbdmirror.Config{
		Source: src, Destination: dst, Pool: d.Pool, SourceSite: d.SourceSite, DestinationSite: d.DestinationSite,
		SourceNamespace: d.SourceNamespace, DestinationNamespace: d.DestinationNamespace, Scope: d.Scope, Mode: d.Mode,
		Timing:      rbdmirror.TimingProfile{JournalPolling: d.Timing.JournalPolling},
		DaemonCount: d.DaemonCount, NoInitialDaemons: d.NoInitialDaemons,
	}), nil
}

func (d rbdDocument) validate(root string) error {
	if !naming.ValidPoolReference(strings.TrimSpace(d.Pool), naming.PoolReferenceRule{CLIArgument: true}) {
		return refusal(root, "Pool", "expected a pool name")
	}
	for _, ns := range []struct{ field, value string }{{"SourceNamespace", d.SourceNamespace}, {"DestinationNamespace", d.DestinationNamespace}} {
		if len(ns.value) > 128 || ns.value != "" && !naming.PoolResource.MatchString(ns.value) {
			return refusal(root, ns.field, "invalid namespace")
		}
	}
	src, dst := strings.TrimSpace(d.SourceSite), strings.TrimSpace(d.DestinationSite)
	if src == "" {
		src = "source"
	}
	if dst == "" {
		dst = "destination"
	}
	if strings.HasPrefix(src, "-") {
		return refusal(root, "SourceSite", "invalid site")
	}
	if strings.HasPrefix(dst, "-") || src == dst {
		return refusal(root, "DestinationSite", "expected a distinct site")
	}
	switch d.Scope {
	case "", rbdmirror.ScopeImage:
		if d.Mode != "" && d.Mode != rbdmirror.ModeSnapshot && d.Mode != rbdmirror.ModeJournal {
			return refusal(root, "Mode", "expected snapshot or journal")
		}
	case rbdmirror.ScopePool:
		if d.Mode != "" && d.Mode != rbdmirror.ModeJournal {
			return refusal(root, "Mode", "pool scope requires journal")
		}
	default:
		return refusal(root, "Scope", "expected image or pool")
	}
	if d.Timing.JournalPolling && d.Mode != rbdmirror.ModeJournal && d.Scope != rbdmirror.ScopePool {
		return refusal(root, "Timing.JournalPolling", "requires journal mode")
	}
	return nil
}

// DecodeCephFSMirror binds a version 1 CephFS mirror document for cephfs/mirror.Run.
// Pass the daemon image and raw customizers directly to Run. Run checks the
// live filesystems. Decode errors match ceph.ErrInvalidRequest.
//
//purpose:construction
func DecodeCephFSMirror(data []byte, b MirrorBindings) (fsmirror.Option, error) {
	d, root, err := read[fsDocument](data)
	if err != nil {
		return fsmirror.Option{}, servicehook.Invalid(err)
	}
	src, dst, err := b.pair(root, d.Source, d.Destination, d.DaemonCount, d.NoInitialDaemons)
	if err != nil {
		return fsmirror.Option{}, err
	}
	if err := d.validate(root); err != nil {
		return fsmirror.Option{}, err
	}
	cfg := fsmirror.Config{
		Source: src, Destination: dst,
		SourceFilesystem: d.SourceFilesystem, DestinationFilesystem: d.DestinationFilesystem,
		DestinationSite: d.DestinationSite, Directories: d.Directories,
		DaemonCount: d.DaemonCount, NoInitialDaemons: d.NoInitialDaemons,
	}
	if ref := d.OriginalProcessClientFactory; ref != nil {
		cfg.OriginalProcessClientFactory = b.OriginalProcessClientFactories[*ref]
		if *ref == "" || cfg.OriginalProcessClientFactory == nil {
			return fsmirror.Option{}, refusal(root, "OriginalProcessClientFactory", "expected bound factory")
		}
	}
	return fsmirror.WithConfig(cfg), nil
}

func (d fsDocument) validate(root string) error {
	if !naming.PoolResource.MatchString(d.SourceFilesystem) {
		return refusal(root, "SourceFilesystem", "expected filesystem name")
	}
	if !naming.PoolResource.MatchString(d.DestinationFilesystem) {
		return refusal(root, "DestinationFilesystem", "expected filesystem name")
	}
	if strings.ContainsAny(d.DestinationSite, "@/\x00\r\n\t ") {
		return refusal(root, "DestinationSite", "invalid site")
	}
	if len(d.Directories) == 0 {
		return refusal(root, "Directories", "expected at least one directory")
	}
	// Trailing slashes keep sibling names such as /a and /ab distinct.
	prefixes := make([]string, 0, len(d.Directories))
	for i, dir := range d.Directories {
		field := fmt.Sprintf("Directories[%d]", i)
		if !path.IsAbs(dir) || strings.ContainsRune(dir, 0) {
			return refusal(root, field, "expected absolute directory")
		}
		prefix := strings.TrimSuffix(path.Clean(dir), "/") + "/"
		for _, prev := range prefixes {
			if strings.HasPrefix(prev, prefix) || strings.HasPrefix(prefix, prev) {
				return refusal(root, field, "overlapping directories")
			}
		}
		prefixes = append(prefixes, prefix)
	}
	return nil
}
