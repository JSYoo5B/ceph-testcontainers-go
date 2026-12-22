package fault

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

// Site selects whole independent IPv4 bridge clusters for one scenario.
// Membership never follows a mirror, a network attachment or a zone name.
type Site []*ceph.Container

func validateSites(sites ...Site) error {
	seen := map[string]bool{}
	for _, site := range sites {
		if len(site) == 0 {
			return nshelper.InvalidRequest("empty site")
		}
		for _, c := range site {
			facts, err := ceph.FactsOf(c)
			if err != nil || c.Container == nil || facts.UsesHostNetwork || facts.AddressFamily != ceph.AddressIPv4 || facts.NetworkName == "" || seen[facts.NetworkName] {
				return nshelper.InvalidRequest("sites require distinct IPv4 bridge clusters")
			}
			seen[facts.NetworkName] = true
		}
	}
	return nil
}

// SiteLease records the running daemons selected before each pause or kill.
// ContainerIDs includes uncertain attempts. A previously stopped or paused
// daemon refuses the operation and is never resumed by this lease.
type SiteLease struct {
	ContainerIDs []string
	monitors     ZoneLease
	effects      ZoneLease
}

// Restore undoes outstanding effects in reverse order. Retry with a fresh
// bounded context on error and check convergence separately.
//
//purpose:condition,lifetime
func (l *SiteLease) Restore(ctx context.Context) error {
	if l == nil {
		return nil
	}
	// A peer attachment can claim an address on another selected cluster.
	// Recover all monmap addresses before starting any such daemon.
	if err := l.monitors.Restore(ctx); err != nil {
		return err
	}
	return l.effects.Restore(ctx)
}

// PauseSite freezes resident daemons in every AZ of site. Restore any
// returned lease even after partial failure. Keep membership stable.
//
//purpose:condition
func PauseSite(ctx context.Context, site Site) (*SiteLease, error) {
	return affectSite(ctx, site, false)
}

// CrashSite kills the site's resident daemons. Restore restarts their
// original containers. Restore any returned lease even after partial failure.
// Keep membership and network attachments stable until recovery.
//
//purpose:condition
func CrashSite(ctx context.Context, site Site) (*SiteLease, error) {
	return affectSite(ctx, site, true)
}

func affectSite(ctx context.Context, site Site, crash bool) (*SiteLease, error) {
	if err := validateSites(site); err != nil {
		return nil, err
	}
	// A pause retains cluster-by-cluster partial leases. A crash needs
	// admission for the entire site before the first destructive operation.
	var lease *SiteLease
	for len(site) > 0 {
		n := 1
		if crash {
			n = len(site)
		}
		part, err := affectZone(ctx, site[:n], "", crash, true)
		if part != nil {
			if lease == nil {
				lease = &SiteLease{}
			}
			for _, process := range part.processes {
				lease.ContainerIDs = append(lease.ContainerIDs, process.id)
				group := &lease.effects
				if process.pin != nil {
					group = &lease.monitors
				}
				group.undo = append(group.undo, process.restore)
			}
		}
		if err != nil {
			return lease, err
		}
		site = site[n:]
	}
	return lease, nil
}
