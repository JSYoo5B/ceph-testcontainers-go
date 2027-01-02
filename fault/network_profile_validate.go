package fault

import (
	"errors"
	"math"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

// validate checks a fault's percentages; name is its NetworkProfile field.
func (f NetworkPacketFault) validate(name string) error {
	switch {
	case math.IsNaN(f.Percent) || f.Percent < 0 || f.Percent > 100:
		return nshelper.InvalidRequest("network profile %s.Percent must be a percentage from 0 to 100", name)
	case math.IsNaN(f.Correlation) || f.Correlation < 0 || f.Correlation > 100:
		return nshelper.InvalidRequest("network profile %s.Correlation must be a percentage from 0 to 100", name)
	case f.Percent == 0 && f.Correlation != 0:
		return nshelper.InvalidRequest("network profile %s.Correlation needs a Percent", name)
	}
	return nil
}

// validateNetworkProfile checks a NetworkProfile before anything runs.
func validateNetworkProfile(profile NetworkProfile) error {
	return validateProfile(profile, true)
}

// validateProfile checks a NetworkProfile, with a Ceph network plane or, for
// ApplyLinkProfile, without one.
func validateProfile(profile NetworkProfile, plane bool) error {
	if strings.TrimSpace(profile.HelperImage) == "" {
		// The extension is not selected.
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Capability: "netem extension",
			Err: errors.New("network profile needs NetworkProfile.HelperImage: the netem helper is never selected implicitly")}
	}
	// Every check runs: allowing a zero delay with a Loss must not skip the
	// selection's checks. Peer and PeerPort are the one-peer form of Peers:
	// past the checks of the form itself, both are checked as the one
	// selection that every later stage uses.
	peers := profile.selection()
	noDelay := profile.Delay == 0 && (profile.Loss > 0 || profile.Rate > 0 || !profile.Duplicate.IsZero() || !profile.Corrupt.IsZero())
	switch {
	case plane && profile.Plane != ceph.PublicNetworkPlane && profile.Plane != ceph.ClusterNetworkPlane:
		return nshelper.InvalidRequest("invalid Ceph network plane")
	case !plane && profile.Plane != "":
		return nshelper.InvalidRequest("a link profile names its network; leave NetworkProfile.Plane empty")
	case math.IsNaN(profile.Loss) || profile.Loss < 0 || profile.Loss > 100:
		return nshelper.InvalidRequest("network profile Loss must be a percentage from 0 to 100")
	case !noDelay && (profile.Delay < time.Millisecond || profile.Delay > MaxNetworkDelay):
		return nshelper.InvalidRequest("network profile Delay must be between 1ms and %v, or zero with a Loss, a Rate, a Duplicate or a Corrupt", MaxNetworkDelay)
	case profile.Rate != 0 && (profile.Rate < MinNetworkRate || profile.Rate > MaxNetworkRate):
		return nshelper.InvalidRequest("network profile Rate must be between %v and %v, or zero", MinNetworkRate, MaxNetworkRate)
	case profile.Rate%8 != 0:
		return nshelper.InvalidRequest("network profile Rate must be whole bytes per second, a multiple of 8 bit/s")
	case profile.QueueLimit != 0 && profile.Rate == 0:
		return nshelper.InvalidRequest("network profile QueueLimit needs a Rate")
	case profile.QueueLimit < 0 || profile.QueueLimit > MaxNetworkQueueLimit:
		return nshelper.InvalidRequest("network profile QueueLimit must be between 1 and %d packets, or zero for %d", MaxNetworkQueueLimit, DefaultNetworkQueueLimit)
	case profile.Jitter < 0 || profile.Jitter > profile.Delay:
		return nshelper.InvalidRequest("network profile Jitter must be between 0 and the Delay")
	case profile.Delay%time.Microsecond != 0 || profile.Jitter%time.Microsecond != 0:
		return nshelper.InvalidRequest("network profile Delay and Jitter must be whole microseconds")
	case profile.PeerPort != 0 && !profile.Peer.IsValid():
		return nshelper.InvalidRequest("network profile PeerPort needs a Peer")
	case profile.Peer.IsValid() && profile.Peers != nil:
		return nshelper.InvalidRequest("network profile takes either Peer and PeerPort or Peers")
	case profile.Peers != nil && (len(profile.Peers) == 0 || len(profile.Peers) > MaxNetworkPeers):
		return nshelper.InvalidRequest("network profile Peers needs 1 to %d peers", MaxNetworkPeers)
	case profile.Direction < Outbound || profile.Direction > BothDirections:
		return nshelper.InvalidRequest("network profile Direction %v is not Outbound, Inbound or BothDirections", profile.Direction)
	case profile.Phase < AllPackets || profile.Phase > ConnectionSetup:
		return nshelper.InvalidRequest("network profile Phase %v is not AllPackets or ConnectionSetup", profile.Phase)
	case profile.Direction != Outbound && len(peers) == 0:
		return nshelper.InvalidRequest("network profile Direction %v needs a Peer or Peers: the other direction is shaped at each peer's endpoint", profile.Direction)
	case profile.Phase == ConnectionSetup && len(peers) == 0:
		return nshelper.InvalidRequest("network profile Phase %v needs a Peer or Peers", profile.Phase)
	}
	for _, fault := range []struct {
		name  string
		fault NetworkPacketFault
	}{{"Reorder", profile.Reorder}, {"Duplicate", profile.Duplicate}, {"Corrupt", profile.Corrupt}} {
		if err := fault.fault.validate(fault.name); err != nil {
			return err
		}
	}
	if !profile.Reorder.IsZero() {
		switch {
		case profile.Delay == 0:
			return nshelper.InvalidRequest("network profile Reorder needs a Delay: netem reorders by sending some packets ahead of the delayed ones")
		case profile.Jitter != 0:
			return nshelper.InvalidRequest("network profile Reorder takes no Jitter: a jitter reorders packets by itself, and the two cannot be told apart")
		case profile.Rate != 0:
			return nshelper.InvalidRequest("network profile Reorder takes no Rate: netem sends the reordered packets past the rate limit")
		}
	}
	seen := map[NetworkPeer]bool{}
	for _, peer := range peers {
		switch {
		case !peer.Addr.IsValid() || peer.Addr.Is4In6() || peer.Addr.Zone() != "" || peer.Addr.IsUnspecified():
			return nshelper.InvalidRequest("network profile peer %v is not a plain IPv4 or IPv6 address", peer.Addr)
		case seen[peer]:
			return nshelper.InvalidRequest("network profile Peers has %v port %d twice", peer.Addr, peer.Port)
		}
		seen[peer] = true
	}
	return nil
}
