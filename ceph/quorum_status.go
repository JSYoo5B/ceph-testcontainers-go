package ceph

import "slices"

// quorumMember is the element type of QuorumStatus.MonMap.Mons. The alias
// names the anonymous struct for the helpers without changing the public
// type.
type quorumMember = struct {
	Name        string `json:"name"`
	PublicAddrs struct {
		Addrvec []quorumAddress `json:"addrvec"`
	} `json:"public_addrs"`
}

// quorumAddress is the element type of quorumMember.PublicAddrs.Addrvec, an
// alias for the same reason.
type quorumAddress = struct {
	Type string `json:"type"`
	Addr string `json:"addr"`
}

// QuorumStatus contains the actual quorum and advertised monitor addresses
// of one quorum_status read. MonMapEpoch and ElectionEpoch are the native
// monmap and election epochs of that read, and Leader is the quorum leader it
// names, empty without a quorum.
type QuorumStatus struct {
	MonMapEpoch   uint64   `json:"-"`
	ElectionEpoch uint64   `json:"election_epoch"`
	Leader        string   `json:"quorum_leader_name"`
	QuorumNames   []string `json:"quorum_names"`
	MonMap        struct {
		FSID string `json:"fsid"`
		Mons []struct {
			Name        string `json:"name"`
			PublicAddrs struct {
				Addrvec []struct {
					Type string `json:"type"`
					Addr string `json:"addr"`
				} `json:"addrvec"`
			} `json:"public_addrs"`
		} `json:"mons"`
	} `json:"monmap"`
}

// hasMonitor reports whether the monmap names name.
func (s QuorumStatus) hasMonitor(name string) bool {
	return slices.ContainsFunc(s.MonMap.Mons, func(member quorumMember) bool { return member.Name == name })
}

// withoutMonitor returns s without name in its monmap and quorum.
func (s QuorumStatus) withoutMonitor(name string) QuorumStatus {
	s.MonMap.Mons = slices.DeleteFunc(slices.Clone(s.MonMap.Mons), func(member quorumMember) bool { return member.Name == name })
	s.QuorumNames = slices.DeleteFunc(slices.Clone(s.QuorumNames), func(member string) bool { return member == name })
	return s
}

// quorumWithout tests the surviving votes against the original membership.
// A single MON cannot leave even temporarily.
func (s QuorumStatus) quorumWithout(name string) (int, bool) {
	remaining := len(s.withoutMonitor(name).QuorumNames)
	return remaining, monitorMajority(remaining, len(s.MonMap.Mons))
}

// hasMajority reports a non-empty monmap whose quorum holds more than half
// of its members.
func (s QuorumStatus) hasMajority() bool {
	return monitorMajority(len(s.QuorumNames), len(s.MonMap.Mons))
}

// monitorMajority reports whether quorum members out of members is a
// majority of a non-empty membership.
func monitorMajority(quorum, members int) bool { return members > 0 && quorum > members/2 }
