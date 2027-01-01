package fsbase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// MonitorRelease is the release of the oldest MON in quorum. That MON limits
// the commands and the map fields that every MON knows.
type MonitorRelease struct{ major, minor, patch int }

// String returns the release as major.minor.patch.
func (r MonitorRelease) String() string {
	return fmt.Sprintf("%d.%d.%d", r.major, r.minor, r.patch)
}

// Before reports whether the release is older than major.
func (r MonitorRelease) Before(major int) bool { return r.major < major }

func (r MonitorRelease) compare(other MonitorRelease) int {
	return slices.Compare([]int{r.major, r.minor, r.patch}, []int{other.major, other.minor, other.patch})
}

func parseMonitorRelease(text string) (MonitorRelease, error) {
	var release MonitorRelease
	if _, err := fmt.Sscanf(text, "ceph version %d.%d.%d", &release.major, &release.minor, &release.patch); err != nil {
		return MonitorRelease{}, fmt.Errorf("unrecognized MON version %q", text)
	}
	return release, nil
}

// ReadMonitorRelease reads the release of the oldest MON in quorum with two
// commands. ceph.ClusterFacts.CephVersion stays at the release of the first MON
// at startup, also after the MONs were replaced with another release.
func ReadMonitorRelease(ctx context.Context, cluster *ceph.Container) (MonitorRelease, error) {
	data, err := cluster.Ceph(ctx, "quorum_status", "--format", "json")
	if err != nil {
		return MonitorRelease{}, fmt.Errorf("read the MON quorum: %w", err)
	}
	var quorum ceph.QuorumStatus
	if err := json.Unmarshal(data, &quorum); err != nil || len(quorum.QuorumNames) == 0 {
		return MonitorRelease{}, errors.New("decode the MON quorum: no member is listed")
	}
	data, err = cluster.Ceph(ctx, "mon", "metadata", "--format", "json")
	if err != nil {
		return MonitorRelease{}, fmt.Errorf("read the MON releases: %w", err)
	}
	return oldestMonitor(data, quorum.QuorumNames)
}

// oldestMonitor returns the oldest release that a mon metadata reply lists for
// the members of quorum. It requires a release for each of them.
func oldestMonitor(metadata []byte, quorum []string) (MonitorRelease, error) {
	var monitors []struct {
		Name    string `json:"name"`
		Version string `json:"ceph_version"`
	}
	if err := json.Unmarshal(metadata, &monitors); err != nil {
		return MonitorRelease{}, fmt.Errorf("decode the MON releases: %w", err)
	}
	versions := make(map[string]string, len(monitors))
	for _, monitor := range monitors {
		versions[monitor.Name] = monitor.Version
	}
	var oldest MonitorRelease
	for i, name := range quorum {
		release, err := parseMonitorRelease(versions[name])
		if err != nil {
			return MonitorRelease{}, fmt.Errorf("read the release of mon.%s: %w", name, err)
		}
		if i == 0 || release.compare(oldest) < 0 {
			oldest = release
		}
	}
	return oldest, nil
}
