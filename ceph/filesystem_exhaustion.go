package ceph

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// FilesystemFill bounds one allocation attempt. MaxBytes is positive and at
// most the configured filesystem ceiling plus 64 KiB. Timeout is positive and
// at most two minutes. Reaching either budget is an unreached condition.
type FilesystemFill struct {
	MaxBytes int64
	Timeout  time.Duration
}

// FilesystemUsage is native accounting of the independently mounted store.
type FilesystemUsage struct {
	TotalBytes     int64  `json:"total_bytes"`
	AvailableBytes int64  `json:"available_bytes"`
	FreeInodes     uint64 `json:"free_inodes"`
	Device         uint64 `json:"device"`
}

// The values of FilesystemExhaustionStatus.Outcome.
const (
	// ExhaustionOutcomeUnknown means no conclusive filler result is available.
	ExhaustionOutcomeUnknown = "unknown"
	// ExhaustionOutcomeUnreached means the filler reached its limit without a refusal.
	ExhaustionOutcomeUnreached = "unreached"
	// ExhaustionOutcomeAllocationRefused means allocation failed without proving the byte ceiling.
	ExhaustionOutcomeAllocationRefused = "allocation-refused"
	// ExhaustionOutcomeByteCeiling means the filler confirmed the byte ceiling.
	ExhaustionOutcomeByteCeiling = "byte-ceiling"
)

// FilesystemExhaustionStatus records allocation and descriptor closure, separate
// from the daemon's liveness and recovery. Outcome is one of the
// ExhaustionOutcome constants. Only ExhaustionOutcomeByteCeiling proves a
// write returned ENOSPC with zero available bytes and remaining inodes. Other
// allocation refusals, missing results and exhausted budgets do not prove it.
type FilesystemExhaustionStatus struct {
	Outcome      string           `json:"outcome"`
	WrittenBytes int64            `json:"written_bytes"`
	Errno        int              `json:"errno"`
	Closed       bool             `json:"closed"`
	Released     bool             `json:"released"`
	Before       FilesystemUsage  `json:"before"`
	AtRefusal    *FilesystemUsage `json:"at_refusal"`
	After        FilesystemUsage  `json:"after"`
}

// FilesystemExhaustion owns one filler file on one bounded daemon filesystem.
// Release is explicit and retryable, including after a lost fill reply. Cluster
// termination also discards it with the owned filesystem. The keeper's separate
// writable layer holds the ownership record, even while the store is full.
// Never modify its filler, keeper or volume outside this handle.
type FilesystemExhaustion struct {
	cluster *Container
	store   *capacityStore
	token   string
}

// ExhaustFilesystem fills only this OSD's independently bounded filesystem.
// Select OSDStorage.WithFilesystemLimit before Run. It returns the owned handle
// with an error after any dispatched attempt, so partial or uncertain filling
// can still be released. It never edits the BlueStore block file or fullness
// policy. Read Status to distinguish a byte ceiling from an unreached budget
// or another allocation refusal. Release does not restart or repair a daemon.
//
//purpose:condition
func (o *OSDContainer) ExhaustFilesystem(ctx context.Context, fill FilesystemFill) (*FilesystemExhaustion, error) {
	if o == nil {
		return nil, invalidRequest("nil OSD")
	}
	c, err := handleCluster(o.owner, "exhaust OSD filesystem")
	if err != nil {
		return nil, err
	}
	return c.exhaustFilesystem(ctx, fmt.Sprintf("osd.%d", o.ID), fill, o)
}

// ExhaustFilesystem fills only this MON's independently bounded filesystem.
// Select MonitorStorage.WithFilesystemLimit before Run. Partial or uncertain
// attempts return an owned handle with their error. Status distinguishes actual
// byte-ceiling refusal from other outcomes. Release frees only the filler;
// restarting the MON and recovering quorum remain explicit caller actions.
//
//purpose:condition
func (m *MonitorContainer) ExhaustFilesystem(ctx context.Context, fill FilesystemFill) (*FilesystemExhaustion, error) {
	if m == nil {
		return nil, invalidRequest("nil MON")
	}
	c, err := handleCluster(m.owner, "exhaust MON filesystem")
	if err != nil {
		return nil, err
	}
	return c.exhaustFilesystem(ctx, "mon."+m.DaemonName, fill, m)
}

func (c *Container) exhaustFilesystem(ctx context.Context, target string, fill FilesystemFill, expected daemonHandle) (*FilesystemExhaustion, error) {
	if fill.MaxBytes <= 0 || fill.Timeout <= 0 || fill.Timeout > 2*time.Minute {
		return nil, invalidRequest("filesystem fill needs positive bytes and a timeout of at most two minutes")
	}
	limit := c.settings.osdCapacity
	if strings.HasPrefix(target, "mon.") {
		limit = c.settings.monitorCapacity
	}
	if limit <= 0 {
		return nil, invalidRequest("%s has no independently bounded filesystem", target)
	}
	if fill.MaxBytes > limit && fill.MaxBytes-limit > 64<<10 {
		return nil, invalidRequest("fill budget exceeds filesystem ceiling plus 64 KiB")
	}
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	if expected == nil || !expected.ownedBy(c) {
		return nil, invalidRequest("daemon handle is stale or unavailable")
	}
	record := c.boundedStores.store(target)
	if record == nil {
		return nil, invalidRequest("%s has no independently bounded filesystem", target)
	}
	if record.filler != nil {
		return nil, invalidRequest("release the previous filesystem filler first")
	}
	if err := record.check(ctx); err != nil {
		return nil, err
	}
	// Observe the daemon's actual mount before admitting allocation. An idle
	// scratch filesystem alone is never evidence of daemon attachment.
	path := "/var/lib/ceph/osd"
	if strings.HasPrefix(target, "mon.") {
		path = "/var/lib/ceph/mon/ceph-" + strings.TrimPrefix(target, "mon.")
	}
	var daemon testcontainers.Container
	switch h := expected.(type) {
	case *OSDContainer:
		daemon = h.Container
	case *MonitorContainer:
		daemon = h.Container
	}
	out, err := command(ctx, daemon, "stat", "-c", "%d", path)
	if err != nil {
		return nil, err
	}
	device, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return nil, err
	}
	probe, err := record.run(ctx, "probe", "probe", FilesystemFill{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	var usage FilesystemUsage
	if err := json.Unmarshal(probe, &usage); err != nil {
		return nil, err
	}
	if device != usage.Device {
		return nil, invalidRequest("daemon is not attached to its bounded store")
	}
	lease := &FilesystemExhaustion{cluster: c, store: record, token: uuid.NewString()}
	record.filler = lease
	_, err = record.run(ctx, "fill", lease.token, fill)
	return lease, err
}

func (s *capacityStore) check(ctx context.Context) (err error) {
	if err := s.storage.checkKeeper(ctx); err != nil {
		return err
	}
	docker, err := s.storage.client(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { _ = docker.Close() }()
	v, err := docker.VolumeInspect(ctx, s.storage.name, mobycl.VolumeInspectOptions{})
	if err != nil {
		return classifyDocker(ctx, err)
	}
	return s.storage.validateVolume(v.Volume)
}

func (s *capacityStore) run(ctx context.Context, mode, token string, fill FilesystemFill) ([]byte, error) {
	return command(ctx, s.storage.keeper, "python3", "/tc/capacity.py", mode, capacityPath, token,
		strconv.FormatInt(fill.MaxBytes, 10), strconv.FormatFloat(fill.Timeout.Seconds(), 'f', -1, 64), strconv.FormatInt(s.storage.size, 10))
}

// Status reads the keeper's allocation record. A running writer, lost result
// or failed read is an error, never byte-ceiling evidence. It remains available
// after Release until the keeper is terminated.
//
//purpose:observation
func (f *FilesystemExhaustion) Status(ctx context.Context) (FilesystemExhaustionStatus, error) {
	if f == nil || f.cluster == nil {
		return FilesystemExhaustionStatus{}, invalidRequest("nil filesystem filler")
	}
	if err := f.cluster.lockTopology(ctx); err != nil {
		return FilesystemExhaustionStatus{}, err
	}
	defer f.cluster.mu.Unlock()
	if err := f.store.check(ctx); err != nil {
		return FilesystemExhaustionStatus{}, err
	}
	out, err := f.store.run(ctx, "status", f.token, FilesystemFill{Timeout: time.Second})
	if err != nil {
		return FilesystemExhaustionStatus{}, err
	}
	var result FilesystemExhaustionStatus
	err = json.Unmarshal(out, &result)
	return result, err
}

// Release fences late fill requests, waits for confirmed writer closure by a
// nonblocking process lock, and unlinks only the recorded inode. Busy, foreign
// or uncertain cleanup retains ownership for retry. It never restarts a daemon
// or deletes its data. Copies share one reservation. A successful Terminate
// also settles this handle.
//
//purpose:lifetime
func (f *FilesystemExhaustion) Release(ctx context.Context) error {
	if f == nil || f.cluster == nil {
		return invalidRequest("nil filesystem filler")
	}
	if err := f.cluster.lockTopology(ctx); err != nil {
		return err
	}
	defer f.cluster.mu.Unlock()
	if f.store.filler == nil || f.store.filler.token != f.token || f.store.storage.volumeRemoved {
		return nil
	}
	if err := f.store.check(ctx); err != nil {
		return err
	}
	if _, err := f.store.run(ctx, "release", f.token, FilesystemFill{Timeout: time.Second}); err != nil {
		return err
	}
	f.store.filler = nil
	return nil
}
