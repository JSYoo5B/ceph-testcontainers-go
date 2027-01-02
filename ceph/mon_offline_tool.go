package ceph

import (
	"context"
	"strings"
)

// MonitorOfflineTool is an exclusive temporary attachment to a detached MON's
// store. The supplied image must contain python3, sleep and the native tools
// requested by Run. It receives this MON's volume, mounted at StorePath,
// and has no network or separately supplied admin credentials. The retained
// store includes its MON keyring. Close it before Reopen. Updated project
// essential/all images provide ceph-kvstore-tool and ceph-objectstore-tool; a
// compatible official or custom toolkit may also be supplied. Its tools must
// match the retained store version.
type MonitorOfflineTool struct {
	detached   *DetachedMonitor
	tool       *offlineStoreTool
	closed     bool
	inspection bool // owned by coordinated Reopen
}

// OpenOfflineTool attaches image to this offline MON's store. At most one tool
// can be open. The handle is returned with an error after partial or uncertain
// creation so Close can settle it; the store cannot restart or be discarded
// until that cleanup is confirmed. Only MonitorStorage.WithVolume is supported.
//
// Supply a caller-selected tool image, such as a project essential/all image
// with offline tools, compatible with the retained store version. Missing tools
// fail explicitly; no alternate image is selected.
//
//purpose:native,lifetime
func (d *DetachedMonitor) OpenOfflineTool(ctx context.Context, image string) (*MonitorOfflineTool, error) {
	return d.openOfflineTool(ctx, image, "")
}

// OpenOfflineToolWithWorkspace also mounts the named OSD offline workspace at
// /work. It requires volume-backed OSD storage. Serialize writers across tools.
//
//purpose:condition,native
func (d *DetachedMonitor) OpenOfflineToolWithWorkspace(ctx context.Context, image, name string) (*MonitorOfflineTool, error) {
	if strings.TrimSpace(name) == "" {
		return nil, invalidRequest("offline workspace name must not be blank")
	}
	return d.openOfflineTool(ctx, image, offlineWorkspaceName(name))
}

func (d *DetachedMonitor) openOfflineTool(ctx context.Context, image, workspace string) (*MonitorOfflineTool, error) {
	if d == nil || d.cluster == nil {
		return nil, invalidRequest("DetachedMonitor.OpenOfflineTool needs an owned handle")
	}
	c := d.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := c.currentDetachedMonitor(d); err != nil {
		return nil, err
	}
	if d.tool != nil {
		return nil, invalidRequest("monitor %s already has an open or unconfirmed offline tool", d.name)
	}
	if strings.TrimSpace(image) == "" {
		return nil, invalidRequest("offline MON tool image is required")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if d.group != nil {
		if err := d.group.checkGroup(c, false); err != nil {
			return nil, err
		}
	} else if _, err := c.checkDetachedMonitorMembership(ctx, d); err != nil {
		return nil, err
	}
	if workspace != "" {
		if err := checkOSDToolMount(ctx); err != nil {
			return nil, classifyDocker(ctx, err)
		}
	}
	work, err := c.prepareOfflineWorkspace(ctx, workspace)
	if err != nil {
		return nil, err
	}
	return d.attachTool(ctx, image, work)
}

func (d *DetachedMonitor) attachTool(ctx context.Context, image string, workspace offlineWorkspace) (*MonitorOfflineTool, error) {
	c := d.cluster
	volume, err := d.store.AcquireOffline(ctx)
	if err != nil {
		return nil, err
	}
	tool := &MonitorOfflineTool{detached: d, tool: newOfflineStoreTool()}
	tool.tool.workspace = workspace
	d.tool = tool
	return tool, tool.tool.start(ctx, c, image, volume, "", "/store")
}

// StorePath returns the mount point of the retained MON data directory in
// the tool container. ceph-kvstore-tool uses StorePath()+"/store.db".
//
//purpose:handoff
func (t *MonitorOfflineTool) StorePath() string { return "/store" }

// Run executes a native command with the bounds and separate output streams of
// NativeCommand. It never retries a command. A cancellation or unknown outcome
// keeps the attachment owned until Close confirms its container is gone.
//
//purpose:native
func (t *MonitorOfflineTool) Run(ctx context.Context, command NativeCommand) (NativeCommandResult, error) {
	if t == nil || t.detached == nil || t.detached.cluster == nil {
		return NativeCommandResult{}, invalidRequest("MonitorOfflineTool.Run needs an owned tool")
	}
	c := t.detached.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return NativeCommandResult{}, err
	}
	defer c.mu.Unlock()
	if err := c.currentDetachedMonitor(t.detached); err != nil {
		return NativeCommandResult{}, err
	}
	if t.closed || t.detached.tool != t {
		return NativeCommandResult{}, invalidRequest("MON offline tool is closed or stale")
	}
	return t.tool.run(ctx, command)
}

// Close removes this tool's container and confirms it no longer mounts or
// writes the store. It is idempotent after success and retryable after failure,
// including after cluster teardown. ctx bounds one attempt, including the wait
// for other topology operations. The removal that follows the wait also has a
// limit of one minute. Close preserves the MON store itself.
//
// Close the original handle. A copy cannot remove an attachment.
//
//purpose:lifetime
func (t *MonitorOfflineTool) Close(ctx context.Context) error {
	if t == nil || t.detached == nil || t.detached.cluster == nil {
		return invalidRequest("MonitorOfflineTool.Close needs an owned tool")
	}
	c := t.detached.cluster
	// Not lockTopologyStep: Close also works on a terminated cluster.
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	return t.closeLocked(ctx)
}

// closeLocked keeps the reservation until the bounded removal is confirmed.
func (t *MonitorOfflineTool) closeLocked(ctx context.Context) error {
	return t.closeWith(ctx, t.tool.close)
}

// closeWith keeps the reservation until removal succeeds under the topology lock.
func (t *MonitorOfflineTool) closeWith(ctx context.Context, remove func(context.Context) error) error {
	if t.closed {
		return nil
	}
	if t.detached.tool != t {
		return invalidRequest("offline tool is stale")
	}
	ctx, cancel := context.WithTimeout(ctx, offlineToolCloseTimeout)
	defer cancel()
	if err := remove(ctx); err != nil {
		return err
	}
	t.closed = true
	t.detached.store.ReleaseOffline()
	t.detached.tool = nil
	return nil
}

// ReleaseWorkspace removes this generation's shared files after all OSD
// and MON attachments close. Retry as for OSDOfflineTool.ReleaseWorkspace.
//
//purpose:lifetime
func (t *MonitorOfflineTool) ReleaseWorkspace(ctx context.Context) error {
	if t == nil {
		return invalidRequest("missing offline tool")
	}
	return t.tool.releaseWorkspace(ctx)
}
