package krbd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/krbdconfig"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func btrfsCommand(id string, _ int) string {
	return "mkfs.btrfs -q -K -U " + id + " " + formatDevice + " </dev/null 2>&1"
}

// Direct mkfs.xfs tries to set the block device sector size. Keep the
// formatter unprivileged by staging a sparse regular file in its own layer.
// Only a new blank mapping may receive the sparse copy. Leave the source
// in the container so interruption needs no extra cleanup operation.
func xfsCommand(id string, sizeMiB int) string {
	return fmt.Sprintf(`set -e
mkdir /tmp/krbd-%[1]s
cd /tmp/krbd-%[1]s
mkfs.xfs -q -K -m uuid=%[1]s -d file=1,name=volume,size=%[2]dm </dev/null
dd if=volume of=%[3]s bs=1M conv=sparse,fsync`, id, sizeMiB, formatDevice)
}

func ext4Command(id string, _ int) string {
	return "mkfs.ext4 -q -U " + id + " -E nodiscard " + formatDevice + " </dev/null 2>&1"
}

const (
	// formatterInjected is the exit code of an injected failure, and
	// formatterStalled the line that the stall prints.
	formatterInjected = 70
	formatterStalled  = "fs-format: stalled before write"
	stallOutput       = "/tmp/krbd-format"
)

// faultCommand runs fs-format of fs helper contract 1. The output of a stall
// goes to a file of this formatter container, where waitStall reads it.
func (f filesystemPlan) faultCommand(id string) string {
	options := map[string]string{"ext4": "-q -U " + id + " -E nodiscard", "btrfs": "-q -K -U " + id, "xfs": "-q -K -m uuid=" + id}[f.kind]
	command := "fs-format --mode " + string(f.FormatterMode) + " " + f.kind + " " + formatDevice + " " + options + " </dev/null"
	if f.FormatterMode == FormatterStall {
		return command + " >" + stallOutput + " 2>&1; code=$?; cat " + stallOutput + "; exit $code"
	}
	return command + " 2>&1"
}

// waitStall sends to FormatterStalled once the fs-format of ctr, which is the
// formatter of this Run alone, reports the stall.
func (c *Container) waitStall(ctx context.Context, ctr testcontainers.Container) {
	code, _, err := execFormatter(ctx, ctr, "until grep -qx '"+formatterStalled+"' "+stallOutput+" 2>/dev/null; do sleep 0.1; done", c.config.Timeout)
	if err != nil || code != 0 {
		return
	}
	select {
	case c.config.FormatterStalled <- struct{}{}:
	case <-ctx.Done():
	}
}

// injectFault runs the formatter in a fault mode. It always returns an error:
// an fs-format that ends without the requested fault is one too.
func (c *Container) injectFault(ctx context.Context, ctr testcontainers.Container, f filesystemPlan, id string) error {
	const op = "format the filesystem image"
	if c.config.FormatterStalled != nil {
		watch, stop := context.WithCancel(ctx)
		watched := make(chan struct{})
		go func() {
			defer close(watched)
			c.waitStall(watch, ctr)
		}()
		defer func() {
			stop()
			<-watched
		}()
	}
	code, out, err := execFormatter(ctx, ctr, f.faultCommand(id), c.config.Timeout)
	if err != nil {
		return errors.Join(kernelowner.Classify(ctx, op, err), fmt.Errorf("the formatter mode %s was interrupted; Terminate releases the owned image", f.FormatterMode))
	}
	if code == 0 || f.FormatterMode == FormatterStall {
		return fmt.Errorf("%s: the formatter ended with exit code %d without the requested fault %s: %s", op, code, f.FormatterMode, out)
	}
	failure := servicehook.NativeFailure("fs-format", code, nil, []byte(out))
	if code != formatterInjected {
		return fmt.Errorf("%s: fs-format failed before the requested fault %s: %w", op, f.FormatterMode, failure)
	}
	return fmt.Errorf("%s: injected fault %s: %w", op, f.FormatterMode, failure)
}

// formatterOptions run a formatter container: no network and an idle main
// process for the execs. With a device, the device is at formatDevice and
// the main process holds it open on descriptor 3 for the container's whole
// life, so the device cannot be unmapped, nor its numbers reused, while the
// formatter can still write to it. Init is off whatever the daemon's default
// is: format looks for the held device in PID 1.
func formatterOptions(device string) []testcontainers.ContainerCustomizer {
	entrypoint := []string{"sleep", "infinity"}
	if device != "" {
		entrypoint = []string{"sh", "-c", "exec 3<>" + formatDevice + " && exec sleep infinity"}
	}
	noInit := false
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint(entrypoint...),
		testcontainers.WithCmd(),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.NetworkMode = "none"
			h.Init = &noInit
			if device != "" {
				h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: device, PathInContainer: formatDevice, CgroupPermissions: "rwm"})
			}
		}),
	}
}

// startFormatter starts a formatter container of img and keeps it as a
// fixture resource until dropFormatters removes it: a formatter that could
// not be removed is removed again by Terminate before the device is
// released.
func (c *Container) startFormatter(ctx context.Context, img, device string) (testcontainers.Container, error) {
	ctr, err := testcontainers.Run(ctx, img, formatterOptions(device)...)
	if ctr != nil {
		c.formatters = append(c.formatters, ctr)
	}
	if err != nil {
		return nil, formatterStartError(ctx, err)
	}
	return ctr, nil
}

// Only a missing entrypoint identifies an image problem. Docker may
// return a partial container for other startup failures as well.
func formatterStartError(ctx context.Context, err error) error {
	const op = "format the filesystem image"
	if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		for _, tool := range []string{"sh", "sleep"} {
			if strings.Contains(err.Error(), `exec: "`+tool+`": executable file not found`) {
				return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: op, Capability: tool, Err: err}
			}
		}
	}
	return kernelowner.Classify(ctx, op, err)
}

// dropFormatters removes the formatter containers, including any process
// that an interrupted exec left in them, and keeps those it could not
// remove. The idle main process ignores SIGTERM as PID 1, and no command is
// left to wait for, so the stop has no grace period.
func (c *Container) dropFormatters(ctx context.Context) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var kept []testcontainers.Container
	var errs []error
	for _, ctr := range c.formatters {
		if err := ctr.Terminate(cleanup, testcontainers.StopTimeout(0)); err != nil {
			kept = append(kept, ctr)
			errs = append(errs, fmt.Errorf("remove the formatter %s: %w", ctr.GetContainerID(), err))
		}
	}
	c.formatters = kept
	return errors.Join(errs...)
}

// execFormatter runs script in a formatter and returns its exit code and
// output.
func execFormatter(ctx context.Context, ctr testcontainers.Container, script string, limit time.Duration) (int, string, error) {
	execCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	code, reader, err := ctr.Exec(execCtx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		return 0, "", err
	}
	data, _ := io.ReadAll(io.LimitReader(reader, 64<<10))
	return code, strings.TrimSpace(string(data)), nil
}

// formatterCapability checks the selected mkfs tool before image creation.
func (c *Container) formatterCapability(ctx context.Context, kind, img, mode string) (err error) {
	ctr, err := c.startFormatter(ctx, img, "")
	defer func() { err = errors.Join(err, c.dropFormatters(ctx)) }()
	if err != nil {
		return err
	}
	code, out, err := execFormatter(ctx, ctr, krbdconfig.FormatterProbe(kind, mode), time.Minute)
	if err != nil {
		return kernelowner.Classify(ctx, "format the filesystem image", err)
	}
	if code != 0 && code != krbdconfig.FormatterMissing {
		return fmt.Errorf("formatter lookup: %w", servicehook.NativeFailure("sh", code, nil, []byte(out)))
	}
	if code != 0 {
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: "format the filesystem image", Capability: krbdconfig.FormatterTools(kind, mode),
			Err: fmt.Errorf("the formatter image %s lacks %s (exit %d: %s); nothing was created", img, krbdconfig.FormatterTools(kind, mode), code, out)}
	}
	return nil
}

// prepareFilesystem formats a fresh image and mounts the filesystem.
func (c *Container) prepareFilesystem(ctx context.Context) error {
	f := c.plan
	spec := map[string]any{}
	if f.Source == nil {
		id := uuid.NewString()
		if err := c.format(ctx, f, id); err != nil {
			return err
		}
		mode := f.Mode
		if mode == 0 {
			mode = 0o755
		}
		spec = map[string]any{"uuid": id, "owner": map[string]int{"uid": f.UID, "gid": f.GID, "mode": int(mode)}}
	}
	return c.mount(ctx, spec)
}

// format starts a formatter container that holds the owned device open,
// checks under the engine lock that the formatter holds the record's own
// mapping and that it is blank, and then formats it with the filesystem
// UUID id. Neither formatter is forced. The formatter is removed before
// format returns, or by Terminate before the device is released.
func (c *Container) format(ctx context.Context, f filesystemPlan, id string) (err error) {
	const op = "format the filesystem image"
	ctr, err := c.startFormatter(ctx, f.FormatImage, c.Device.Path)
	defer func() { err = errors.Join(err, c.dropFormatters(ctx)) }()
	if err != nil {
		return err
	}
	// The main process opens the device right after it starts. The wait
	// needs only the shell's own test and arithmetic, and the sleep that
	// the formatter's entrypoint already requires: -ef compares the device
	// node that the main process holds with the formatter's device node.
	held, _, err := execFormatter(ctx, ctr, "i=0; while [ \"$i\" -lt 100 ]; do [ /proc/1/fd/3 -ef "+formatDevice+" ] && exit 0; sleep 0.1; i=$((i+1)); done; exit 1",
		time.Minute)
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if held != 0 {
		return fmt.Errorf("the formatter could not hold the device open: %w; nothing was formatted", servicehook.NativeFailure("sh", held, nil, nil))
	}
	inspected, err := ctr.Inspect(ctx)
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if inspected.State == nil || !inspected.State.Running || inspected.State.Pid == 0 {
		return errors.New("the formatter could not hold the device open; nothing was formatted")
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "blank", c.RecordID, strconv.Itoa(inspected.State.Pid), seconds(lockWait))
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelowner.Refusal(op, reply)
	}
	if f.FormatterMode != FormatterNormal {
		return c.injectFault(ctx, ctr, f, id)
	}
	code, out, err := execFormatter(ctx, ctr, f.formatCommand(id, f.SizeMiB), c.config.Timeout)
	if err != nil {
		return errors.Join(kernelowner.Classify(ctx, op, err), fmt.Errorf("the outcome of mkfs.%s is unknown; Terminate releases the owned image", f.kind))
	}
	if code != 0 {
		return fmt.Errorf("%s: %w", op, servicehook.NativeFailure("mkfs."+f.kind, code, nil, []byte(out)))
	}
	return nil
}
