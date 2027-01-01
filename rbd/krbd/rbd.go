package krbd

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// The errno values that rbd reports, as its exit code unless noted.
const (
	// enoent is a missing image, pool or namespace.
	enoent = 2
	// enxio is an image with features that the kernel client does not
	// support.
	enxio = 6
	// ebusy is an image that is still in use, such as by a watcher.
	ebusy = 16
	// eexist is a taken name.
	eexist = 17
	// enotsupp is the kernel-internal ENOTSUPP. rbd device map prints it in
	// full and exits with its low byte.
	enotsupp = 524
)

func imageSpec(pool, namespace, image string) string {
	if namespace != "" {
		return pool + "/" + namespace + "/" + image
	}
	return pool + "/" + image
}

func poolArgs(pool, namespace string) []string {
	args := []string{"--pool", pool}
	if namespace != "" {
		args = append(args, "--namespace", namespace)
	}
	return args
}

// rbd runs the rbd CLI in the helper as the fixture's client.
func (c *Container) rbd(ctx context.Context, op string, args ...string) (supervised.Result, error) {
	return c.labeledRBD(ctx, op, "rbd "+args[0], args...)
}

// labeledRBD is rbd with the name that a timeout or truncated output gives
// the command.
func (c *Container) labeledRBD(ctx context.Context, op, label string, args ...string) (supervised.Result, error) {
	if c.runRBD != nil {
		return c.runRBD(args)
	}
	argv := append([]string{"rbd", "--id", c.config.Client.User()}, args...)
	result, err := supervised.Command(ctx, c.Container, label, time.Minute, 1<<20, 8<<10, argv...)
	if err != nil {
		return result, kernelowner.Classify(ctx, op, err)
	}
	return result, nil
}

func rbdFailure(op, command string, result supervised.Result) error {
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: op, Err: fmt.Errorf("%s: %w", command, servicehook.NativeFailure("rbd", result.ExitCode, nil, []byte(lastLine(result.Stderr))))}
}

// A failed mount or ownership syscall has no command exit status.
func kernelFailure(op string, format string, args ...any) error {
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: op, Err: fmt.Errorf(format, args...)}
}

func invalidRequest(op string, format string, args ...any) error {
	return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: fmt.Errorf(format, args...)}
}

// imageInfo is the part of rbd info that the fixture checks.
type imageInfo struct {
	Name   string `json:"name"`
	ID     string `json:"id"`
	Parent *struct {
		Pool      string `json:"pool"`
		Namespace string `json:"pool_namespace"`
		Image     string `json:"image"`
		ID        string `json:"id"`
		Snapshot  string `json:"snapshot"`
		Trash     bool   `json:"trash"`
	} `json:"parent"`
}

// readInfo runs rbd info for an image by name, or by ID when id is set.
func (c *Container) readInfo(ctx context.Context, op, pool, namespace, name, id string) (supervised.Result, error) {
	args := []string{"info", "--format", "json"}
	if id != "" {
		args = append(append(args, poolArgs(pool, namespace)...), "--image-id", id)
	} else {
		args = append(args, imageSpec(pool, namespace, name))
	}
	return c.rbd(ctx, op, args...)
}

func decodeInfo(op, image string, result supervised.Result) (*imageInfo, error) {
	if result.ExitCode != 0 {
		return nil, rbdFailure(op, "info "+image, result)
	}
	var out imageInfo
	if err := json.Unmarshal(result.Stdout, &out); err != nil || out.ID == "" {
		return nil, fmt.Errorf("%s: invalid rbd info output", op)
	}
	return &out, nil
}

// info reads an image that must exist, by name or by ID when id is set.
func (c *Container) info(ctx context.Context, op, pool, namespace, name, id string) (*imageInfo, error) {
	result, err := c.readInfo(ctx, op, pool, namespace, name, id)
	if err != nil {
		return nil, err
	}
	return decodeInfo(op, imageSpec(pool, namespace, name)+id, result)
}

// findImage reads an image like info, and returns nil for an image that
// does not exist.
func (c *Container) findImage(ctx context.Context, op, pool, namespace, name, id string) (*imageInfo, error) {
	result, err := c.readInfo(ctx, op, pool, namespace, name, id)
	if err != nil {
		return nil, err
	}
	if result.ExitCode == enoent {
		image := name
		if id != "" {
			image = "with id " + id
		}
		if missingImageScope(result, pool, namespace) || slices.Contains(strings.Split(string(result.Stderr), "\n"), "rbd: error opening image "+image+": (2) No such file or directory") {
			return nil, nil
		}
		return nil, rbdFailure(op, "info", result)
	}
	return decodeInfo(op, imageSpec(pool, namespace, name)+id, result)
}

// listingNames are the names of rbd snap ls in the errors of snapshotID.
// A plain mapping and the filesystem mode name it differently.
type listingNames struct {
	// label is for a timeout or truncated output, command for a failure or
	// output that cannot be decoded.
	label, command string
}

var filesystemListing = listingNames{label: "rbd snap", command: "snap ls"}

func mappingListing(spec string) listingNames {
	return listingNames{label: "rbd snap ls", command: "snap ls " + spec}
}

// snapshotID returns the ID of the user snapshot name of the image spec, or 0.
func (c *Container) snapshotID(ctx context.Context, op string, names listingNames, spec, name string) (uint64, error) {
	result, err := c.labeledRBD(ctx, op, names.label, "snap", "ls", "--format", "json", spec)
	if err != nil {
		return 0, err
	}
	var list []struct {
		ID   uint64 `json:"id"`
		Name string `json:"name"`
	}
	if result.ExitCode != 0 {
		return 0, rbdFailure(op, names.command, result)
	}
	if err := json.Unmarshal(result.Stdout, &list); err != nil {
		return 0, fmt.Errorf("decode rbd %s: %w", names.command, err)
	}

	for _, snap := range list {
		if snap.Name == name {
			return snap.ID, nil
		}
	}
	return 0, nil
}

// Exit status 2 alone can also mean a missing keyring or monitor map.
func missingImageScope(result supervised.Result, pool, namespace string) bool {
	if result.ExitCode != enoent {
		return false
	}
	for line := range strings.Lines(string(result.Stderr)) {
		line = strings.TrimSpace(line)
		if line == "rbd: error opening pool '"+pool+"': (2) No such file or directory" ||
			line == "rbd: error opening default pool '"+pool+"'" ||
			(namespace != "" && line == "rbd: namespace '"+namespace+"' does not exist.") {
			return true
		}
	}
	return false
}
