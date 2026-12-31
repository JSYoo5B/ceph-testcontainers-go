//go:build linux && cgo

// Command client is the application of the rbdlocality walkthrough. It
// prepares an image, or reads its first bytes with a read policy.
//
//	client create POOL IMAGE VALUE
//	client read POOL IMAGE LENGTH POLICY ZONE
package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	options := map[string]string{
		"client_mount_timeout": "20",
		"rados_mon_op_timeout": "20",
		"rados_osd_op_timeout": "20",
	}
	switch {
	case len(args) == 4 && args[0] == "create":
	case len(args) == 6 && args[0] == "read":
		// A cached block would be read without asking any OSD.
		options["rbd_cache"] = "false"
		options["rbd_read_from_replica_policy"] = args[4]
		// Ceph cannot tell where a client runs. Localized reads need the
		// client's own place in the CRUSH hierarchy.
		options["crush_location"] = "zone=" + args[5]
	default:
		return fmt.Errorf("unexpected arguments %q", args)
	}
	conn, err := rados.NewConnWithUser("admin")
	if err != nil {
		return err
	}
	defer conn.Shutdown()
	// The fixture put /etc/ceph/ceph.conf and the keyring in this container.
	if err := conn.ReadDefaultConfigFile(); err != nil {
		return fmt.Errorf("read configuration: %w", err)
	}
	for name, value := range options {
		if err := conn.SetConfigOption(name, value); err != nil {
			return fmt.Errorf("set %s: %w", name, err)
		}
	}
	if err := conn.Connect(); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	ioctx, err := conn.OpenIOContext(args[1])
	if err != nil {
		return fmt.Errorf("open pool: %w", err)
	}
	defer ioctx.Destroy()
	if args[0] == "create" {
		return create(ioctx, args[2], []byte(args[3]))
	}
	length, err := strconv.Atoi(args[3])
	if err != nil {
		return err
	}

	// ---- Your application code goes here. ----
	// Replace these calls with the code that reads your volume. Keep the
	// options above, which are what this walkthrough compares.
	image, err := rbd.OpenImageReadOnly(ioctx, args[2], rbd.NoSnapshot)
	if err != nil {
		return fmt.Errorf("open image: %w", err)
	}
	data := make([]byte, length)
	n, err := image.ReadAt(data, 0)
	if err := errors.Join(err, image.Close()); err != nil {
		return fmt.Errorf("read image: %w", err)
	}
	// ------------------------------------------
	_, err = os.Stdout.Write(data[:n])
	return err
}

// create makes a 4 MiB image, which has one data object, and writes value to
// its start.
func create(ioctx *rados.IOContext, name string, value []byte) error {
	if _, err := rbd.Create2(ioctx, name, 4<<20, rbd.FeatureLayering, 22); err != nil {
		return fmt.Errorf("create image: %w", err)
	}
	image, err := rbd.OpenImage(ioctx, name, rbd.NoSnapshot)
	if err != nil {
		return fmt.Errorf("open image: %w", err)
	}
	_, err = image.WriteAt(value, 0)
	if err == nil {
		err = image.Flush()
	}
	if err := errors.Join(err, image.Close()); err != nil {
		return fmt.Errorf("write image: %w", err)
	}
	return nil
}
