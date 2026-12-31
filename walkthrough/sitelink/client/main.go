//go:build linux && cgo

// Command client is the application of the sitelink walkthrough. It opens an
// RBD image, overwrites the record at its start, flushes it and exits.
//
//	client POOL IMAGE RECORD
package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
}

func run(args []string) (err error) {
	if len(args) != 3 {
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
	// go-ceph calls do not take a context, so bound them in seconds here.
	for _, name := range []string{"client_mount_timeout", "rados_mon_op_timeout", "rados_osd_op_timeout"} {
		if err := conn.SetConfigOption(name, "20"); err != nil {
			return fmt.Errorf("set %s: %w", name, err)
		}
	}
	if err := conn.Connect(); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	ioctx, err := conn.OpenIOContext(args[0])
	if err != nil {
		return fmt.Errorf("open pool: %w", err)
	}
	defer ioctx.Destroy()

	// ---- Your application code goes here. ----
	// Replace these calls with the storage code of your service. Its errors
	// must reach the exit status, because the test takes exit status 0 as an
	// acknowledged and flushed write.
	image, err := rbd.OpenImage(ioctx, args[1], rbd.NoSnapshot)
	if err != nil {
		return fmt.Errorf("open image: %w", err)
	}
	defer func() { err = errors.Join(err, image.Close()) }()
	if _, err := image.WriteAt([]byte(args[2]), 0); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if err := image.Flush(); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	// ------------------------------------------
	return nil
}
