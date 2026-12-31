//go:build linux && cgo

// Command client is the application of the zoneisolation walkthrough. It opens
// a new RADOS session, writes or reads one object and exits.
//
//	client write POOL OBJECT VALUE
//	client read POOL OBJECT
package main

import (
	"fmt"
	"os"

	"github.com/ceph/go-ceph/rados"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < 3 || (args[0] == "write") != (len(args) == 4) {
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
	// Without these limits librados waits for as long as the outage lasts.
	for _, name := range []string{"client_mount_timeout", "rados_mon_op_timeout", "rados_osd_op_timeout"} {
		if err := conn.SetConfigOption(name, "20"); err != nil {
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

	// ---- Your application code goes here. ----
	// Replace these calls with the storage code of your service. Its errors
	// must reach the exit status, because the test has no other way to tell
	// a write that Ceph acknowledged from one that it did not.
	object := args[2]
	if args[0] == "write" {
		if err := ioctx.WriteFull(object, []byte(args[3])); err != nil {
			return fmt.Errorf("write %s: %w", object, err)
		}
		return nil
	}
	stat, err := ioctx.Stat(object)
	if err != nil {
		return fmt.Errorf("stat %s: %w", object, err)
	}
	data := make([]byte, stat.Size)
	n, err := ioctx.Read(object, data, 0)
	if err != nil {
		return fmt.Errorf("read %s: %w", object, err)
	}
	_, err = os.Stdout.Write(data[:n])
	return err
	// ------------------------------------------
}
