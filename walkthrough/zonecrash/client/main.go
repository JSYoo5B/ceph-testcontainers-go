//go:build linux && cgo

// Command client is the application of the zonecrash walkthrough. Every run
// is a worker that starts from scratch: it knows only the configuration file
// and the keyring, authenticates and then reads and writes records.
//
//	client POOL [read OBJECT | write OBJECT VALUE]...
//
// It prints one line for each step that Ceph confirmed.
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
	if len(args) == 0 {
		return fmt.Errorf("no pool")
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
		if err := conn.SetConfigOption(name, "60"); err != nil {
			return fmt.Errorf("set %s: %w", name, err)
		}
	}
	// Connect authenticates with a monitor, which needs a monitor quorum.
	if err := conn.Connect(); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	fmt.Println("authenticated")
	ioctx, err := conn.OpenIOContext(args[0])
	if err != nil {
		return fmt.Errorf("open pool: %w", err)
	}
	defer ioctx.Destroy()

	// ---- Your application code goes here. ----
	// Replace this loop with what your worker does first after it starts.
	for args = args[1:]; len(args) > 0; {
		switch {
		case args[0] == "write" && len(args) >= 3:
			if err := ioctx.WriteFull(args[1], []byte(args[2])); err != nil {
				return fmt.Errorf("write %s: %w", args[1], err)
			}
			fmt.Println("wrote", args[1])
			args = args[3:]
		case args[0] == "read" && len(args) >= 2:
			stat, err := ioctx.Stat(args[1])
			if err != nil {
				return fmt.Errorf("stat %s: %w", args[1], err)
			}
			data := make([]byte, stat.Size)
			n, err := ioctx.Read(args[1], data, 0)
			if err != nil {
				return fmt.Errorf("read %s: %w", args[1], err)
			}
			fmt.Printf("read %s=%s\n", args[1], data[:n])
			args = args[2:]
		default:
			return fmt.Errorf("unexpected arguments %q", args)
		}
	}
	// ------------------------------------------
	return nil
}
