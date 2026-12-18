package cephfs_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/testcontainers/testcontainers-go"
)

// A fresh client lists a directory created by a separate mount. Its exit
// status verifies the listing independently of daemon-wide activity.
func ExampleFilesystem_MDSCounters() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	const image = "quay.io/ceph/ceph:v20.2.5"
	cluster, err := cephfs.Run(ctx, image)
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	fs := cephfs.Filesystems(cluster.Container)[0]
	client, err := testcontainers.Run(ctx, image, cluster.WithClient(), ceph.WithIdleEntrypoint())
	if client != nil {
		defer func() { _ = client.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	run := func(script string) {
		const mount = `import cephfs, sys
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=sys.argv[1].encode())
`
		code, _, err := client.Exec(ctx, []string{"python3", "-c", mount + script + "\nfs.shutdown()", fs.FilesystemName})
		if err != nil || code != 0 {
			panic(fmt.Sprintf("client exit %d: %v", code, err))
		}
	}
	run(`fs.mkdir(b"/sample", 0o755)
fs.mkdir(b"/sample/expected", 0o755)`)
	read := func() (cephfs.MDSCounterSnapshot, uint64) {
		s, err := fs.MDSCounters(ctx, 0, "mds_server")
		if err != nil {
			panic(err)
		}
		if len(s.Rows) != 1 {
			panic("ambiguous MDS server")
		}
		latency := s.Rows[0].Values["req_readdir_latency"].Average
		if latency == nil {
			panic("missing readdir latency")
		}
		return s, latency.Count
	}
	before, n := read()
	run(`directory = fs.opendir(b"/sample")
names = []
while True:
    item = fs.readdir(directory)
    if item is None:
        break
    if item.d_name not in (b".", b".."):
        names.append(item.d_name)
fs.closedir(directory)
if names != [b"expected"]:
    raise RuntimeError(names)`)
	after, m := read()
	if before.FilesystemID != after.FilesystemID || before.Active != after.Active || before.ContainerID != after.ContainerID || before.StartedAt != after.StartedAt || m < n {
		panic("new baseline required")
	}
	// Other clients may also have read directories during this interval.
	fmt.Println("daemon readdir requests", m-n)
}
