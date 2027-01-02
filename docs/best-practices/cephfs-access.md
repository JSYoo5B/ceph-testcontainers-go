# Mounts, quotas and restricted principals

These examples run with the [setup](cephfs.md) of CephFS and use its [helpers](cephfs.md#helpers)
`mustExec` and `startClient`.

## Mount a filesystem with libcephfs in a client container

Ceph clients talk to the MON, the MDS and every OSD directly, so the client
must reach the addresses Ceph advertises. In the default bridge mode, run the
client in a container attached with `cluster.WithClient()` (admin credentials)
or `grant.Client.WithIdentity()` (one principal). The container needs the
client library you test; the official image has Python libcephfs, and go-ceph
programs can run in any Linux image with `libcephfs` installed.

```go
const listRoot = `import cephfs, sys
fsname, root = sys.argv[1], sys.argv[2]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(mount_root=root.encode(), filesystem_name=fsname.encode())
try:
    d = fs.opendir('/')
    entry = fs.readdir(d)
    while entry:
        print(entry.d_name.decode())
        entry = fs.readdir(d)
    fs.closedir(d)
finally:
    fs.shutdown()
`

cluster, err := cephfs.Run(ctx, cephImage,
	cephfs.WithFilesystems(cephfs.Config{Name: "app-fs"}, cephfs.Config{Name: "logs"}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0] // sorted by name: app-fs
volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "data"})
if err != nil {
	t.Fatal(err)
}
client := startClient(t, cluster)
t.Log(mustExec(t, client, "python3", "-c", listRoot, fs.FilesystemName, volume.Path))
```

Notes:

- With several filesystems, always pass `filesystem_name`; otherwise the client
  mounts Ceph's default filesystem.
- Each `python3` process opens a new session. Start a new process for each phase
  of a test (before and after a failure) so cached data cannot hide a problem.
- Long scripts can be copied once with `client.CopyToContainer` and run by path.
- No kernel or FUSE mount is used, so the client container needs no privileges
  or `/dev/fuse`.
- Creation refuses an existing name instead of relying on Ceph's idempotent
  create. `subvolume.Info`, `subvolume.Names` and `subvolume.GroupNames` read
  native state by name, including subvolumes the SUT created itself.
- For a native client in the test process, start the cluster with
  `ceph.WithHostNetwork()` on a Linux Docker host and pass the bytes from
  `cluster.ConnectionConfig(ctx)` to the client. See
  [Host network](../guides/host-network.md).

## Test quota enforcement (EDQUOT)

A subvolume's `SizeBytes` becomes the `ceph.quota.max_bytes` attribute of its
directory. libcephfs refuses a write that would cross the limit with `EDQUOT`
(errno 122), which the Python binding raises as `cephfs.DiskQuotaExceeded`.

```go
const quotaProbe = `import cephfs, errno, os, sys
fsname, path, size = sys.argv[1], sys.argv[2], int(sys.argv[3])
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
# Clients before 17.2.4 have no such option and always enforce quotas.
if fs.conf_get('client_quota') is not None:
    fs.conf_set('client_quota', 'true')
fs.mount(filesystem_name=fsname.encode())
fd = fs.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
try:
    fs.write(fd, b'x' * size, 0)
    fs.fsync(fd, 0)
    print('written')
except cephfs.DiskQuotaExceeded as e:
    assert e.errno == errno.EDQUOT
    print('EDQUOT')
finally:
    fs.close(fd)
    fs.shutdown()
`

// fs and client as in "Mount a filesystem with libcephfs in a client container".
volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "limited", SizeBytes: 1 << 20})
if err != nil {
	t.Fatal(err)
}
file := volume.Path + "/big"
if out := mustExec(t, client, "python3", "-c", quotaProbe, fs.FilesystemName, file, "2097152"); out != "EDQUOT" {
	t.Fatalf("2 MiB write into a 1 MiB quota: %s", out)
}
if err := volume.Resize(ctx, 8<<20); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", quotaProbe, fs.FilesystemName, file, "2097152"); out != "written" {
	t.Fatalf("write after resize: %s", out)
}
```

Notes:

- Quotas are enforced by the client from the usage it knows. A single write that
  would cross the limit fails reliably; many concurrent writers on several
  clients can overshoot before enforcement catches up.
- `BytesUsed` from `subvolume.Info` is recursive accounting and lags writes.
  Poll it until it reflects your data before testing that a resize below usage
  is refused.
- A group quota (`subvolume.GroupConfig.SizeBytes`) limits all subvolumes in
  the group; the smaller of the two limits applies.

## Give each subvolume its own restricted principal

Each tenant gets a namespace-isolated subvolume and a principal that can only
reach it. The client container attached with `grant.Client.WithIdentity()`
holds only that principal's keyring.

```go
const tenantProbe = `import cephfs, errno, os, sys
fsname, user, keyring, own, other = sys.argv[1:]
def mount(root):
    fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id=user)
    fs.conf_set('keyring', keyring)
    fs.conf_set('client_mount_timeout', '10')
    fs.mount(mount_root=root.encode(), filesystem_name=fsname.encode())
    return fs
fs = mount(own)
fd = fs.open('/owned', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
fs.write(fd, b'tenant data', 0)
fs.fsync(fd, 0)
fs.close(fd)
fs.shutdown()
try:
    mount(other)
except cephfs.Error as e:
    assert abs(e.args[0]) in (errno.EPERM, errno.EACCES), e
    print('denied')
else:
    raise AssertionError('mounted another tenant')
`

// fs as in "Mount a filesystem with libcephfs in a client container".
group, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: "tenants"})
if err != nil {
	t.Fatal(err)
}
volumes := map[string]*subvolume.Subvolume{}
for _, name := range []string{"tenant-a", "tenant-b"} {
	volumes[name], err = subvolume.Create(ctx, fs, subvolume.Config{
		Name: name, GroupName: group.Name, SizeBytes: 64 << 20, NamespaceIsolated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
}
grant, err := volumes["tenant-a"].Authorize(ctx,
	subvolume.AuthorizationConfig{ClientID: "tenant-a", Access: "rw"})
if err != nil {
	t.Fatal(err) // a non-nil grant may be partial; do not authorize the same ID again
}
tenant, err := testcontainers.Run(ctx, cephImage,
	grant.Client.WithIdentity(), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, tenant)
if err != nil {
	t.Fatal(err)
}
out := mustExec(t, tenant, "python3", "-c", tenantProbe, fs.FilesystemName,
	grant.Client.User(), grant.Client.KeyringPath(), grant.Path, volumes["tenant-b"].Path)
if out != "denied" {
	t.Fatalf("tenant probe: %s", out)
}

// Revoke: new connections are refused, then established sessions are evicted.
if err := grant.Deauthorize(ctx); err != nil {
	t.Fatal(err)
}
if err := grant.EvictClients(ctx); err != nil {
	t.Fatal(err)
}
if err := grant.Client.Remove(ctx); err != nil { // optional
	t.Fatal(err)
}
```

Notes:

- `Authorize` needs a namespace-isolated subvolume and always creates a fresh
  principal; it never adopts an existing one. `Access` is `r` or `rw`.
- `subvolume.AuthorizedClients(ctx, fs, "tenant-a", "tenants")` lists the
  principals Ceph recorded for the subvolume.
- `Deauthorize` does not evict sessions that are already open; that is what
  `EvictClients` does, and it may blocklist the client's address. Test
  revocation with a new process. A principal left with no caps at all can
  time out during mount instead of failing with `EPERM`, so do not use a
  timeout alone as proof of revocation.
- The grant gives no layout, snapshot or root-squash administration
  capabilities. For other cap combinations, create the principal with
  `cluster.CreateClient` and `ceph.ClientCaps`.
- Deauthorize a grant before removing its subvolume, and terminate tenant
  containers before the cluster; `CleanupContainer` does this when the
  containers are registered after the cluster.
