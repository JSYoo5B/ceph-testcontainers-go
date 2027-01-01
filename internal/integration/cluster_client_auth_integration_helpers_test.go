package integration_test

import _ "embed"

// Seed real foreign/default namespace data and independently observe it before
// checking restricted identities. An empty listing is not an isolation proof.
const authNativeIsolationControl = `import rados, subprocess, sys
phase = sys.argv[1]
expected = [("tc-auth", "red", "red-only"), ("tc-auth", "", "default-only"),
            ("tc-auth-other", "blue", "other-pool-only")]
with rados.Rados(conffile="/etc/ceph/ceph.conf", name="client.admin",
                 conf={"rados_mon_op_timeout": "5", "rados_osd_op_timeout": "5"}) as cluster:
    for pool, namespace, sentinel in expected:
        with cluster.open_ioctx(pool) as io:
            io.set_namespace(namespace)
            payload = (pool + "/" + namespace + "/native foreign sentinel").encode()
            if phase == "seed":
                io.write_full(sentinel, payload)
                io.write_full("shared", payload)
            assert io.read(sentinel, len(payload)) == payload
            assert io.read("shared", len(payload)) == payload
            assert sentinel in [obj.key for obj in io.list_objects()]
    with cluster.open_ioctx("tc-auth") as io:
        io.set_namespace(rados.LIBRADOS_ALL_NSPACES)
        objects = {(obj.nspace, obj.key) for obj in io.list_objects()}
        assert {("red", "red-only"), ("", "default-only")} <= objects
for options, sentinels in ((["-N", "red"], ("red-only",)),
                           (["-N", ""], ("default-only",)),
                           (["--all"], ("red-only", "default-only"))):
    result = subprocess.run(["rados", "-p", "tc-auth", *options, "ls"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=10, check=True)
    assert all(sentinel in result.stdout for sentinel in sentinels), result.stdout
print("admin confirmed nonempty foreign/default/all namespace exposure and exact sentinel bytes")
`

//go:embed scripts/auth_probe.py
var authNativeProbe string
