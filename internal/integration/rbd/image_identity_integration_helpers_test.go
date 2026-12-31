package rbd_test

type imageEvidence struct {
	FSID, Seed, Other, Parent string
	Pool                      int64
	Snap, ParentSnap          uint64
	Active, Trash             map[string]string
}

// Only the independent client uses librbd. Reopen images on each call,
// including the inspections after fixture observations.
const imageIdentityClient = `import json, rados, rbd, sys
pool, phase = sys.argv[1:3]
api = rbd.RBD()
features = rbd.RBD_FEATURE_LAYERING
payload = b"from source"
edited = b"edit" + payload[4:]
def create(io, name, content):
    api.create(io, name, 8<<20, old_format=False, features=features)
    with rbd.Image(io, name) as im:
        assert im.write(content, 0) == len(content)
        assert im.write(b"tail", 6<<20) == 4
        im.flush()
        return im.id()
def check(io, name, content):
    with rbd.Image(io, name, read_only=True) as im:
        assert im.read(0, len(content)) == content
        assert im.read(6<<20, 4) == b"tail"
        return im.id()
# Cross-namespace clones need format 2. Not every release's clone() takes
# clone_format, so the client option selects it.
with rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rbd_default_clone_format": "2"}) as c:
    result = dict(pool=c.pool_lookup(pool), fsid=c.get_fsid())
    with c.open_ioctx(pool) as default, c.open_ioctx(pool) as src, c.open_ioctx(pool) as dst:
        src.set_namespace("source")
        dst.set_namespace("target")
        if phase == "seed":
            create(default, "disk", b"control")
            create(default, "seed", b"wrong bytes")
            create(src, "seed", payload)
            for io in (default, src):
                with rbd.Image(io, "seed") as im:
                    im.create_snap("base")
        elif phase == "clone":
            api.clone(src, "seed", "base", dst, "disk", features=features)
            check(dst, "disk", payload)
            with rbd.Image(dst, "disk") as im:
                spec = im.get_parent_image_spec()
                assert spec["pool_namespace"] == "source" and spec["pool_name"] == pool
                assert spec["image_name"] == "seed" and spec["snap_name"] == "base"
                result["parent"] = im.parent_id()
                if "snap_id" in spec:
                    result["parentsnap"] = spec["snap_id"]
                else:
                    with rbd.Image(src, "seed") as parent:
                        assert parent.id() == result["parent"]
                        result["parentsnap"] = parent.snap_get_id("base")
        elif phase == "flatten":
            with rbd.Image(dst, "disk") as im:
                assert im.write(b"edit", 0) == 4
                im.flush()
                im.flatten()
                try:
                    im.parent_id()
                except rbd.ImageNotFound:
                    pass
                else:
                    raise AssertionError("flatten retained a parent")
            check(dst, "disk", edited)
        elif phase == "reuse":
            with rbd.Image(src, "seed") as im:
                im.remove_snap("base")
                im.create_snap("base")
            api.clone(src, "seed", "base", dst, "second", features=features)
            check(dst, "second", payload)
        elif phase == "substitute":
            api.remove(dst, "second")
            check(dst, "disk", edited)
            api.trash_move(dst, "disk", delay=0)
            create(dst, "disk", edited)
            check(dst, "disk", edited)
        elif phase == "trash":
            api.trash_move(dst, "disk", delay=0)
        elif phase == "replace":
            create(dst, "disk", b"replacement")
        elif phase == "restore":
            api.trash_restore(dst, sys.argv[3], "restored")
            check(dst, "restored", edited)
        elif phase == "remove":
            api.remove(dst, "restored")
        elif phase == "cleanup":
            check(dst, "disk", b"replacement")
            api.remove(dst, "disk")
            api.trash_restore(dst, sys.argv[3], "old")
            check(dst, "old", edited)
            api.remove(dst, "old")
            for io in (src, default):
                with rbd.Image(io, "seed") as im:
                    im.remove_snap("base")
                api.remove(io, "seed")
            api.remove(default, "disk")
            for io in (src, dst, default):
                assert not list(api.list2(io)) and not list(api.trash_list(io))
        else:
            assert phase == "inspect"
        result["active"] = {row["name"]:row["id"] for row in api.list2(dst)}
        result["trash"] = {row["id"]:row["name"] for row in api.trash_list(dst)}
        if phase != "cleanup":
            result["other"] = check(default, "disk", b"control")
            check(default, "seed", b"wrong bytes")
            result["seed"] = check(src, "seed", payload)
            with rbd.Image(src, "seed", read_only=True) as im:
                result["snap"] = im.snap_get_id("base")
            if phase == "inspect" and "disk" in result["active"]:
                check(dst, "disk", edited if result["active"]["disk"] == sys.argv[3] else b"replacement")
            if "restored" in result["active"]:
                check(dst, "restored", edited)
print("RESULT " + json.dumps(result))
`
