import ctypes, json, os, types

OBJ = json.loads(os.environ["FAKE_OBJ"])
FAULT = os.environ.get("FAKE_FAULT", "")
LOG = open(os.environ["FAKE_CALLS"], "a")
pending, keep = [], []

def log(name): LOG.write(name + "\n"); LOG.flush()

def rados_create2(pc, cluster, name, flags): log("create2"); pc.contents.value = 1; return 0
def rados_conf_read_file(c, path): return 0
def rados_conf_set(c, k, v): return 0
def rados_connect(c):
    return -110 if FAULT == "connect" else 0
def rados_shutdown(c): pass
def rados_get_instance_id(c): return 4123
def rados_cluster_fsid(c, buf, n): ctypes.memmove(buf, b"11111111-2222-3333-4444-555555555555\0", 37); return 0
def rados_ioctx_create(c, pool, pio): pio.contents.value = 2; return 0
def rados_ioctx_get_id(io): return 5
def rados_ioctx_destroy(io): pass
def rados_create_read_op(): log("create_read_op"); return 7
def rados_release_read_op(op): log("release_read_op")
def rados_read_op_stat(op, psize, pmtime, prval):
    log("stat")
    def run(): psize.contents.value = len(bytes.fromhex(OBJ["data"])); prval.contents.value = 0
    pending.append(run)
def rados_read_op_read(op, off, n, buf, pread, prval):
    log("read")
    def run():
        data = bytes.fromhex(OBJ["data"]); assert len(data) < n
        ctypes.memmove(buf, data, len(data)); pread.contents.value = len(data); prval.contents.value = 0
    pending.append(run)
def rados_read_op_getxattrs(op, pit, prval):
    log("getxattrs")
    def run(): pit.contents.value = 100; prval.contents.value = 0
    pending.append(run)
def rados_read_op_omap_get_vals_by_keys2(op, keys, n, lens, pit, prval):
    log("omap_get_vals_by_keys2")
    assert n == 1 and keys[0] == b"tuple.key" and lens[0] == 9
    def run():
        pit.contents.value = 200; prval.contents.value = -5 if FAULT == "omap" else 0
    pending.append(run)
def rados_read_op_operate(op, io, oid, flags):
    log("operate")
    if OBJ.get("missing"): return -2
    for run in pending: run()
    return -5 if FAULT == "omap" else 0
cursor = {}
def _next(it, items, pk, pv, pn, pvn, named):
    it = getattr(it, "value", it); i = cursor.get(it, 0)
    if i >= len(items):
        pk.contents.value = None; pv.contents.value = None; pn.contents.value = 0
        if pvn: pvn.contents.value = 0
        return 0
    k, v = items[i]; cursor[it] = i + 1
    kb, vb = ctypes.create_string_buffer(k.encode()), ctypes.create_string_buffer(bytes.fromhex(v) or b"x")
    keep.extend([kb, vb])
    pk.contents.value = ctypes.addressof(kb); pv.contents.value = ctypes.addressof(vb)
    if named: pn.contents.value = len(bytes.fromhex(v))
    else: pn.contents.value = len(k); pvn.contents.value = len(bytes.fromhex(v))
    return 0
def rados_getxattrs_next(it, pname, pval, plen): return _next(it, list(OBJ["xattrs"].items()), pname, pval, plen, None, True)
def rados_getxattrs_end(it): log("getxattrs_end")
def rados_omap_get_next2(it, pk, pv, pkl, pvl): return _next(it, list(OBJ["omap"].items()), pk, pv, pkl, pvl, False)
def rados_omap_get_end(it): log("omap_end")

LIB = types.SimpleNamespace(**{k: v for k, v in dict(globals()).items() if k.startswith("rados_")})
