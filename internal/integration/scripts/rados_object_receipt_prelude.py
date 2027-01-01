import json,os,shutil,subprocess,sys,tempfile,time,rados
phase,pool,namespace=sys.argv[1],sys.argv[2],sys.argv[3]
HEAD=rados.LIBRADOS_SNAP_HEAD
def connected():
    c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':'20','rados_mon_op_timeout':'20'})
    c.connect(); return c
def run(argv,data=None,ok=True):
    r=subprocess.run(argv,input=data,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=60)
    assert not ok or r.returncode==0,(argv,r.returncode,r.stderr[-400:])
    return r
def cli(*args,ok=True): return run([b'rados',b'-p',pool.encode(),b'--namespace',namespace.encode()]+[x if isinstance(x,bytes) else x.encode() for x in args],ok=ok)
def code(fn):
    # 0 when the call succeeds, else the errno that the client returned.
    try: fn(); return 0
    except rados.Error as e: return getattr(e,'errno',None)
def read(io,name,snap=HEAD):
    io.set_read(snap)
    try: return io.read(name,1<<20,0),io.get_last_version()
    finally: io.set_read(HEAD)
def absent(io,name,snap=HEAD):
    try: read(io,name,snap)
    except rados.ObjectNotFound: return True
    return False
def xattrs(io,name): return dict(io.get_xattrs(name))
def hexed(d): return {k:(v.hex() if v is not None else None) for k,v in d.items()}
def native_key_page(name,after,limit):
    # Quincy assigns cstr(start_after) back to a unicode variable. Use
    # the same keys-only operation on an independent librados connection.
    import ctypes as ct
    lib=ct.CDLL('librados.so.2')
    lib.rados_create_read_op.restype=ct.c_void_p
    cluster,io,it=ct.c_void_p(),ct.c_void_p(),ct.c_void_p()
    op=None
    assert lib.rados_create2(ct.byref(cluster),b'ceph',b'client.admin',ct.c_uint64(0))==0
    try:
        assert lib.rados_conf_read_file(cluster,b'/etc/ceph/ceph.conf')==0
        assert lib.rados_conf_set(cluster,b'rados_osd_op_timeout',b'20')==0
        assert lib.rados_conf_set(cluster,b'rados_mon_op_timeout',b'20')==0
        assert lib.rados_connect(cluster)==0
        assert lib.rados_ioctx_create(cluster,pool.encode(),ct.byref(io))==0
        lib.rados_ioctx_set_namespace(io,namespace.encode())
        op=ct.c_void_p(lib.rados_create_read_op())
        assert op.value
        result=ct.c_int(-1)
        lib.rados_read_op_omap_get_keys2(op,after.encode(),ct.c_uint64(limit),ct.byref(it),None,ct.byref(result))
        assert lib.rados_read_op_operate(op,io,name.encode(),0)==0
        assert result.value==0 and it.value
        page=[]
        while True:
            key,value,length=ct.c_char_p(),ct.c_void_p(),ct.c_size_t()
            assert lib.rados_omap_get_next(it,ct.byref(key),ct.byref(value),ct.byref(length))==0
            if key.value is None: return page
            assert value.value is None and length.value==0
            page.append((key.value.decode(),None))
    finally:
        if it.value: lib.rados_omap_get_end(it)
        if op: lib.rados_release_read_op(op)
        if io.value: lib.rados_ioctx_destroy(io)
        lib.rados_shutdown(cluster)
def omap_keys(io,name,after,limit):
    with rados.ReadOpCtx() as op:
        try: it,_=io.get_omap_keys(op,after,limit)
        except TypeError as err:
            if not after or not isinstance(after,str) or str(err)!='Expected unicode, got bytes': raise
            return native_key_page(name,after,limit)
        io.operate_read_op(op,name)
        return list(it)
def omap_vals(io,name,after,limit,prefix=''):
    with rados.ReadOpCtx() as op:
        it,_=io.get_omap_vals(op,after,prefix,limit); io.operate_read_op(op,name)
        return list(it)
def omap_by_keys(io,name,keys):
    with rados.ReadOpCtx() as op:
        it,_=io.get_omap_vals_by_keys(op,tuple(keys)); io.operate_read_op(op,name)
        return dict(it)
def omap_all(io,name): return dict(omap_vals(io,name,'',100000))
def pages(fetch,limit):
    # Pages of at most limit entries, each continuing after the last key of
    # the one before, until a page comes back empty.
    out=[]; after=''
    while True:
        page=fetch(after,limit); out.append([k for k,_ in page])
        if not page: return out
        after=page[-1][0]
        assert len(out)<1000
def write(io,name,build):
    with rados.WriteOpCtx() as op:
        build(op); io.operate_write_op(op,name)
def header(name):
    with tempfile.TemporaryDirectory() as d:
        path=os.path.join(d,'h'); cli('getomapheader',name,path)
        with open(path,'rb') as f: return f.read()
