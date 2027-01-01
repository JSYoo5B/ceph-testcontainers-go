import ctypes,hashlib,json,os,queue,signal,sys,time
phase,pool,path=sys.argv[1:4]
OBJECT,XATTR,OMAPKEY='tuple-object','tuple.xattr','tuple.key'
LIMIT=1<<20
ACTIONS=['write_full','set_xattr','omap_set']
def tuple_of(tag):
    n={'A':65539,'B':98317}[tag]
    return dict(data=('tuple=%s;'%tag).encode()+bytes((i*13+ord(tag))%251 for i in range(n)),xattr=('xattr-%s'%tag).encode(),omap=('omap-%s'%tag).encode())
def describe(t): return dict(bytes=len(t['data']),sha256=hashlib.sha256(t['data']).hexdigest(),xattr=t['xattr'].hex(),omap=t['omap'].hex())
def emit(event,**kw):
    with open(path,'a') as f:
        f.write(json.dumps(dict(event=event,ns=int(time.monotonic()*1e9),**kw))+'\n'); f.flush(); os.fsync(f.fileno())
def sha(data): return hashlib.sha256(data).hexdigest()
def observe():
    P,VP=ctypes.POINTER,ctypes.c_void_p
    lib=None
    for name in ('librados.so.2','librados.so'):
        try: lib=ctypes.CDLL(name); break
        except OSError: pass
    if lib is None: raise OSError('librados is not loadable')
    for name,res,args in (
        ('rados_create2',ctypes.c_int,[P(VP),ctypes.c_char_p,ctypes.c_char_p,ctypes.c_uint64]),
        ('rados_conf_read_file',ctypes.c_int,[VP,ctypes.c_char_p]),
        ('rados_conf_set',ctypes.c_int,[VP,ctypes.c_char_p,ctypes.c_char_p]),
        ('rados_connect',ctypes.c_int,[VP]),
        ('rados_shutdown',None,[VP]),
        ('rados_get_instance_id',ctypes.c_uint64,[VP]),
        ('rados_cluster_fsid',ctypes.c_int,[VP,ctypes.c_char_p,ctypes.c_size_t]),
        ('rados_ioctx_create',ctypes.c_int,[VP,ctypes.c_char_p,P(VP)]),
        ('rados_ioctx_get_id',ctypes.c_int64,[VP]),
        ('rados_ioctx_destroy',None,[VP]),
        ('rados_create_read_op',VP,[]),
        ('rados_release_read_op',None,[VP]),
        ('rados_read_op_stat',None,[VP,P(ctypes.c_uint64),P(ctypes.c_int64),P(ctypes.c_int)]),
        ('rados_read_op_read',None,[VP,ctypes.c_uint64,ctypes.c_size_t,VP,P(ctypes.c_size_t),P(ctypes.c_int)]),
        ('rados_read_op_getxattrs',None,[VP,P(VP),P(ctypes.c_int)]),
        ('rados_read_op_omap_get_vals_by_keys2',None,[VP,P(ctypes.c_char_p),ctypes.c_size_t,P(ctypes.c_size_t),P(VP),P(ctypes.c_int)]),
        ('rados_read_op_operate',ctypes.c_int,[VP,VP,ctypes.c_char_p,ctypes.c_int]),
        ('rados_getxattrs_next',ctypes.c_int,[VP,P(VP),P(VP),P(ctypes.c_size_t)]),
        ('rados_getxattrs_end',None,[VP]),
        ('rados_omap_get_next2',ctypes.c_int,[VP,P(VP),P(VP),P(ctypes.c_size_t),P(ctypes.c_size_t)]),
        ('rados_omap_get_end',None,[VP])):
        fn=getattr(lib,name); fn.restype=res; fn.argtypes=args
    ptr=ctypes.pointer
    def ok(ret,what):
        if ret<0: raise OSError('%s failed with %d'%(what,ret))
    # prval slots start at a value no action returns, so an action that was not
    # executed can never count as a success.
    pr={k:ctypes.c_int(-99999) for k in ('stat','read','getxattrs','omap_get_vals_by_keys')}
    obs=dict(object=OBJECT,pool=pool,compound=True,actions=['stat','read','getxattrs','omap_get_vals_by_keys'],operates=0,subresults={})
    cluster,io=VP(),VP()
    ok(lib.rados_create2(ptr(cluster),None,b'client.admin',0),'rados_create2')
    try:
        ok(lib.rados_conf_read_file(cluster,b'/etc/ceph/ceph.conf'),'rados_conf_read_file')
        for k,v in (('keyring','/etc/ceph/ceph.client.admin.keyring'),('rados_osd_op_timeout','0'),('rados_mon_op_timeout','10')):
            ok(lib.rados_conf_set(cluster,k.encode(),v.encode()),'rados_conf_set '+k)
        ok(lib.rados_connect(cluster),'rados_connect')
        fsid=ctypes.create_string_buffer(64)
        ok(lib.rados_cluster_fsid(cluster,fsid,64),'rados_cluster_fsid')
        obs.update(fsid=fsid.value.decode(),client='client.%d'%lib.rados_get_instance_id(cluster))
        ok(lib.rados_ioctx_create(cluster,pool.encode(),ptr(io)),'rados_ioctx_create')
        try:
            obs['pool_id']=lib.rados_ioctx_get_id(io)
            op=lib.rados_create_read_op()
            try:
                size,mtime,nread=ctypes.c_uint64(),ctypes.c_int64(),ctypes.c_size_t()
                buf=ctypes.create_string_buffer(LIMIT)
                xit,oit=VP(),VP()
                keys=(ctypes.c_char_p*1)(OMAPKEY.encode()); lens=(ctypes.c_size_t*1)(len(OMAPKEY))
                lib.rados_read_op_stat(op,ptr(size),ptr(mtime),ptr(pr['stat']))
                lib.rados_read_op_read(op,0,LIMIT,ctypes.addressof(buf),ptr(nread),ptr(pr['read']))
                lib.rados_read_op_getxattrs(op,ptr(xit),ptr(pr['getxattrs']))
                lib.rados_read_op_omap_get_vals_by_keys2(op,keys,1,lens,ptr(oit),ptr(pr['omap_get_vals_by_keys']))
                obs['operates']=1
                obs['operate_ret']=lib.rados_read_op_operate(op,io,OBJECT.encode(),0)
                obs['subresults']={k:v.value for k,v in pr.items()}
                if obs['operate_ret']==0 and all(v.value==0 for v in pr.values()):
                    obs.update(size=size.value,bytes_read=nread.value,eof=nread.value<LIMIT,sha256=sha(buf.raw[:nread.value]))
                    name,val,ln=VP(),VP(),ctypes.c_size_t()
                    xattrs={}
                    while True:
                        name.value=None; val.value=None; ln.value=0
                        ok(lib.rados_getxattrs_next(xit,ptr(name),ptr(val),ptr(ln)),'rados_getxattrs_next')
                        if not name.value: break
                        xattrs[ctypes.string_at(name.value).decode()]=(ctypes.string_at(val.value,ln.value) if ln.value else b'').hex()
                    lib.rados_getxattrs_end(xit)
                    obs['xattrs']=xattrs
                    key,kl,vl=VP(),ctypes.c_size_t(),ctypes.c_size_t()
                    omap={}
                    while True:
                        key.value=None; val.value=None; kl.value=0; vl.value=0
                        ok(lib.rados_omap_get_next2(oit,ptr(key),ptr(val),ptr(kl),ptr(vl)),'rados_omap_get_next2')
                        if not key.value: break
                        omap[ctypes.string_at(key.value,kl.value).decode()]=(ctypes.string_at(val.value,vl.value) if vl.value else b'').hex()
                    lib.rados_omap_get_end(oit)
                    obs['omap']=omap
            finally: lib.rados_release_read_op(op)
        finally: lib.rados_ioctx_destroy(io)
    finally: lib.rados_shutdown(cluster)
    return obs
if phase=='clock': print(int(time.monotonic()*1e9)); sys.exit(0)
if phase=='ledger':
    print(json.dumps([json.loads(line) for line in open(path)] if os.path.exists(path) else [])); sys.exit(0)
if phase=='read':
    try: obs=observe()
    except Exception as e: obs=dict(error=repr(e))
    print(json.dumps(obs)); sys.exit(0)
import rados
def connect():
    c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':'0','rados_mon_op_timeout':'10'})
    c.connect(); return c
def build(io,op,t):
    # Every action goes into this one write operation.
    op.write_full(t['data']); op.set_xattr(XATTR,t['xattr']); io.set_omap(op,(OMAPKEY,),(t['omap'],))
c=connect()
try:
    with c.open_ioctx(pool) as io:
        client='client.%d'%c.get_instance_id()
        if phase=='seed':
            t=tuple_of('A')
            with rados.WriteOpCtx() as op:
                build(io,op,t)
                io.operate_write_op(op,OBJECT)
            emit('seed',object=OBJECT,ret=0,actions=ACTIONS,client=client,**describe(t))
        elif phase=='submit':
            # The callback only enqueues; this one writer serializes the ledger.
            t=tuple_of('B'); callbacks=queue.Queue(); stopping=[False]
            signal.signal(signal.SIGTERM,lambda *_: stopping.__setitem__(0,True))
            comp=[None]; recorded=[False]; called=[False]
            def record(via):
                if recorded[0]: return
                recorded[0]=True
                emit('completed',object=OBJECT,ret=comp[0].get_return_value(),via=via)
            def drain():
                while True:
                    try: ns=callbacks.get_nowait()
                    except queue.Empty: return
                    called[0]=True; record('callback')
                    emit('callback',object=OBJECT,callback_ns=ns,ret=comp[0].get_return_value())
            with rados.WriteOpCtx() as op:
                try: build(io,op,t)
                except Exception as e:
                    emit('rejected',object=OBJECT,error=repr(e),submissions=0); sys.exit(0)
                # Intent precedes the API call. The operation is submitted once
                # and never retried or replayed.
                emit('intent',object=OBJECT,actions=ACTIONS,client=client,**describe(t))
                try: comp[0]=io.operate_aio_write_op(op,OBJECT,oncomplete=lambda _: callbacks.put(int(time.monotonic()*1e9)))
                except Exception as e: emit('api_return',object=OBJECT,error=repr(e))
                else:
                    emit('api_return',object=OBJECT,error='')
                    deadline=time.monotonic()+90
                    while not comp[0].is_complete() and not stopping[0] and time.monotonic()<deadline:
                        drain(); time.sleep(.01)
                    if comp[0].is_complete(): record('poll')
                    for _ in range(200):
                        drain()
                        if called[0] or not recorded[0]: break
                        time.sleep(.01)
                    drain()
                    emit('channel',object=OBJECT,pending=[] if recorded[0] else [OBJECT],callbacks=[OBJECT] if called[0] else [],stopped=stopping[0])
            emit('stop',object=OBJECT,stopped=stopping[0])
        else: raise ValueError('unknown phase')
finally: c.shutdown()
