import hashlib,json,os,queue,signal,sys,time,rados
phase,pool,path=sys.argv[1:4]
def payload(seq): return ('sequence=%d;'%seq).encode()+bytes((i*13+seq)%251 for i in range(65539+seq*4096))
def emit(event,**kw):
    with open(path,'a') as f:
        f.write(json.dumps(dict(event=event,ns=int(time.monotonic()*1e9),**kw))+'\n'); f.flush(); os.fsync(f.fileno())
def connect():
    c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':'0','rados_mon_op_timeout':'10'})
    c.connect(); return c
def view(io,name):
    try:
        size,mtime=io.stat(name); data=io.read(name,size+1,0); version=io.get_last_version()
        return dict(present=True,size=size,sha256=hashlib.sha256(data).hexdigest(),version=version,mtime=str(mtime),data_len=len(data))
    except rados.ObjectNotFound: return dict(present=False)
if phase=='clock': print(int(time.monotonic()*1e9)); sys.exit(0)
if phase=='ledger':
    print(json.dumps([json.loads(line) for line in open(path)] if os.path.exists(path) else [])); sys.exit(0)
if phase=='presubmit':
    # Deliberate local validation failure before constructing an AIO request.
    try: raise ValueError('rejected before submission')
    except ValueError: emit('rejected',object='never-submitted',submissions=0)
    sys.exit(0)
c=connect()
try:
    with c.open_ioctx(pool) as io:
        if phase=='seed':
            for seq,name in enumerate(('control','acknowledged','replacement')):
                data=payload(seq); io.write_full(name,data)
                emit('acknowledged',object=name,seq=seq,ret=0,client='client.%d'%c.get_instance_id(),**view(io,name))
        elif phase in ('actor-fresh','actor-replacement'):
            # The callback only enqueues. This one writer serializes every record,
            # so a delayed or missing callback never changes what the ledger says
            # about the request itself.
            callbacks=queue.Queue(); stopping=[False]
            signal.signal(signal.SIGTERM,lambda *_: stopping.__setitem__(0,True))
            def delivered(name): return lambda completion: callbacks.put((name,int(time.monotonic()*1e9)))
            pending={}; called=set(); outstanding={}; recorded=set()
            def record(name,via):
                # One terminal outcome per request, whichever path sees it first:
                # the poll, the callback or the final reconciliation at stop.
                if name in recorded: return
                recorded.add(name); outstanding.pop(name,None)
                emit('completed',object=name,ret=pending[name].get_return_value(),via=via)
            def drain():
                while True:
                    try: name,ns=callbacks.get_nowait()
                    except queue.Empty: return
                    called.add(name)
                    # A callback that outran the poll still carries the outcome.
                    record(name,'callback')
                    emit('callback',object=name,callback_ns=ns,ret=pending[name].get_return_value())
            client='client.%d'%c.get_instance_id()
            for seq,name in (((3,'fresh'),) if phase=='actor-fresh' else ((4,'replacement'),)):
                data=payload(seq)
                # Intent is recorded before the API call: its monotonic time bounds
                # the submission from below, whatever the call does afterwards.
                emit('intent',object=name,seq=seq,bytes=len(data),sha256=hashlib.sha256(data).hexdigest(),client=client)
                try: pending[name]=io.aio_write_full(name,data,oncomplete=delivered(name))
                except Exception as e:
                    emit('api_return',object=name,error=repr(e)); continue
                emit('api_return',object=name,error='')
            outstanding.update(pending)
            while outstanding and not stopping[0]:
                drain()
                for name,completion in list(outstanding.items()):
                    if completion.is_complete(): record(name,'poll')
                time.sleep(.01)
            # A request can complete between the last poll and the stop.
            for name,completion in list(outstanding.items()):
                if completion.is_complete(): record(name,'stop')
            # Give the callbacks of completed requests a bounded time to arrive.
            for _ in range(200):
                drain()
                if all(name in called for name in pending if name not in outstanding): break
                time.sleep(.01)
            drain()
            emit('channel',object=','.join(sorted(pending)),pending=sorted(outstanding),callbacks=sorted(called),stopped=stopping[0])
        elif phase=='read':
            # A separate process and fresh connection, never the actor's ioctx.
            out={name:view(io,name) for name in ('control','acknowledged','replacement','fresh','never-submitted')}
            for seq,name in ((0,'control'),(1,'acknowledged')):
                data=payload(seq); assert out[name]['size']==len(data) and out[name]['sha256']==hashlib.sha256(data).hexdigest(),out
            for name,seqs in (('replacement',(2,4)),('fresh',(3,))):
                if not out[name]['present']:
                    assert name=='fresh',out
                else:
                    assert any(out[name]['size']==len(payload(seq)) and out[name]['sha256']==hashlib.sha256(payload(seq)).hexdigest() for seq in seqs),out
                    assert out[name]['data_len']==out[name]['size'] and out[name]['version']>0,out
            assert not out['never-submitted']['present'],out
            print(json.dumps(out))
        else: raise ValueError('unknown phase')
finally: c.shutdown()
