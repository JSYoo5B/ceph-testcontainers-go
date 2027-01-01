import hashlib,json,os,signal,sys,time
mode,pool,path,run=sys.argv[1:5]
ledger=os.path.join(path,'ledger.jsonl'); token=os.path.join(path,'phase')
SEED='seed'
CONF={'keyring':'/etc/ceph/ceph.client.admin.keyring','client_mount_timeout':'30','rados_mon_op_timeout':'15','rados_osd_op_timeout':'15'}
def emit(event,**kw):
    os.makedirs(path,exist_ok=True)
    fd=os.open(ledger,os.O_WRONLY|os.O_APPEND|os.O_CREAT,0o600)
    try:
        os.write(fd,(json.dumps(dict(event=event,ns=int(time.monotonic()*1e9),pid=os.getpid(),run=run,**kw),sort_keys=True)+'\n').encode()); os.fsync(fd)
    finally: os.close(fd)
def phase():
    try: return open(token).read().strip()
    except FileNotFoundError: return ''
def payload(op,seq): return ('op=%s;seq=%d;'%(op,seq)).encode()+bytes((i*7+seq)%251 for i in range(4096+(seq%5)*1024))
def digest(data): return hashlib.sha256(data).hexdigest()
def call(who,kind,op,fn,**intent):
    before=phase()
    emit('intent',who=who,kind=kind,op=op,phase=before,**intent)
    began=time.monotonic()
    try:
        result=dict(ok=True,**(fn() or {}))
    except Exception as e:
        result=dict(ok=False,exc=type(e).__name__,errno=getattr(e,'errno',None),message=str(e)[:160])
    emit('return',who=who,kind=kind,op=op,ms=int((time.monotonic()-began)*1000),phase_after=phase(),**result)
    return result['ok']
def read_seed(io):
    data=io.read(SEED,len(payload(SEED,0))+1,0)
    return dict(sha256=digest(data),len=len(data))
def connect():
    import rados
    c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf=CONF)
    return c
if mode=='token':
    os.makedirs(path,exist_ok=True)
    tmp=token+'.tmp'
    with open(tmp,'w') as f: f.write(sys.argv[5]); f.flush(); os.fsync(f.fileno())
    os.replace(tmp,token); emit('token',value=sys.argv[5]); sys.exit(0)
if mode=='ledger':
    sys.stdout.write(open(ledger).read() if os.path.exists(ledger) else ''); sys.exit(0)
if mode=='seed':
    c=connect(); c.connect()
    try:
        with c.open_ioctx(pool) as io:
            io.write_full(SEED,payload(SEED,0)); print(json.dumps(read_seed(io)))
    finally: c.shutdown()
elif mode=='read':
    c=connect(); c.connect()
    try:
        with c.open_ioctx(pool) as io:
            out={}
            for name in json.loads(sys.argv[5]):
                try:
                    size,_=io.stat(name); data=io.read(name,size+1,0)
                    out[name]=dict(present=True,size=size,data_len=len(data),sha256=digest(data))
                except Exception as e:
                    if type(e).__name__!='ObjectNotFound': raise
                    out[name]=dict(present=False)
            print(json.dumps(dict(objects=out,listing=sorted(o.key for o in io.list_objects()))))
    finally: c.shutdown()
elif mode=='actor':
    c=connect(); c.connect()
    try:
        with c.open_ioctx(pool) as io:
            emit('session',who='retained',instance=c.get_instance_id(),phase=phase())
            reads=writes=0; deadline=time.monotonic()+900
            while reads<2000 and time.monotonic()<deadline and phase()!='stop':
                call('retained','read','%s-r%05d'%(run,reads),lambda: read_seed(io)); reads+=1
                if phase()=='stop': break
                op='%s-w%05d'%(run,writes); data=payload(op,writes)
                call('retained','write',op,lambda: io.write_full('mlc-'+op,data),object='mlc-'+op,seq=writes,bytes=len(data),sha256=digest(data)); writes+=1
                time.sleep(.5)
            emit('stopped',who='retained',reads=reads,writes=writes)
    finally: c.shutdown()
elif mode=='fresh':
    name,watchdog=sys.argv[5],float(sys.argv[6])
    emit('probe_start',who=name,watchdog_s=watchdog)
    child=os.fork()
    if child==0:
        code=0
        try:
            c=connect(); box={}
            def open_connection(): c.connect(); return dict(instance=c.get_instance_id())
            def open_ioctx(): box['io']=c.open_ioctx(pool)
            if call(name,'connect',name+'-connect',open_connection) and call(name,'ioctx',name+'-ioctx',open_ioctx):
                call(name,'read',name+'-read',lambda: read_seed(box['io']))
            try: c.shutdown()
            except Exception: pass
        except BaseException as e:
            emit('probe_crash',who=name,exc=type(e).__name__); code=3
        finally: os._exit(code)
    deadline=time.monotonic()+watchdog; status=None; killed=False
    while status is None and time.monotonic()<deadline:
        done,st=os.waitpid(child,os.WNOHANG)
        if done: status=st
        else: time.sleep(.2)
    if status is None:
        killed=True
        try: os.kill(child,signal.SIGKILL)
        except ProcessLookupError: pass
        reap=time.monotonic()+10
        while status is None and time.monotonic()<reap:
            done,st=os.waitpid(child,os.WNOHANG)
            if done: status=st
            else: time.sleep(.1)
    code=None if status is None else (os.WEXITSTATUS(status) if os.WIFEXITED(status) else -os.WTERMSIG(status))
    emit('probe_end',who=name,killed=killed,reaped=status is not None,exit=code,child=child)
else: raise ValueError('unknown mode')
