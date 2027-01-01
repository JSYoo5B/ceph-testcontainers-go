import cephfs, json, os, signal, sys, threading, time, traceback
filesystem, root_a, root_b, outside = sys.argv[1:]
deadline=threading.Timer(250, lambda: os._exit(124)); deadline.daemon=True; deadline.start()
def session():
    fs=cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
    fs.conf_set('client_mount_timeout','20'); fs.mount(filesystem_name=filesystem.encode()); return fs
def emit(phase,completed=0,outside_ok=False,error='',pid=0,start_ticks=''):
    with open('/tmp/tc-quiesce-state.new','w') as f: json.dump(dict(phase=phase,completed=completed,outside_ok=outside_ok,error=error,pid=pid,start_ticks=start_ticks),f)
    os.replace('/tmp/tc-quiesce-state.new','/tmp/tc-quiesce-state')
def command(expected):
    while True:
        try:
            with open('/tmp/tc-quiesce-command') as f:
                if f.read().strip()==expected: return
        except FileNotFoundError: pass
        time.sleep(.05)
def write(fs,path,data):
    fd=fs.open(path,os.O_CREAT|os.O_WRONLY|os.O_TRUNC,0o600)
    try:
        assert fs.write(fd,data,0)==len(data); fs.fsync(fd,0)
    finally: fs.close(fd)
try:
    sessions=[session(),session()]; observer=session(); roots=[root_a,root_b]
    original=bytes(range(256))*256; changed=bytes(x^0x5a for x in range(256))*256
    for fs,root in zip(sessions,roots): write(fs,root+'/data',original)
    write(observer,outside+'/data',b'outside initial')
    emit('ready')
    for mode,waiting,finished,payload in [('pause','paused','released',changed),('expire','expiring','expired',original)]:
        command(mode); completed=[]; errors=[]; started=[threading.Event(),threading.Event()]
        def worker(i):
            started[i].set()
            try: write(sessions[i],roots[i]+'/data',payload); completed.append(i)
            except BaseException: errors.append(traceback.format_exc())
        threads=[threading.Thread(target=worker,args=(i,),daemon=True) for i in range(2)]
        for thread in threads: thread.start()
        for event in started: assert event.wait(2)
        write(observer,outside+'/data',mode.encode())
        fd=observer.open(outside+'/data',os.O_RDONLY)
        try: assert observer.read(fd,0,1024)==mode.encode()
        finally: observer.close(fd)
        time.sleep(2)
        assert not errors, str(errors); assert not completed,'quiesced durable write completed'
        emit(waiting,len(completed),True)
        if mode=='pause': command('release')
        for thread in threads: thread.join(35)
        assert not errors,str(errors); assert len(completed)==2,'writes did not resume'
        emit(finished,len(completed),True)
    command('timeout')
    # Keep the fault scoped to the source session. In particular, a stopped
    # observer must not retain unrelated neighbor directory capabilities.
    sessions[1].shutdown(); observer.shutdown(); sessions=sessions[:1]
    held=sessions[0].open(root_a+'/held-data',os.O_CREAT|os.O_EXCL|os.O_RDWR,0o600)
    try:
        assert sessions[0].write(held,original,0)==len(original); sessions[0].fsync(held,0)
        with open('/proc/self/stat') as f: start_ticks=f.read().rsplit(')',1)[1].split()[19]
        emit('timeout-ready',pid=os.getpid(),start_ticks=start_ticks)
        os.kill(os.getpid(),signal.SIGSTOP)
        assert sessions[0].read(held,0,len(original)+1)==original,'held pre-timeout bytes changed'
        assert sessions[0].write(held,changed,0)==len(changed); sessions[0].fsync(held,0)
        assert sessions[0].read(held,0,len(changed)+1)==changed,'held session failed post-timeout write'
    finally: sessions[0].close(held)
    observer=session()
    fd=observer.open(outside+'/timeout-control',os.O_RDONLY)
    try: assert observer.read(fd,0,1024)==b'live independent neighbor'
    finally: observer.close(fd)
    emit('timeout-resumed',1,True)
    command('finish')
    for fs in sessions+[observer]: fs.shutdown()
    emit('finish')
except BaseException:
    error=traceback.format_exc(); print(error,flush=True); emit('error',error=error); raise
