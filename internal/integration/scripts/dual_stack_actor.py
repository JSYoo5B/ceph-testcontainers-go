import hashlib,sys,threading,rados
tag,mon_host,pool=sys.argv[1:4]
STATES={'01':'ESTABLISHED','02':'SYN_SENT','04':'FIN_WAIT1','05':'FIN_WAIT2','07':'CLOSE','08':'CLOSE_WAIT','09':'LAST_ACK','0B':'CLOSING'}
# Both actors share the client container's network namespace, so keep only
# the connections whose socket inode is one of this process's descriptors.
# Listeners are left out. Each connection has its state, the bytes that the
# peer has not acknowledged and the retransmits of the oldest of them.
def own_connections():
    inodes=set()
    for fd in os.listdir('/proc/self/fd'):
        try:
            link=os.readlink('/proc/self/fd/'+fd)
        except OSError:
            continue
        if link.startswith('socket:['):
            inodes.add(link[8:-1])
    found=[]
    def endpoint(text,v6):
        host,port=text.split(':')
        raw=bytes.fromhex(host)
        raw=b''.join(raw[i:i+4][::-1] for i in range(0,len(raw),4))
        ip=socket.inet_ntop(socket.AF_INET6 if v6 else socket.AF_INET,raw)
        if ip.startswith('::ffff:'):
            ip=ip[7:]
        return [ip,int(port,16)]
    for path,v6 in (('/proc/net/tcp',False),('/proc/net/tcp6',True)):
        for line in open(path).read().splitlines()[1:]:
            f=line.split()
            if f[3]!='0A' and f[9] in inodes:
                found.append({'endpoints':endpoint(f[1],v6)+endpoint(f[2],v6),'state':STATES.get(f[3],f[3]),
                    'unacked':int(f[4].split(':')[0],16),'retransmits':int(f[6],16)})
    return found
c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'mon_host':mon_host,'mon_host_override':mon_host,'rados_mon_op_timeout':'120','rados_osd_op_timeout':'120','client_mount_timeout':'30',
    'log_file':'/tmp/'+tag+'.log','log_to_file':'true','debug_monc':'10','debug_ms':'1'})
c.connect()
results={}
def run(key,req):
    start=time.monotonic()
    r={'errno':0}
    try:
        if req['op']=='mon':
            ret,_,_=c.mon_command(json.dumps({'prefix':'fsid','format':'json'}),b'')
            r['errno']=abs(ret)
        elif req['op']=='mgr':
            ret,_,_=c.mgr_command(json.dumps({'prefix':'pg stat','format':'json'}),b'')
            r['errno']=abs(ret)
        elif req['op']=='write':
            io.write_full(req['name'],bytes.fromhex(req['data']))
        elif req['op']=='read':
            r['sha']=hashlib.sha256(io.read(req['name'],1<<20)).hexdigest()
    except rados.Error as e:
        r['errno']=abs(getattr(e,'errno',None) or 1)
    r['ms']=(time.monotonic()-start)*1000
    results[key]=r
try:
    io=c.open_ioctx(pool)
    try:
        threads={}
        n=0
        deadline=time.time()+1000
        while True:
            go='/tmp/%s.go.%d'%(tag,n)
            while not os.path.exists(go):
                if os.path.exists('/tmp/'+tag+'.release'):
                    assert not any(th.is_alive() for th in threads.values()),'operations still pending'
                    raise SystemExit(0)
                assert time.time()<deadline,'not released'
                time.sleep(0.2)
            req=json.load(open(go))
            if req['op']!='join':
                threads[req['id']]=threading.Thread(target=run,args=(req['id'],req),daemon=True)
                threads[req['id']].start()
            th=threads[req['id']]
            th.join(req['wait'])
            out={'id':req['id'],'done':not th.is_alive(),'instance':c.get_instance_id(),'connections':own_connections()}
            out['sockets']=[s['endpoints'] for s in out['connections'] if s['state']=='ESTABLISHED']
            if out['done']:
                out.update(results[req['id']])
            path='/tmp/%s.%d.json'%(tag,n)
            with open(path+'.tmp','w') as f:
                json.dump(out,f)
            os.rename(path+'.tmp',path)
            n+=1
    finally:
        io.close()
finally:
    c.shutdown()
