import hashlib,json,os,sys,time,rados
phase,pool,namespace=sys.argv[1],sys.argv[2],sys.argv[3]
CHUNK=b'late;'
def connected(timeout='10'):
    c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':timeout,'rados_mon_op_timeout':'10'})
    c.connect(); return c
def opened(c):
    i=c.open_ioctx(pool); i.set_namespace(namespace); return i
def state(ioctx,name):
    data=ioctx.read(name,1<<20,0)
    return data,ioctx.get_last_version()
def view(ioctx,name):
    data,version=state(ioctx,name)
    return {'data':data.decode(),'version':version}
def acked_objects():
    objects={'acked-%d'%n:bytes([n+1])*(4096*n+517*(n+1)) for n in range(8)}
    objects['acked-0']+=b'appended'
    return objects
clients=[]
try:
    if phase in ('acked','verify'):
        writer,reader=connected(),connected(); clients+=[writer,reader]
        a,b=opened(writer),opened(reader)
        expected=acked_objects()
        if phase=='acked':
            completions=[a.aio_write_full(name,data[:-8] if name=='acked-0' else data) for name,data in sorted(expected.items())]
            completions.append(a.aio_append('acked-0',b'appended'))
            for c in completions: c.wait_for_complete()
            returns=[c.get_return_value() for c in completions]
            assert returns==[0]*len(completions),returns
        objects={}
        for name,data in sorted(expected.items()):
            got,version=state(b,name)
            assert got==data,(name,len(got),len(data))
            objects[name]=[len(got),hashlib.sha256(got).hexdigest(),version]
        if phase=='verify':
            receipt=json.loads(sys.argv[4])
            assert objects==receipt['objects'],(objects,receipt['objects'])
        print(json.dumps({'objects':objects}))
    elif phase in ('late','killed'):
        writer=connected('2' if phase=='late' else '0'); clients.append(writer)
        a=opened(writer)
        callbacks=[]
        sent=time.time()
        completion=a.aio_append(phase,CHUNK,oncomplete=lambda c: callbacks.append([time.time(),c.get_return_value()]))
        if phase=='late':
            completion.wait_for_complete()
            completed=time.time()
            completion.wait_for_complete_and_cb()
        mark=sys.argv[4]
        with open(mark+'.tmp','w') as f:
            f.write('client.%d'%writer.get_instance_id())
        os.replace(mark+'.tmp',mark)
        if phase=='killed':
            completion.wait_for_complete()
            raise RuntimeError('append completed before cancellation')
        if sys.stdin.readline()!='observed\n':
            raise RuntimeError('missing OSD observation')
        receipt={'client':'client.%d'%writer.get_instance_id(),'sent':sent,'completed':completed,
                 'return':completion.get_return_value(),'callbacks':callbacks,'released':time.time()}
        clients.pop().shutdown()
        os.unlink(mark)
        print(json.dumps(receipt))
    elif phase=='put':
        writer,reader=connected(),connected(); clients+=[writer,reader]
        opened(writer).write_full(sys.argv[4],sys.argv[5].encode())
        print(json.dumps(view(opened(reader),sys.argv[4])))
    elif phase=='state':
        reader=connected(); clients.append(reader)
        print(json.dumps(view(opened(reader),sys.argv[4])))
    elif phase=='retry':
        name,version=sys.argv[4],int(sys.argv[5])
        writer,reader=connected(),connected(); clients+=[writer,reader]
        a,b=opened(writer),opened(reader)
        def guarded(expected):
            try:
                with rados.WriteOpCtx() as op:
                    op.assert_version(expected)
                    op.append(CHUNK)
                    a.operate_write_op(op,name)
            except rados.Error as e:
                return getattr(e,'errno',None)
            return 0
        future=guarded(state(b,name)[1]+1000)
        refused=guarded(version)
        after=view(b,name)
        a.append(name,CHUNK)
        print(json.dumps({'future_errno':future,'guarded_errno':refused,'after_guarded':after,'after_unguarded':view(b,name)}))
finally:
    for c in clients: c.shutdown()
