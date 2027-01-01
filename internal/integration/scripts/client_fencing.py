import ctypes as c, errno, json, os, time, traceback
lib=c.CDLL('librados.so.2'); libc=c.CDLL(None)
def signature(name,result,*args):
    fn=getattr(lib,name); fn.restype=result; fn.argtypes=list(args); return fn
create=signature('rados_create',c.c_int,c.POINTER(c.c_void_p),c.c_char_p)
config=signature('rados_conf_read_file',c.c_int,c.c_void_p,c.c_char_p)
setting=signature('rados_conf_set',c.c_int,c.c_void_p,c.c_char_p,c.c_char_p)
connect=signature('rados_connect',c.c_int,c.c_void_p)
addresses=signature('rados_getaddrs',c.c_int,c.c_void_p,c.POINTER(c.c_void_p))
ioctx=signature('rados_ioctx_create',c.c_int,c.c_void_p,c.c_char_p,c.POINTER(c.c_void_p))
write=signature('rados_write_full',c.c_int,c.c_void_p,c.c_char_p,c.c_char_p,c.c_size_t)
read=signature('rados_read',c.c_int,c.c_void_p,c.c_char_p,c.c_void_p,c.c_size_t,c.c_uint64)
destroy=signature('rados_ioctx_destroy',None,c.c_void_p)
shutdown=signature('rados_shutdown',None,c.c_void_p)
libc.free.argtypes=[c.c_void_p]; libc.free.restype=None
clients=[]
def checked(result):
    assert result>=0, 'native errno '+str(result)
def open_client():
    cluster=c.c_void_p(); checked(create(c.byref(cluster),b'admin'))
    checked(config(cluster,b'/etc/ceph/ceph.conf'))
    for name,value in [(b'keyring',b'/etc/ceph/ceph.client.admin.keyring'),(b'rados_osd_op_timeout',b'6'),(b'rados_mon_op_timeout',b'10')]: checked(setting(cluster,name,value))
    checked(connect(cluster)); address=c.c_void_p(); checked(addresses(cluster,c.byref(address)))
    text=c.string_at(address).decode(); libc.free(address)
    context=c.c_void_p(); checked(ioctx(cluster,b'tc-fencing',c.byref(context)))
    result=(cluster,context,text); clients.append(result); return result
payload=b'client-fencing-native-payload\n'*2048
def prove(client,name=b'b'):
    checked(write(client[1],name,payload,len(payload)))
    data=c.create_string_buffer(len(payload)); length=read(client[1],name,data,len(payload),0)
    assert length==len(payload) and data.raw==payload, 'native payload mismatch'
    return True
def fenced(client,other):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        result=write(client[1],b'a',payload,len(payload)); prove(other)
        if result == -errno.ESHUTDOWN: return result
        assert result>=0, 'unexpected native fence errno '+str(result)
        time.sleep(.1)
    raise AssertionError('exact client never received native ESHUTDOWN')
def restored(client):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        result=write(client[1],b'a',payload,len(payload))
        if result==0: prove(client,b'a'); return result
        assert result==-errno.ESHUTDOWN, 'unexpected restore errno '+str(result)
        time.sleep(.1)
    raise AssertionError('native librados session did not recover after restore')
def report(phase,**data):
    data['phase']=phase
    with open('/tmp/tc-fencing-state.next','w') as stream: json.dump(data,stream)
    os.replace('/tmp/tc-fencing-state.next','/tmp/tc-fencing-state')
try:
    a=open_client(); b=open_client(); prove(a,b'a'); prove(b)
    report('ready',addresses=[a[2],b[2]],other_client_ok=True)
    phase='ready'; fresh=None; deadline=time.monotonic()+260
    while time.monotonic()<deadline:
        try: command=open('/tmp/tc-fencing-command').read().strip()
        except FileNotFoundError: command=''
        if command and command!=phase:
            if command=='fenced': report(command,return_code=fenced(a,b),other_client_ok=prove(b))
            elif command=='restored':
                fresh=open_client(); assert fresh[2] not in [a[2],b[2]]
                report(command,return_code=restored(a),other_client_ok=prove(b),fresh_client_ok=prove(fresh,b'a'),addresses=[fresh[2]])
            elif command=='expiring': report(command,return_code=fenced(fresh,b),other_client_ok=prove(b))
            elif command=='expired':
                newer=open_client(); assert newer[2] not in [a[2],b[2],fresh[2]]
                report(command,other_client_ok=prove(b),fresh_client_ok=prove(newer,b'a'))
            elif command=='finish': report(command); break
            else: raise AssertionError('unexpected native client phase')
            phase=command
        time.sleep(.1)
    else: raise AssertionError('native consumer harness deadline exceeded')
except Exception as error:
    report('failed',error=str(error)); traceback.print_exc()
finally:
    for cluster,context,_ in clients: destroy(context); shutdown(cluster)
