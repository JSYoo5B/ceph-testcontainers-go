import json,os,time,ctypes
class Error(Exception):
    errno=5
class TimedOut(Error):
    errno=110
class ObjectNotFound(Error):
    errno=2
class NoData(Error):
    errno=61
class CleanupFault(Error):
    errno=5
LIBRADOS_CMPXATTR_OP_EQ=1
LIBRADOS_CREATE_EXCLUSIVE=1
LIBRADOS_CREATE_IDEMPOTENT=0
MAX_ERRNO=4095
objects={'late-truncate':{'data':b'0123456789'*100,'xattr':b'v1','version':1},'late-remove':{'data':b'0123456789'*100,'xattr':b'v1','version':2},'late-compound':{'data':b'0123456789'*100,'xattr':b'v1','version':3}}
calls=[];next_client=100;lag=int(os.environ.get('STUB_LAG','0'))
def record(kind,**fields):
    calls.append(dict(kind=kind,**fields))
    target=os.environ['STUB_CALLS'];temporary=target+'.tmp'
    with open(temporary,'w') as output:
        json.dump(calls,output);output.flush();os.fsync(output.fileno())
    hold=os.environ.get('STUB_HOLD_KIND','')
    if hold and kind==hold:
        # Park between the complete temporary snapshot and its publication so
        # a controller can cancel exactly here; the published trace must stay
        # the previous complete snapshot.
        with open(os.environ['STUB_HELD'],'w') as held: held.write('held')
        time.sleep(60)
    os.replace(temporary,target)
class WriteOpCtx:
    def __init__(self):self.kind=''
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def truncate(self,size):self.kind='truncate'
    def remove(self):self.kind='remove'
    def cmpext(self,*args):pass
    def write_full(self,*args):self.kind='compound'
    def set_xattr(self,*args):pass
class Rados:
    def __init__(self,**kwargs):
        global next_client
        next_client+=1;self.ident=next_client;self.conf=kwargs['conf']
        record('client',client=self.ident,conf=self.conf)
    def connect(self):pass
    def get_instance_id(self):return self.ident
    def open_ioctx(self,pool):return IO(self,pool)
    def shutdown(self):record('shutdown',client=self.ident)
class IO:
    def __init__(self,client,pool):self.client=client;self.pool=pool;self.version=0
    def set_namespace(self,namespace):self.namespace=namespace
    def operate_write_op(self,op,name):
        record('mutation',client=self.client.ident,operation=op.kind,object=name)
        if op.kind=='truncate':objects[name].update(data=b'0123456789')
        if op.kind=='remove':del objects[name]
        if op.kind=='compound':objects[name].update(data=b'compound',xattr=b'v2')
        raise TimedOut('original mutation timeout')
    def fault(self,operation,name):
        record('read',client=self.client.ident,operation=operation,object=name)
        fault=os.environ.get('STUB_FAULT','')
        if name=='late-compound' and fault==operation:raise TimedOut('original reader timeout')
        if name=='late-compound' and fault=='blocked' and operation=='stat':ctypes.CDLL(None).usleep(2000000)
    def stat(self,name):
        global lag
        self.fault('stat',name)
        if name not in objects:raise ObjectNotFound('absent')
        item=objects[name];self.version=item['version']
        if name=='late-truncate' and lag>0:lag-=1;return 1000,None
        return len(item['data']),None
    def read(self,name,size,offset):self.fault('read',name);return objects[name]['data'][offset:offset+size]
    def get_xattr(self,name,key):
        self.fault('get_xattr',name)
        if os.environ.get('STUB_FAULT')=='nodata':raise NoData('absent optional xattr')
        return objects[name]['xattr']
    def get_last_version(self):return self.version
    def close(self):
        record('close',client=self.client.ident)
        if self.client.ident==102 and os.environ.get('STUB_CLEANUP')=='fail':raise CleanupFault('cleanup failed')
