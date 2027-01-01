import os,json,sys,time
_diag=None
_diag_io={}
_diag_clients={}
def diag_emit_stderr(value):
    try:
        sys.stderr.write('RADOS_MUTATION_DIAGNOSTIC '+json.dumps(value,separators=(',',':'))+'\n');sys.stderr.flush()
    except Exception:
        pass
def diag_flush():
    if _diag is None: return
    try:
        encoded=json.dumps(_diag,separators=(',',':')).encode()
        while len(encoded)>32768 and _diag['events']:
            _diag['events'].pop(0);_diag['dropped_events']+=1
            encoded=json.dumps(_diag,separators=(',',':')).encode()
        if len(encoded)>32768: raise ValueError('checkpoint byte budget exceeded')
        temp=_diag['path']+'.tmp'
        with open(temp,'wb') as stream:
            stream.write(encoded);stream.flush();os.fsync(stream.fileno())
        os.replace(temp,_diag['path'])
    except Exception as error:
        _diag['write_failures']+=1
        if _diag['write_failures']==1: diag_emit_stderr({'incomplete':'checkpoint write failed','type':type(error).__name__})
def diag_start(phase,pool,namespace,path,token):
    global _diag
    start_ticks=''
    try:
        with open('/proc/self/stat') as stream: stat=stream.read()
        start_ticks=stat[stat.rfind(')')+2:].split()[19]
    except Exception:
        pass
    _diag={'schema':1,'byte_limit':32768,'event_limit':48,'phase':phase,'pool':pool,'namespace':namespace,'path':path,'token':token,
           'pid':os.getpid(),'start_ticks':start_ticks,
           'stage':'connecting','seq':0,'events':[],'dropped_events':0,'write_failures':0,
           'clients':[],'mutations':[],'cleanup_errors':[]}
    diag_flush()
def diag_stage(stage):
    if _diag is not None: _diag['stage']=stage;diag_flush()
def diag_connected(client,label,timeout,mon_timeout):
    if _diag is None: return
    record={'label':label,'osd_timeout':timeout,'mon_timeout':mon_timeout}
    try: record['client_id']=int(client.get_instance_id())
    except Exception as error: record['identity_error']=type(error).__name__
    _diag_clients[id(client)]=record;_diag['clients'].append(record);diag_flush()
def diag_opened(client,io):
    if _diag is not None:
        _diag_io[id(io)]={'ioctx_seq':len(_diag_io)+1,'client':_diag_clients.get(id(client),{}),'handle':client}
def diag_event(io,name,operation,state,extra=None):
    if _diag is None: return None
    actor=_diag_io.get(id(io),{})
    event={'seq':_diag['seq']+1,'wall':time.time(),'monotonic_ns':int(time.monotonic()*1e9),
           'object':name,'operation':operation,'state':state,'ioctx_seq':actor.get('ioctx_seq'),
           'client_id':actor.get('client',{}).get('client_id')}
    _diag['seq']=event['seq']
    try:
        event['observed_client_id']=int(actor['handle'].get_instance_id())
        event['client_generation_changed']=event['observed_client_id']!=event['client_id']
    except Exception as error: event['identity_error']=type(error).__name__
    if extra: event.update(extra)
    _diag['events'].append(event)
    if len(_diag['events'])>48: _diag['events'].pop(0);_diag['dropped_events']+=1
    diag_flush()
    return event['monotonic_ns']
def diag_call(io,name,operation,call):
    if _diag is None: return call()
    started=diag_event(io,name,operation,'started')
    try: result=call()
    except Exception as error:
        diag_event(io,name,operation,'error',{'errno':getattr(error,'errno',None),'error_type':type(error).__name__,
                   'elapsed_ns':int(time.monotonic()*1e9)-started if started is not None else None})
        raise
    meta={}
    if operation=='stat': meta['size']=result[0]
    elif operation in ('read','get_xattr'): meta['bytes']=len(result)
    elif operation=='get_last_version': meta['version']=result
    if started is not None: meta['elapsed_ns']=int(time.monotonic()*1e9)-started
    diag_event(io,name,operation,'returned',meta)
    return result
def diag_mutation(io,name,key,errno,completed):
    if _diag is not None:
        _diag['mutations'].append({'operation':key,'object':name,'errno':errno,'completed':completed})
        diag_event(io,name,key,'returned',{'errno':errno})
def diag_cleanup(kind,error):
    if _diag is not None:
        _diag['cleanup_errors'].append({'kind':kind,'type':type(error).__name__,'errno':getattr(error,'errno',None)})
        diag_flush()
