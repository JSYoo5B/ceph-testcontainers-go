import datetime,hashlib,json,os,re,subprocess,sys,rados
work,osd,mgr,mon=sys.argv[1],int(sys.argv[2]),sys.argv[3],sys.argv[4]
log=work+'/binary.log'
client=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'rados_osd_op_timeout':'60','rados_mon_op_timeout':'60','debug_ms':'1','log_to_file':'true','log_file':log,'log_to_stderr':'false','err_to_stderr':'false'})
client.connect(timeout=30)
sha=lambda b:hashlib.sha256(b).hexdigest()
calls=[]
texts={}
def call(label,channel,cmd,inbuf=b'',target=None,decode=True):
    command=json.dumps(cmd)
    if channel=='osd':
        ret,out,status=client.osd_command(target,command,inbuf)
    elif channel=='mgr':
        ret,out,status=client.mgr_command(command,inbuf)
    elif channel=='mgr-tell':
        ret,out,status=client.mgr_command(command,inbuf,target=target)
    elif channel=='mon-tell':
        ret,out,status=client.mon_command(command,inbuf,target=target)
    else:
        ret,out,status=client.mon_command(command,inbuf)
    rec={'label':label,'channel':channel,'target':'' if target is None else str(target),'prefix':cmd['prefix'],'ret':ret,'status':status[:300],'in_bytes':len(inbuf),'in_sha256':sha(inbuf),'bytes':len(out),'sha256':sha(out)}
    if decode and cmd.get('format')=='json' and ret==0:
        rec['json']=json.loads(out)
    calls.append(rec)
    return ret,out,status
def run(*argv):
    r=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=120)
    if r.returncode:
        raise RuntimeError('%s: %s'%(argv,r.stderr.decode(errors='replace')))
    return r.stdout.decode()
def save(name,data):
    with open(work+'/'+name,'wb') as f:
        f.write(data)
    return work+'/'+name
def every(n):
    return (bytes(range(256))+os.urandom(n))[:n]
gid=client.get_instance_id()
original=None
try:
    call('osd-status','osd',{'prefix':'status','format':'json'},every(1<<20),osd)
    call('osd-config-show','osd',{'prefix':'config show','format':'json'},b'',osd,decode=False)

    call('mgr-tell-crash-ls','mgr-tell',{'prefix':'crash ls','format':'json'},b'',mgr)
    call('crash-ls','mgr',{'prefix':'crash ls','format':'json'})
    ts=(datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(days=30)).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    crash='%s_tc-binary-io-%d'%(ts,gid)
    report=json.dumps({'crash_id':crash,'timestamp':ts,'entity_name':'client.%d'%gid,'tc_payload':os.urandom(49152).hex()},indent=4,sort_keys=True).encode()
    call('crash-post','mgr',{'prefix':'crash post'},report)
    _,info,_=call('crash-info','mgr',{'prefix':'crash info','id':crash})
    texts['crash_echo']='exact' if info==report else 'report+LF' if info==report+b'\n' else 'differs'
    call('crash-post-not-utf8','mgr',{'prefix':'crash post'},b'\xff\xfe'+report)
    call('crash-rm','mgr',{'prefix':'crash rm','id':crash})
    call('crash-info-removed','mgr',{'prefix':'crash info','id':crash})

    ret,out,_=call('mon-tell-limit','mon-tell',{'prefix':'config get','var':'mon_config_key_max_entry_size','format':'json'},b'',mon)
    call('mon-tell-getcrushmap','mon-tell',{'prefix':'osd getcrushmap'},b'',mon)
    limit=int(json.loads(out)['mon_config_key_max_entry_size'])
    key='tc/binary-io/%d'%gid
    blob=every(limit)
    call('config-key-set','mon',{'prefix':'config-key set','key':key},blob)
    call('config-key-get','mon',{'prefix':'config-key get','key':key})
    call('config-key-set-over','mon',{'prefix':'config-key set','key':key+'/over'},blob+b'\0')
    call('config-key-rm','mon',{'prefix':'config-key rm','key':key})
    call('config-key-get-removed','mon',{'prefix':'config-key get','key':key})

    _,c0,v0=call('getcrushmap','mon',{'prefix':'osd getcrushmap'})
    _,m0,_=call('getmap','mon',{'prefix':'osd getmap'})
    original=c0
    texts['crush']=run('crushtool','-d',save('crush0',c0))
    texts['osdmap']=run('osdmaptool','--print',save('osdmap0',m0))
    run('osdmaptool',work+'/osdmap0','--export-crush',work+'/exported')
    texts['exported_crush']=run('crushtool','-d',work+'/exported')
    ids=[int(i) for i in re.findall(r'^rule \S+ \{\n\s*id (\d+)$',texts['crush'],re.M)]
    texts['rule']='rule tc-binary-io {\n\tid %d\n\ttype replicated\n\tstep take default\n\tstep chooseleaf firstn 0 type osd\n\tstep emit\n}\n'%(max(ids)+1)
    save('crush1.txt',(texts['crush']+texts['rule']).encode())
    run('crushtool','-c',work+'/crush1.txt','-o',work+'/crush1')
    with open(work+'/crush1','rb') as f:
        c1=f.read()
    texts['compiled_crush']=run('crushtool','-d',work+'/crush1')
    v0=int(v0)
    call('setcrushmap','mon',{'prefix':'osd setcrushmap','prior_version':v0},c1)
    call('setcrushmap-bad-magic','mon',{'prefix':'osd setcrushmap','prior_version':v0+1},bytes([c1[0]^0xff])+c1[1:])
    _,c1back,_=call('getcrushmap-set','mon',{'prefix':'osd getcrushmap'})
    texts['crush_set']=run('crushtool','-d',save('crush1back',c1back))
    call('getmap-set','mon',{'prefix':'osd getmap'})
    call('rules-set','mon',{'prefix':'osd crush rule ls','format':'json'})
    call('setcrushmap-restore','mon',{'prefix':'osd setcrushmap','prior_version':v0+1},c0)
    call('setcrushmap-resend','mon',{'prefix':'osd setcrushmap','prior_version':v0+1},c0)
    call('getcrushmap-restored','mon',{'prefix':'osd getcrushmap'})
    call('getmap-restored','mon',{'prefix':'osd getmap'})
    call('rules-restored','mon',{'prefix':'osd crush rule ls','format':'json'})
    original=None
finally:
    if original is not None:
        ret,current,_=client.mon_command(json.dumps({'prefix':'osd getcrushmap'}),b'')
        if ret==0 and current!=original:
            client.mon_command(json.dumps({'prefix':'osd setcrushmap'}),original)
    client.shutdown()
entries=[]
with open(log,errors='replace') as f:
    for l in f:
        if re.match(r'\d{4}-\d\d-\d\dT',l) or not entries:
            entries.append(l.rstrip('\n'))
        else:
            entries[-1]+='\n'+l.rstrip('\n')
lines=[l for l in entries if ' <== ' in l and 'command' in l]
print(json.dumps({'gid':gid,'calls':calls,'texts':texts,'log':lines}))
