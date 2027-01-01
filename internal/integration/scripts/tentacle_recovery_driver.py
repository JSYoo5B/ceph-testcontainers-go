# Requires Python 3.8: runs on the host of the test.
import json,pathlib,subprocess,sys,time,types

expected_idle=int(sys.argv[2])
expected_max=sys.argv[3]
source=sys.argv[1].replace('/tmp/','./')
sys.argv=['probe','synthetic']
stages='initial-mon initial-mgr idle-mon before mon mgr renewed-mon renewed'.split()
pathlib.Path('resume').touch()
for failure in ['success','connect','timeout','exception','changed']+(['limit'] if expected_max else []):
    for position in ([0] if failure in ('success','connect','limit') else range(1,9)):
        for stage in stages:
            pathlib.Path(stage).unlink(missing_ok=True)
        for name in ['idle-done','recovered-idle-done']:
            pathlib.Path(name).unlink(missing_ok=True)
        calls=[]
        waits=[]
        options=[]
        shutdowns=[]
        def command(payload,data):
            if len(calls) in (2,6):
                name='idle-done' if len(calls)==2 else 'recovered-idle-done'
                assert pathlib.Path(name).read_text()=='7'
            calls.append(json.loads(payload)['prefix'])
            if len(calls)==position and failure=='exception':
                raise RuntimeError('private-output')
            rc=-110 if len(calls)==position and failure=='timeout' else 0
            return rc,b'private-output','private-output'
        def instance():
            return 8 if failure=='changed' and len(calls)==position else 7
        def connect():
            if failure=='connect': raise RuntimeError('private-output')
        def fresh(args,**kwargs):
            if args[-1]=='fsid': raise subprocess.TimeoutExpired('ceph',15)
            return types.SimpleNamespace(returncode=0)
        def new_client(**kw):
            options.append(kw['conf'])
            return client
        def get(key):
            assert key=='mon_client_hunt_interval_max_multiple'
            return '10.0' if failure=='limit' else '3.375000'
        client=types.SimpleNamespace(conf_get=get,connect=connect,shutdown=lambda:shutdowns.append(True),get_instance_id=instance,
                                     mon_command=command,mgr_command=command)
        sys.modules['rados']=types.SimpleNamespace(Rados=new_client)
        subprocess.run=fresh
        time.sleep=lambda seconds:waits.append((len(calls),seconds))
        try:
            exec(source,{})
        except SystemExit as ex:
            assert failure!='success' and ex.code==1
        else:
            assert failure=='success'
        expected={'rados_mon_op_timeout':'60','rados_osd_op_timeout':'60'}
        if expected_max:
            expected['mon_client_hunt_interval_max_multiple']=expected_max
        assert options==[expected]
        assert len(shutdowns)==(0 if failure=='connect' else 1)
        if failure=='limit':
            assert pathlib.Path('initial-mon').read_text()=='failed connect result=hunt-limit-mismatch'
            assert not calls
            continue
        if failure=='connect':
            result=pathlib.Path('initial-mon').read_text()
            assert result.startswith('failed connect result=exception elapsed=')
            assert 'private-output' not in result and not calls
            continue
        count=position or 8
        assert waits==[(n,expected_idle) for n in (2,6) if n<count]
        assert calls==(['fsid','pg stat']*4)[:count]
        for i,stage in enumerate(stages,1):
            marker=pathlib.Path(stage)
            assert marker.exists()==(i<=count), (failure,position,stage)
            if i>count: continue
            value=marker.read_text()
            if i!=position:
                assert value=='7'
                continue
            phase=['initial','uninterrupted-idle','recovered','recovered-idle'][(i-1)//2]
            result={'timeout':'-110','exception':'exception','changed':'instance-changed'}[failure]
            assert value.startswith('failed %s %s result=%s elapsed='%(phase,calls[-1],result))
            assert 'private-output' not in value
            if i>4: assert value.endswith('fresh-fsid=timeout fresh-pg-stat=0')
