import json,re,subprocess,sys,time
expected_fsid,mode,daemon,entity,encoded_addresses,dump=sys.argv[1:]
expected_addresses=set(json.loads(encoded_addresses))
def native(*args):
    result=subprocess.run(['ceph','--connect-timeout','5',*args],stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=8)
    assert result.returncode==0,('native command failed',daemon,args,result.returncode,result.stderr[-500:])
    return json.loads(result.stdout)
def native_addresses(record):
    return {re.sub('^v[12]:','',entry['addr']).split('/')[0].rsplit(':',1)[0]
            for entry in record['addrvec']}
assert native('fsid','--format','json')['fsid']==expected_fsid
deadline=time.monotonic()+40
while True:
    sessions=native('tell','mon.a','sessions','--format','json')
    if isinstance(sessions,dict): sessions=sessions.get('status',sessions)
    assert isinstance(sessions,list),('native MON session schema differs',sessions)
    authenticated_gids={session['global_id'] for session in sessions
                        if session['entity_name']==entity and session['open'] and session['authenticated']
                        and session['global_id']>0 and native_addresses(session['addrs']).intersection(expected_addresses)}
    if dump!='1':
        # Ceph 19 has no messenger dump. A secure-side server that accepts
        # only secure sessions proves the owned mirror's sessions encrypted.
        key='ms_mon_service_mode' if daemon.startswith('mon.') else 'ms_service_mode'
        service=native('tell',daemon,'config','get',key,'--format','json')[key]
        assert mode!='secure' or service=='secure',('secure-side service mode differs',daemon,service)
        if authenticated_gids:
            ready=[{'global_id':gid,'service_mode':service} for gid in sorted(authenticated_gids)]
            break
        assert time.monotonic()<deadline,('no live owned mirror client session',daemon,entity)
        time.sleep(1)
        continue
    catalog=native('tell',daemon,'messenger','dump','--format','json'); catalog=catalog.get('status',catalog)
    assert catalog['messengers'],daemon
    ready=[]
    for name in catalog['messengers']:
        record=native('tell',daemon,'messenger','dump',name,'connections','anon_conns','--format','json')
        messenger=record.get('status',record)['messenger']
        for item in messenger['connections']+messenger.get('anon_conns',[]):
            connection=item.get('async_connection',item); peer=connection['peer']; status=connection['status']
            if not status['connected'] or status['loopback'] or peer['type']!='client': continue
            if peer['global_id'] not in authenticated_gids: continue
            protocol=connection['protocol']; v2=protocol.get('v2')
            if v2 is not None and v2['state']!='READY': continue
            addresses=native_addresses(peer['addr'])
            assert addresses.intersection(expected_addresses),('owned mirror peer address differs',daemon,entity,addresses,expected_addresses)
            assert peer['global_id']>0,('authenticated mirror global id absent',daemon,entity)
            encrypted=v2 is not None and v2['crypto']['rx']=='AES-128-GCM' and v2['crypto']['tx']=='AES-128-GCM'
            if mode=='secure':
                assert v2 is not None,('owned secure-side peer uses v1',daemon,entity)
                assert v2['con_mode'] in ('secure','unknown'),('owned secure-side mode differs',daemon,entity,v2)
                assert encrypted,('owned secure-side session handlers differ',daemon,entity,v2)
            elif v2 is not None:
                assert v2['con_mode'] in ('crc','secure') or (v2['con_mode']=='unknown' and encrypted),v2
            ready.append({'messenger':name,'global_id':peer['global_id'],'peer_addresses':sorted(addresses),'mode':v2['con_mode'] if v2 else 'v1',
                          'encrypted_transport':encrypted,
                          'rx':v2['crypto']['rx'] if v2 else None,'tx':v2['crypto']['tx'] if v2 else None})
    if ready: break
    assert time.monotonic()<deadline,('no live owned mirror client connection',daemon,entity,sorted(authenticated_gids),catalog['messengers'])
    time.sleep(1)
assert native('fsid','--format','json')['fsid']==expected_fsid
print(json.dumps({'fsid':expected_fsid,'policy':mode,'daemon':daemon,'client':entity,'authenticated_gids':sorted(authenticated_gids),'ready':ready}))
