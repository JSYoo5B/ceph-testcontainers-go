import time
def mgr_addrs(mgrmap): return ['%s:%s/%d'%(a['type'],a['addr'],a['nonce']) for a in mgrmap['active_addrs']['addrvec']]
def mgr_registration(mgrmap):
    return {'epoch':mgrmap['epoch'],'name':mgrmap['active_name'],'gid':mgrmap['active_gid'],
            'available':mgrmap['available'],'addrs':mgr_addrs(mgrmap)}
def mgr_replacement_gap(failed,seen,client):
    # An advanced epoch proves no replacement: before Quincy 17.2.7 a beacon
    # that reaches the MON ahead of the commit of mgr fail registers the
    # running process again, under the GID that was failed.
    if seen['epoch']<=failed['epoch']: return 'the MgrMap did not advance'
    if seen['gid']==failed['gid']: return 'the failed GID is active'
    if seen['gid']==0: return 'no MGR is active'
    if not seen['available'] or not seen['addrs']: return 'the replacement MGR is not available'
    if not client['mgr_versions'] or client['mgr_versions'][-1][0]!=seen['epoch']: return 'the client did not take the MgrMap of the replacement'
    if not any(all(a in s for a in seen['addrs']) for s in client['mgr_sessions']): return 'the client opened no session with the replacement'
    return None
def await_mgr_replacement(failed,observe,timeout,clock=time.monotonic,sleep=time.sleep):
    # observe returns the MgrMap that the MONs hold and what the client logged
    # of its maps and MGR sessions. The result is every distinct registration
    # in order, from the first one read after mgr fail to the replacement.
    deadline=clock()+timeout; history=[]
    while True:
        mgrmap,client=observe()
        seen=mgr_registration(mgrmap)
        if not history or history[-1]!=seen: history.append(seen)
        gap=mgr_replacement_gap(failed,seen,client)
        if gap is None: return history,client
        assert clock()<deadline,('mgr fail led to no observed replacement: '+gap,
            {'failed':failed,'observed':history[:1]+history[1:][-20:],
             'client':{k:client[k][-20:] for k in ('mgrmap','mgr_versions','mgr_sessions')}})
        sleep(0.5)
