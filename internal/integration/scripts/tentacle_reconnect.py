import json,os,rados,subprocess,sys,time
def publish(stage,value):
    with open('/tmp/instance.new','w') as f:
        f.write(str(value))
    os.replace('/tmp/instance.new','/tmp/'+stage)

def fresh(prefix):
    args=['ceph','--id',sys.argv[1],'--connect-timeout','10']+prefix.split()
    try:
        return subprocess.run(args,timeout=15,stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL).returncode
    except subprocess.TimeoutExpired:
        return 'timeout'
    except OSError:
        return 'unavailable'

def check(stage,phase,fn,prefix):
    started=time.monotonic()
    try:
        rc,_,_=fn(json.dumps({'prefix':prefix,'format':'json'}),b'')
        if c.get_instance_id()!=instance:
            rc='instance-changed'
    except Exception:
        rc='exception'
    if rc==0:
        publish(stage,instance)
        return
    detail='failed %s %s result=%s elapsed=%.3fs' % (
        phase,prefix,rc,time.monotonic()-started)
    # Keep the original failure even if either independent control fails.
    if phase in ('recovered','recovered-idle'):
        detail+=' fresh-fsid=%s fresh-pg-stat=%s' % (fresh('fsid'),fresh('pg stat'))
    publish(stage,detail)
    raise SystemExit(1)

started=time.monotonic()
try:
    conf={'rados_mon_op_timeout':'60','rados_osd_op_timeout':'60'}
    if hunt_max:
        conf['mon_client_hunt_interval_max_multiple']=hunt_max
    c=rados.Rados(rados_id=sys.argv[1],conffile='/etc/ceph/ceph.conf',conf=conf)
    c.connect()
    instance=c.get_instance_id()
except Exception:
    publish('initial-mon','failed connect result=exception elapsed=%.3fs' % (time.monotonic()-started))
    raise SystemExit(1) from None
try:
    if hunt_max:
        try:
            maximum=float(c.conf_get('mon_client_hunt_interval_max_multiple'))
        except Exception:
            maximum=None
        if maximum!=float(hunt_max):
            publish('initial-mon','failed connect result=hunt-limit-mismatch')
            raise SystemExit(1)
    check('initial-mon','initial',c.mon_command,'fsid')
    check('initial-mgr','initial',c.mgr_command,'pg stat')
    time.sleep(idle)
    publish('idle-done',instance)
    check('idle-mon','uninterrupted-idle',c.mon_command,'fsid')
    check('before','uninterrupted-idle',c.mgr_command,'pg stat')
    while not os.path.exists('/tmp/resume'):
        time.sleep(0.2)
    check('mon','recovered',c.mon_command,'fsid')
    check('mgr','recovered',c.mgr_command,'pg stat')
    time.sleep(idle)
    publish('recovered-idle-done',instance)
    check('renewed-mon','recovered-idle',c.mon_command,'fsid')
    check('renewed','recovered-idle',c.mgr_command,'pg stat')
finally:
    c.shutdown()
