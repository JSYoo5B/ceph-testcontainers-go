//go:build all && native_regression && !ci

package integration_test

import "testing"

// TestTentacleHeldSessionRecovery compares the same client before and after
// the outage. The uninterrupted idle interval can change the ticket phase
// at shutdown. This is a comparison with the original held-session probe.
// Run on 20.2.5 with the secure profile's role images:
//
//	go test -tags=all,native_regression -count=1 -timeout=14m -run '^TestTentacleHeldSessionRecovery$' ./internal/integration
func TestTentacleHeldSessionRecovery(t *testing.T) {
	runMessengerClientSecureProfile(t, tentacleReconnectClient)
}

const tentacleReconnectClient = `import json,os,rados,subprocess,sys,time
c=rados.Rados(rados_id=sys.argv[1],conffile='/etc/ceph/ceph.conf',
              conf={'rados_mon_op_timeout':'60','rados_osd_op_timeout':'60'})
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

c.connect()
try:
    instance=c.get_instance_id()
    check('initial-mon','initial',c.mon_command,'fsid')
    check('initial-mgr','initial',c.mgr_command,'pg stat')
    time.sleep(26)
    check('idle-mon','uninterrupted-idle',c.mon_command,'fsid')
    check('before','uninterrupted-idle',c.mgr_command,'pg stat')
    while not os.path.exists('/tmp/resume'):
        time.sleep(0.2)
    check('mon','recovered',c.mon_command,'fsid')
    check('mgr','recovered',c.mgr_command,'pg stat')
    time.sleep(26)
    check('renewed-mon','recovered-idle',c.mon_command,'fsid')
    check('renewed','recovered-idle',c.mgr_command,'pg stat')
finally:
    c.shutdown()
`
