//go:build all && native_regression && !ci

package integration_test

import (
	"os/exec"
	"testing"
)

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

// TestTentacleRecoveryMarkers drives the real producer with synthetic command
// outcomes. It verifies reporting and ordering without a cluster or credentials.
func TestTentacleRecoveryMarkers(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	const driver = `import json,pathlib,subprocess,sys,time,types
from unittest.mock import Mock,patch
source=sys.argv[1].replace('/tmp/','./')
sys.argv=['probe','synthetic']
stages='initial-mon initial-mgr idle-mon before mon mgr renewed-mon renewed'.split()
pathlib.Path('resume').touch()
for failure in ['success','timeout','exception','changed']:
    for position in ([0] if failure=='success' else range(1,9)):
        for stage in stages:
            pathlib.Path(stage).unlink(missing_ok=True)
        calls=[]
        def command(payload,data):
            calls.append(json.loads(payload)['prefix'])
            if len(calls)==position and failure=='exception':
                raise RuntimeError('private-output')
            rc=-110 if len(calls)==position and failure=='timeout' else 0
            return rc,b'private-output','private-output'
        def instance():
            return 8 if failure=='changed' and len(calls)==position else 7
        client=types.SimpleNamespace(connect=Mock(),shutdown=Mock(),get_instance_id=instance,
                                     mon_command=command,mgr_command=command)
        factory=Mock(return_value=client)
        sys.modules['rados']=types.SimpleNamespace(Rados=factory)
        controls=[subprocess.TimeoutExpired('ceph',15),types.SimpleNamespace(returncode=0)]
        with patch.object(time,'sleep') as sleep, patch.object(subprocess,'run',side_effect=controls) as cli:
            try:
                exec(source,{})
            except SystemExit as ex:
                assert position and ex.code==1
            else:
                assert not position
        factory.assert_called_once()
        client.shutdown.assert_called_once()
        count=position or 8
        assert calls==(['fsid','pg stat']*4)[:count]
        assert [c.args for c in sleep.call_args_list]==[(26,)]*((count>2)+(count>6))
        assert cli.call_count==(2 if position>4 else 0)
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
`
	cmd := exec.CommandContext(t.Context(), python, "-I", "-c", driver, tentacleReconnectClient)
	cmd.Dir = t.TempDir()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("session marker regression: %v: %s", err, out)
	}
}
