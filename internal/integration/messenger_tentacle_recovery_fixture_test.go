//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestTentacleRecoveryMarkers drives the real producer with synthetic command
// outcomes. It verifies reporting and ordering without a cluster or credentials.
func TestTentacleRecoveryMarkers(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	const driver = `import json,pathlib,subprocess,sys,time,types

source=sys.argv[1].replace('/tmp/','./')
sys.argv=['probe','synthetic']
stages='initial-mon initial-mgr idle-mon before mon mgr renewed-mon renewed'.split()
pathlib.Path('resume').touch()
for failure in ['success','connect','timeout','exception','changed']:
    for position in ([0] if failure in ('success','connect') else range(1,9)):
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
        def connect():
            if failure=='connect': raise RuntimeError('private-output')
        def fresh(args,**kwargs):
            if args[-1]=='fsid': raise subprocess.TimeoutExpired('ceph',15)
            return types.SimpleNamespace(returncode=0)
        client=types.SimpleNamespace(connect=connect,shutdown=lambda:None,get_instance_id=instance,
                                     mon_command=command,mgr_command=command)
        sys.modules['rados']=types.SimpleNamespace(Rados=lambda **kw:client)
        subprocess.run=fresh
        time.sleep=lambda seconds:None
        try:
            exec(source,{})
        except SystemExit as ex:
            assert failure!='success' and ex.code==1
        else:
            assert failure=='success'
        if failure=='connect':
            result=pathlib.Path('initial-mon').read_text()
            assert result.startswith('failed connect result=exception elapsed=')
            assert 'private-output' not in result and not calls
            continue
        count=position or 8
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
`
	cmd := exec.CommandContext(t.Context(), python, "-I", "-c", driver, tentacleReconnectClient)
	cmd.Dir = t.TempDir()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("session marker regression: %v: %s", err, out)
	}
}

func TestTentacleRecoveryEvents(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(recoveryWindow)
	line := func(at time.Time, msg string) string {
		return at.Format(time.RFC3339Nano) + " " + msg + " private-output\n"
	}
	input := line(start.Add(-1), "permission denied") + line(start, "permission denied") + line(start, "unrelated") +
		line(start.Add(time.Second), "rotating keys expired way too early") +
		line(start.Add(2*time.Second), "ceph_decode_ticket could not get service secret") +
		line(end.Add(-time.Microsecond), "could not verify old ticket") + line(end, "EACCES")
	want := []string{"00:00:00.000000 refusal", "00:00:01.000000 rotation-expired", "00:00:02.000000 generation-unavailable", "00:00:39.999999 reclaim-rejected"}
	if got := recoveryEvents([]byte(input), start, end); !slices.Equal(got, want) {
		t.Fatal("unexpected event selection")
	}
	if len(recoveryEvents([]byte(strings.Repeat(input, 100)), start, end)) != 64 {
		t.Fatal("event cap")
	}
}

func TestTentacleClientFilter(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/restarting", nil, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), python, "-I", "-c", strings.ReplaceAll(tentacleFilter, "/tmp/", "./"))
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader("irrelevant private-output\n" + strings.Repeat("monclient(hunting): permission denied private-output\n", 70))
	out, err := cmd.Output()
	if err != nil || strings.Contains(string(out), "private-output") || len(strings.Fields(string(out))) != 128 {
		t.Fatal("expected only 64 sanitized client events")
	}
	if len(recoveryEvents(out, time.Now().Add(-time.Minute), time.Now().Add(time.Second))) != 64 {
		t.Fatal("invalid client events")
	}
}
