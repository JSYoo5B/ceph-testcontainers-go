//go:build all || integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/moby/moby/api/pkg/stdcopy"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// The short-ticket diagnostic keeps the original client defaults. The
// regression gives the first reconnect time to finish and limits how long
// a pending MON hunt timer can postpone the next refresh (issue #1679).
func tentacleRecoveryProfile(mode string) (time.Duration, string, error) {
	ttl, maximum := 48*time.Second, "3.375"
	switch mode {
	case "":
	case "short-tickets":
		ttl, maximum = 12*time.Second, ""
	default:
		return 0, "", errors.New("CEPH_TEST_TENTACLE_RECOVERY must be empty or short-tickets")
	}
	idle := 2*int(ttl/time.Second) + 2
	return ttl, fmt.Sprintf("idle=%d\nhunt_max=%q\n", idle, maximum) + tentacleReconnectClient, nil
}

const tentacleReconnectClient = `import json,os,rados,subprocess,sys,time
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
`

// Keep native stderr in a pipe. Only the filter writes to the diagnostic file.
// A process that exits before publishing its first result must wake the waiter.
const tentacleLaunch = `(
    timeout 480 python3 -u -c "$1" "$2" 2>&1 | python3 -u -c "$4" >"$3" 2>/dev/null
    if [ ! -f /tmp/initial-mon ]; then
        printf 'failed startup result=early-exit' >/tmp/startup.failed
        mv /tmp/startup.failed /tmp/initial-mon
    fi
) </dev/null >/dev/null 2>&1 &`

const tentacleFilter = `import datetime,os,sys,time
count=0
for line in iter(lambda:sys.stdin.buffer.readline(8192),b''):
    if count>=64 or (b'monclient' not in line.lower() and b'handle_auth_bad_method' not in line):
        continue
    if b'permission denied' not in line.lower() and b'EACCES' not in line:
        continue
    try:
        start=os.stat('/tmp/restarting').st_mtime
    except FileNotFoundError:
        continue
    now=time.time()
    if 0<=now-start<40:
        print(datetime.datetime.fromtimestamp(now,datetime.timezone.utc).isoformat(),'refusal')
        count+=1
`

const recoveryWindow = 40 * time.Second

// reportRecoveryEvents runs before teardown. Read the restart window directly
// from the engine because the failure dump's tail may already have advanced.
func reportRecoveryEvents(t *testing.T, cluster *ceph.Container, client testcontainers.Container) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	observer := harness.ObserveCluster(cluster)
	check, stop := context.WithTimeout(ctx, 5*time.Second)
	quorum, qerr := observer.QuorumStatus(check)
	stop()
	check, stop = context.WithTimeout(ctx, 5*time.Second)
	managers, merr := observer.ManagerStatus(check)
	stop()
	t.Logf("after failure: quorum observed=%t members=%d manager observed=%t active=%t standbys=%d", qerr == nil, len(quorum.QuorumNames), merr == nil, managers.Available, len(managers.Standbys))
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Log("recovery events: engine unavailable")
		return
	}
	defer func() { _ = docker.Close() }()
	starts := map[string]time.Time{}
	var first, last time.Time
	monitors := clusteraccess.Monitors(t, cluster)
	for _, mon := range monitors {
		state, err := mon.State(ctx)
		if err != nil || state == nil {
			continue
		}
		start, err := time.Parse(time.RFC3339Nano, state.StartedAt)
		if err != nil {
			continue
		}
		starts[mon.DaemonName] = start
		if first.IsZero() || start.Before(first) {
			first = start
		}
		if start.After(last) {
			last = start
		}
	}
	if first.IsZero() {
		t.Log("recovery events: no restart timestamps")
		return
	}
	end := last.Add(recoveryWindow)
	select {
	case <-ctx.Done():
		t.Log("recovery events: deadline")
		return
	case <-time.After(time.Until(end)):
	}
	if code, out, err := harness.SessionExec(ctx, client, "cat", "/tmp/recovery.events"); err == nil && code == 0 {
		logRecoveryEvents(t, "client", []byte(out), first, end)
	} else {
		t.Log("client recovery events unavailable")
	}
	read := func(name, id string, from, to time.Time) {
		if from.IsZero() {
			t.Logf("%s restart time unavailable", name)
			return
		}
		stream, err := docker.ContainerLogs(ctx, id, mobycl.ContainerLogsOptions{
			ShowStdout: true, ShowStderr: true, Timestamps: true, Since: from.Format(time.RFC3339Nano), Until: to.Format(time.RFC3339Nano),
		})
		if err != nil {
			t.Logf("%s recovery events unavailable", name)
			return
		}
		defer func() { _ = stream.Close() }()
		var buf bytes.Buffer
		limited := &io.LimitedReader{R: stream, N: 2 << 20}
		_, err = stdcopy.StdCopy(&buf, &buf, limited)
		if err != nil || limited.N == 0 {
			t.Logf("%s recovery events incomplete", name)
		}
		logRecoveryEvents(t, name, buf.Bytes(), from, to)
	}
	for _, mon := range monitors {
		start := starts[mon.DaemonName]
		read("mon."+mon.DaemonName, mon.GetContainerID(), start, start.Add(recoveryWindow))
	}
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		read("mgr."+mgr.DaemonName, mgr.GetContainerID(), first, end)
	}
}

func logRecoveryEvents(t *testing.T, name string, data []byte, from, to time.Time) {
	t.Helper()
	events := recoveryEvents(data, from, to)
	t.Logf("%s recovery events (UTC, first 64): %v", name, events)
}

// Only parsed times and fixed categories may leave this function.
func recoveryEvents(data []byte, from, to time.Time) []string {
	var events []string
	for line := range strings.Lines(string(data)) {
		stamp, msg, ok := strings.Cut(line, " ")
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if !ok || err != nil || at.Before(from) || !at.Before(to) {
			continue
		}
		msg = strings.ToLower(strings.TrimSpace(msg))
		var kind string
		switch {
		case msg == "refusal", strings.Contains(msg, "permission denied"), strings.Contains(msg, "eacces"):
			kind = "refusal"
		case strings.Contains(msg, "rotating keys expired way too early"):
			kind = "rotation-expired"
		case strings.Contains(msg, "could not verify old ticket"):
			kind = "reclaim-rejected"
		case strings.Contains(msg, "ceph_decode_ticket could not get service secret"), strings.Contains(msg, "ceph_decode_ticket could not get general service secret"), strings.Contains(msg, "get_service_secret") && strings.Contains(msg, "not found"):
			kind = "generation-unavailable"
		case strings.Contains(msg, "allowing reclaim"):
			kind = "reclaim-accepted"
		case strings.Contains(msg, "updating rotating"):
			kind = "rotation"
		default:
			continue
		}
		events = append(events, at.UTC().Format("15:04:05.000000")+" "+kind)
		if len(events) == 64 {
			break
		}
	}
	return events
}
