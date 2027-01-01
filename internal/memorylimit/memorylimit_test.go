package memorylimit

import (
	"encoding/json"
	"errors"
	"os/exec"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
)

func TestMemoryControllerAvoidsStrIsASCII(t *testing.T) {
	// Host Python can accept calls that the Reef 18.2.2 image cannot run.
	if strings.Contains(controlScript, ".isascii(") {
		t.Fatal("the memory helper requires str.isascii, unavailable on Python 3.6")
	}
}

func TestMemoryCompareAndValueRejections(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	code := controlScript + `
baseline={"memory.high":"max","memory.max":"134217728"}
applied={"memory.high":"16777216","memory.max":"33554432"}
for current in (baseline,dict(baseline,**applied),dict(baseline,**{"memory.high":"16777216"})):
 assert restore_allowed(current,baseline,applied)
assert not restore_allowed(dict(baseline,**{"memory.max":"67108864"}),baseline,applied)
for raw in ('-1','1.0','1e6','01','','nan','１２','1٢','+1','1_0'):
 try: value(raw)
 except ValueError: pass
 else: raise AssertionError('accepted '+raw)
assert value('max\n')=='max'
assert value('0')=='0'
assert value(' 4096\n')=='4096'
events = 'high 0\nmax 1\noom 0\noom_kill 0\n'
assert parse_events(events + 'low 002\n') == dict(high=0, max=1, oom=0, oom_kill=0, low=2)
invalid = [events + 'low ' + count + '\n' for count in ('', '１２', '1٢', '+1', '-1', '1_0', 'max', '1.0')]
for raw in invalid + [events + 'high 1\n', 'high 0\nmax 1\noom 0\n']:
    try: parse_events(raw)
    except ValueError: pass
    else: raise AssertionError('accepted invalid events ' + repr(raw))
import tempfile
@contextlib.contextmanager
def guarded(request):
    with tempfile.TemporaryDirectory() as directory:
        for name, raw in {'memory.high':'max','memory.max':'max','memory.swap.max':'0','memory.current':'1','memory.events.local':events,'memory.pressure':''}.items():
            pathlib.Path(directory, name).write_text(raw)
        fd = os.open(directory, os.O_RDONLY)
        try: yield dict(pid=1, start='1', path='/', inode=os.stat(directory).st_ino), directory, fd
        finally: os.close(fd)
def identity(pid, container): return dict(pid=1, start='1', path='/')
assert operate(dict(pid=1, container='target'))['page_size'] == os.sysconf('SC_PAGE_SIZE')
`
	data, _ := json.Marshal(code)
	out, err := exec.CommandContext(t.Context(), python, "-I", "-c", "exec(compile("+string(data)+",'<control>','exec'),{'__name__':'test'})").CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v", out, err)
	}
}

func TestMemoryParseSeparatesRefusalFromUnknown(t *testing.T) {
	if _, err := Parse([]byte(`{"refused":"changed outside the lease"}`)); !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrEnvironmentUnavailable) {
		t.Fatalf("outside edit: %v", err)
	}
	for _, tc := range []struct {
		raw         string
		unavailable bool
	}{
		{`{"unavailable":"the target has no memory.high/max controller"}`, true},
		{`{"error":"the target process generation changed"}`, false},
		{`{"error":"read failed","errno":5}`, false},
		{`{}`, false},
		{`not json`, false},
	} {
		_, err := Parse([]byte(tc.raw))
		if err == nil || errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrEnvironmentUnavailable) != tc.unavailable {
			t.Fatalf("%s: %v", tc.raw, err)
		}
	}
}

func TestMemoryParseRejectsIncompleteNativeEvidence(t *testing.T) {
	good := Snapshot{PageSize: 4096, Identity: cgrouplimit.Identity{PID: 1, Start: "1", Path: "/docker/target", Inode: 2}, Limits: map[string]string{"memory.high": "max", "memory.max": "1024"}, Swap: "0", Events: map[string]uint64{"high": 0, "max": 0, "oom": 0, "oom_kill": 0}}
	data, _ := json.Marshal(good)
	if _, err := Parse(data); err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	for _, name := range []string{"identity", "limits", "swap", "current", "events", "pressure", "page_size"} {
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		delete(fields, name)
		broken, _ := json.Marshal(fields)
		if _, err := Parse(broken); err == nil {
			t.Fatalf("accepted missing %s", name)
		}
	}
	good.Events = map[string]uint64{"one": 0, "two": 0, "three": 0, "four": 0}
	bad, _ := json.Marshal(good)
	if _, err := Parse(bad); err == nil {
		t.Fatal("accepted unrelated event keys")
	}
}
