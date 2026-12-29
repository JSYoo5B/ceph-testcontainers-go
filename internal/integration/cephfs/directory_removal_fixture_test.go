package cephfs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os/exec"
	"testing"
	"time"
)

func TestCephFSDirectoryRemovalSnapshotReads(t *testing.T) {
	// Use real files and positional reads. Limit individual reads, including
	// one that stops exactly before an unexpected trailing byte.
	const control = `
import json
import tempfile

class Reader:
    def __init__(self, limit):
        self.limit = limit
    def snap_info(self, path):
        return {'id': 7}
    open = staticmethod(os.open)
    close = staticmethod(os.close)
    fstat = staticmethod(os.fstat)
    def read(self, fd, offset, count):
        return os.pread(fd, min(count, self.limit), offset)

def payload(name):
    return (name + ':/daemon-b:').encode() * 1024 + bytes(range(256))

expected = payload('while-directory-removed')
results = {}
with tempfile.TemporaryDirectory() as root:
    for name, data, limit in [
        ('exact', expected, len(expected)+1),
        ('short', expected, 4096),
        ('empty', b'', 4096),
        ('truncated', expected[:-1], 4096),
        ('extra', expected + b'!', len(expected)),
        ('changed', b'!' + expected[1:], 4096),
        ('previous', payload('before-directory-removal'), len(expected)+1),
    ]:
        with open(root + '/payload', 'wb') as f:
            f.write(data)
        results[name] = read_snapshot(Reader(limit), root.encode(), expected)
print(json.dumps(results))
`
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(ctx, "python3", "-c", cephFSRemovalReadScript+control).Output()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(":/daemon-b:")) {
		t.Fatal("raw payload in snapshot diagnostics")
	}
	var reads map[string]cephFSRemovalRead
	if err := json.Unmarshal(raw, &reads); err != nil {
		t.Fatal(err)
	}
	want := cephFSRemovalExpected("while-directory-removed", "/daemon-b")
	exact, short := reads["exact"], reads["short"]
	if want.Bytes != 35072 || exact.First != want || short.First.Bytes != 4096 || len(short.First.SHA256) != 64 ||
		!short.matches(exact, 7, want) {
		t.Fatal("a partial first read must retain its own digest and complete at the next offset", short, exact)
	}
	if reads["previous"].Full != cephFSRemovalExpected("before-directory-removal", "/daemon-b") ||
		reads["extra"].First != want || reads["extra"].Full.Bytes != want.Bytes+1 {
		t.Fatal("missing evidence beyond the expected payload")
	}
	if exact.matches(exact, 8, want) {
		t.Fatal("accepted a different source snapshot with identical bytes")
	}
	replaced := exact
	replaced.ID, replaced.EndID = 8, 8
	reads["replaced"] = replaced
	changed := exact
	changed.EndID = 8
	reads["changed during read"] = changed
	for _, name := range []string{"empty", "truncated", "extra", "changed", "previous", "replaced", "changed during read"} {
		bad, ok := reads[name]
		if !ok || bad.matches(exact, 7, want) || exact.matches(bad, 7, want) || bad.matches(bad, 7, want) {
			t.Errorf("%s: missing or accepted mismatch: %+v", name, bad)
		}
	}
}
