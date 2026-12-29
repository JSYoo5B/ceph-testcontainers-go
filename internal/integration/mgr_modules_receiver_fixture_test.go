package integration_test

import (
	"errors"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestModuleReceiverScriptsCompile(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}
	for name, script := range map[string]string{"smtp": smtpSinkScript, "telegraf": telegrafReceiverScript} {
		if out, err := exec.Command(python, "-I", "-c", "import sys; compile(sys.argv[1], sys.argv[2], 'exec')", moduleReceiverPrelude+script, name).CombinedOutput(); err != nil {
			t.Errorf("%s receiver: %v: %s", name, err, out)
		}
	}
}

// Run the actual listeners on ephemeral ports without socket.create_server.
// A syntax check alone cannot detect calls to newer standard library helpers.
func TestModuleReceiverListeners(t *testing.T) {
	const drive = `
if hasattr(socket, 'create_server'):
    del socket.create_server
def serve_receiver():
    received = threading.Event()
    def capture(entry):
        if entry.get('data') == 'probe\n' or entry.get('lines') == ['probe']:
            received.set()
    global record
    record = capture
    open_listener()
    if 'listener' in globals():
        import smtplib
        with smtplib.SMTP('127.0.0.1', listener.getsockname()[1], local_hostname='localhost', timeout=5) as client:
            client.sendmail('sender@example.org', 'sink@example.org', 'probe')
    else:
        with socket.create_connection(('127.0.0.1', sockets['tcp'].getsockname()[1]), 5) as client:
            client.sendall(b'probe\n')
    if not received.wait(5):
        raise RuntimeError('receiver did not record the probe')
    close_listener()
`
	for name, script := range map[string]string{"smtp": smtpSinkScript, "telegraf": telegrafReceiverScript} {
		runReceiverScript(t, name, drive, script)
	}
}

// Force the Linux shutdown result even when close wins the race with recvfrom.
func TestTelegrafUDPShutdown(t *testing.T) {
	const drive = `
def serve_receiver():
    peer = ('127.0.0.1', 12345)
    packets = iter([(b'', peer), (b'probe\n', peer), (b'', None)])
    class FakeSocket:
        def recvfrom(self, size):
            return next(packets)
    global record
    entries = []
    record = entries.append
    thread = threading.Thread(target=receive_udp, args=(FakeSocket(),), daemon=True)
    thread.start()
    thread.join(5)
    if thread.is_alive():
        raise RuntimeError('UDP receiver did not stop')
    assert len(entries) == 2, entries
    assert entries[0]['size'] == 0 and entries[0]['error'] == 'unterminated line', entries
    assert entries[1]['peer'] == peer[0] and entries[1]['lines'] == ['probe'], entries
`
	runReceiverScript(t, "telegraf", drive, telegrafReceiverScript)
}

func runReceiverScript(t *testing.T, name, drive, script string) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}
	prelude := strings.Replace(moduleReceiverPrelude, moduleReceiverDir, ".", 1)
	cmd := exec.CommandContext(t.Context(), python, "-I", "-c", prelude+drive+script, "0", "0")
	cmd.Dir = t.TempDir()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("%s receiver: %v: %s", name, err, out)
	} else if len(out) != 0 {
		// Python can print a thread exception and still exit successfully.
		t.Errorf("%s receiver: unexpected output: %s", name, out)
	}
}

func TestReceiverHistoryExtendsEarlierReads(t *testing.T) {
	first, err := receiverHistory(0, []byte(`{"n":1}`+"\n"+`{"n":2}`+"\n"+`{"n":`), nil, nil)
	if err != nil || !slices.Equal(first, []string{`{"n":1}`, `{"n":2}`}) {
		t.Fatalf("first read %q, %v; want two complete records", first, err)
	}
	empty, err := receiverHistory(0, nil, nil, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty file %q, %v; want an empty history", empty, err)
	}
	grown, err := receiverHistory(0, []byte(`{"n":1}`+"\n"+`{"n":2}`+"\n"+`{"n":3}`+"\n"), nil, first)
	if err != nil || len(grown) != 3 {
		t.Fatalf("grown read %q, %v; want three records", grown, err)
	}
}

func TestReceiverHistoryRejectsFailedAndShrunkReads(t *testing.T) {
	earlier := []string{`{"n":1}`, `{"n":2}`}
	for name, tc := range map[string]struct {
		code    int
		out     string
		err     error
		earlier []string
		want    string
	}{
		"read error with no history":    {code: 1, out: "cat: /tmp/receiver/records.jsonl: Input/output error\n", want: "cat exited 1: cat: /tmp/receiver/records.jsonl: Input/output error"},
		"missing file after a history":  {code: 1, out: "cat: /tmp/receiver/records.jsonl: No such file or directory\n", earlier: earlier, want: "cat exited 1"},
		"exec failure":                  {err: errors.New("container is not running"), earlier: earlier, want: "read records: container is not running"},
		"empty read after a history":    {earlier: earlier, want: "history shrank from 2 records to 0"},
		"shorter read after a history":  {out: `{"n":1}` + "\n", earlier: earlier, want: "history shrank from 2 records to 1"},
		"rewritten record":              {out: `{"n":1}` + "\n" + `{"n":9}` + "\n", earlier: earlier, want: `record 1 changed from "{\"n\":2}" to "{\"n\":9}"`},
		"truncated record of a history": {out: `{"n":1}` + "\n" + `{"n":2`, earlier: earlier, want: "history shrank from 2 records to 1"},
	} {
		t.Run(name, func(t *testing.T) {
			lines, err := receiverHistory(tc.code, []byte(tc.out), tc.err, tc.earlier)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %q, %v; want an error containing %q", lines, err, tc.want)
			}
		})
	}
}
