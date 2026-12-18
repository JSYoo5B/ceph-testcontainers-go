//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package cephfs_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

type terminalPublicationContainer struct {
	testcontainers.Container
	run   *cephFSActorRun
	body  string
	reads int
}

// publicationFrame returns body as one frame of a multiplexed Docker exec
// stream: the 8-byte stdcopy header for stream, then body. SessionExec
// demultiplexes that raw stream before the publication is decoded.
func publicationFrame(stream stdcopy.StdType, body string) io.Reader {
	header := [8]byte{byte(stream)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(body)))
	return io.MultiReader(bytes.NewReader(header[:]), strings.NewReader(body))
}

func (c *terminalPublicationContainer) Exec(_ context.Context, _ []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	c.reads++
	if c.reads == 1 {
		// cat has observed ENOENT; the producer publishes atomically and exits
		// before the observer can inspect Done.
		close(c.run.Done)
		return 1, publicationFrame(stdcopy.Stderr, "missing"), nil
	}
	return 0, publicationFrame(stdcopy.Stdout, c.body), nil
}

func TestCephFSTerminalPublicationRace(t *testing.T) {
	for _, consumer := range []string{"receipt", "progress", "reclaim"} {
		t.Run(consumer, func(t *testing.T) {
			run := &cephFSActorRun{Done: make(chan struct{}), Token: "owned"}
			ctr := &terminalPublicationContainer{run: run, body: `{"token":"owned","phase":3,"pid":42}`}
			run.client = ctr
			switch consumer {
			case "receipt":
				run.Receipt(t, context.Background(), 3)
			case "reclaim":
				reclaimRegisteredReceipt(t, context.Background(), run, 3)
			case "progress":
				ctr.body = `{"token":"owned","pid":42,"client":1,"inode":2,"count":3}`
				var last cephFSStreamProgress
				run.progress(t, context.Background(), cephFSActorReceipt{PID: 42, Client: 1, Inode: 2}, &last, 3)
			}
			if ctr.reads != 2 {
				t.Fatalf("terminal read count=%d, want 2", ctr.reads)
			}
		})
	}
}

func TestCephFSRequestIdentityRequired(t *testing.T) {
	for _, body := range []string{`{"requests":null}`, `{"request":{}}`, `{"request":null}`, `{"requests":[{"tid":0}]}`, `{"requests":[{"op":"rename"}]}`} {
		if requests, err := parseClientMDSRequests([]byte(body)); err == nil {
			t.Errorf("unattributable requests could authorize absence: %s: %+v", body, requests)
		}
	}
}

func TestCephFSTerminalPublicationRejectsInvalid(t *testing.T) {
	if mode := os.Getenv("CTG_TERMINAL_PUBLICATION_CASE"); mode != "" {
		consumer, fault, _ := strings.Cut(mode, "/")
		run := &cephFSActorRun{Done: make(chan struct{}), Token: "owned"}
		ctr := &terminalPublicationContainer{run: run, body: `{"token":"owned","phase":3,"pid":42}`}
		run.client = ctr
		switch fault {
		case "malformed":
			ctr.body = `{`
		case "foreign":
			ctr.body = `{"token":"foreign","phase":3,"pid":42}`
		case "failed":
			run.Result.ExitCode = 1
		}
		switch consumer {
		case "receipt":
			run.Receipt(t, context.Background(), 3)
		case "reclaim":
			reclaimRegisteredReceipt(t, context.Background(), run, 3)
		case "progress":
			if fault == "foreign" {
				ctr.body = `{"token":"foreign","pid":42,"client":0,"inode":0,"count":3}`
			}
			var last cephFSStreamProgress
			run.progress(t, context.Background(), cephFSActorReceipt{PID: 42}, &last, 3)
		}
		return
	}
	for _, consumer := range []string{"receipt", "progress", "reclaim"} {
		foreign := "belongs to another run or phase"
		if consumer == "progress" {
			foreign = "does not belong to the actor"
		}
		for _, tc := range []struct{ fault, want string }{
			{"malformed", "unexpected EOF"},
			{"foreign", foreign},
			{"failed", "actor failed:"},
		} {
			t.Run(consumer+"/"+tc.fault, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCephFSTerminalPublicationRejectsInvalid$")
				cmd.Env = append(os.Environ(), "CTG_TERMINAL_PUBLICATION_CASE="+consumer+"/"+tc.fault)
				output, err := cmd.CombinedOutput()
				if err == nil || !bytes.Contains(output, []byte("--- FAIL: TestCephFSTerminalPublicationRejectsInvalid")) ||
					!bytes.Contains(output, []byte(tc.want)) {
					t.Fatalf("expected consumer failure containing %q, got %v: %s", tc.want, err, output)
				}
			})
		}
	}
}

func TestCephFSTerminalPublicationMissing(t *testing.T) {
	ctr := &cephFSCommandRecorder{code: 1, reader: publicationFrame(stdcopy.Stderr, "missing")}
	run := &cephFSActorRun{client: ctr, Done: make(chan struct{})}
	close(run.Done)
	out, present, terminal, err := run.readPublished(context.Background(), "/owned/receipt-3")
	if err == nil || !strings.Contains(err.Error(), "actor ended without") || out != "missing" || present || !terminal || len(ctr.received) != 1 {
		t.Fatalf("terminal absence was not established by a final read: out=%q present=%t terminal=%t err=%v reads=%d", out, present, terminal, err, len(ctr.received))
	}
}
