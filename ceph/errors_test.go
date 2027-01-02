package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestOperationErrorNamesItsDetails(t *testing.T) {
	cause := errors.New("cephx key type aes256k needs ceph-authtool --key-type")
	err := &OperationError{Kind: ErrUnsupported, Op: "create client", Target: "control", Version: "20.2.3", Image: "sha256:abc",
		Capability: "ceph-authtool --key-type", Err: cause}
	if got, want := err.Error(), "create client: "+cause.Error()+" (control, Ceph 20.2.3, image sha256:abc)"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrInvalidRequest) || !errors.Is(err, cause) || errors.Unwrap(err) != cause {
		t.Fatalf("%v does not keep its category and cause", err)
	}
	if text := (&OperationError{Kind: ErrInvalidRequest}).Error(); text != ErrInvalidRequest.Error() {
		t.Fatalf("an operation error without a cause reads %q", text)
	}
	if errors.Is(&OperationError{Err: cause}, ErrInvalidRequest) {
		t.Fatal("an operation error without a kind matched a category")
	}
}

func TestErrorSentinelsBelongToTheirCategories(t *testing.T) {
	for _, tc := range []struct {
		err  error
		kind error
	}{
		{ErrHostNetworkUnavailable, ErrEnvironmentUnavailable},
		{errClusterTerminated, ErrInvalidRequest},
	} {
		wrapped := fmt.Errorf("operation: %w: detail", tc.err)
		if !errors.Is(wrapped, tc.err) || !errors.Is(wrapped, tc.kind) {
			t.Fatalf("%v does not match %v and %v", wrapped, tc.err, tc.kind)
		}
		for _, other := range categories {
			if other != tc.kind && errors.Is(wrapped, other) {
				t.Fatalf("%v also matches %v", wrapped, other)
			}
		}
	}
	for _, err := range []error{ErrNativeCommandIncomplete, errNativeTerminated, context.Canceled, context.DeadlineExceeded,
		&NativeCommandUnstoppedError{err: context.Canceled}} {
		if classified(fmt.Errorf("operation: %w", err)) {
			t.Fatalf("%v belongs to a category", err)
		}
	}
}

// commandTarget answers one exec as Docker does: an error, or an exit code
// with multiplexed output.
type commandTarget struct {
	testcontainers.Container
	err            error
	code           int
	stdout, stderr string
	cancel         context.CancelFunc
}

func (f *commandTarget) Exec(_ context.Context, _ []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if f.cancel != nil {
		f.cancel()
	}
	if f.err != nil {
		return 0, nil, f.err
	}
	var stream bytes.Buffer
	for _, frame := range []struct {
		kind stdcopy.StdType
		data string
	}{{stdcopy.Stdout, f.stdout}, {stdcopy.Stderr, f.stderr}} {
		if frame.data == "" {
			continue
		}
		header := make([]byte, 8)
		header[0] = byte(frame.kind)
		binary.BigEndian.PutUint32(header[4:], uint32(len(frame.data)))
		stream.Write(header)
		stream.WriteString(frame.data)
	}
	process := &tcexec.ProcessOptions{Reader: &stream}
	for _, opt := range opts {
		opt.Apply(process)
	}
	return f.code, process.Reader, nil
}

func TestCommandClassifiesHowItFailed(t *testing.T) {
	for name, tc := range map[string]struct {
		target   *commandTarget
		canceled bool
		kind     error
		// unknown is an outcome that no category describes: the command
		// may have run.
		unknown bool
	}{
		"missing program": {target: &commandTarget{code: 127,
			stdout: `OCI runtime exec failed: exec failed: unable to start container process: exec: "pgrep": executable file not found in $PATH: unknown`},
			kind: ErrImageCapability},
		"program not executable": {target: &commandTarget{code: 126,
			stdout: `OCI runtime exec failed: exec failed: unable to start container process: exec: "pgrep": permission denied: unknown`},
			kind: ErrImageCapability},
		"shell without the program": {target: &commandTarget{code: 127, stderr: "sh: 1: pgrep: not found\n"}, kind: ErrNativeFailure},
		"Ceph refusal":              {target: &commandTarget{code: 2, stderr: "Error ENOENT: unrecognized pool 'x'\n"}, kind: ErrNativeFailure},
		"removed container":         {target: &commandTarget{err: errdefs.ErrNotFound.WithMessage("No such container: c")}, unknown: true},
		"stopped container":         {target: &commandTarget{err: errdefs.ErrConflict.WithMessage("container c is not running")}, unknown: true},
		"engine failure":            {target: &commandTarget{err: errors.New("Cannot connect to the Docker daemon")}, kind: ErrEnvironmentUnavailable},
		"canceled call":             {target: &commandTarget{err: errors.New("use of closed network connection")}, canceled: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				tc.target.cancel = cancel
			}
			_, err := command(ctx, tc.target, "pgrep", "-x", "ceph-osd")
			switch {
			case err == nil:
				t.Fatal("a failed command returned no error")
			case tc.unknown && (classified(err) || !errors.Is(err, tc.target.err)):
				t.Fatalf("an unknown outcome returned %v", err)
			case tc.kind == nil && !tc.unknown && (classified(err) || !errors.Is(err, context.Canceled)):
				t.Fatalf("a canceled call returned %v", err)
			case tc.kind != nil && !errors.Is(err, tc.kind):
				t.Fatalf("%v is not %v", err, tc.kind)
			}
			for _, other := range categories {
				if other != tc.kind && errors.Is(err, other) {
					t.Fatalf("%v also matches %v", err, other)
				}
			}
			var operation *OperationError
			if tc.kind == ErrImageCapability && (!errors.As(err, &operation) || operation.Capability != "pgrep") {
				t.Fatalf("%v does not name the missing program", err)
			}
		})
	}
	if _, err := command(t.Context(), nil, "ceph"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("a missing control container returned %v", err)
	}
	if out, err := command(t.Context(), &commandTarget{stdout: "ok"}, "true"); err != nil || string(out) != "ok" {
		t.Fatalf("a successful command returned %q, %v", out, err)
	}
}

// receiptLossTarget models a Docker exec that runs its command, which
// changes the target's state, and then loses its final inspection.
type receiptLossTarget struct {
	testcontainers.Container
	applied int
	err     error
}

func (f *receiptLossTarget) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	f.applied++
	return 0, nil, fmt.Errorf("inspect exec: %w", f.err)
}

// A command whose exec lost its reply after it ran may have changed the
// target: it is no request refused before any change.
func TestCommandLeavesAnExecWithALostReplyUnclassified(t *testing.T) {
	for name, cause := range map[string]error{
		"removed": errdefs.ErrNotFound.WithMessage("No such exec instance"),
		"stopped": errdefs.ErrConflict.WithMessage("container c is not running"),
	} {
		t.Run(name, func(t *testing.T) {
			target := &receiptLossTarget{err: cause}
			_, err := command(t.Context(), target, "ceph", "config", "set", "mon.a", "debug_mon", "3/6")
			if target.applied != 1 || err == nil || errors.Is(err, ErrInvalidRequest) || classified(err) || !errors.Is(err, cause) {
				t.Fatalf("a mutation that ran returned %v after %d changes", err, target.applied)
			}
		})
	}
}

// The state model refuses what Ceph refuses, with Ceph's errno.
func TestCephReportsTheErrnoOfAStateRefusal(t *testing.T) {
	f := newCephStateFake()
	f.AddFixturePool("data", false)
	cluster := poolFixtureCluster(f, 3)
	_, err := cluster.Ceph(t.Context(), "fs", "fail", "missing")
	var failure *NativeFailure
	if !errors.Is(err, fs.ErrNotExist) || !errors.As(err, &failure) || failure.Errno != "ENOENT" || failure.ExitCode != 2 {
		t.Fatalf("failing an absent filesystem returned %v", err)
	}
	disabled := "false"
	f.AllowDelete = &disabled
	_, err = cluster.Ceph(t.Context(), "osd", "pool", "rm", "data", "data", "--yes-i-really-really-mean-it")
	if !errors.Is(err, fs.ErrPermission) || !strings.Contains(err.Error(), "mon_allow_pool_delete") || !f.HasPool("data") {
		t.Fatalf("removing a pool without permission returned %v: %s", err, f)
	}
	f.Filesystems = []FakeFilesystem{{Name: "fs", Metadata: "data"}}
	enabled := "true"
	f.AllowDelete = &enabled
	if _, err = cluster.Ceph(t.Context(), "osd", "pool", "rm", "data", "data", "--yes-i-really-really-mean-it"); !errors.As(err, &failure) || failure.Errno != "EBUSY" ||
		errors.Is(err, fs.ErrPermission) || !f.HasPool("data") {
		t.Fatalf("removing a pool in use returned %v: %s", err, f)
	}
}

// Wrappers that hide native output keep only its classification.
func TestQuietErrorsKeepTheClassificationWithoutOutput(t *testing.T) {
	native := fmt.Errorf("auth get-or-create: %w", nativeFailure("ceph", 2, nil, []byte("Error ENOENT: secret-reason\n")))
	for name, err := range map[string]error{
		"configuration": quiet(errors.New("Ceph configuration command failed; native output is redacted"), native),
		"client":        clusterutil.OperationError(t.Context(), "create client", native),
	} {
		t.Run(name, func(t *testing.T) {
			var failure *NativeFailure
			if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "ENOENT") || !errors.As(err, &failure) || failure.Reason != "" ||
				failure.Errno != "ENOENT" || !errors.Is(err, ErrNativeFailure) || !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%q keeps %+v", err, failure)
			}
		})
	}
	unsupported := &OperationError{Kind: ErrUnsupported, Target: "control", Capability: "ceph-authtool --key-type", Err: errors.New("secret detail")}
	var kept *OperationError
	if err := quiet(errors.New("visible"), unsupported); err.Error() != "visible" || !errors.As(err, &kept) || kept.Kind != ErrUnsupported ||
		kept.Capability != "ceph-authtool --key-type" || kept.Err != nil {
		t.Fatalf("quiet kept %+v", kept)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := clusterutil.OperationError(canceled, "create client", context.Canceled); !errors.Is(err, context.Canceled) || classified(err) {
		t.Fatalf("a canceled operation returned %v", err)
	}
	if err := quiet(errors.New("visible"), errors.New("unclassified")); err.Error() != "visible" || classified(err) {
		t.Fatalf("an unclassified cause returned %v", err)
	}
	if err := quiet(nil, native); !errors.Is(err, fs.ErrNotExist) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("a classification alone returned %v", err)
	}
	if err := quiet(nil, errors.New("unclassified")); err != nil {
		t.Fatalf("nothing to keep returned %v", err)
	}
	// A backend's own deadline, while the caller's context is live.
	if err := quiet(errors.New("visible"), fmt.Errorf("backend: %w", context.DeadlineExceeded)); err.Error() != "visible" ||
		!errors.Is(err, context.DeadlineExceeded) || classified(err) {
		t.Fatalf("a backend deadline returned %v", err)
	}
}

func TestBootstrapRefusalKeepsTheScriptsKind(t *testing.T) {
	for name, tc := range map[string]struct {
		log     string
		kind    error
		reasons string
	}{
		"cipher": {log: "starting\ntc-ceph: unsupported: Cephx cipher aes256k needs ceph-authtool --key-type and monmaptool cipher options, as in Ceph 20.2.4 and later; this image supports only aes\n",
			kind: ErrUnsupported, reasons: "Cephx cipher aes256k needs ceph-authtool --key-type"},
		"address family": {log: "tc-ceph: environment: this container has no ipv6 address\n", kind: ErrEnvironmentUnavailable, reasons: "this container has no ipv6 address"},
		"missing tool":   {log: "tc-ceph: image: this image has no monmaptool\n", kind: ErrImageCapability, reasons: "this image has no monmaptool"},
		"interposer":     {log: "tc-ceph: image: this image cannot load the clock helper's interposer: cat: version `GLIBC_2.34' not found\n", kind: ErrImageCapability, reasons: "GLIBC_2.34"},
		"untagged":       {log: "tc-ceph: something else\n", reasons: "something else"},
		"mixed kinds":    {log: "tc-ceph: environment: no address\ntc-ceph: unsupported: no cipher\n", reasons: "no address; no cipher"},
	} {
		t.Run(name, func(t *testing.T) {
			refused := parseBootstrapRefusal([]byte(tc.log))
			cause := errors.New("container exited with code 2")
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			if err := refused.with(canceled, "a", cause); classified(err) || !strings.Contains(err.Error(), tc.reasons) {
				t.Fatalf("a start that ctx ended returned %v", err)
			}
			err := refused.with(t.Context(), "a", cause)
			if !strings.Contains(err.Error(), tc.reasons) || !errors.Is(err, cause) || strings.Contains(err.Error(), "unsupported:") {
				t.Fatalf("refusal %q", err)
			}
			if tc.kind == nil && classified(err) || tc.kind != nil && !errors.Is(err, tc.kind) {
				t.Fatalf("refusal %v is not %v", err, tc.kind)
			}
		})
	}
	if parseBootstrapRefusal([]byte("ordinary log\n")) != nil {
		t.Fatal("a log without refusals was a refusal")
	}
}

func TestKeyTypeSupportFollowsTheFirstMonitorImage(t *testing.T) {
	for _, tc := range []struct {
		version string
		option  bool
		want    []string
	}{
		// A patched image of an older release can have the option, and a
		// stripped one of a newer release can lack it.
		{"20.2.3", true, []string{"ceph-authtool", "--gen-print-key", "--key-type", "aes256k"}},
		{"20.2.4", false, nil},
		{"19.2.5", false, nil},
	} {
		c := &Container{bootstrap: bootstrapRecord{cephVersion: tc.version}, startup: startupIdentity{keyTypeOption: tc.option, firstMonitorImageID: "sha256:essential"}}
		args, err := c.generateKeyArgs(CipherAES256K)
		var unsupported *OperationError
		switch {
		case tc.want != nil && (err != nil || strings.Join(args, " ") != strings.Join(tc.want, " ")):
			t.Fatalf("Ceph %s with the option: %v %v", tc.version, args, err)
		case tc.want == nil && (!errors.As(err, &unsupported) || unsupported.Kind != ErrUnsupported || unsupported.Version != tc.version ||
			unsupported.Capability != "ceph-authtool --key-type" || unsupported.Target != "control" || unsupported.Image != "sha256:essential"):
			t.Fatalf("Ceph %s without the option: %v", tc.version, err)
		}
	}
	if _, err := (&Container{}).generateKeyArgs(""); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveClientOptions("", []ClientOptions{ClientOptions{}.WithKeyType("des")}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("an unknown cipher returned %v", err)
	}
}

func TestNotImplementedClassification(t *testing.T) {
	want := OperationError{
		Kind: ErrNotImplemented, Op: "read counters", Target: "mon.a",
		Version: "17.2.8", Capability: "legacy counter schema decoder",
	}
	cause := errors.New("private output")
	gap := want
	gap.Err = cause
	wrapped := fmt.Errorf("sample: %w", &gap)
	if !errors.Is(wrapped, cause) {
		t.Fatal("lost the original cause")
	}
	redacted := quiet(errors.New("sample failed"), wrapped)
	if redacted.Error() != "sample failed" || errors.Is(redacted, cause) {
		t.Fatal("redaction retained private output")
	}
	for _, err := range []error{wrapped, redacted} {
		var op *OperationError
		if !classified(err) || !errors.Is(err, ErrNotImplemented) || !errors.As(err, &op) ||
			op.Kind != want.Kind || op.Op != want.Op || op.Target != want.Target ||
			op.Version != want.Version || op.Capability != want.Capability {
			t.Fatalf("lost fixture gap details: %+v", op)
		}
		for _, other := range []error{ErrUnsupported, ErrInvalidRequest, ErrImageCapability, ErrEnvironmentUnavailable, ErrNativeFailure} {
			if errors.Is(err, other) || errors.Is(other, ErrNotImplemented) {
				t.Fatalf("fixture gap overlaps %v", other)
			}
		}
	}
	if !errors.Is(quiet(nil, fmt.Errorf("wrapped: %w", ErrNotImplemented)), ErrNotImplemented) {
		t.Fatal("lost bare sentinel during redaction")
	}
	for _, err := range []error{context.DeadlineExceeded, errors.New("unknown outcome"), errors.New("missing release expectation")} {
		if classified(err) || classificationOf(err) != nil {
			t.Fatalf("unexpected classification for %v", err)
		}
	}
}

func TestKeyTypeProbeRequiresUsage(t *testing.T) {
	const usage = "usage: ceph-authtool keyringfile [OPTIONS]..."
	for _, tc := range []struct {
		code         int
		text         string
		want, failed bool
	}{
		{1, usage, false, false}, {1, usage + " --key-type", true, false}, {0, usage, false, false}, {137, "", false, true}, {137, usage, false, true}, {1, "error: --key-type", false, true}, {0, "", false, true},
	} {
		got, err := detectKeyTypeOption(t.Context(), &commandTarget{code: tc.code, stdout: tc.text})
		if got != tc.want || (err != nil) != tc.failed {
			t.Fatalf("help %d %q: %t %v", tc.code, tc.text, got, err)
		}
	}
}
