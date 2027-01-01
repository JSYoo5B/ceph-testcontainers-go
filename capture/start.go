package capture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/imageexec"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
)

// Start starts a capture in target's network namespace, on its endpoint on
// req.Network, and returns once tcpdump listens there. It is an opt-in
// extension: req.HelperImage names the capture helper, which joins the
// target's namespace (Docker network mode container:<target>) with NET_RAW
// as its only capability and runs as the image's own non-root user. The
// target keeps its image, capabilities and networking; it may be an owned
// Ceph daemon or a caller-owned container attached to that bridge.
// Host-network, stopped or paused targets and targets that share another
// container's namespace are refused.
//
// Before the capture starts, a short-lived probe from the same image in the
// same namespace checks the contract's executables (sh, sleep, tcpdump,
// python3) and non-root user, runs tcpdump --version, compiles the filter
// with tcpdump -y EN10MB -d and reads the interface's MAC address. The
// capture then runs the image ID that the probe ran, not the tag, as
//
//	tcpdump -p -i <Interface> -s <SnapLen> -c <MaxPackets> --immediate-mode -U -w <file> -- <Filter>
//
// A missing HelperImage is
// ceph.ErrImageCapability; a bad request, filter or interface is
// ceph.ErrInvalidRequest; and the errors ErrImageUnsupported,
// ErrPermissionDenied and ErrFailed tell an unsuitable image, a denied
// capability and a capture that did not become ready apart.
//
// Readiness is tcpdump's "listening on <Interface>, link-type EN10MB" line
// together with its output file; a running helper or an existing file alone
// is not. Start the workload of interest only after Start returns. The session is bound to the target's
// container instance and sandbox at that point and never follows a restart.
// Start checks Output before probing and creates it exclusively as the last
// startup step. If another writer claims the path in the meantime, Start
// leaves that file in place and removes its helper. A failed Start creates
// no output file. Keep a non-nil session returned with an error and call
// Stop to retry removal of its probe or helper.
//
//purpose:evidence
func Start(ctx context.Context, target testcontainers.Container, req Request) (*Session, error) {
	return start(ctx, &dockerBackend{}, target, req)
}

// start starts a session on b. A session that started keeps b open until
// Stop; after an error b is closed, and a session returned with the error
// opens it again when Stop retries a removal.
func start(ctx context.Context, b backend, target testcontainers.Container, req Request) (*Session, error) {
	s, err := startSession(ctx, b, target, req)
	if err != nil {
		err = errors.Join(err, b.close())
	}
	return s, err
}

// isNil reports whether target is nil or holds a nil pointer, such as a nil
// *ceph.Container, whose methods cannot name a container.
func isNil(target testcontainers.Container) bool {
	if target == nil {
		return true
	}
	value := reflect.ValueOf(target)
	return value.Kind() == reflect.Pointer && value.IsNil()
}

func startSession(ctx context.Context, b backend, target testcontainers.Container, req Request) (*Session, error) {
	if err := req.validate(); err != nil {
		return nil, err
	}
	if isNil(target) || target.GetContainerID() == "" {
		return nil, nshelper.InvalidRequest("capture requires a container")
	}
	id := target.GetContainerID()
	state, err := b.target(ctx, id, req.Network)
	if err != nil {
		return nil, classifyDocker(ctx, fmt.Errorf("inspect the capture target: %w", err))
	}
	if err := admitTarget(state, req.Network); err != nil {
		return nil, err
	}
	if err := checkOutputAvailable(req.Output); err != nil {
		return nil, nshelper.InvalidRequest("create the capture output: %w", err)
	}
	s := &Session{backend: b, request: req, target: state}
	s.report = Report{SchemaVersion: 1,
		ContainerID: id, Network: req.Network, Interface: req.Interface, MACAddress: state.MAC,
		SandboxID: state.SandboxID, TargetStartedAt: state.StartedAt, HelperImage: req.HelperImage,
		Filter: req.Filter, SnapLen: req.SnapLen, MaxPackets: req.MaxPackets, MaxBytes: req.maxBytes(),
		Output: req.Output, End: EndUnknown, Target: TargetUnknown,
	}
	if err := s.preflight(ctx, id); err != nil {
		if s.probe != "" {
			s.finished = true
			return s, err
		}
		return nil, err
	}
	err = s.startHelper(ctx, id)
	if err == nil {
		// All startup checks have passed. A successful reservation can go
		// straight to the caller, so rollback never unlinks a caller's path.
		s.output, err = os.OpenFile(req.Output, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return s, nil
		}
		err = nshelper.InvalidRequest("create the capture output: %w", err)
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()
	if removeErr := s.abort(finishCtx); removeErr != nil {
		return s, errors.Join(err, removeErr)
	}
	return nil, err
}

// checkOutputAvailable catches path errors before running the probe. Only the
// final exclusive open claims the name.
func checkOutputAvailable(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return &os.PathError{Op: "open", Path: path, Err: os.ErrExist}
	}
	_, err := os.Stat(filepath.Dir(path))
	return err
}

// admitTarget refuses targets whose endpoint a helper cannot join.
func admitTarget(state nshelper.Target, network string) error {
	return nshelper.Admit(state, "capture", "the capture target", func(state nshelper.Target) error {
		if state.MAC == "" {
			return nshelper.InvalidRequest("the capture target is not attached to %s", network)
		}
		return nil
	})
}

// preflight runs the probe in the target's namespace and records the image.
// The probe is removed with a fresh bounded context; when that fails, the
// session keeps it for Stop.
func (s *Session) preflight(ctx context.Context, id string) error {
	result, probe, err := s.backend.probe(ctx, s.request.HelperImage, "container:"+id, captureprobe.Argv(s.request.Interface, s.request.Filter, false))
	s.probe = probe
	removeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	removeErr := s.removeProbe(removeCtx)
	cancel()
	if err != nil {
		return errors.Join(classifyStartError(ctx, "run the capture probe", err), removeErr)
	}
	if removeErr != nil {
		return removeErr
	}
	report, err := captureprobe.Parse(result)
	if err != nil {
		return err
	}
	if err := report.Check(s.request.Interface, s.request.Network, s.target.MAC); err != nil {
		return err
	}
	s.report.HelperImageID, s.report.Namespace, s.report.ToolVersion = result.ImageID, report.Namespace, report.ToolVersion()
	platform, err := s.backend.platform(ctx, result.ImageID)
	if err != nil {
		return classifyDocker(ctx, fmt.Errorf("inspect the capture helper image: %w", err))
	}
	s.report.HelperPlatform = platform
	return nil
}

// captureArgv is the contract's capture command. "--" ends the options, so
// that the filter is never read as one.
func captureArgv(req Request) []string {
	return []string{"tcpdump", "-p", "-i", req.Interface, "-s", strconv.Itoa(req.SnapLen), "-c", strconv.Itoa(req.MaxPackets),
		"--immediate-mode", "-U", "-w", capturePath, "--", req.Filter}
}

// startHelper starts tcpdump as the helper's process and waits for
// readiness, then checks that the target is the generation it joined.
func (s *Session) startHelper(ctx context.Context, id string) error {
	readyTimeout := s.request.ReadyTimeout
	if readyTimeout == 0 {
		readyTimeout = DefaultReadyTimeout
	}
	s.report.StartedAt = time.Now().UTC()
	helper, err := s.backend.run(ctx, s.report.HelperImageID, "container:"+id, captureArgv(s.request))
	s.helper = helper
	if err != nil {
		return classifyStartError(ctx, "start the capture helper", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	readyError := func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if waitCtx.Err() != nil {
			return fmt.Errorf("%w: tcpdump was not ready within %s", ErrFailed, readyTimeout)
		}
		return classifyDocker(waitCtx, err)
	}
	prefix := "tcpdump: listening on " + s.request.Interface + ","
	for {
		state, err := s.backend.state(waitCtx, helper)
		if err != nil {
			return readyError(fmt.Errorf("inspect the capture helper: %w", err))
		}
		_, stderr, err := s.backend.logs(waitCtx, helper, stderrLimit)
		if err != nil {
			return readyError(fmt.Errorf("read the capture helper's output: %w", err))
		}
		if !state.running {
			return classifyCaptureExit(state.exitCode, stderr)
		}
		if line, ok := readyLine(stderr, prefix); ok {
			if !strings.Contains(line, "link-type EN10MB") {
				return fmt.Errorf("%w: the interface is not Ethernet, for which the filter was compiled: %s", ErrFailed, line)
			}
			exists, err := s.backend.exists(waitCtx, helper, capturePath)
			if err != nil {
				return readyError(fmt.Errorf("check the capture file: %w", err))
			}
			if exists {
				break
			}
		}
		select {
		case <-waitCtx.Done():
			return readyError(waitCtx.Err())
		case <-time.After(pollInterval):
		}
	}
	s.report.ReadyAt = time.Now().UTC()
	current, err := s.backend.target(ctx, id, s.request.Network)
	if err != nil {
		return classifyDocker(ctx, fmt.Errorf("inspect the capture target: %w", err))
	}
	if !sameGeneration(s.target, current) {
		return fmt.Errorf("%w: the target's network namespace changed while the capture started", ErrFailed)
	}
	return nil
}

func readyLine(stderr []byte, prefix string) (string, bool) {
	for _, line := range strings.Split(string(stderr), "\n") {
		if strings.HasPrefix(line, prefix) {
			return line, true
		}
	}
	return "", false
}

// abort removes the helper after a startup failure. It returns
// only the removal's error; the session then keeps the helper for Stop.
func (s *Session) abort(ctx context.Context) error {
	if s.helper == "" {
		return nil
	}
	s.finished = true
	s.report.End = EndFailed
	if state, err := s.backend.state(ctx, s.helper); err == nil && !state.running {
		s.report.ExitCode = state.exitCode
	}
	if _, stderr, err := s.backend.logs(ctx, s.helper, stderrLimit); err == nil {
		s.report.Stderr = string(stderr)
	}
	return s.removeHelper(ctx)
}

func (s *Session) removeProbe(ctx context.Context) error {
	if s.probe == "" {
		return nil
	}
	if err := s.backend.remove(ctx, s.probe); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("remove the capture probe: %w", err)
	}
	s.probe = ""
	return nil
}

func (s *Session) removeHelper(ctx context.Context) error {
	if s.report.HelperRemoved || s.helper == "" {
		return nil
	}
	if err := s.backend.remove(ctx, s.helper); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("remove the capture helper: %w", err)
	}
	s.report.HelperRemoved = true
	return nil
}

// classifyCaptureExit classifies tcpdump ending before readiness.
func classifyCaptureExit(code int, stderr []byte) error {
	text := strings.TrimSpace(string(stderr))
	if captureprobe.PermissionDenied(text) {
		return fmt.Errorf("%w: tcpdump exited with status %d: %s", ErrPermissionDenied, code, text)
	}
	return fmt.Errorf("%w: tcpdump exited with status %d before it was ready: %s", ErrFailed, code, text)
}

// classifyStartError classifies a helper container that Docker could not
// start: a missing executable is the image's, an exec refusal the engine's.
func classifyStartError(ctx context.Context, label string, err error) error {
	text := strings.ToLower(err.Error())
	switch {
	case ctx.Err() != nil:
		return classifyDocker(ctx, fmt.Errorf("%s: %w", label, err))
	case imageexec.MissingExecutable(err):
		return fmt.Errorf("%s: %w: %w", label, ErrImageUnsupported, err)
	case captureprobe.PermissionDenied(text):
		return fmt.Errorf("%s: %w: %w", label, ErrPermissionDenied, err)
	}
	return classifyDocker(ctx, fmt.Errorf("%s: %w", label, err))
}
