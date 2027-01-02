package ceph

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// StartupFailure is the context of a fixture startup that failed while it
// created or started a daemon, service or control container, or while it
// waited for the daemon in it to become ready. The fixture collects it only
// after such a failure, from the containers of the failed targets and
// nothing else: one Docker inspection and the last StartupLogLines lines of
// the log of each, at most MaxStartupLogBytes bytes, for at most
// MaxStartupTargets targets, within ten seconds that do not end with the
// caller's context. The collection starts, stops, retries and removes
// nothing.
//
// It wraps the failure: errors.Is and errors.As see Err and its chain, so the
// context errors, the category and the details of the cause still match.
// The context never replaces the failure, and a part that could not be
// collected is named in StartupEvidence.Unavailable instead. Its text is
// Err's followed by what was observed of each target. Log lines are
// redacted as NativeFailure.Reason is, with control characters removed, and
// never include arguments, the environment or files of the container.
//
// An observed out-of-memory kill of a target makes an otherwise unclassified
// failure ErrEnvironmentUnavailable, unless ctx ended it. No other
// observation classifies a failure: an exited daemon or a readiness timeout
// does not tell whether the configuration, the image or the host was at
// fault. A partial cluster or handle returned with a StartupFailure still
// owns what was created; terminate it as for any other error. For a full
// snapshot of the cluster, use diagnostics.Collect or the failure archive of
// finalize.TerminateOnCleanup.
type StartupFailure struct {
	// Phase is the step that failed: "create" when no container was
	// created, "start" when the container was created but never started,
	// "readiness" when it started and its daemon did not become ready,
	// because it exited or still ran when the wait ended, or "" when
	// inspection could not tell.
	Phase string
	// Targets is what was observed of each failed target, in the order the
	// fixture names them.
	Targets []StartupEvidence
	// Err is the failure.
	Err error
}

// StartupEvidence is what the fixture observed of one target of a
// StartupFailure.
type StartupEvidence struct {
	// Target names the daemon or container, such as "mon.a", "mgr.a",
	// "osd.1", "rgw.default", "mds.fs-a" or "control".
	Target string
	// ContainerID is the ID of the target's container, "" when none was
	// created.
	ContainerID string
	// Status is the container's state as Docker reported it, such as
	// "running", "exited" or "created", "" when it was not inspected.
	// ExitCode and OOMKilled are those of the same inspection.
	Status    string
	ExitCode  int
	OOMKilled bool
	// Logs is the redacted end of the container's log, both streams in the
	// order Docker returned them. LogsTruncated is set when older bytes or a
	// partial first line were dropped to stay within MaxStartupLogBytes, or
	// when the read failed.
	Logs          string
	LogsTruncated bool
	// Unavailable says which evidence could not be collected and why, such
	// as "no container was created"; it is "" when nothing was missing.
	Unavailable string
}

// Bounds of a StartupFailure.
const (
	// StartupLogLines is the number of log lines read from each target.
	StartupLogLines = 20
	// MaxStartupLogBytes bounds StartupEvidence.Logs.
	MaxStartupLogBytes = 4096
	// MaxStartupTargets bounds StartupFailure.Targets; the other targets of
	// a failure are not observed.
	MaxStartupTargets = 4
)

// startupEvidenceTimeout bounds the collection of one StartupFailure.
const startupEvidenceTimeout = 10 * time.Second

func (f *StartupFailure) Error() string {
	var text strings.Builder
	if f.Err != nil {
		text.WriteString(f.Err.Error())
	}
	text.WriteString("\nstartup context")
	if f.Phase != "" {
		text.WriteString(" (" + f.Phase + ")")
	}
	text.WriteString(":")
	for _, target := range f.Targets {
		text.WriteString("\n  " + target.summary())
		if target.Logs == "" {
			continue
		}
		header := "\n    last log lines (redacted"
		if target.LogsTruncated {
			header += ", truncated"
		}
		text.WriteString(header + "):")
		for line := range strings.SplitSeq(target.Logs, "\n") {
			text.WriteString("\n    | " + line)
		}
	}
	return text.String()
}

func (f *StartupFailure) Unwrap() error { return f.Err }

// summary is the line of e in the text of a StartupFailure.
func (e StartupEvidence) summary() string {
	parts := []string{}
	if e.ContainerID != "" {
		state := "container " + shortContainerID(e.ContainerID)
		switch e.Status {
		case "":
		case "exited", "dead":
			state += fmt.Sprintf(" %s with code %d", e.Status, e.ExitCode)
		default:
			state += " " + e.Status
		}
		if e.OOMKilled {
			state += ", killed for lack of memory"
		}
		parts = append(parts, state)
	}
	if e.Unavailable != "" {
		parts = append(parts, "unavailable: "+e.Unavailable)
	}
	if e.Logs == "" && e.ContainerID != "" && e.Unavailable == "" {
		parts = append(parts, "no log lines")
	}
	return e.Target + ": " + strings.Join(parts, "; ")
}

// shortContainerID returns the twelve-character form of a container ID.
func shortContainerID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

// startupTarget is one failed target of a startup: its name and its
// container, nil when none was created.
type startupTarget struct {
	name      string
	container testcontainers.Container
}

// startupDocker is the part of the Docker client that the startup context
// reads.
//
//testdouble:dependency-port
type startupDocker interface {
	evidence.LogTailDocker
	ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error)
}

// withStartupContext returns err, a failure of the startup of targets in
// phase ("" lets the inspection tell), as a *StartupFailure with what the
// Docker engine reports of their containers. It returns nil for a nil err,
// and err as it is when it already carries a startup context. ctx is the
// context of the failed step; the collection has its own bound and also runs
// after ctx ended.
func withStartupContext(ctx context.Context, phase string, err error, targets ...startupTarget) error {
	return startupContext(ctx, startupEvidenceTimeout, dialStartupDocker, phase, err, targets)
}

// startupDial returns the Docker client that observes targets and closes it
// with done, or the reason why none can: unreachable is set when docker is
// nil.
//
//testdouble:dependency-port
type startupDial func(ctx context.Context, targets []startupTarget) (docker startupDocker, done func(), unreachable string)

// startupContext is withStartupContext with the bound of the collection and
// the Docker client that dial returns.
func startupContext(ctx context.Context, budget time.Duration, dial startupDial, phase string, err error, targets []startupTarget) error {
	if err == nil {
		return nil
	}
	var existing *StartupFailure
	if errors.As(err, &existing) {
		return err
	}
	targets = targets[:min(len(targets), MaxStartupTargets)]
	collect, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	docker, done, unreachable := dial(collect, targets)
	if done != nil {
		defer done()
	}
	return collectStartupFailure(collect, docker, unreachable, phase, ctx.Err() != nil, err, targets)
}

// dialStartupDocker connects to the Docker engine of the cluster's
// containers, which testcontainers created with its default client. It dials
// nothing when no target has a container.
func dialStartupDocker(ctx context.Context, targets []startupTarget) (startupDocker, func(), string) {
	dial := false
	for _, target := range targets {
		ctr := evidence.Handle(target.container)
		if ctr == nil {
			continue
		}
		if _, ok := ctr.(*testcontainers.DockerContainer); !ok {
			return nil, nil, "the container handle is not a Docker container"
		}
		dial = true
	}
	if !dial {
		return nil, nil, "no container was created"
	}
	client, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, nil, "the Docker engine could not be reached: " + startupErrorText(err)
	}
	return client, func() { _ = client.Close() }, ""
}

// collectStartupFailure observes targets through docker, or records
// unreachable for each container when docker is nil, and returns err with
// what it observed. ended says that the context of the failed step ended,
// which keeps an observed out-of-memory kill from classifying err.
func collectStartupFailure(ctx context.Context, docker startupDocker, unreachable, phase string, ended bool, err error, targets []startupTarget) *StartupFailure {
	failure := &StartupFailure{Phase: phase, Err: err}
	derived := ""
	for i, target := range targets {
		observed, started := observeStartupTarget(ctx, docker, unreachable, target)
		failure.Targets = append(failure.Targets, observed)
		if i == 0 {
			derived = started
		}
	}
	if failure.Phase == "" && len(targets) == 1 {
		failure.Phase = derived
	}
	if ended || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || classified(err) {
		return failure
	}
	for _, target := range failure.Targets {
		if target.OOMKilled {
			failure.Err = &OperationError{Kind: ErrEnvironmentUnavailable, Target: target.Target, Capability: "memory", Err: err}
			break
		}
	}
	return failure
}

// observeStartupTarget inspects the container of target and reads the end of
// its log. phase is the phase that the inspection shows: "create" without a
// container, "start" for one that never started, "readiness" for one that
// did, and "" when it was not inspected.
func observeStartupTarget(ctx context.Context, docker startupDocker, unreachable string, target startupTarget) (StartupEvidence, string) {
	observed := StartupEvidence{Target: target.name}
	ctr := evidence.Handle(target.container)
	if ctr == nil {
		observed.Unavailable = "no container was created"
		return observed, "create"
	}
	if docker == nil {
		if created, ok := ctr.(*testcontainers.DockerContainer); ok {
			observed.ContainerID = created.GetContainerID()
		}
		observed.Unavailable = unreachable
		return observed, ""
	}
	if observed.ContainerID = ctr.GetContainerID(); observed.ContainerID == "" {
		observed.Unavailable = "the container has no ID"
		return observed, ""
	}
	inspection, err := docker.ContainerInspect(ctx, observed.ContainerID, mobycl.ContainerInspectOptions{})
	if err != nil {
		if errdefs.IsNotFound(err) {
			observed.Unavailable = "the container was removed"
		} else {
			observed.Unavailable = "inspect: " + startupErrorText(err)
		}
		return observed, ""
	}
	phase, tty := "", false
	if state := inspection.Container.State; state != nil {
		observed.Status, observed.ExitCode, observed.OOMKilled = string(state.Status), state.ExitCode, state.OOMKilled
		phase = "readiness"
		if started, parseErr := time.Parse(time.RFC3339Nano, state.StartedAt); parseErr != nil || started.Year() <= 1 {
			phase = "start"
		}
	}
	if inspection.Container.Config != nil {
		tty = inspection.Container.Config.Tty
	}
	raw, clipped, err := evidence.ReadLogTail(ctx, docker, observed.ContainerID, tty, StartupLogLines, MaxStartupLogBytes)
	observed.Logs, observed.LogsTruncated = startupLogText(raw, clipped, err != nil)
	if err != nil {
		observed.Unavailable = "logs: " + startupErrorText(err)
	}
	return observed, phase
}

// startupLogText redacts a log tail as NativeFailure.Reason is, line by line,
// and keeps whole lines: a tail that lost its start drops its first, partial
// line, which could hold the end of a key that no pattern recognizes. It
// reports whether anything was dropped or the read failed.
func startupLogText(raw string, clipped, failed bool) (string, bool) {
	if clipped {
		_, rest, found := strings.Cut(raw, "\n")
		if !found {
			rest = ""
		}
		raw = rest
	}
	// Mask credential values whole before the shared redactor, whose
	// markers would otherwise cut a quoted value in the middle.
	var masked []string
	for line := range strings.SplitAfterSeq(raw, "\n") {
		text := strings.TrimRight(line, "\r\n")
		masked = append(masked, redactCredentialWords(text)+line[len(text):])
	}
	raw = evidence.RedactLog(strings.Join(masked, ""), nil, clipped, failed, evidence.Redactor(nil))
	var lines []string
	for line := range strings.SplitSeq(strings.TrimRight(raw, "\r\n"), "\n") {
		lines = append(lines, redactNativeLine(strings.TrimRight(line, "\r")))
	}
	text := strings.Join(lines, "\n")
	// Redaction markers can lengthen the text.
	text, cut := evidence.BoundTailText(text, MaxStartupLogBytes)
	if cut {
		if _, rest, found := strings.Cut(text, "\n"); found {
			text = rest
		}
	}
	if strings.TrimSpace(text) == "" {
		text = ""
	}
	return text, clipped || cut || failed
}

// startupErrorText is the redacted, bounded text of an error of the
// collection.
func startupErrorText(err error) string {
	text, _ := evidence.ErrorText(err, redactNativeLine, 256)
	return text
}
