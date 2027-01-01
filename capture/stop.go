package capture

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/containerd/errdefs"
)

// Stop sends SIGTERM and waits up to the stop grace to confirm that tcpdump
// flushed and closed its file. After the grace it requests SIGKILL. An exit
// only confirmed after the grace can leave the timing unknown. Stop then
// compares the target with the joined generation,
// copies the helper's file into the file reserved at Start, checks its structure and
// removes the helper. Its Docker work uses a fresh bounded context, so a
// canceled or expired ctx does not leave the helper behind. A replaced output
// path fails retrieval. Keep the reserved file at Request.Output until Stop returns.
//
// The report is returned also with an error. The error joins ErrFailed for
// a capture that failed, was killed, ended early on its own, could not be
// confirmed to have stopped within the grace, lost its target or delivered a
// file that is not valid classic pcap, and a removal error.
// Docker and stream errors retain their causes; a failed retrieval alone does
// not imply ErrFailed. A capture that ended at MaxPackets is not an error; its
// End says so. After a removal error Stop can be called again; it returns the
// same report. Stop closes the session's Docker client before it returns.
//
//purpose:evidence,lifetime
func (s *Session) Stop(ctx context.Context) (Report, error) {
	if s == nil {
		return Report{}, nshelper.InvalidRequest("capture session is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.stopGrace()+finishTimeout)
	defer cancel()
	if !s.finished {
		s.finished = true
		s.err = s.finish(finishCtx)
	}
	return s.report, errors.Join(s.err, s.removeProbe(finishCtx), s.removeHelper(finishCtx), s.backend.close())
}

func (s *Session) stopGrace() time.Duration {
	if s.request.StopGrace == 0 {
		return DefaultStopGrace
	}
	return s.request.StopGrace
}

// finish ends tcpdump, collects its outcome and delivers the file. Its
// errors describe the capture, not the helper's removal.
func (s *Session) finish(ctx context.Context) error {
	s.report.StopRequestedAt = time.Now().UTC()
	var problems []error
	state, err := s.backend.state(ctx, s.helper)
	if err != nil {
		problems = append(problems, classifyDocker(ctx, fmt.Errorf("inspect the capture helper: %w", err)))
	} else if !state.running {
		s.recordEnd(state, false, false)
	} else {
		if err := s.endCapture(ctx); err != nil {
			problems = append(problems, err)
		}
	}
	switch s.report.End {
	case EndFailed:
		problems = append(problems, fmt.Errorf("%w: tcpdump exited with status %d", ErrFailed, s.report.ExitCode))
	case EndKilled:
		problems = append(problems, fmt.Errorf("%w: tcpdump did not end within %s of SIGTERM and was killed", ErrFailed, s.stopGrace()))
	}
	if _, stderr, err := s.backend.logs(ctx, s.helper, stderrLimit); err != nil {
		problems = append(problems, classifyDocker(ctx, fmt.Errorf("read the capture helper's output: %w", err)))
	} else {
		s.report.Stderr = string(stderr)
		s.report.Statistics = parseStatistics(stderr)
	}
	s.report.Target, err = s.compareTarget(ctx)
	if err != nil {
		problems = append(problems, err)
	} else if s.report.Target != TargetUnchanged {
		problems = append(problems, fmt.Errorf("%w: the target is %s since the capture became ready; the file covers only the namespace it joined", ErrFailed, s.report.Target))
	}
	if err := s.retrieve(ctx); err != nil {
		problems = append(problems, err)
	}
	if err := s.settleSelfEnd(); err != nil {
		problems = append(problems, err)
	}
	return errors.Join(problems...)
}

// killTimeout bounds the wait for the helper's exit after SIGKILL.
const killTimeout = 30 * time.Second

// endCapture sends SIGTERM, waits for the grace, then kills the helper.
func (s *Session) endCapture(ctx context.Context) error {
	// A conflict means tcpdump ended on its own before the signal.
	err := s.backend.signal(ctx, s.helper, "SIGTERM")
	if err != nil && !errdefs.IsConflict(err) {
		return classifyDocker(ctx, fmt.Errorf("signal the capture helper: %w", err))
	}
	signaled := err == nil
	if state, ok, err := s.waitEnd(ctx, s.stopGrace()); err != nil || ok {
		if ok {
			s.recordEnd(state, signaled, false)
		}
		return err
	}
	err = s.backend.signal(ctx, s.helper, "SIGKILL")
	if err != nil && !errdefs.IsConflict(err) {
		return classifyDocker(ctx, fmt.Errorf("kill the capture helper: %w", err))
	}
	killed := err == nil
	state, ok, err := s.waitEnd(ctx, killTimeout)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: the capture helper's exit was not confirmed after requesting SIGKILL", ErrFailed)
	}
	if !killed && signaled && state.exitCode == 0 {
		// The kill raced with exit. The late observation cannot establish
		// when tcpdump stopped relative to the grace.
		s.report.EndedAt = state.finishedAt
		return fmt.Errorf("%w: the capture helper's exit was not confirmed within %s of SIGTERM", ErrFailed, s.stopGrace())
	}
	s.recordEnd(state, false, killed)
	return nil
}

func (s *Session) waitEnd(ctx context.Context, grace time.Duration) (helperState, bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, grace)
	defer cancel()
	deadline, _ := waitCtx.Deadline()
	for {
		state, err := s.backend.state(waitCtx, s.helper)
		if err := ctx.Err(); err != nil {
			return helperState{}, false, err
		}
		if !time.Now().Before(deadline) {
			return helperState{}, false, nil
		}
		if err != nil {
			return state, false, classifyDocker(waitCtx, fmt.Errorf("inspect the capture helper: %w", err))
		}
		if !state.running {
			return state, true, nil
		}
		select {
		case <-waitCtx.Done():
			return helperState{}, false, ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func (s *Session) recordEnd(state helperState, signaled, killed bool) {
	s.report.ExitCode = state.exitCode
	s.report.EndedAt = state.finishedAt
	switch {
	case killed:
		s.report.End = EndKilled
	case state.exitCode != 0:
		s.report.End = EndFailed
	case signaled:
		s.report.End = EndStopped
	default:
		// Ended on its own: whether at MaxPackets is decided from the
		// retrieved file and the counter, in settleSelfEnd.
		s.report.End = EndUnknown
		s.selfEnded = true
	}
}

// settleSelfEnd decides how a tcpdump that ended with status 0 before Stop
// ended: at MaxPackets only when the valid file holds that many packets and
// the captured counter, when printed, agrees. Without a valid file the end
// stays EndUnknown.
func (s *Session) settleSelfEnd() error {
	if !s.selfEnded || s.report.File.Status != FileValid {
		return nil
	}
	captured := s.report.Statistics.Captured
	if s.report.File.Packets == s.request.MaxPackets && (captured == nil || *captured == uint64(s.request.MaxPackets)) {
		s.report.End = EndPacketLimit
		return nil
	}
	s.report.End = EndPremature
	return fmt.Errorf("%w: tcpdump ended before Stop with %d of %d packets", ErrFailed, s.report.File.Packets, s.request.MaxPackets)
}

func (s *Session) compareTarget(ctx context.Context) (TargetState, error) {
	current, err := s.backend.target(ctx, s.report.ContainerID, s.request.Network)
	switch {
	case err != nil && observed(ctx, err) && nshelper.ContainerNotFound(err):
		return TargetGone, nil
	case err != nil:
		return TargetUnknown, classifyDocker(ctx, fmt.Errorf("inspect the capture target: %w", err))
	case sameGeneration(s.target, current):
		return TargetUnchanged, nil
	}
	return TargetChanged, nil
}

// observed reports whether a failed Docker call is an engine answer about
// the resource rather than an interrupted call. Cancellation takes precedence:
// a canceled or expired ctx, or a cancellation or deadline anywhere in err,
// keeps the error out of any artifact or target verdict joined with it.
func observed(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}
