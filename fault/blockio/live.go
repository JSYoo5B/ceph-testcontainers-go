package blockio

import (
	"strconv"
	"strings"
	"time"

	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
)

// LiveKind names what the live kernel table of the owned mapping does.
type LiveKind string

const (
	// LiveUnconfirmed is the zero value: no live table was read, or it is none
	// of the tables below. LiveProfile.Reason says which.
	LiveUnconfirmed LiveKind = ""
	// LiveLinear is exactly the linear table recorded when Run created the
	// mapping.
	LiveLinear LiveKind = "linear"
	// LiveDelay delays every sector of the recorded backing device by
	// LiveProfile.Delay.
	LiveDelay LiveKind = "delay"
	// LiveEIO returns an I/O error for every sector.
	LiveEIO LiveKind = "eio"
)

// LiveProfile is the profile read from the live kernel table, never from the
// requested one. Kind and Delay describe that table even while a transition
// is unfinished. Only Settled makes them a settled active profile or, with
// LiveLinear, a confirmed restoration. It says nothing about whether an I/O
// reached the device.
type LiveProfile struct {
	Kind LiveKind
	// Delay is the observed duration of a LiveDelay, and zero otherwise.
	Delay time.Duration
	// Settled means that the mapping is active, no table is staged, no step
	// is pending, and the live table is the one this backend last confirmed.
	Settled bool
	// Reason says why Kind is LiveUnconfirmed or Settled is false.
	Reason string
}

// liveProfile reads the profile from an identified view of the owned mapping.
// It changes neither the mapping nor the record that authorizes a Restore.
func (b *Container) liveProfile(view control.View) LiveProfile {
	if view.Live == nil {
		return LiveProfile{Reason: "the mapping has no live table"}
	}
	live := b.recognize(*view.Live)
	switch {
	case live.Kind == LiveUnconfirmed:
		live.Reason = "the live table is not the recorded linear table or a supported fault of the whole recorded device"
	case b.record.Unsettled != "":
		live.Reason = "the " + b.record.Unsettled + " step is not confirmed"
	case view.State != "ACTIVE":
		live.Reason = "the mapping is suspended"
	case view.Inactive != nil:
		live.Reason = "an inactive table is staged"
	case control.Normalize(*view.Live) != control.Normalize(b.record.Live):
		live.Reason = "the live table is not the one that this backend last confirmed"
	default:
		live.Settled = true
	}
	return live
}

// recognize matches one whole table: one segment over the full sector range,
// with exactly the parameters that this backend writes for its own loop.
func (b *Container) recognize(table string) LiveProfile {
	// Normalize also joins lines, so a second segment is refused first.
	if strings.Contains(strings.TrimSpace(table), "\n") {
		return LiveProfile{}
	}
	table = control.Normalize(table)
	if table == control.Normalize(b.linear) {
		return LiveProfile{Kind: LiveLinear}
	}
	matches := func(profile Profile) bool {
		want, err := profile.table(b.size/512, b.loop.Dev)
		return err == nil && table == want
	}
	if matches(Profile{EIO: true}) {
		return LiveProfile{Kind: LiveEIO}
	}
	fields := strings.Fields(table)
	if len(fields) == 0 {
		return LiveProfile{}
	}
	// The bound also keeps the conversion to a Duration from overflowing.
	milliseconds, err := strconv.ParseInt(fields[len(fields)-1], 10, 64)
	if err != nil || milliseconds < 1 || milliseconds > MaxDelay.Milliseconds() {
		return LiveProfile{}
	}
	if delay := time.Duration(milliseconds) * time.Millisecond; matches(Profile{Delay: delay}) {
		return LiveProfile{Kind: LiveDelay, Delay: delay}
	}
	return LiveProfile{}
}
