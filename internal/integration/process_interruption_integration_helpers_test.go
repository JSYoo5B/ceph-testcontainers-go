//go:build all || integration

package integration_test

import (
	"fmt"
	"slices"
	"strings"
)

// interruptionResources are the Docker resources of one Testcontainers
// session, by kind: container IDs, network IDs and volume names.
type interruptionResources struct {
	Containers []string `json:"containers"`
	Networks   []string `json:"networks"`
	Volumes    []string `json:"volumes"`
}

func (r interruptionResources) empty() bool {
	return len(r.Containers) == 0 && len(r.Networks) == 0 && len(r.Volumes) == 0
}

func (r interruptionResources) String() string {
	return fmt.Sprintf("containers %v, networks %v, volumes %v", r.Containers, r.Networks, r.Volumes)
}

// interruptionObservation is one look at the engine for what a victim owned:
// the resources that still carry its session label and those of its recorded
// identities that the engine still knows. A failed look is Err, never an
// empty inventory.
type interruptionObservation struct {
	Session  interruptionResources `json:"session"`
	Recorded interruptionResources `json:"recorded"`
	Err      string                `json:"error,omitempty"`
}

// interruptionVerdict is what the observation window established about the
// resources of a victim.
type interruptionVerdict string

const (
	// interruptionReleased: every owned container, network and volume is gone.
	interruptionReleased interruptionVerdict = "released"
	// interruptionRetained: an owned resource outlived the observation window.
	interruptionRetained interruptionVerdict = "retained"
	// interruptionUnknown: the engine could not be inspected; an unread
	// inventory is not a clean one.
	interruptionUnknown interruptionVerdict = "unknown"
)

// judgeInterruptionResources reads the last observation of a window. A
// resource that only the session label or only a recorded identity still
// shows counts as retained, and the volume and network count as much as the
// containers.
func judgeInterruptionResources(last interruptionObservation) (interruptionVerdict, string) {
	if last.Err != "" {
		return interruptionUnknown, last.Err
	}
	if !last.Session.empty() || !last.Recorded.empty() {
		return interruptionRetained, "session " + last.Session.String() + "; recorded " + last.Recorded.String()
	}
	return interruptionReleased, ""
}

// interruptionOutcome is everything one interrupted victim recorded.
type interruptionOutcome struct {
	Case       string                `json:"case"`
	Checkpoint string                `json:"checkpoint"`
	Reached    bool                  `json:"reached"`
	Session    string                `json:"session"`
	ExitCode   int                   `json:"exit_code"`
	Output     string                `json:"-"`
	CleanupRan bool                  `json:"cleanup_ran"`
	Owned      interruptionResources `json:"owned"`
	Verdict    interruptionVerdict   `json:"verdict"`
	Detail     string                `json:"detail,omitempty"`
	Rescued    bool                  `json:"rescued"`
}

// interruptionExitCode is the exit status a termination leaves: SIGKILL
// through the wrapping shell, and the Go runtime's exit for a test timeout
// and an unrecovered panic.
var interruptionExitCode = map[string]int{"sigkill": 137, "timeout": 2, "panic": 2}

// interruptionExitText is the runtime's own report of a timeout or a panic;
// SIGKILL leaves none.
var interruptionExitText = map[string]string{
	"timeout": "panic: test timed out after",
	"panic":   "panic: " + interruptionPanicText,
}

const interruptionPanicText = "injected fixture owner panic"

// qualifyInterruption accepts an outcome only when the intended termination
// happened at a reached checkpoint and the owned resources were released
// without the victim's own cleanup or the controller's rescue. An absent
// checkpoint (an image or start failure before it), another exit, cleanup
// that ran, an uninspectable engine or a rescue is no qualification.
func qualifyInterruption(termination string, o interruptionOutcome) error {
	var problems []string
	if !o.Reached {
		problems = append(problems, "checkpoint "+o.Checkpoint+" was not reached")
	}
	want, known := interruptionExitCode[termination]
	if !known {
		problems = append(problems, "unknown termination "+termination)
	} else if o.ExitCode != want {
		problems = append(problems, fmt.Sprintf("exit %d, want %d for %s", o.ExitCode, want, termination))
	}
	if text := interruptionExitText[termination]; text != "" && !strings.Contains(o.Output, text) {
		problems = append(problems, "the victim did not report "+text)
	}
	if termination != "panic" && strings.Contains(o.Output, "panic: "+interruptionPanicText) {
		problems = append(problems, "the victim panicked instead of "+termination)
	}
	if o.Session == "" || o.Owned.empty() {
		problems = append(problems, "no owned resource was recorded at the checkpoint")
	} else if len(o.Owned.Containers) == 0 || len(o.Owned.Networks) == 0 || len(o.Owned.Volumes) == 0 {
		problems = append(problems, "the checkpoint did not hold a container, a network and a volume: "+o.Owned.String())
	}
	if o.CleanupRan {
		// The victim's own Cleanup released what it owned: that is ordinary
		// teardown, not the owner-loss boundary Ryuk must cover.
		problems = append(problems, "the victim's cleanup ran")
	}
	if o.Verdict != interruptionReleased {
		problems = append(problems, "resources "+string(o.Verdict)+": "+o.Detail)
	}
	if o.Rescued {
		problems = append(problems, "the controller removed leftovers")
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s at %s: %s", termination, o.Checkpoint, strings.Join(problems, "; "))
	}
	return nil
}

// distinctInterruptionSessions refuses victims that share a Testcontainers
// session: their resources could not be told apart.
func distinctInterruptionSessions(sessions []string) error {
	seen := map[string]bool{}
	for _, session := range sessions {
		if session == "" || seen[session] {
			return fmt.Errorf("victim sessions are not distinct: %v", sessions)
		}
		seen[session] = true
	}
	return nil
}

// survivingBystander lists what of the bystander is missing after the
// victims: it predates them and belongs to no victim session.
func survivingBystander(want, present interruptionResources) []string {
	var missing []string
	for kind, pair := range map[string][2][]string{
		"container": {want.Containers, present.Containers},
		"network":   {want.Networks, present.Networks},
		"volume":    {want.Volumes, present.Volumes},
	} {
		for _, id := range pair[0] {
			if !slices.Contains(pair[1], id) {
				missing = append(missing, kind+" "+id)
			}
		}
	}
	slices.Sort(missing)
	return missing
}
