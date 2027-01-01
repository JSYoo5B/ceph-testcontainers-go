package supervised

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The digests are those of the programs as Go strings, before they became
// files. Nearly every native command runs under the supervisor, so a change
// of its bytes is deliberate: it also replaces the digest here.
func TestEmbeddedScriptsKeepTheirBytes(t *testing.T) {
	for name, tc := range map[string]struct{ script, digest string }{
		"supervisor.py": {Script, "80665b9b55cdffa6db0201fb68c0925229a309640f1a427101fe448b55ee9a58"},
		"cancel.py":     {CancelScript, "5ebf04ddd314ab88317f40a18a6077a5435462b150136ef42870cd7e3738e84f"},
	} {
		sum := sha256.Sum256([]byte(tc.script))
		if got := hex.EncodeToString(sum[:]); got != tc.digest {
			t.Errorf("%s has digest %s, want %s", name, got, tc.digest)
		}
	}
}

// The supervisor writes its instance into the marker and the canceler compares
// it with its own, so both must read it the same way.
func TestScriptsShareTheInstanceFunction(t *testing.T) {
	instance := regexp.MustCompile(`(?m)^def instance\(\):\n(?: .*\n)+`)
	supervisor, canceler := instance.FindString(Script), instance.FindString(CancelScript)
	if supervisor == "" || supervisor != canceler {
		t.Fatalf("instance functions differ:\n%s\n%s", supervisor, canceler)
	}
}

func TestSupervisorExitsMatchTheConstants(t *testing.T) {
	// The line of each exit, so that two codes cannot trade places.
	for _, exit := range []string{
		fmt.Sprintf("\"setsid\")):\n sys.exit(%d)\n", PythonCapabilityExit),
		fmt.Sprintf("sys.exit(%d if e.errno in (errno.ENOENT,", LaunchFailedExit),
		fmt.Sprintf("errno.ENAMETOOLONG) else %d)\n", LaunchUnavailableExit),
		fmt.Sprintf("if launched and not cleaned: os._exit(%d)\n", CleanupFailedExit),
	} {
		if strings.Count(Script, exit) != 1 {
			t.Errorf("the supervisor does not exit once with %q", exit)
		}
	}
	// No other code: 0 ends a supervisor that a canceler preceded.
	var codes []int
	for _, call := range regexp.MustCompile(`_?exit\((\d+)(?:.* else (\d+))?\)`).FindAllStringSubmatch(Script, -1) {
		for _, digits := range call[1:] {
			if code, err := strconv.Atoi(digits); err == nil {
				codes = append(codes, code)
			}
		}
	}
	slices.Sort(codes)
	if want := []int{0, LaunchFailedExit, CleanupFailedExit, LaunchUnavailableExit, PythonCapabilityExit}; !slices.Equal(codes, want) {
		t.Errorf("the supervisor exits with %v, want %v", codes, want)
	}
}
