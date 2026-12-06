package rbdcache

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestImageProbeRejectsIncompleteOrUntrustedReports(t *testing.T) {
	valid := "rename=1\nflock=1\nbinary=1\nplugin=1\n"
	for _, raw := range []string{
		"", strings.Replace(valid, "plugin=1\n", "", 1), valid + "plugin=1\n",
		strings.Replace(valid, "rename=1", "rename=yes", 1), valid + "private-output=secret\n",
	} {
		if _, err := ParseImageProbe([]byte(raw)); err == nil {
			t.Fatalf("accepted incomplete or untrusted report %q", raw)
		}
	}
	if probe, err := ParseImageProbe([]byte(valid)); err != nil || probe.Refusal() != nil {
		t.Fatalf("valid image: %#v %v", probe, err)
	}
}

func TestImageProbeAndOperationSharePerRequirementRefusal(t *testing.T) {
	for _, requirement := range []string{"renameat2", "flock", "binary", "plugin"} {
		t.Run(requirement, func(t *testing.T) {
			p := ImageProbe{Rename: true, Flock: true, Binary: true, Plugin: true}
			switch requirement {
			case "renameat2":
				p.Rename = false
			case "flock":
				p.Flock = false
			case "binary":
				p.Binary = false
			case "plugin":
				p.Plugin = false
			}
			if err := p.Check(requirement); !errors.Is(err, ceph.ErrImageCapability) {
				t.Fatalf("check did not refuse missing requirement: %v", err)
			}
			if err := p.Refusal(); !errors.Is(err, ceph.ErrImageCapability) {
				t.Fatalf("operation did not refuse missing requirement: %v", err)
			}
		})
	}
	if !strings.Contains(Script, ImageProbeScript) {
		t.Fatal("the operation no longer executes the shared image probe")
	}
}
