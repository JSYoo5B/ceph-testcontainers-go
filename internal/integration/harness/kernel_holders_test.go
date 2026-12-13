package harness

import (
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

// TestWithoutInheritedCopies compares holders as the kernel client tests do:
// a host process that inherited the mount at its own point only is left
// out, while a missing consumer, another container, another mount of the
// superblock in the engine daemon's namespace or a holder that lists another
// point next to the inherited one still differs from the consumers the test
// started.
func TestWithoutInheritedCopies(t *testing.T) {
	const point = "/run/ctg-kernel-clients/mounts/r"
	sut, stranger, other := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	// The shapes of owner.py: a namespace cloned after the mount lists the
	// mount at its own point; the engine namespace lists only the copies.
	inherited := kernelclient.Holder{Namespace: "mnt:[4026532600]", PID: 18496, Command: "fstrim", MountPoints: []string{point}}
	engine := kernelclient.Holder{Namespace: "mnt:[4026531841]", PID: 900, Command: "dockerd", MountPoints: []string{"/srv/extra"}}
	// A namespace cloned after an extra mount appeared lists both points.
	mixed := kernelclient.Holder{Namespace: "mnt:[4026532601]", PID: 18497, Command: "fstrim", MountPoints: []string{point, "/srv/extra"}}
	consumer := func(id string) kernelclient.Holder {
		return kernelclient.Holder{Namespace: "mnt:[" + id[:1] + "]", PID: 1, Command: "sleep", ContainerID: id, MountPoints: []string{"/data"}}
	}
	want := []string{sut, stranger}
	for name, c := range map[string]struct {
		holders []kernelclient.Holder
		equal   bool
	}{
		"the consumers":                       {[]kernelclient.Holder{consumer(stranger), consumer(sut)}, true},
		"the consumers and an inherited copy": {[]kernelclient.Holder{inherited, consumer(stranger), consumer(sut)}, true},
		"the consumers and an engine mount":   {[]kernelclient.Holder{engine, consumer(stranger), consumer(sut)}, false},
		"the consumers and a mixed holder":    {[]kernelclient.Holder{mixed, consumer(stranger), consumer(sut)}, false},
		"a missing consumer":                  {[]kernelclient.Holder{consumer(sut)}, false},
		"a missing consumer and a copy":       {[]kernelclient.Holder{inherited, consumer(sut)}, false},
		"another container":                   {[]kernelclient.Holder{consumer(sut), consumer(stranger), consumer(other)}, false},
		"another container for a missing":     {[]kernelclient.Holder{consumer(sut), consumer(other)}, false},
		"only an inherited copy":              {[]kernelclient.Holder{inherited}, false},
	} {
		if got := HolderContainers(WithoutInheritedCopies(c.holders, point)); slices.Equal(got, want) != c.equal {
			t.Errorf("%s: holder containers %q, consumers %q, want equal %t", name, got, want, c.equal)
		}
	}

	// A fresh mount: only an inherited copy may hold it.
	if got := WithoutInheritedCopies([]kernelclient.Holder{inherited}, point); len(got) != 0 {
		t.Errorf("an inherited copy holds a fresh mount: %+v", got)
	}
	for name, h := range map[string]kernelclient.Holder{"an engine mount": engine, "a mixed holder": mixed, "a container": consumer(other),
		"a container at the point": {ContainerID: other, MountPoints: []string{point}}} {
		if got := WithoutInheritedCopies([]kernelclient.Holder{inherited, h}, point); !slices.EqualFunc(got, []kernelclient.Holder{h}, holderEqual) {
			t.Errorf("%s holding a fresh mount is left out: %+v", name, got)
		}
	}
}

func holderEqual(a, b kernelclient.Holder) bool {
	return a.Namespace == b.Namespace && a.PID == b.PID && a.Command == b.Command && a.ContainerID == b.ContainerID && slices.Equal(a.MountPoints, b.MountPoints)
}
