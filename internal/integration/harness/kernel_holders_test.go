package harness

import (
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

// TestContainerHolders compares holders as the kernel client tests do: a
// host process without a container is left out, while a missing consumer or
// another container still differs from the consumers the test started.
func TestContainerHolders(t *testing.T) {
	sut, stranger, other := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	host := kernelclient.Holder{Namespace: "mnt:[4026532600]", PID: 18496, Command: "fstrim", MountPoints: []string{"/run/ctg-kernel-clients/mounts/r"}}
	consumer := func(id string) kernelclient.Holder {
		return kernelclient.Holder{Namespace: "mnt:[" + id[:1] + "]", PID: 1, Command: "sleep", ContainerID: id, MountPoints: []string{"/data"}}
	}
	want := []string{sut, stranger}
	for name, c := range map[string]struct {
		holders []kernelclient.Holder
		equal   bool
	}{
		"the consumers":                   {[]kernelclient.Holder{consumer(stranger), consumer(sut)}, true},
		"the consumers and a host":        {[]kernelclient.Holder{host, consumer(stranger), consumer(sut)}, true},
		"a missing consumer":              {[]kernelclient.Holder{consumer(sut)}, false},
		"a missing consumer and a host":   {[]kernelclient.Holder{host, consumer(sut)}, false},
		"another container":               {[]kernelclient.Holder{consumer(sut), consumer(stranger), consumer(other)}, false},
		"another container for a missing": {[]kernelclient.Holder{consumer(sut), consumer(other)}, false},
		"only a host":                     {[]kernelclient.Holder{host}, false},
	} {
		if got := ContainerHolders(c.holders); slices.Equal(got, want) != c.equal {
			t.Errorf("%s: container holders %v, consumers %v, want equal %t", name, got, want, c.equal)
		}
	}
	if got := ContainerHolders([]kernelclient.Holder{host}); len(got) != 0 {
		t.Errorf("a host process alone is a container holder: %v", got)
	}
	if got := ContainerHolders([]kernelclient.Holder{consumer(other)}); len(got) != 1 {
		t.Errorf("a container holds a fresh mount, container holders %v", got)
	}
}
