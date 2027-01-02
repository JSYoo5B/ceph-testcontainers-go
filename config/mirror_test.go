package config

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	fsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	mobycl "github.com/moby/moby/client"
)

func TestMirrorDocuments(t *testing.T) {
	a, b := new(ceph.Container), new(ceph.Container)
	bindings := MirrorBindings{Clusters: map[string]*ceph.Container{"east": a, "west": b}}
	opt, err := DecodeRBDMirror([]byte(`{"Version":1,"Source":"east","Destination":"west","Pool":"data",
 "SourceNamespace":"one","DestinationNamespace":"two","Scope":"pool","Mode":"journal",
 "SourceSite":"alpha","DestinationSite":"beta","Timing":{"JournalPolling":true},"NoInitialDaemons":true}`), bindings)
	want := rbdmirror.WithConfig(rbdmirror.Config{
		Source: a, Destination: b, Pool: "data",
		SourceNamespace: "one", DestinationNamespace: "two",
		Scope: rbdmirror.ScopePool, Mode: rbdmirror.ModeJournal, SourceSite: "alpha", DestinationSite: "beta",
		Timing: rbdmirror.TimingProfile{JournalPolling: true}, NoInitialDaemons: true,
	})
	if err != nil || opt != want {
		t.Fatalf("RBD config differs: %v", err)
	}
	fs, err := DecodeCephFSMirror([]byte(`{"Version":1,"Source":"west","Destination":"east","SourceFilesystem":"src","DestinationFilesystem":"dst","DestinationSite":"backup","Directories":["/a","/ab"],"DaemonCount":2}`), bindings)
	expected := fsmirror.WithConfig(fsmirror.Config{
		Source: b, Destination: a,
		SourceFilesystem: "src", DestinationFilesystem: "dst", DestinationSite: "backup",
		Directories: []string{"/a", "/ab"}, DaemonCount: 2,
	})
	if err != nil || !reflect.DeepEqual(fs, expected) {
		t.Fatalf("CephFS config differs: %v", err)
	}
	bindings.OriginalProcessClientFactories = map[string]func(context.Context) (*mobycl.Client, error){
		"observer": func(context.Context) (*mobycl.Client, error) {
			t.Fatal("factory invoked at decode")
			return nil, nil
		},
	}
	if _, err := DecodeCephFSMirror([]byte(`{"Version":1,"Source":"east","Destination":"west","SourceFilesystem":"src","DestinationFilesystem":"dst","Directories":["/"],"NoInitialDaemons":true,"OriginalProcessClientFactory":"observer"}`), bindings); err != nil {
		t.Fatal(err)
	}
	if _, err := rbdmirror.Run(t.Context(), "unused", opt, want); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("duplicate RBD config: %v", err)
	}
	if _, err := fsmirror.Run(t.Context(), "unused", fs, expected); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("duplicate CephFS config: %v", err)
	}
}

// The mirror example files name clusters that already hold the default pool or
// filesystem. They stand for a Go configuration that gives only the clusters,
// the resources and the observer, with its defaults written out.
func TestMirrorExampleSettings(t *testing.T) {
	a, b := new(ceph.Container), new(ceph.Container)
	observer := func(context.Context) (*mobycl.Client, error) { return nil, errors.New("unused") }
	bindings := MirrorBindings{
		Clusters:                       map[string]*ceph.Container{"east": a, "west": b},
		OriginalProcessClientFactories: map[string]func(context.Context) (*mobycl.Client, error){"observer": observer},
	}
	wantRBD := rbdmirror.WithConfig(rbdmirror.Config{
		Source: a, Destination: b, Pool: "tc-rbd-mirror",
		Scope: rbdmirror.ScopeImage, Mode: rbdmirror.ModeSnapshot, DaemonCount: 1,
	})
	// A function is never deeply equal to another, so the CephFS options are
	// compared as text, which holds the address of each pointer and function.
	wantFS := fmt.Sprintf("%#v", fsmirror.WithConfig(fsmirror.Config{
		Source: a, Destination: b, SourceFilesystem: "tc-cephfs", DestinationFilesystem: "tc-cephfs",
		Directories: []string{"/federation"}, DaemonCount: 1, OriginalProcessClientFactory: observer,
	}))
	for _, suffix := range []string{".json", ".fixture.json", ".fixture.yaml"} {
		if got, err := DecodeRBDMirror(readFile(t, "examples/rbd-mirror"+suffix), bindings); err != nil || got != wantRBD {
			t.Errorf("rbd-mirror%s: %v, settings %+v, want %+v", suffix, err, got, wantRBD)
		}
		got, err := DecodeCephFSMirror(readFile(t, "examples/cephfs-mirror"+suffix), bindings)
		if text := fmt.Sprintf("%#v", got); err != nil || text != wantFS {
			t.Errorf("cephfs-mirror%s: %v, settings %s, want %s", suffix, err, text, wantFS)
		}
	}
}

func TestMirrorRefusals(t *testing.T) {
	a := new(ceph.Container)
	b := MirrorBindings{Clusters: map[string]*ceph.Container{"east": a, "west": {}, "private": a}}
	const pair = `"Version":1,"Source":"east","Destination":"west",`
	const fs = pair + `"SourceFilesystem":"s","DestinationFilesystem":"d",`
	const pool = pair + `"Pool":"data",`
	for _, tc := range []struct{ kind, input, field string }{
		{"rbd", `"Future":"private","Version":2`, "Version"},
		{"rbd", `"Version":1,"Source":"east","Destination":"private","Pool":"p"`, "Destination"},
		{"rbd", pool + `"Scope":"pool","Mode":"snapshot"`, "Mode"},
		{"rbd", pool + `"Scope":"private"`, "Scope"},
		{"rbd", pool + `"Timing":{"JournalPolling":true}`, "Timing.JournalPolling"},
		{"rbd", pool + `"DestinationSite":"source"`, "DestinationSite"},
		{"rbd", pool + `"SourceNamespace":"private/"`, "SourceNamespace"},
		{"rbd", pool + `"NoInitialDaemons":true,"DaemonCount":1`, "DaemonCount"},
		{"rbd", pool + `"Mode":"journal","Mode":"private"`, "Mode"},
		{"fs", `"Version":1,"Source":"missing-private","Destination":"west"`, "Source"},
		{"fs", fs + `"Directories":["/private","/x/../private/y"]`, "Directories[1]"},
		{"fs", fs + `"Directories":["private"]`, "Directories[0]"},
		{"fs", fs + `"Directories":[],"NoInitialDaemons":true`, "Directories"},
		{"fs", fs + `"Directories":["/"],"OriginalProcessClientFactory":"private"`, "OriginalProcessClientFactory"},
		{"fs", fs + `"Directories":["/"],"DaemonCount":2,"NoInitialDaemons":true`, "DaemonCount"},
	} {
		data := []byte("{" + tc.input + "}")
		var err error
		if tc.kind == "fs" {
			_, err = DecodeCephFSMirror(data, b)
		} else {
			_, err = DecodeRBDMirror(data, b)
		}
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$."+tc.field) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s: %v", tc.field, err)
		}
	}
}
