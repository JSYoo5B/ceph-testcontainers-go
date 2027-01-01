package rbd

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestRBDResourceValidationDoesNotExecuteCommands(t *testing.T) {
	for _, name := range []string{"", "--option", ".private", "with space", "pool/ns", "ns\n", strings.Repeat("a", 129)} {
		control := newRBDTestControl()
		cluster := rbdTestCluster(control)
		if err := initPool(t.Context(), cluster, name); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("invalid pool %q: %v", name, err)
		}
		if _, err := listNamespaces(t.Context(), cluster, name); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("invalid listing pool %q: %v", name, err)
		}
		if _, err := createNamespace(t.Context(), cluster, name, "blue"); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("invalid namespace pool %q: %v", name, err)
		}
		if _, err := createNamespace(t.Context(), cluster, "images", name); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("invalid namespace %q: %v", name, err)
		}
		if len(control.calls) != 0 {
			t.Fatalf("invalid names executed commands: %v", control.calls)
		}
	}
}

func TestRBDPoolPreflightRejectsUnsafeMetadata(t *testing.T) {
	for _, scenario := range []string{"missing", "erasure", "foreign application", "mixed applications", "missing ID", "invalid map"} {
		t.Run(scenario, func(t *testing.T) {
			control := newRBDTestControl()
			switch scenario {
			case "missing":
				control.poolName = "other"
			case "erasure":
				control.poolType = 3
			case "foreign application":
				control.apps = map[string]json.RawMessage{"cephfs": json.RawMessage(`{}`)}
			case "mixed applications":
				control.apps["rados"] = json.RawMessage(`{}`)
			case "missing ID":
				control.poolID = nil
			case "invalid map":
				control.mapOverride = `{"pools":null}`
			}
			if err := initPool(t.Context(), rbdTestCluster(control), "images"); err == nil || errors.Is(err, ceph.ErrInvalidRequest) != (scenario != "invalid map") {
				t.Fatalf("metadata admission: %v", err)
			}
			if !slices.Equal(control.calls, []string{"ceph osd dump --format json"}) {
				t.Fatalf("unsafe metadata executed mutations: %v", control.calls)
			}
		})
	}
}

func TestRBDPoolInitVerifiesActualNativeInitialization(t *testing.T) {
	for _, scenario := range []string{"success", "no trash object", "unfinished Quincy validation", "CLI failure", "false CLI success", "missing native object", "unfinished validation", "unreadable trash object"} {
		t.Run(scenario, func(t *testing.T) {
			control := newRBDTestControl()
			control.apps = map[string]json.RawMessage{}
			control.trash = false
			switch scenario {
			case "CLI failure":
				control.fail = "rbd pool init --pool images"
			case "false CLI success":
				control.ignoreInit = true
			case "missing native object":
				control.skipTrash = true
			case "no trash object": // Reef 18.2.0 to 18.2.4
				control.version, control.skipTrash, control.info = "18.2.2", true, "overwrite validated"
			case "unfinished validation":
				control.version, control.skipTrash, control.info = "18.2.2", true, "validate"
			case "unfinished Quincy validation":
				control.version, control.skipTrash, control.info = "17.2.7", true, "validate"
			case "unreadable trash object":
				// Only a missing object leads to the other proof.
				control.version, control.info, control.fail = "18.2.2", "overwrite validated", "rados --pool images stat rbd_trash"
			}
			cluster := rbdTestCluster(control)
			err := initPool(t.Context(), cluster, "images")
			if (err == nil) != (scenario == "success" || scenario == "no trash object") {
				t.Fatalf("native init verification incorrect: %v", err)
			}
			// A pool left untagged after rbd pool init reported success is a
			// native failure of an admitted request, not a refused request.
			if scenario == "false CLI success" && (!errors.Is(err, ceph.ErrNativeFailure) || errors.Is(err, ceph.ErrInvalidRequest)) {
				t.Fatalf("false CLI success classified as %v", err)
			}
			if err == nil {
				if err := initPool(t.Context(), cluster, "images"); err != nil {
					t.Fatalf("repeat native initialization failed: %v", err)
				}
			}
			for _, call := range control.calls {
				if strings.Contains(call, "--force") || strings.Contains(call, "delete") {
					t.Fatalf("initialization forced application or deleted data: %v", control.calls)
				}
			}
		})
	}
}

func TestRBDNamespaceCreationListingAndNonemptyRemoval(t *testing.T) {
	control := newRBDTestControl()
	control.namespaces["foreign"] = false
	cluster := rbdTestCluster(control)
	ns, err := createNamespace(t.Context(), cluster, "images", "blue")
	if err != nil || ns.Name() != "blue" || ns.PoolName() != "images" {
		t.Fatalf("new namespace failed: ns=%+v err=%v", ns, err)
	}
	copyOfOldNamespace := *ns
	if _, err := createNamespace(t.Context(), cluster, "images", "blue"); err == nil {
		t.Fatal("duplicate namespace accepted")
	}
	if _, err := createNamespace(t.Context(), cluster, "images", "foreign"); err == nil {
		t.Fatal("native foreign namespace accepted")
	}
	names, err := listNamespaces(t.Context(), cluster, "images")
	if err != nil || !slices.Equal(names, []string{"blue", "foreign"}) {
		t.Fatalf("listing lost native namespaces: %v %v", names, err)
	}
	control.namespaces["blue"] = true
	if err := removeNamespace(t.Context(), cluster, ns); err == nil || ns.state.removed {
		t.Fatal("nonempty namespace removed or ownership lost")
	}
	control.namespaces["blue"] = false
	if err := removeNamespace(t.Context(), cluster, ns); err != nil || !ns.state.removed {
		t.Fatal(err)
	}
	calls := len(control.calls)
	if err := removeNamespace(t.Context(), cluster, ns); err != nil || len(control.calls) != calls {
		t.Fatal("successful removal is not idempotent")
	}
	// A copied descriptor still represents the original removed namespace,
	// even if a later API call creates another namespace with the same name.
	replacement, err := createNamespace(t.Context(), cluster, "images", "blue")
	if err != nil {
		t.Fatal(err)
	}
	calls = len(control.calls)
	if err := removeNamespace(t.Context(), cluster, &copyOfOldNamespace); err != nil || len(control.calls) != calls || replacement.state.removed {
		t.Fatal("old copied descriptor mutated a replacement namespace")
	}
	if err := removeNamespace(t.Context(), cluster, replacement); err != nil {
		t.Fatal(err)
	}
	if _, ok := control.namespaces["foreign"]; !ok {
		t.Fatal("foreign namespace was changed")
	}
}

func TestRBDNamespaceOwnershipAndPoolIdentity(t *testing.T) {
	control := newRBDTestControl()
	cluster := rbdTestCluster(control)
	ns, err := createNamespace(t.Context(), cluster, "images", "blue")
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []*Namespace{nil, {}, {owner: cluster, poolName: "images", name: "foreign"}, {owner: testhelper.TestCluster(nil, testhelper.TestConfig{}), state: &rbdNamespaceState{created: true}}} {
		calls := len(control.calls)
		if err := removeNamespace(t.Context(), cluster, invalid); err == nil || len(control.calls) != calls {
			t.Fatal("foreign or unconfirmed descriptor executed native removal")
		}
	}
	*control.poolID = 18
	if err := removeNamespace(t.Context(), cluster, ns); err == nil {
		t.Fatal("replacement native pool identity accepted")
	}
	if _, ok := control.namespaces["blue"]; !ok {
		t.Fatal("replacement pool lost namespace")
	}
}

func TestRBDNamespacePartialCreationAndRemovalRetries(t *testing.T) {
	control := newRBDTestControl()
	cluster := rbdTestCluster(control)
	control.fail = "rbd namespace create --pool images --namespace blue"
	ns, err := createNamespace(t.Context(), cluster, "images", "blue")
	if err == nil || ns == nil || ns.state.created {
		t.Fatal("uncertain namespace creation was reported as confirmed")
	}
	calls := len(control.calls)
	if err := removeNamespace(t.Context(), cluster, ns); err == nil || len(control.calls) != calls {
		t.Fatal("uncertain creation authorized destructive cleanup")
	}
	control.fail = ""
	ns, err = createNamespace(t.Context(), cluster, "images", "blue")
	if err != nil {
		t.Fatal(err)
	}
	control.fail = "rbd namespace remove --pool images --namespace blue"
	if err := removeNamespace(t.Context(), cluster, ns); err == nil || ns.state.removed {
		t.Fatal("failed removal lost retryable ownership")
	}
	// The previous exec response may have failed after Ceph applied removal.
	delete(control.namespaces, "blue")
	control.fail = ""
	if err := removeNamespace(t.Context(), cluster, ns); err != nil || !ns.state.removed {
		t.Fatalf("applied removal did not reconcile on retry: %v", err)
	}
}

func TestRBDNamespaceRejectsUninitializedAndMalformedListing(t *testing.T) {
	for _, scenario := range []string{"no application", "no initialization object", "null listing", "wrong listing type", "empty listing name", "duplicate listing name"} {
		t.Run(scenario, func(t *testing.T) {
			control := newRBDTestControl()
			switch scenario {
			case "no application":
				control.apps = map[string]json.RawMessage{}
			case "no initialization object":
				control.trash = false
			case "null listing":
				control.listOverride = "null"
			case "wrong listing type":
				control.listOverride = `["blue"]`
			case "empty listing name":
				control.listOverride = `[{}]`
			case "duplicate listing name":
				control.listOverride = `[{"name":"blue"},{"name":"blue"}]`
			}
			cluster := rbdTestCluster(control)
			if _, err := listNamespaces(t.Context(), cluster, "images"); err == nil || scenario == "no application" && !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("namespace precondition: %v", err)
			}
			if ns, err := createNamespace(t.Context(), cluster, "images", "blue"); err == nil || ns != nil || scenario == "no application" && !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("namespace creation: %v", err)
			}
		})
	}
}

// TestRBDPoolValidationProvesInitializationOnlyWithoutTrash reads one pool, tagged
// and validated but without rbd_trash, through clients of several releases. An
// image that only places its data in the pool leaves it in this state.
func TestRBDPoolValidationProvesInitializationOnlyWithoutTrash(t *testing.T) {
	for version, accepted := range map[string]bool{
		"17.2.0": true, "17.2.7": true, "17.2.8": false, "17.2.70": false,
		"18.2.0": true, "18.2.2": true, "18.2.4": true,
		"18.2.5": false, "18.2.40": false, "19.2.0": false, "20.2.6": false, "118.2.2": false,
	} {
		control := newRBDTestControl()
		control.version, control.trash, control.info = version, false, "overwrite validated"
		if _, err := listNamespaces(t.Context(), rbdTestCluster(control), "images"); (err == nil) != accepted {
			t.Errorf("client %s: accepted=%v, want %v: %v", version, err == nil, accepted, err)
		}
	}
}

func TestRBDNamespaceStoppedClusterAndMissingControl(t *testing.T) {
	control := newRBDTestControl()
	for reason, cluster := range map[string]*ceph.Container{
		"cluster is terminated":            testhelper.TestCluster(control, testhelper.TestConfig{Closed: true, StartupTimeout: time.Second}),
		"control container is unavailable": testhelper.TestCluster(nil, testhelper.TestConfig{StartupTimeout: time.Second}),
	} {
		owned := &Namespace{owner: cluster, poolName: "images", name: "blue", poolID: *control.poolID, state: &rbdNamespaceState{created: true}}
		for operation, call := range map[string]func() error{
			"initialization":     func() error { return initPool(t.Context(), cluster, "images") },
			"namespace creation": func() error { _, err := createNamespace(t.Context(), cluster, "images", "blue"); return err },
			"namespace listing":  func() error { _, err := listNamespaces(t.Context(), cluster, "images"); return err },
			"namespace removal":  func() error { return removeNamespace(t.Context(), cluster, owned) },
		} {
			if err := call(); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), reason) {
				t.Errorf("%s: %v, want %q", operation, err, reason)
			}
		}
	}
	if len(control.calls) != 0 {
		t.Fatalf("a terminated cluster ran commands: %v", control.calls)
	}
}

func rbdTestCluster(control *rbdTestControl) *ceph.Container {
	return testhelper.TestCluster(control, testhelper.TestConfig{StartupTimeout: time.Second})
}

type rbdTestControl struct {
	testcontainers.Container
	calls                     []string
	poolID                    *int64
	poolName                  string
	poolType                  int
	apps                      map[string]json.RawMessage
	namespaces                map[string]bool // true means native nonempty guard.
	trash                     bool
	ignoreInit, skipTrash     bool
	info                      string // content of rbd_info; "" means no object
	version                   string // Ceph release of the rbd client; "" means 20.2.6
	fail                      string
	mapOverride, listOverride string
	// watchers is the listwatchers output of the image's header.
	watchers            string
	imageInfo, lockInfo string
	missingImage        bool
}

func newRBDTestControl() *rbdTestControl {
	id := int64(17)
	return &rbdTestControl{poolID: &id, poolName: "images", poolType: 1,
		apps: map[string]json.RawMessage{"rbd": json.RawMessage(`{}`)}, trash: true,
		namespaces: make(map[string]bool)}
}

func (control *rbdTestControl) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if args[0] == "ceph" {
		args = append([]string{"ceph"}, args[3:]...)
	}
	call := strings.Join(args, " ")
	control.calls = append(control.calls, call)
	output, code := "", 0
	if call == control.fail {
		output, code = "injected command failure", 1
	} else {
		switch call {
		case "ceph osd dump --format json":
			if control.mapOverride != "" {
				output = control.mapOverride
			} else {
				pool := map[string]any{"pool_name": control.poolName, "type": control.poolType, "application_metadata": control.apps}
				if control.poolID != nil {
					pool["pool"] = *control.poolID
				}
				data, _ := json.Marshal(map[string]any{"pools": []any{pool}})
				output = string(data)
			}
		case "rbd pool init --pool images":
			if !control.ignoreInit {
				control.apps["rbd"] = json.RawMessage(`{}`)
				control.trash = !control.skipTrash
			}
		case "rados --pool images stat rbd_trash":
			if !control.trash {
				output, code = "error stat-ing images/rbd_trash: (2) No such file or directory", 1
			}
		case "rbd --version":
			output = "ceph version " + cmp.Or(control.version, "20.2.6") + " (0123456789abcdef) release (stable)\n"
		case "rados --pool images get rbd_info -":
			if output = control.info; output == "" {
				output, code = "error getting images/rbd_info: (2) No such file or directory", 1
			}
		case "rbd namespace list --pool images --format json":
			if control.listOverride != "" {
				output = control.listOverride
			} else {
				entries := make([]map[string]string, 0, len(control.namespaces))
				for name := range control.namespaces {
					entries = append(entries, map[string]string{"name": name})
				}
				data, _ := json.Marshal(entries)
				output = string(data)
			}
		case "rbd namespace create --pool images --namespace blue":
			control.namespaces["blue"] = false
		case "rbd namespace remove --pool images --namespace blue":
			if control.namespaces["blue"] {
				output, code = "namespace contains images", 16
			} else {
				delete(control.namespaces, "blue")
			}
		case "rados --pool images listwatchers rbd_header.abc":
			output = control.watchers
		case "rbd info --pool images --image disk --format json":
			switch {
			case control.missingImage:
				output, code = "rbd: error opening image disk: (2) No such file or directory", 2
			case control.imageInfo != "":
				output = control.imageInfo
			default:
				output = `{"format":2,"id":"abc"}`
			}
		case "rados --pool images --format json lock info rbd_header.abc rbd_lock":
			output = `{"name":"rbd_lock","type":"none","tag":"","lockers":[]}`
			if control.lockInfo != "" {
				output = control.lockInfo
			}
		default:
			output, code = fmt.Sprintf("unexpected test command: %s", call), 1
		}
	}
	var stream bytes.Buffer
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	if code != 0 {
		header[0] = byte(stdcopy.Stderr)
	}
	binary.BigEndian.PutUint32(header[4:], uint32(len(output)))
	stream.Write(header[:])
	stream.WriteString(output)
	return code, &stream, nil
}

func TestEntryPointsRejectMissingCluster(t *testing.T) {
	ctx := t.Context()
	if err := InitPool(ctx, nil, "rbd"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil cluster initialized a pool: %v", err)
	}
	if _, err := CreateNamespace(ctx, nil, "rbd", "ns"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil cluster created a namespace: %v", err)
	}
	if _, err := ListNamespaces(ctx, nil, "rbd"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil cluster listed namespaces: %v", err)
	}
	if err := RemoveNamespace(ctx, nil, nil); !errors.Is(err, ceph.ErrInvalidRequest) { //nolint:staticcheck // the deprecated function keeps its tests
		t.Fatalf("nil cluster removed a namespace: %v", err)
	}
	if err := (*Namespace)(nil).Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil namespace removal: %v", err)
	}
}

// TestNamespaceRemoveTakesItsOwnerAndRefusesForeignHandles removes a
// namespace through Namespace.Remove and through the deprecated
// RemoveNamespace, and refuses foreign or unconfirmed handles through both
// with an invalid request and no native command.
func TestNamespaceRemoveTakesItsOwnerAndRefusesForeignHandles(t *testing.T) {
	control := newRBDTestControl()
	cluster := rbdTestCluster(control)
	other := rbdTestCluster(newRBDTestControl())
	blue, err := createNamespace(t.Context(), cluster, "images", "blue")
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := createNamespace(t.Context(), other, "images", "blue")
	if err != nil {
		t.Fatal(err)
	}
	unconfirmed := &Namespace{owner: cluster, poolName: "images", name: "blue", state: &rbdNamespaceState{}}
	for name, remove := range map[string]func(*Namespace) error{
		"Namespace.Remove": func(ns *Namespace) error { return ns.Remove(t.Context()) },
		"RemoveNamespace":  func(ns *Namespace) error { return RemoveNamespace(t.Context(), cluster, ns) }, //nolint:staticcheck // the deprecated function keeps its tests
	} {
		for _, ns := range []*Namespace{unconfirmed, {}} {
			calls := len(control.calls)
			if err := remove(ns); !errors.Is(err, ceph.ErrInvalidRequest) || len(control.calls) != calls {
				t.Fatalf("%s: unconfirmed namespace: %v", name, err)
			}
		}
	}
	calls := len(control.calls)
	if err := RemoveNamespace(t.Context(), cluster, foreign); !errors.Is(err, ceph.ErrInvalidRequest) || len(control.calls) != calls { //nolint:staticcheck // the deprecated function keeps its tests
		t.Fatalf("RemoveNamespace removed another cluster's namespace: %v", err)
	}
	if err := blue.Remove(t.Context()); err != nil || !blue.state.removed {
		t.Fatalf("Namespace.Remove: %v", err)
	}
	if _, ok := control.namespaces["blue"]; ok {
		t.Fatal("Namespace.Remove left the native namespace")
	}
	if err := foreign.Remove(t.Context()); err != nil || !foreign.state.removed {
		t.Fatalf("Namespace.Remove on its own cluster: %v", err)
	}
	again, err := createNamespace(t.Context(), cluster, "images", "blue")
	if err != nil {
		t.Fatal(err)
	}
	if err := RemoveNamespace(t.Context(), cluster, again); err != nil || !again.state.removed { //nolint:staticcheck // the deprecated function keeps its tests
		t.Fatalf("RemoveNamespace: %v", err)
	}
}
