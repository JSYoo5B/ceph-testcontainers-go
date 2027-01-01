package rgw

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

type rgwAdminResponse struct {
	stopped    bool
	launchExit int
	data       string
	code       int
	err        error
}

type rgwAdminTestContainer struct {
	testcontainers.Container
	id        string
	responses []rgwAdminResponse
	calls     [][]string
	// limits holds the supervisor's own stop limit, in seconds, of each
	// supervised call in calls.
	limits []string
	// signals holds the deadline signal that each supervised call asked
	// its supervisor for, "" for none.
	signals []string
	// stopped makes State report an exited container; paused and restarting
	// report a container whose Running flag stays true but refuses Exec.
	stopped, paused, restarting bool
	// onExec, when set, runs in each radosgw-admin invocation before it
	// answers.
	onExec         func()
	stopFailures   int
	supervisorExit int
}

func (ctr *rgwAdminTestContainer) GetContainerID() string { return ctr.id }

func (ctr *rgwAdminTestContainer) State(context.Context) (*container.State, error) {
	return &container.State{Running: !ctr.stopped, Paused: ctr.paused, Restarting: ctr.restarting}, nil
}

func (ctr *rgwAdminTestContainer) Exec(_ context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if gwtest.IsCancel(args) {
		if ctr.stopFailures > 0 {
			ctr.stopFailures--
			return 0, nil, errors.New("engine unavailable during stop")
		}
		return 0, nil, nil
	}
	original := args
	if len(args) > 6 && args[0] == "python3" && args[2] == supervised.Script {
		if ctr.supervisorExit != 0 {
			return ctr.supervisorExit, nil, nil
		}
		ctr.limits = append(ctr.limits, args[5])
		options := tcexec.NewProcessOptions(nil)
		for _, opt := range opts {
			opt.Apply(options)
		}
		signal := ""
		for _, variable := range options.ExecConfig.Env {
			if value, ok := strings.CutPrefix(variable, "TC_SUPERVISED_DEADLINE_SIGNAL="); ok {
				signal = value
			}
		}
		ctr.signals = append(ctr.signals, signal)
	}
	args = gwtest.Argv(args)
	if ctr.onExec != nil {
		ctr.onExec()
	}
	ctr.calls = append(ctr.calls, slices.Clone(args))
	if len(ctr.responses) == 0 {
		return 1, nil, errors.New("unexpected radosgw-admin invocation")
	}
	response := ctr.responses[0]
	ctr.responses = ctr.responses[1:]
	if response.launchExit != 0 {
		return response.launchExit, nil, nil
	}
	if response.err != nil {
		return 0, nil, response.err
	}
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	if response.code != 0 {
		header[0] = byte(stdcopy.Stderr)
	}
	binary.BigEndian.PutUint32(header[4:], uint32(len(response.data)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.WriteString(response.data)
	return gwtest.Reply(original, response.code, &stream, response.stopped)
}

func TestAdminRequiresPythonOnlyAtCommandDispatch(t *testing.T) {
	for _, code := range []int{127, supervised.PythonCapabilityExit} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			gateway, ctr := newRGWAdminTestGateway(Config{})
			ctr.supervisorExit = code
			_, err := gateway.Admin(t.Context(), "user", "list")
			var capability *ceph.OperationError
			if !errors.Is(err, ceph.ErrImageCapability) || !errors.As(err, &capability) || capability.Capability != "python3" ||
				len(ctr.calls) != 0 {
				t.Fatalf("unsupported Python runtime: calls=%v, error=%v", ctr.calls, err)
			}
		})
	}
}

func newRGWAdminTestGateway(config Config, responses ...rgwAdminResponse) (*Gateway, *rgwAdminTestContainer) {
	if config.Name == "" {
		config.Name = "default"
	}
	ctr := &rgwAdminTestContainer{id: "gateway", responses: responses}
	owner := testCluster(nil, testhelper.TestConfig{}, map[string]testcontainers.Container{rgwServiceName(config): ctr})
	return registerTestGateway(testGateway(owner, ctr, config)), ctr
}

func TestRGWAdminPreservesDeclaredScopeAndConnection(t *testing.T) {
	config := Config{Name: "named", Realm: "realm-a", Zonegroup: "group-a", Zone: "zone-a"}
	gateway, ctr := newRGWAdminTestGateway(config, rgwAdminResponse{data: `{"native":true}`})
	if _, err := gateway.Admin(t.Context(), "zone", "get"); err != nil {
		t.Fatal(err)
	}
	want := []string{"radosgw-admin", "--debug-objecter=0/20", "--log-max-recent=10000", "--conf", "/etc/ceph/ceph.conf", "--keyring", "/etc/ceph/ceph.client.admin.keyring",
		"--rgw-realm", "realm-a", "--rgw-zonegroup", "group-a", "--rgw-zone", "zone-a", "--osd-pool-default-pg-num", "1", "--osd-pool-default-pgp-num", "0",
		"--format", "json", "zone", "get"}
	if !slices.Equal(ctr.calls[0], want) {
		t.Fatalf("gateway CLI scope changed: %v", ctr.calls[0])
	}
	for _, override := range []string{"--rgw-zone=foreign", "--rgw_zone", "--zone-id", "--zonegroup-id=x", "--realm-id", "--conf", "--mon_host=x", "--keyring", "--key-file", "-c/tmp/other.conf", "-m", "-nclient.foreign", "-ksecret"} {
		if _, err := gateway.Admin(t.Context(), "user", "list", override); !errors.Is(err, ceph.ErrInvalidRequest) || len(ctr.calls) != 1 {
			t.Fatalf("scope override %q: %v after %d commands", override, err, len(ctr.calls))
		}
	}
	if _, err := gateway.Admin(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("empty operation: %v", err)
	}
	if _, err := gateway.Admin(t.Context(), "user", "list", "bad\nargument"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("control character: %v", err)
	}
}

func TestRGWAdminRunsWithoutTheClusterMutex(t *testing.T) {
	gateway, ctr := newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: `{}`})
	cluster := gwbase.Of(gateway).Cluster()
	ctr.onExec = func() {
		if !testhelper.TestState(cluster).Mutex.TryLock() {
			t.Error("Admin held the cluster mutex while radosgw-admin ran")
			return
		}
		servicehook.Unlock(cluster)
	}
	if _, err := gateway.Admin(t.Context(), "zone", "get"); err != nil {
		t.Fatal(err)
	}
	if len(ctr.calls) != 1 {
		t.Fatalf("calls = %v", ctr.calls)
	}
}

func TestRGWAdminAfterConcurrentRemovalFailsClassified(t *testing.T) {
	gateway, ctr := newRGWAdminTestGateway(Config{}, rgwAdminResponse{err: errors.New("container is gone")})
	cluster := gwbase.Of(gateway).Cluster()
	// Remove replaces the service between admission and the command; the
	// command then reaches a container that is gone.
	ctr.onExec = func() {
		servicehook.Lock(cluster)
		servicehook.DeleteService(cluster, "rgw")
		servicehook.Unlock(cluster)
	}
	_, err := gateway.Admin(t.Context(), "zone", "get")
	var operation *ceph.OperationError
	if err == nil || !errors.As(err, &operation) {
		t.Fatalf("Admin after removal = %v, want a classified error", err)
	}
	if _, err := gateway.Admin(t.Context(), "zone", "get"); !errors.Is(err, ceph.ErrInvalidRequest) || len(ctr.calls) != 1 {
		t.Fatalf("Admin of a removed gateway = %v (calls %d), want ErrInvalidRequest before the CLI", err, len(ctr.calls))
	}
}

func TestRGWAdminRedactsNativeFailuresAndPreservesCancellation(t *testing.T) {
	gateway, _ := newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: "PRIVATE-ACCESS PRIVATE-SECRET", code: 1})
	if _, err := gateway.Admin(t.Context(), "user", "info", "--uid", "test-user"); err == nil || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatalf("native failure was not redacted: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	gateway, _ = newRGWAdminTestGateway(Config{}, rgwAdminResponse{err: errors.New("PRIVATE-SECRET transport failure")})
	if _, err := gateway.Admin(ctx, "user", "list"); !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatalf("cancellation lost or secret exposed: %v", err)
	}
}

func TestRGWUserCreationRejectsExistingIdentityAndKeepsPartialCapsFailure(t *testing.T) {
	gateway, ctr := newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: `["test-user"]`})
	if user, err := gateway.CreateUser(t.Context(), UserConfig{ID: "test-user"}); err == nil || user != nil || len(ctr.calls) != 1 {
		t.Fatal("existing RGW user could be adopted or changed")
	}
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	gateway, ctr = newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: `[]`}, rgwAdminResponse{data: native}, rgwAdminResponse{data: "PRIVATE-SECRET cap failure", code: 1})
	user, err := gateway.CreateUser(t.Context(), UserConfig{ID: "test-user", AdminCaps: "users=read;usage=read"})
	if err == nil || user == nil || !user.base().State.Created || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatal("caps failure lost the created owned user or exposed credentials")
	}
	key, secret, err := user.CreationKey().Credentials()
	if err != nil || key != "PRIVATE-ACCESS" || secret != "PRIVATE-SECRET" {
		t.Fatal("partial successful creation lost generated credentials")
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d", "%t", "%10.3f"} {
		if value := fmt.Sprintf(format, user); strings.Contains(value, "PRIVATE") {
			t.Fatalf("formatted handle leaked secret: %s", value)
		}
	}
	for _, args := range ctr.calls {
		if slices.Contains(args, "--admin") || slices.Contains(args, "--system") {
			t.Fatal("ordinary user acquired global admin or system permissions")
		}
	}
	ctr.responses = []rgwAdminResponse{{data: `["test-user"]`}, {data: native}, {}, {data: `[]`}}
	if err := user.Remove(t.Context()); err != nil || !user.base().State.Removed {
		t.Fatal("capability setup failure prevented removing a confirmed owned identity")
	}
}

func TestUnconfirmedUserRemovalWaitsForCreateAndProvesAbsence(t *testing.T) {
	gateway, ctr := newRGWAdminTestGateway(Config{Zone: "owned-zone"},
		rgwAdminResponse{data: `[]`}, rgwAdminResponse{err: errors.New("lost create reply")},
		rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: `[]`})
	ctr.stopFailures = 2 // the first stop and the first Remove cannot confirm it
	user, err := gateway.CreateUser(t.Context(), UserConfig{ID: "test-user"})
	var unstopped *ceph.NativeCommandUnstoppedError
	if !errors.As(err, &unstopped) || user == nil {
		t.Fatalf("CreateUser = %v, %v", user, err)
	}
	if err := user.Remove(t.Context()); err == nil || len(ctr.calls) != 2 {
		t.Fatalf("inspected identity before create stopped: %v, %v", err, ctr.calls)
	}
	if err := user.Remove(t.Context()); err == nil || len(ctr.calls) != 3 || user.base().State.Removed {
		t.Fatalf("present identity was accepted or changed: %v, %v", err, ctr.calls)
	}
	if err := user.Remove(t.Context()); err != nil || !user.base().State.Removed || len(ctr.calls) != 4 {
		t.Fatalf("absent identity did not settle: %v, %v", err, ctr.calls)
	}
	for _, args := range ctr.calls[2:] {
		if !slices.Equal(args, ctr.calls[0]) {
			t.Fatalf("cleanup issued more than the original scoped user list: %v", args)
		}
	}
	if err := user.Remove(t.Context()); err != nil || len(ctr.calls) != 4 {
		t.Fatalf("settled removal repeated a command: %v", err)
	}
}

func TestRGWCreationWithoutConfirmedKeysCannotAdoptNativeIdentity(t *testing.T) {
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	for _, test := range []struct{ name, output string }{
		{"truncated", `{"user_id":"test-user","keys":[{"secret_key":"PRIVATE-SECRET"`},
		{"malformed policy", strings.Replace(native, `"suspended":0`, `"suspended":"PRIVATE-SECRET"`, 1)},
		{"missing keys", strings.Replace(native, `"keys":[{"access_key":"PRIVATE-ACCESS","secret_key":"PRIVATE-SECRET"}]`, `"keys":[]`, 1)},
		{"missing secret", rgwAdminFixture("test-user", "", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})},
	} {
		t.Run(test.name, func(t *testing.T) {
			gateway, ctr := newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: `[]`}, rgwAdminResponse{data: test.output}, rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native})
			user, err := gateway.CreateUser(t.Context(), UserConfig{ID: "test-user"})
			if err == nil || user == nil || !user.base().State.Created || strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("unconfirmed successful native creation lost its partial handle or exposed keys")
			}
			if access, secret, err := user.CreationKey().Credentials(); err == nil || access != "" || secret != "" {
				t.Fatal("incomplete native result exposed unconfirmed credentials")
			}
			if _, err := user.Info(t.Context()); err == nil || len(ctr.calls) != 2 {
				t.Fatal("unconfirmed handle adopted credentials from a later native query")
			}
			if err := user.Remove(t.Context()); err == nil || len(ctr.calls) != 3 || !slices.Equal(ctr.calls[2][len(ctr.calls[2])-2:], []string{"user", "list"}) {
				t.Fatal("unconfirmed handle attempted native identity removal")
			}
			if data, err := gateway.Admin(t.Context(), "user", "info", "--uid", user.ID()); err != nil || string(data) != native {
				t.Fatal("explicit native inspection was unavailable for a partial creation")
			}
		})
	}
}

func TestRGWOwnedUserGuardsClusterScopeAndReplacedKeys(t *testing.T) {
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	gateway, ctr := newRGWAdminTestGateway(Config{Realm: "a", Zonegroup: "b", Zone: "c"}, rgwAdminResponse{data: native})
	user := rgwAdminOwnedTestUser(gateway)
	foreign := editedUser(user, func(u *gwbase.User) {
		u.Origin = testOrigin(testCluster(nil, testhelper.TestConfig{}, nil), Config{Realm: "a", Zonegroup: "b", Zone: "c"})
	})
	if err := foreign.Suspend(t.Context(), true); err == nil || len(ctr.calls) != 0 {
		t.Fatal("a handle whose cluster has no gateway reached native mutation")
	}
	foreign = editedUser(user, func(u *gwbase.User) {
		u.Origin = testOrigin(gateway.base().Cluster(), Config{Realm: "a", Zonegroup: "b", Zone: "other"})
	})
	if err := foreign.SetQuota(t.Context(), Quota{}); err == nil || len(ctr.calls) != 0 {
		t.Fatal("a handle whose scope has no gateway reached native mutation")
	}
	foreign = editedUser(user, func(u *gwbase.User) { u.Creation = &gwbase.Key{AccessKey: "PRIVATE-ACCESS", SecretKey: "REPLACED"} })
	if err := foreign.Suspend(t.Context(), true); err == nil || len(ctr.calls) != 1 {
		t.Fatal("replaced native credentials allowed a user mutation")
	}

	// Ownership belongs to the Ceph scope: once the creating gateway is
	// removed, the handle runs through a replacement in the same scope.
	replacement := &rgwAdminTestContainer{id: "replacement", responses: []rgwAdminResponse{{data: native}}}
	testhelper.TestRecordService(gateway.base().Cluster(), "rgw:replacement", replacement)
	delete(gateways(gateway.base().Cluster()).byName, gateway.config.Name)
	registerTestGateway(testGateway(gateway.base().Cluster(), replacement, Config{Name: "replacement", Realm: "a", Zonegroup: "b", Zone: "c"}))
	if info, err := user.Info(t.Context()); err != nil || info.ID != user.ID() || len(replacement.calls) != 1 {
		t.Fatal("same-scope replacement gateway could not use an owned identity")
	}
}

// A stopped, paused or restarting gateway, or one whose startup failed after
// its container was published, stays registered. The handle skips it for an
// executable gateway in the same scope, and refuses before any command when
// none of them accepts Exec.
func TestRGWHandleSkipsUnexecutableGatewaysInItsScope(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*rgwAdminTestContainer)
	}{
		{"stopped", func(c *rgwAdminTestContainer) { c.stopped = true }},
		{"paused", func(c *rgwAdminTestContainer) { c.paused = true }},
		{"restarting", func(c *rgwAdminTestContainer) { c.restarting = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
			scope := Config{Realm: "a", Zonegroup: "b", Zone: "c"}
			first, firstCtr := newRGWAdminTestGateway(Config{Name: "a-first", Realm: "a", Zonegroup: "b", Zone: "c"}, rgwAdminResponse{data: native})
			tc.set(firstCtr)
			second := &rgwAdminTestContainer{id: "second", responses: []rgwAdminResponse{{data: native}}}
			testhelper.TestRecordService(first.base().Cluster(), rgwServiceName(Config{Name: "b-second"}), second)
			registerTestGateway(testGateway(first.base().Cluster(), second, Config{Name: "b-second", Realm: scope.Realm, Zonegroup: scope.Zonegroup, Zone: scope.Zone}))
			user := rgwAdminOwnedTestUser(first)
			if info, err := user.Info(t.Context()); err != nil || info.ID != user.ID() {
				t.Fatalf("the executable same-scope gateway did not serve the handle: %v", err)
			}
			if len(firstCtr.calls) != 0 || len(second.calls) != 1 {
				t.Fatalf("calls: first=%d second=%d, want 0 and 1", len(firstCtr.calls), len(second.calls))
			}

			tc.set(second)
			err := user.Suspend(t.Context(), true)
			if err == nil || !strings.Contains(err.Error(), "no RGW gateway that accepts commands") || !strings.Contains(err.Error(), "a-first, b-second") {
				t.Fatalf("no executable gateway: got %v", err)
			}
			if errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatal("an unexecutable gateway is a state failure, not an invalid handle")
			}
			if len(firstCtr.calls) != 0 || len(second.calls) != 1 {
				t.Fatal("a mutation reached an unexecutable gateway")
			}
		})
	}
}

func TestRGWQuotaUsesByteLimitsAndVerifiesReadback(t *testing.T) {
	old := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	quota := Quota{Enabled: true, MaxSizeBytes: 1048576, MaxObjects: 12}
	updated := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, quota)
	partial := quota
	partial.Enabled = false
	interim := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, partial)
	gateway, ctr := newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: old}, rgwAdminResponse{}, rgwAdminResponse{data: interim}, rgwAdminResponse{}, rgwAdminResponse{data: updated})
	user := rgwAdminOwnedTestUser(gateway)
	if err := user.SetQuota(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	lastArgs := ctr.calls[1][len(ctr.calls[1])-12:]
	want := []string{"quota", "set", "--quota-scope", "user", "--uid", "test-user", "--max-size", "1048576B", "--max-objects", "12"}
	if !slices.Equal(lastArgs[len(lastArgs)-len(want):], want) || !slices.Contains(ctr.calls[3], "enable") {
		t.Fatalf("incorrect quota units or activation: %v", ctr.calls)
	}
	if err := user.SetQuota(t.Context(), Quota{MaxSizeBytes: -2}); !errors.Is(err, ceph.ErrInvalidRequest) || len(ctr.calls) != 5 {
		t.Fatal("invalid quota reached native mutation")
	}
	gateway, _ = newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: old}, rgwAdminResponse{}, rgwAdminResponse{data: interim}, rgwAdminResponse{}, rgwAdminResponse{data: old})
	if err := rgwAdminOwnedTestUser(gateway).SetQuota(t.Context(), quota); err == nil {
		t.Fatal("stale quota readback was accepted")
	}
}

func TestUserQuotaDisablesBeforeReplacingLimits(t *testing.T) {
	q := Quota{Enabled: true, MaxObjects: 5}
	doc := func(q Quota) rgwAdminResponse {
		return rgwAdminResponse{data: rgwAdminFixture("test-user", "PRIVATE-SECRET", false, q)}
	}
	first := doc(q)
	q.Enabled = false
	gateway, ctr := newRGWAdminTestGateway(Config{}, first, rgwAdminResponse{}, doc(q), rgwAdminResponse{}, doc(Quota{}))
	if err := rgwAdminOwnedTestUser(gateway).SetQuota(t.Context(), Quota{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ctr.calls[1], "disable") || slices.Contains(ctr.calls[1], "--max-objects") || !slices.Contains(ctr.calls[3], "set") {
		t.Fatal("new limits exposed before disable")
	}
}

func TestRGWQuotaRejectsUnalignedBytesBeforeNativeCommands(t *testing.T) {
	gateway, ctr := newRGWAdminTestGateway(Config{})
	user := rgwAdminOwnedTestUser(gateway)
	for name, set := range map[string]func(context.Context, Quota) error{
		"user": user.SetQuota, "bucket": user.SetBucketQuota,
	} {
		t.Run(name, func(t *testing.T) {
			for _, quota := range []Quota{{Enabled: true, MaxSizeBytes: 1025, MaxObjects: 8}, {MaxSizeBytes: -2}, {MaxObjects: -2}} {
				err := set(t.Context(), quota)
				if !errors.Is(err, ceph.ErrInvalidRequest) || len(ctr.calls) != 0 {
					t.Fatalf("quota %+v returned %v and issued %d native commands", quota, err, len(ctr.calls))
				}
			}
		})
	}
}

func TestRGWRemovalRetainsUserOnFailureAndNeverPurgesData(t *testing.T) {
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	gateway, ctr := newRGWAdminTestGateway(Config{},
		rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native}, rgwAdminResponse{data: "user still owns buckets PRIVATE-SECRET", code: 1}, rgwAdminResponse{data: `["test-user"]`},
		rgwAdminResponse{data: native}, rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native}, rgwAdminResponse{}, rgwAdminResponse{data: `[]`})
	user := rgwAdminOwnedTestUser(gateway)
	if err := user.Remove(t.Context()); err == nil || user.base().State.Removed {
		t.Fatal("failed user removal lost its handle")
	}
	if _, err := user.Info(t.Context()); err != nil {
		t.Fatal("failed removal prevented further native inspection")
	}
	if err := user.Remove(t.Context()); err != nil || !user.base().State.Removed {
		t.Fatal("empty owned user could not be removed")
	}
	if err := user.Remove(t.Context()); err != nil || len(ctr.calls) != 9 {
		t.Fatal("repeat removal was not idempotent")
	}
	for _, args := range ctr.calls {
		if slices.Contains(args, "--purge-data") || slices.Contains(args, "--purge-objects") {
			t.Fatal("identity cleanup purged caller-owned objects")
		}
	}
}

func TestRGWRemovalHandlesLostReplyAndSharedHandleCopies(t *testing.T) {
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	gateway, ctr := newRGWAdminTestGateway(Config{},
		rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native}, rgwAdminResponse{err: errors.New("reply lost after native removal")}, rgwAdminResponse{data: `[]`})
	user := rgwAdminOwnedTestUser(gateway)
	copy := *user
	if err := (&copy).Remove(t.Context()); err != nil || !user.base().State.Removed {
		t.Fatal("native removal with lost reply did not reconcile absence across handle copies")
	}
	if err := user.Remove(t.Context()); err != nil || len(ctr.calls) != 4 {
		t.Fatal("original handle retried a removal already completed through a copy")
	}
	if _, err := user.Info(t.Context()); err == nil || len(ctr.calls) != 4 {
		t.Fatal("copied-handle removal did not prevent subsequent policy operations")
	}
	// A prior unknown outcome may be resolved by the next retry's first listing.
	gateway, ctr = newRGWAdminTestGateway(Config{}, rgwAdminResponse{data: `[]`})
	if err := rgwAdminOwnedTestUser(gateway).Remove(t.Context()); err != nil || len(ctr.calls) != 1 {
		t.Fatal("retry did not accept a confirmed absent owned user")
	}
}

// The native decoder half of this test is in gwbase
// (TestDecodeUserAcceptsModernAndLegacyLimits).
func TestRGWUserConfigRejectsInvalidIdentityAndCapabilities(t *testing.T) {
	for _, config := range []UserConfig{{ID: "--foreign"}, {DisplayName: "bad\nname"}, {AdminCaps: "users=admin"}, {AdminCaps: "--admin=*"}, {AdminCaps: "users="}} {
		if _, err := normalizeRGWUserConfig(config); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("invalid user configuration %v: %v", config, err)
		}
	}
}

func TestRGWRemovalWaitsForUnstoppedDeletion(t *testing.T) {
	for _, present := range []bool{false, true} {
		t.Run(fmt.Sprintf("present after settle=%t", present), func(t *testing.T) {
			native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
			responses := []rgwAdminResponse{{data: `["test-user"]`}, {data: native}, {err: errors.New("lost remove reply")}}
			if present {
				responses = append(responses, rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native}, rgwAdminResponse{})
			}
			responses = append(responses, rgwAdminResponse{data: `[]`})
			gateway, ctr := newRGWAdminTestGateway(Config{}, responses...)
			ctr.stopFailures = 2
			user := rgwAdminOwnedTestUser(gateway)
			var pending *ceph.NativeCommandUnstoppedError
			if err := user.Remove(t.Context()); !errors.As(err, &pending) || user.base().State.Removed || len(ctr.calls) != 3 {
				t.Fatalf("initial deletion: %v, commands: %v", err, ctr.calls)
			}
			copy := *user
			if err := copy.Remove(t.Context()); err == nil || len(ctr.calls) != 3 {
				t.Fatalf("issued an observation or deletion before settlement: %v, commands: %v", err, ctr.calls)
			}
			if err := copy.Remove(t.Context()); err != nil || !user.base().State.Removed || len(ctr.calls) != len(responses) ||
				!slices.Contains(ctr.calls[len(ctr.calls)-1], "list") {
				t.Fatalf("settled deletion: %v, commands: %v", err, ctr.calls)
			}
		})
	}
}

func TestRGWRemovalRequiresAbsenceAfterSuccessfulReply(t *testing.T) {
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	gateway, ctr := newRGWAdminTestGateway(Config{},
		rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native}, rgwAdminResponse{}, rgwAdminResponse{data: `["test-user"]`},
		rgwAdminResponse{data: `[]`})
	user := rgwAdminOwnedTestUser(gateway)
	if err := user.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "without removing") || user.base().State.Removed || len(ctr.calls) != 4 {
		t.Fatalf("accepted a false success: %v, commands: %v", err, ctr.calls)
	}
	if err := user.Remove(t.Context()); err != nil || !user.base().State.Removed || len(ctr.calls) != 5 {
		t.Fatalf("did not accept confirmed absence on retry: %v, commands: %v", err, ctr.calls)
	}
}

func TestRGWRemovalRejectsIncompleteListingAfterMutation(t *testing.T) {
	native := rgwAdminFixture("test-user", "PRIVATE-SECRET", false, Quota{MaxSizeBytes: -1, MaxObjects: -1})
	gateway, _ := newRGWAdminTestGateway(Config{},
		rgwAdminResponse{data: `["test-user"]`}, rgwAdminResponse{data: native}, rgwAdminResponse{}, rgwAdminResponse{data: `[null]`})
	user := rgwAdminOwnedTestUser(gateway)
	if err := user.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "decode RGW user listing") || user.base().State.Removed {
		t.Fatalf("incomplete listing was accepted as absence: %v", err)
	}
}

// TestRGWUserTextAndQuotaRulesKeepTheirVerdicts runs the shared text-field
// and quota inputs through the user path: invalid UTF-8 stays accepted for a
// user, as it always was, while an account refuses it.
func TestRGWUserTextAndQuotaRulesKeepTheirVerdicts(t *testing.T) {
	for value, valid := range map[string]bool{"Fixture": true, "a b": true, "\xff": true, " a": false, "a ": false, "a\tb": false, "a\x00": false} {
		for _, config := range []UserConfig{{DisplayName: value}, {Email: value}} {
			if _, err := normalizeRGWUserConfig(config); (err == nil) != valid || err != nil && !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Errorf("user text %q: %v, want valid %v", value, err, valid)
			}
		}
	}
	for quota, valid := range map[Quota]bool{{MaxSizeBytes: -1, MaxObjects: -1}: true, {MaxSizeBytes: 2048}: true, {}: true,
		{MaxSizeBytes: -2}: false, {MaxObjects: -2}: false, {MaxSizeBytes: 1025}: false} {
		if err := gwbase.CheckQuotaLimits(gwbase.Quota(quota), "RGW user"); (err == nil) != valid || err != nil && !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("user quota %+v: %v, want valid %v", quota, err, valid)
		}
	}
}
