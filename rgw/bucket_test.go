package rgw

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestRGWBucketUnowned(t *testing.T) {
	for _, u := range []*User{nil, {}} {
		if _, err := u.BucketStats(t.Context(), "one"); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("unowned stats: %v", err)
		}
		id := BucketIdentity{Name: "one"}
		if _, err := u.OverrideBucketQuota(t.Context(), id, Quota{}); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("unowned override: %v", err)
		}
		h := &BucketQuotaOverrideHandle{user: u, state: &bucketQuotaState{id: id}}
		if err := h.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("unowned restore: %v", err)
		}
	}
}

func TestRGWBucketEvidence(t *testing.T) {
	b := bucketReader{name: "one", owner: "team$reader", tenant: "team"}
	const start = `{"bucket":"one","owner":"team$reader","tenant":"team","id":"i","marker":"m"`
	s, err := b.decode([]byte(start + `,"usage":{"rgw.main":{"size":0}}}`))
	m := s.Usage["rgw.main"]
	if err != nil || m.SizeBytes == nil || *m.SizeBytes != 0 || m.NumObjects != nil || s.Quota != nil || s.NumShards != nil {
		t.Fatalf("missing or zero: %+v %v", s, err)
	}
	for _, changed := range []string{strings.Replace(start, `"tenant":"team"`, `"tenant":"other"`, 1), strings.Replace(start, `"team$reader"`, `"team$other"`, 1)} {
		if _, err := b.decode([]byte(changed + "}")); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("accepted wrong tenant or owner: %v", err)
		}
	}
	for _, suffix := range []string{`,"owner":"other"}`, `,"zonegroup":"other"}`, `,"usage":{"rgw.main":{"num_objects":-1}}}`, `,"bucket_quota":{"max_size":0,"max_objects":0}}`, `,"num_shards":null}`, `,"secret":PRIVATE}`} {
		if _, err := b.decode([]byte(start + suffix)); err == nil || strings.Contains(err.Error(), "PRIVATE") {
			t.Fatalf("malformed or exposed: %v", err)
		}
	}
	for errno, want := range map[string]error{"ENOENT": fs.ErrNotExist, "EPERM": fs.ErrPermission, "EACCES": fs.ErrPermission, "": nil} {
		err := bucketReadError(t.Context(), &ceph.NativeFailure{ExitCode: 2, Errno: errno, Reason: "PRIVATE"})
		if err == nil || strings.Contains(err.Error(), "PRIVATE") || want != nil && !errors.Is(err, want) || want == nil && errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s: %v", errno, err)
		}
	}
}

// bucketGateway supplies only bucket replies. Each test controls what a
// successful command actually changed and whether the reply arrived.
type bucketGateway struct {
	*gwtest.AccountContainer
	accountID string
	id        string
	policy    string
	refuse    bool
	write     func(string) error
	// exit, when set, runs before write and may answer a quota command with
	// an exit code or as stopped at the supervisor's limit.
	exit func(string) (code int, stopped bool)
	// stats, when set, runs after each bucket stats reply is built, with the
	// number of reads so far.
	stats func(int)
	reads int
}

func (f *bucketGateway) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	argv := gwtest.Argv(args)
	if len(argv) > 0 && argv[0] == "radosgw-admin" {
		cmd := strings.Join(gwtest.Command(argv), " ")
		if cmd == "bucket stats" || strings.HasPrefix(cmd, "quota ") || cmd == "ratelimit get" {
			flag := gwtest.Flag(argv)
			if flag("--bucket") != "team/one" || flag("--tenant") != "" || flag("--uid") != "" {
				return 0, nil, errors.New("wrong selector")
			}
			if cmd == "ratelimit get" {
				return gwtest.Reply(args, 0, gwtest.Stream(false, []byte(`{"bucket_ratelimit":{"enabled":false,"max_read_ops":0,"max_write_ops":0,"max_read_bytes":0,"max_write_bytes":0}}`)))
			}
			if cmd == "bucket stats" {
				data := fmt.Sprintf(`{"bucket":"one","tenant":"team","owner":"team$reader","marker":"m","id":%q,"bucket_quota":%s}`, f.id, f.policy)
				if f.accountID != "" {
					data = strings.Replace(data, "team$reader", f.accountID, 1)
				}
				if f.reads++; f.stats != nil {
					f.stats(f.reads)
				}
				return gwtest.Reply(args, 0, gwtest.Stream(false, []byte(data)))
			}
			if f.refuse {
				return gwtest.Reply(args, 22, gwtest.Stream(true, []byte("(22) Invalid argument PRIVATE")))
			}
			if f.exit != nil {
				if code, stopped := f.exit(cmd); code != 0 {
					return gwtest.Reply(args, code, gwtest.Stream(true, []byte("PRIVATE native failure")), stopped)
				}
			}
			if err := f.write(cmd); err != nil {
				return 0, nil, err
			}
			return gwtest.Reply(args, 0, gwtest.Stream(false, []byte("{}")))
		}
	}
	return f.AccountContainer.Exec(ctx, args, opts...)
}

// TestRGWBucketScopeRecheck changes the gateway scope or the owned user's
// keys between the two bucket reads of BucketStats. The re-check refuses both
// with ceph.ErrInvalidRequest, as admission does.
func TestRGWBucketScopeRecheck(t *testing.T) {
	for _, change := range []string{"scope", "keys"} {
		t.Run(change, func(t *testing.T) {
			base := gwtest.NewPlacementContainer()
			f := &bucketGateway{AccountContainer: gwtest.NewAccountContainer(base), id: "i", policy: `{"enabled":false,"max_objects":2,"max_size":-1}`}
			f.AllowDefaultUserScope = true
			owner := testCluster(base, testhelper.TestConfig{StartupTimeout: time.Minute}, map[string]testcontainers.Container{"rgw": f})
			g := registerTestGateway(newGateway(gatewayParams{cluster: owner, container: f, config: Config{Name: "default"}, ports: gwbase.Ports{HTTP: 7480}}))
			user, err := g.CreateUser(t.Context(), UserConfig{ID: "reader", Tenant: "team"})
			if err != nil {
				t.Fatal(err)
			}
			f.stats = func(reads int) {
				if reads != 2 {
					return
				}
				switch change {
				case "scope":
					base.Group["realm_id"] = "moved-realm"
				case "keys":
					f.Users["team$reader"]["keys"] = []gwbase.NativeKey{{AccessKey: "ACCESS-team$reader", SecretKey: "rotated"}}
				}
			}
			_, err = user.BucketStats(t.Context(), "one")
			if f.reads != 2 || !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("re-check after %d reads: %v", f.reads, err)
			}
			want := map[string]string{"scope": "RGW bucket scope changed", "keys": "RGW user has different credentials"}[change]
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("re-check reason lost: %v", err)
			}
		})
	}
}

func TestRGWBucketQuotaOwnership(t *testing.T) {
	const prior = `{"enabled":false,"max_objects":2,"max_size":-1}`
	const limited = `{"enabled":true,"max_objects":1,"max_size":-1}`
	const disabled = `{"enabled":false,"max_objects":1,"max_size":-1}`
	for _, mode := range []string{"unaligned", "silent", "lost", "refused", "restore-lost", "cancel-write", "conflict", "replacement", "partial", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			base := gwtest.NewPlacementContainer()
			f := &bucketGateway{AccountContainer: gwtest.NewAccountContainer(base), id: "i", policy: prior}
			f.AllowDefaultUserScope = true
			owner := testCluster(base, testhelper.TestConfig{StartupTimeout: time.Minute}, map[string]testcontainers.Container{"rgw": f})
			g := registerTestGateway(newGateway(gatewayParams{cluster: owner, container: f, config: Config{Name: "default"}, ports: gwbase.Ports{HTTP: 7480}}))
			user, err := g.CreateUser(t.Context(), UserConfig{ID: "reader", Tenant: "team"})
			if err != nil {
				t.Fatal(err)
			}
			if mode == "unaligned" {
				f.policy = `{"enabled":false,"max_objects":2,"max_size":1000000000}`
			}
			stats, err := user.BucketStats(t.Context(), "one")
			if err != nil {
				t.Fatal(err)
			}
			applyCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f.refuse = mode == "refused"
			writes := 0
			f.write = func(cmd string) error {
				writes++
				switch cmd {
				case "quota enable":
					if mode != "silent" {
						f.policy = limited
					}
					if mode == "cancel-write" {
						cancel()
						return errors.New("PRIVATE canceled transport")
					}
					if mode == "lost" {
						return errors.New("PRIVATE lost reply")
					}
				case "quota disable":
					if mode == "restore-lost" {
						return errors.New("PRIVATE lost reply")
					}
					f.policy = disabled
				case "quota set":
					if mode != "partial" {
						f.policy = prior
					}
				}
				return nil
			}
			h, err := user.OverrideBucketQuota(applyCtx, stats.Identity, Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 1})
			if mode == "cancel-write" {
				if !errors.Is(err, context.Canceled) || !mutation.Uncertain(err) || strings.Contains(err.Error(), "PRIVATE") {
					t.Fatalf("canceled mutation: %v", err)
				}
				return
			}
			if mode == "refused" {
				if !errors.Is(err, ceph.ErrNativeFailure) || mutation.Uncertain(err) || strings.Contains(err.Error(), "PRIVATE") {
					t.Fatalf("refusal: %v", err)
				}
				if err := h.Restore(t.Context()); err != nil {
					t.Fatal(err)
				}
				return
			}
			if mode == "lost" && (!mutation.Uncertain(err) || strings.Contains(err.Error(), "PRIVATE")) {
				t.Fatalf("write uncertainty or redaction lost: %v", err)
			}
			if mode == "unaligned" {
				if stats.Quota == nil || stats.Quota.MaxSizeBytes != 1000000000 || !errors.Is(err, ceph.ErrInvalidRequest) || writes != 0 || h.state != nil {
					t.Fatalf("prior=%+v override=%v writes=%d", stats.Quota, err, writes)
				}
				return
			}
			if (err != nil) != (mode == "silent" || mode == "lost") || writes != 1 {
				t.Fatalf("apply %v, writes %d", err, writes)
			}
			switch mode {
			case "silent":
				if err := h.Restore(t.Context()); err != nil || writes != 1 {
					t.Fatal(err)
				}
				return
			case "canceled":
				canceled, cancel := context.WithCancel(t.Context())
				cancel()
				if err := h.Restore(canceled); !errors.Is(err, context.Canceled) || writes != 1 {
					t.Fatalf("canceled restore: %v", err)
				}
				if _, err := user.OverrideBucketQuota(t.Context(), stats.Identity, *stats.Quota); err == nil || writes != 1 {
					t.Fatal("lost reservation")
				}
				copyHandle := *h
				if err := copyHandle.Restore(t.Context()); err != nil || writes != 3 || f.policy != prior {
					t.Fatalf("retry after cancellation: %v", err)
				}
				if err := h.Restore(t.Context()); err != nil || writes != 3 {
					t.Fatal("restore not idempotent")
				}
				return
			case "replacement":
				f.id = "recreated"
			case "conflict":
				f.policy = `{"enabled":true,"max_objects":99,"max_size":-1}`
			}
			if err := h.Restore(t.Context()); err == nil {
				t.Fatal("accepted unsafe restoration")
			} else if (mode == "lost" || mode == "restore-lost") && (!mutation.Uncertain(err) || strings.Contains(err.Error(), "PRIVATE")) {
				t.Fatalf("missing or exposed uncertain completion: %v", err)
			}
			if mode == "partial" {
				if f.policy != disabled || writes != 3 {
					t.Fatal("missed partial transition")
				}
				mode = "retry"
				if err := h.Restore(t.Context()); err != nil || f.policy != prior || writes != 4 {
					t.Fatalf("retry: %v writes %d", err, writes)
				}
			} else if mode == "restore-lost" {
				if err := h.Restore(t.Context()); !mutation.Uncertain(err) || writes != 2 {
					t.Fatalf("retried an uncertain restore: %v, writes %d", err, writes)
				}
			} else if writes != 1 {
				t.Fatal("wrote through conflict or uncertain completion")
			}
		})
	}
}

func TestAccountBucketSelectors(t *testing.T) {
	base := gwtest.NewPlacementContainer()
	f := &bucketGateway{AccountContainer: gwtest.NewAccountContainer(base), id: "instance", accountID: "RGW12345678901234567", policy: `{"enabled":false,"max_objects":2,"max_size":-1}`}
	owner := testCluster(base, testhelper.TestConfig{StartupTimeout: time.Minute}, map[string]testcontainers.Container{"rgw": f})
	g := registerTestGateway(newGateway(gatewayParams{cluster: owner, container: f, config: Config{Name: "default"}, ports: gwbase.Ports{HTTP: 7480}}))
	account, _ := testRootAccount(g, f.AccountContainer, f.accountID, "team")
	user, err := g.CreateUser(t.Context(), UserConfig{ID: "reader", Tenant: "team", Account: account})
	if err != nil {
		t.Fatal(err)
	}
	stats, err := user.BucketStats(t.Context(), "one")
	if err != nil || stats.Identity.Owner != f.accountID {
		t.Fatalf("account bucket: %v", err)
	}
	if _, err := user.OverrideBucketQuota(t.Context(), stats.Identity, *stats.Quota); err != nil {
		t.Fatal(err)
	}
	if _, err := user.OverrideRateLimit(t.Context(), RateLimitScope{Bucket: "one"}, RateLimit{}); err != nil {
		t.Fatal(err)
	}
}

func TestBucketGatewayAdmission(t *testing.T) {
	g, ctr := newRGWAdminTestGateway(Config{Name: "only-gateway"}, rgwAdminResponse{code: 5, data: "PRIVATE"})
	u := rgwAdminOwnedTestUser(g)
	ctx := t.Context()
	ctr.stopped = true
	id := BucketIdentity{Name: "one"}
	h := &BucketQuotaOverrideHandle{user: u, state: &bucketQuotaState{id: id}}
	_, stats := u.BucketStats(ctx, id.Name)
	_, reshard := u.BucketReshard(ctx, id.Name)
	_, quota := u.OverrideBucketQuota(ctx, id, Quota{MaxObjects: 1, MaxSizeBytes: -1})
	for name, err := range map[string]error{"stats": stats, "reshard": reshard, "quota": quota, "restore": h.Restore(ctx)} {
		if err == nil || !strings.Contains(err.Error(), "only-gateway") || !strings.Contains(err.Error(), "stopped") || errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s lost gateway state: %v", name, err)
		}
	}
	if len(ctr.calls) != 0 {
		t.Fatal("command reached stopped gateway")
	}
	ctr.stopped = false
	if _, err := u.BucketStats(ctx, id.Name); err == nil || !strings.Contains(err.Error(), "redacted") || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatalf("unsafe user read: %v", err)
	}
}

// A bucket stats that died of a signal, or that was stopped at its deadline,
// left no other evidence than its report: the public error keeps the signal
// and the backtrace, without native output.
func TestBucketStatsFailureKeepsTheSignalReport(t *testing.T) {
	const report = "ERROR: secret PRIVATE\n*** Caught signal (%s) **\n in thread 7f0e5c0d5980 thread_name:io_context_pool\n" +
		" 1: /lib64/libc.so.6(+0x8b3ba) [0x7f0e5d08b3ba]\n 2: (librados::Rados::shutdown()+0x2e1) [0x5560f1d07e41]\n 3: main()\n"
	const frames = "libc.so.6(+0x8b3ba) < librados::Rados::shutdown+0x2e1 < main"
	for _, tc := range []struct {
		name     string
		response rgwAdminResponse
		want     []string
		exitCode int
	}{
		{"crashed", rgwAdminResponse{code: 139, data: fmt.Sprintf(report, "Segmentation fault")}, []string{
			"read RGW bucket identity (bucket stats): radosgw-admin exited 139; ",
			"radosgw-admin reported fatal signal Segmentation fault in thread io_context_pool, backtrace " + frames,
			"; native output is redacted",
		}, 139},
		{"stopped", rgwAdminResponse{code: 134, stopped: true, data: fmt.Sprintf(report, "Aborted")}, []string{
			"read RGW bucket identity (bucket stats); radosgw-admin still ran after ",
			"when it was stopped, thread io_context_pool was in " + frames,
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gateway, _ := newRGWAdminTestGateway(Config{}, tc.response)
			_, native := gateway.Admin(t.Context(), "bucket", "stats", "--bucket", "b")
			err := bucketReadError(t.Context(), native)
			requireNoSecret(t, err)
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error lacks %q: %v", want, err)
				}
			}
			for _, leaked := range []string{"0x7f0e5d08b3ba", "/lib64"} {
				if strings.Contains(err.Error(), leaked) {
					t.Errorf("error exposes %q: %v", leaked, err)
				}
			}
			var failure *ceph.NativeFailure
			if !errors.Is(err, ceph.ErrNativeFailure) || errors.As(err, &failure) != (tc.exitCode != 0) || failure != nil && failure.ExitCode != tc.exitCode {
				t.Errorf("classification of %v: %#v", err, failure)
			}
		})
	}
}
