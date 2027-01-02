package rgw

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
	"github.com/testcontainers/testcontainers-go"
)

// nativeExit is how one radosgw-admin write of an override ends.
type nativeExit struct {
	code    int
	stopped bool // at the supervisor's limit
	applied bool // the write reached native state first
}

// overrideUnderExit is one override entry point over its fake gateway.
type overrideUnderExit struct {
	apply func() (restore func(context.Context) error, err error)
	// fail makes every write end with exit; nil lets writes succeed.
	fail     func(exit *nativeExit)
	restored func() bool // native state holds the prior policy
}

func rateLimitUnderExit(t *testing.T, pinned bool) overrideUnderExit {
	user, f := newRateLimitFixture(t)
	limit := RateLimit{Enabled: true, MaxReadOps: 1}
	key := "user:test-user"
	override := func() (*RateLimitOverrideHandle, error) {
		return user.OverrideRateLimit(t.Context(), RateLimitScope{}, limit)
	}
	if pinned {
		stats, err := user.BucketStats(t.Context(), "limited")
		if err != nil {
			t.Fatal(err)
		}
		key = "bucket:limited"
		override = func() (*RateLimitOverrideHandle, error) {
			return user.OverrideBucketRateLimit(t.Context(), stats.Identity, limit)
		}
	}
	prior := rateLimitNative(false, 7, 0)
	f.policies[key] = maps.Clone(prior)
	return overrideUnderExit{
		apply: func() (func(context.Context) error, error) {
			h, err := override()
			return h.Restore, err
		},
		fail: func(exit *nativeExit) {
			if exit == nil {
				f.before, f.stopped = nil, false
				return
			}
			f.before = func(args []string) (int, error, bool) {
				command := rateLimitCommand(args)
				write := command[0] == "ratelimit" && command[1] != "get"
				if f.stopped = write && exit.stopped; write && exit.applied {
					f.answer(args)
				}
				return exit.code, nil, write
			}
		},
		restored: func() bool { return maps.Equal(f.policies[key], prior) },
	}
}

func bucketQuotaUnderExit(t *testing.T) overrideUnderExit {
	const prior = `{"enabled":false,"max_objects":2,"max_size":-1}`
	base := gwtest.NewPlacementContainer()
	f := &bucketGateway{AccountContainer: gwtest.NewAccountContainer(base), id: "i", policy: prior}
	f.AllowDefaultUserScope = true
	f.write = func(cmd string) error {
		f.policy = map[string]string{
			"quota enable":  `{"enabled":true,"max_objects":1,"max_size":-1}`,
			"quota disable": `{"enabled":false,"max_objects":1,"max_size":-1}`,
			"quota set":     prior,
		}[cmd]
		return nil
	}
	owner := testCluster(base, testhelper.TestConfig{StartupTimeout: time.Minute}, map[string]testcontainers.Container{"rgw": f})
	g := registerTestGateway(newGateway(gatewayParams{cluster: owner, container: f, config: Config{Name: "default"}, ports: gwbase.Ports{HTTP: 7480}}))
	user, err := g.CreateUser(t.Context(), UserConfig{ID: "reader", Tenant: "team"})
	if err != nil {
		t.Fatal(err)
	}
	stats, err := user.BucketStats(t.Context(), "one")
	if err != nil {
		t.Fatal(err)
	}
	return overrideUnderExit{
		apply: func() (func(context.Context) error, error) {
			h, err := user.OverrideBucketQuota(t.Context(), stats.Identity, Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 1})
			return h.Restore, err
		},
		fail: func(exit *nativeExit) {
			f.exit = nil
			if exit != nil {
				f.exit = func(cmd string) (int, bool) {
					if exit.applied {
						_ = f.write(cmd)
					}
					return exit.code, exit.stopped
				}
			}
		},
		restored: func() bool { return f.policy == prior },
	}
}

// A write that exited with an error has replied: the call reports the native
// failure, and a later Restore reads the policy, puts the prior one back and
// frees the target, whichever side of the write native state is on. A write
// ended by a signal, by the supervisor's limit or by a RADOS operation timeout
// has no reply, so Restore keeps the target owned.
func TestRGWOverrideNativeExitSettlesOrKeepsOwnership(t *testing.T) {
	targets := map[string]func(*testing.T) overrideUnderExit{
		"user rate limit":   func(t *testing.T) overrideUnderExit { return rateLimitUnderExit(t, false) },
		"bucket rate limit": func(t *testing.T) overrideUnderExit { return rateLimitUnderExit(t, true) },
		"bucket quota":      bucketQuotaUnderExit,
	}
	for _, tc := range []struct {
		name     string
		exit     nativeExit
		finished bool
	}{
		{"EIO", nativeExit{code: 5}, true},
		{"EIO after the write", nativeExit{code: 5, applied: true}, true},
		{"unnamed failure", nativeExit{code: 1}, true},
		{"negative errno", nativeExit{code: 251}, true},
		{"operation timeout", nativeExit{code: 110}, false},
		{"negative operation timeout", nativeExit{code: 146}, false},
		{"killed", nativeExit{code: 137}, false},
		{"killed after the write", nativeExit{code: 137, applied: true}, false},
		{"supervisor limit", nativeExit{code: 134, stopped: true}, false},
		{"supervisor limit with an ordinary exit", nativeExit{code: 5, stopped: true}, false},
	} {
		for _, target := range slices.Sorted(maps.Keys(targets)) {
			for _, during := range []string{"apply", "restore"} {
				t.Run(tc.name+"/"+target+"/"+during, func(t *testing.T) {
					o := targets[target](t)
					if during == "apply" {
						o.fail(&tc.exit)
					}
					restore, err := o.apply()
					if during == "restore" {
						if err != nil {
							t.Fatal(err)
						}
						o.fail(&tc.exit)
						err = restore(t.Context())
					}
					requireNoSecret(t, err)
					if !errors.Is(err, ceph.ErrNativeFailure) || mutation.Uncertain(err) == tc.finished {
						t.Fatalf("failed write = %v, want finished %v", err, tc.finished)
					}
					o.fail(nil)
					err = restore(t.Context())
					if !tc.finished {
						if !mutation.Uncertain(err) {
							t.Fatalf("Restore without a reply = %v", err)
						}
						if _, err := o.apply(); !errors.Is(err, ceph.ErrInvalidRequest) {
							t.Fatalf("successor without a reply = %v", err)
						}
						return
					}
					if err != nil || !o.restored() {
						t.Fatalf("Restore after a finished write = %v, prior policy %v", err, o.restored())
					}
					restore, err = o.apply()
					if err != nil {
						t.Fatalf("successor after Restore: %v", err)
					}
					if err := restore(t.Context()); err != nil || !o.restored() {
						t.Fatalf("successor Restore: %v", err)
					}
				})
			}
		}
	}
}
