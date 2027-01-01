package rgw

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// BucketIdentity identifies a bucket instance in a running gateway's native
// scope. Compare the whole value across observations. A name can be reused
// with a different ID or marker. Owner is the canonical user or account ID.
// The default tenant and an unconfigured realm have empty identifiers.
type BucketIdentity struct {
	RealmID, ZonegroupID, ZoneID    string
	Tenant, Name, ID, Marker, Owner string
}

// BucketCategoryObjects is the native BucketStats.Usage category of ordinary
// objects. Other categories, such as incomplete multipart uploads, keep their
// own counters.
const BucketCategoryObjects = "rgw.main"

// BucketUsage holds asynchronous storage accounting for one native category.
// SizeBytes counts logical bytes and SizeActualBytes counts rounded accounting
// bytes. Neither measures physical allocation. Nil fields were omitted.
type BucketUsage struct {
	SizeBytes       *uint64 `json:"size"`
	SizeActualBytes *uint64 `json:"size_actual"`
	NumObjects      *uint64 `json:"num_objects"`
}

// BucketStats reports bucket stats for one instance. Nil fields are
// unavailable. Usage preserves native categories such as rgw.main, including
// the distinction between a missing category and reported zeros. Quota is
// the bucket's own configuration. A disabled policy may retain limits while
// an owner default applies. MaxSizeBytes preserves the reported byte count
// even if the CLI cannot restore it exactly. The report does not identify
// who set a value.
type BucketStats struct {
	Identity      BucketIdentity
	PlacementRule *string
	NumShards     *uint64
	Quota         *Quota
	Usage         map[string]BucketUsage
}

// BucketStats reads an existing bucket in the owned user's tenant and
// gateway scope. It requires the effective owner to match and verifies
// identity across two reads. It neither adopts the bucket nor synchronizes
// accounting. Poll for expected counters and compare Identity each time.
// Concurrent changes between samples can go undetected. Native ENOENT and
// access refusals on the bucket read match fs.ErrNotExist and fs.ErrPermission
// respectively. An unclassified failure cannot establish absence.
// Redacted failures retain ceph.ErrImageCapability, ceph.ErrNativeFailure
// and *ceph.NativeCommandUnstoppedError for Stop, and their text keeps what
// Gateway.Admin reports of a command that died of a signal or was stopped.
//
//purpose:observation
func (u *User) BucketStats(ctx context.Context, name string) (BucketStats, error) {
	var result BucketStats
	err := u.withBucket(ctx, name, func(b bucketReader) error {
		first, err := b.read()
		if err != nil {
			return err
		}
		result, err = b.check(first.Identity)
		return err
	})
	if err != nil {
		return BucketStats{}, err
	}
	return result, nil
}

type bucketReader struct {
	ctx                 context.Context
	g                   *gwbase.Core
	user                *gwbase.User
	scope               gwbase.NativeScope
	tenant, name, owner string
}

func (u *User) withBucket(ctx context.Context, name string, fn func(bucketReader) error) error {
	if !gwbase.RateLimitBucket.Valid(name) {
		return servicehook.Invalid(errors.New("invalid RGW bucket name"))
	}
	user, a, err := u.admitGateway(ctx)
	if err != nil {
		return err
	}
	defer a.Done()
	native, err := a.Gateway.OwnedUser(a.Ctx, user)
	var b bucketReader
	if err == nil {
		b, err = newBucketReader(a.Ctx, a.Gateway, user, native, name)
	}
	if err != nil {
		if errors.Is(err, ceph.ErrInvalidRequest) {
			return err
		}
		return rgwUserUsageReadError(a.Ctx, err)
	}
	return fn(b)
}

func newBucketReader(ctx context.Context, g *gwbase.Core, user *gwbase.User, native *gwbase.NativeUser, name string) (bucketReader, error) {
	scope, err := g.RuntimeScope(ctx)
	if err != nil {
		return bucketReader{}, err
	}
	if user.State.NativeScope != nil && scope != *user.State.NativeScope {
		return bucketReader{}, servicehook.Invalid(errors.New("RGW user scope changed"))
	}
	scoped, state := *user, *user.State
	state.NativeScope = &scope
	scoped.State = &state
	if _, err := g.OwnedUserIn(ctx, user, scope); err != nil {
		return bucketReader{}, err
	}
	owner := user.ID
	if native.Info.AccountID != "" {
		owner = native.Info.AccountID
	}
	return bucketReader{ctx, g, &scoped, scope, native.Info.Tenant, name, owner}, nil
}

func (b bucketReader) selector() []string {
	// Use a qualified bucket name because --tenant alone requires --uid.
	name := b.name
	if b.tenant != "" {
		name = b.tenant + "/" + name
	}
	return []string{"--bucket", name}
}

func (b bucketReader) check(want BucketIdentity) (BucketStats, error) {
	s, err := b.read()
	if err != nil {
		return BucketStats{}, err
	}
	if s.Identity != want {
		return BucketStats{}, servicehook.Invalid(errors.New("RGW bucket instance or scope changed"))
	}
	return b.verifyScope(s)
}

// verifyScope repeats, after the bucket reads, the admission checks of
// newBucketReader. A changed gateway scope or a refused owned user is
// ceph.ErrInvalidRequest, as at admission; a failed read is redacted.
func (b bucketReader) verifyScope(s BucketStats) (BucketStats, error) {
	scope, err := b.g.RuntimeScope(b.ctx)
	if err != nil {
		return BucketStats{}, bucketScopeReadError(b.ctx, err)
	}
	if scope != b.scope {
		return BucketStats{}, servicehook.Invalid(errors.New("RGW bucket scope changed"))
	}
	if _, err := b.g.OwnedUserIn(b.ctx, b.user, b.scope); err != nil {
		return BucketStats{}, bucketScopeReadError(b.ctx, err)
	}
	return s, b.ctx.Err()
}

// bucketScopeReadError passes a refused request through, as withBucket does
// before admission, and redacts any other failure.
func bucketScopeReadError(ctx context.Context, err error) error {
	if errors.Is(err, ceph.ErrInvalidRequest) {
		return err
	}
	return rgwReadError(ctx, err, "verify RGW bucket scope")
}

func (b bucketReader) read() (BucketStats, error) {
	data, err := b.g.Command(b.ctx, b.scope, append([]string{"bucket", "stats"}, b.selector()...)...)
	if err != nil {
		return BucketStats{}, bucketReadError(b.ctx, err)
	}
	return b.decode(data)
}

func bucketReadError(ctx context.Context, err error) error {
	return rgwReadError(ctx, err, "read RGW bucket identity (bucket stats)")
}

func (b bucketReader) decode(data []byte) (BucketStats, error) {
	bad := errors.New("malformed RGW bucket statistics")
	id, err := gwbase.DecodeBucketIdentity(data)
	if err != nil || id.Bucket == "" || id.Marker == "" || id.Owner == "" {
		return BucketStats{}, bad
	}
	if id.Bucket != b.name || id.Tenant != b.tenant || id.Owner != b.owner || id.Has("zonegroup") && id.Zonegroup != b.scope.GroupID {
		return BucketStats{}, servicehook.Invalid(errors.New("RGW bucket name, owner or scope mismatch"))
	}
	var raw struct {
		Placement *string                `json:"placement_rule"`
		Shards    *uint64                `json:"num_shards"`
		Usage     map[string]BucketUsage `json:"usage"`
		Quota     *struct {
			Enabled *bool  `json:"enabled"`
			Size    *int64 `json:"max_size"`
			Objects *int64 `json:"max_objects"`
		} `json:"bucket_quota"`
	}
	if strictjson.Decode(data, &raw, strictjson.Options{RejectNull: true}) != nil {
		return BucketStats{}, bad
	}
	s := BucketStats{Identity: BucketIdentity{b.scope.RealmID, b.scope.GroupID, b.scope.ZoneID, id.Tenant, id.Bucket, id.ID, id.Marker, id.Owner}, PlacementRule: raw.Placement, NumShards: raw.Shards, Usage: raw.Usage}
	if q := raw.Quota; q != nil {
		if q.Enabled == nil || q.Size == nil || q.Objects == nil {
			return BucketStats{}, bad
		}
		s.Quota = &Quota{Enabled: *q.Enabled, MaxSizeBytes: *q.Size, MaxObjects: *q.Objects}
	}
	return s, nil
}
