package multisite

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

func (g *SyncGroup) bucketInstanceID(ctx context.Context, master *rgwZoneState) (string, error) {
	f := g.owner
	args := []string{"bucket", "stats", "--bucket", syncScopedBucketName(g.scope)}
	data, err := f.syncPolicyAdmin(ctx, master, g.scope.Zonegroup, args...)
	if err != nil {
		return "", err
	}
	bucket, err := gwbase.DecodeBucketIdentity(data)
	if err != nil || bucket.Bucket != g.scope.Bucket || bucket.Tenant != g.scope.Tenant || bucket.Zonegroup != g.groupID {
		return "", errors.New("RGW bucket native instance or zonegroup identity differs")
	}
	return bucket.ID, nil
}

// The native bucket CLI accepts tenant/name. Its global --tenant option requires
// a user ID, which bucket statistics and system-mode sync mutations do not need.
// Decoded native metadata is still checked against the separate private fields.
func syncScopedBucketName(scope SyncPolicyScope) string {
	if scope.Tenant != "" {
		return scope.Tenant + "/" + scope.Bucket
	}
	return scope.Bucket
}

// rgwBucketInstance is a native `metadata get bucket.instance:<key>`
// document whose identity matched. Owner and PlacementRule are read from its
// bucket_info; policy is that bucket_info's sync policy, kept untyped because
// it is compared with, and written back as, the exact native document.
type rgwBucketInstance struct {
	Owner, PlacementRule nativeString
	policy               map[string]any
	// version is the document's object version, the "ver" member that every
	// write of the instance advances and metadata sync copies from the master.
	version rgwObjectVersion
}

// rgwObjectVersion is a native RADOS object version: tag names the object's
// version line and ver counts its writes. set is false unless the document
// carried a string tag and an unsigned integer ver.
type rgwObjectVersion struct {
	tag string
	ver uint64
	set bool
}

// atLeast reports whether v is a write of the same version line no older than
// want. Two unset versions never compare.
func (v rgwObjectVersion) atLeast(want rgwObjectVersion) bool {
	return v.set && want.set && v.tag == want.tag && v.ver >= want.ver
}

// decodeObjectVersion reads the "ver" member of a native metadata document.
func decodeObjectVersion(metadata nativeDoc) rgwObjectVersion {
	ver := metadata.object("ver")
	tag := ver.member("tag")
	number, ok := ver["ver"].(json.Number)
	if !tag.set || tag.value == "" || !ok {
		return rgwObjectVersion{}
	}
	count, err := strconv.ParseUint(number.String(), 10, 64)
	if err != nil {
		return rgwObjectVersion{}
	}
	return rgwObjectVersion{tag: tag.value, ver: count, set: true}
}

// decodeBucketInstance decodes the instance document of key. matched is false
// unless the document is that key's, of g's bucket name, tenant and instance
// ID, in g's zonegroup.
func decodeBucketInstance(data []byte, key string, g *SyncGroup) (*rgwBucketInstance, bool, error) {
	metadata, err := syncJSON(data)
	if err != nil {
		return nil, false, err
	}
	// Identity members are read from the decoded document by their exact
	// native key: a typed decode would match keys case-insensitively and keep
	// an earlier value of a repeated key.
	info := nativeDoc(metadata).object("data").object("bucket_info")
	bucket := info.object("bucket")
	if info == nil || !nativeDoc(metadata).member("key").is("bucket.instance:"+key) || !bucket.member("name").is(g.scope.Bucket) ||
		!bucket.member("tenant").is(g.scope.Tenant) || !bucket.member("bucket_id").is(g.bucketID) || !info.member("zonegroup").is(g.groupID) {
		return nil, false, nil
	}
	policy, err := syncPolicyFromDocument(info)
	if err != nil {
		return nil, true, err
	}
	return &rgwBucketInstance{Owner: info.member("owner"), PlacementRule: info.member("placement_rule"), policy: policy, version: decodeObjectVersion(metadata)}, true, nil
}
