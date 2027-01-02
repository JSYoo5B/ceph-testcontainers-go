package rgw

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// BucketReshardState brackets a queue and status sample with bucket stats.
// InstanceChanged means the two identities differ. That alone cannot prove
// a reshard. On Ceph 20.2.5, a queued reshard from 11 to 17 shards changed
// NumShards but preserved ID and marker across processing. Recreating the
// same name changed ID. These before and after observations do not establish
// what happens mid-transition or on later patches and other releases.
//
// Stable requires matching identity
// and layout and a full set of status rows. If neither flag is true the
// evidence is inconclusive. Only stable samples carry shard states, in
// native order. Idle shards can coexist with a queued request.
// Queued refers to Before.Identity. False establishes absence only with
// QueueComplete and Stable. A listing at the limit may omit requests.
type BucketReshardState struct {
	Before, After           BucketStats
	Stable, InstanceChanged bool
	Queued, QueueComplete   bool
	ShardStates             []string
}

const reshardListLimit = 1000

// BucketReshard reads the owned bucket's stats, reshard list and reshard
// status once, then checks stats again. It never processes the queue.
// The reads are not atomic. Compare samples with the expected identity and
// target shard count before concluding that maintenance finished. Errors
// (including malformed output) yield no sample.
//
//purpose:observation
func (u *User) BucketReshard(ctx context.Context, name string) (BucketReshardState, error) {
	var state BucketReshardState
	err := u.withBucket(ctx, name, func(b bucketReader) error {
		before, err := b.read()
		if err != nil {
			return err
		}
		queue, err := b.g.Command(b.ctx, b.scope, "reshard", "list", "--max-entries", strconv.Itoa(reshardListLimit))
		if err != nil {
			return rgwReadError(b.ctx, err, "list RGW reshard queue")
		}
		status, err := b.g.Command(b.ctx, b.scope, append([]string{"reshard", "status"}, b.selector()...)...)
		if err != nil {
			return rgwReadError(b.ctx, err, "read RGW reshard status")
		}
		after, err := b.read()
		if err != nil {
			return err
		}
		_, err = b.verifyScope(after)
		if err != nil {
			return err
		}
		state, err = joinReshard(before, after, queue, status)
		return err
	})
	if err != nil {
		return BucketReshardState{}, err
	}
	return state, nil
}

func joinReshard(before, after BucketStats, queue, status []byte) (BucketReshardState, error) {
	var entries []struct {
		Tenant *string `json:"tenant"`
		Name   string  `json:"bucket_name"`
		ID     string  `json:"bucket_id"`
	}
	var shards []struct {
		State string `json:"reshard_status"`
	}
	opts := strictjson.Options{RejectNull: true}
	bad := errors.New("malformed RGW reshard sample")
	if strictjson.Decode(queue, &entries, opts) != nil || entries == nil || strictjson.Decode(status, &shards, opts) != nil || shards == nil {
		return BucketReshardState{}, bad
	}
	id := before.Identity
	s := BucketReshardState{Before: before, After: after, InstanceChanged: id != after.Identity, QueueComplete: len(entries) < reshardListLimit}
	for _, e := range entries {
		if e.Tenant == nil || e.Name == "" || e.ID == "" {
			return BucketReshardState{}, bad
		}
		if *e.Tenant == id.Tenant && e.Name == id.Name && e.ID == id.ID {
			s.Queued = true
		}
	}
	for _, row := range shards {
		if strings.TrimSpace(row.State) == "" {
			return BucketReshardState{}, bad
		}
	}
	if s.InstanceChanged || before.NumShards == nil || after.NumShards == nil || *before.NumShards != *after.NumShards || uint64(len(shards)) != max(1, *before.NumShards) {
		return s, nil
	}
	s.Stable = true
	for _, row := range shards {
		s.ShardStates = append(s.ShardStates, row.State)
	}
	return s, nil
}
