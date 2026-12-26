package ceph

import "errors"

// nativeOSDMap is the shared wire shape for osd dump. Projections check the
// sections they consume so an unrelated optional section can be absent.
type nativeOSDMap struct {
	Stretch *struct {
		Enabled    *bool `json:"stretch_mode_enabled"`
		Buckets    *int  `json:"stretch_bucket_count"`
		Degraded   *int  `json:"degraded_stretch_mode"`
		Recovering *int  `json:"recovering_stretch_mode"`
	} `json:"stretch_mode"`
	FSID  *string `json:"fsid"`
	Epoch *uint32 `json:"epoch"`
	Pools *[]struct {
		ID *int64 `json:"pool"`
		nativePoolFields
	} `json:"pools"`

	Flags        *string  `json:"flags"`
	NearFull     *float64 `json:"nearfull_ratio"`
	BackfillFull *float64 `json:"backfillfull_ratio"`
	Full         *float64 `json:"full_ratio"`
	OSDs         []struct {
		ID             *int                `json:"osd"`
		UUID           *string             `json:"uuid"`
		Up             *int                `json:"up"`
		In             *int                `json:"in"`
		Weight         *float64            `json:"weight"`
		State          []string            `json:"state"`
		Public         nativeAddressVector `json:"public_addrs"`
		Cluster        nativeAddressVector `json:"cluster_addrs"`
		HeartbeatFront nativeAddressVector `json:"heartbeat_front_addrs"`
		HeartbeatBack  nativeAddressVector `json:"heartbeat_back_addrs"`
	} `json:"osds"`
	Require *string `json:"require_min_compat_client"`
	Entries *[]struct {
		PGID *string `json:"pgid"`
		OSD  *int    `json:"primary_osd"`
	} `json:"pg_upmap_primaries"`
	PrimaryTemp *[]any `json:"primary_temp"`
}

// boundedOSDMap preserves the size budget of readers that already had one.
// Membership and address inventories have no fixed byte limit.
func boundedOSDMap(data []byte) (nativeOSDMap, error) {
	if len(data) > 4<<20 {
		return nativeOSDMap{}, errors.New("native OSDMap exceeds observation budget")
	}
	return decodeOSDMap(data)
}

func decodeOSDMap(data []byte) (nativeOSDMap, error) {
	var result nativeOSDMap
	err := decodeInventory(data, &result)
	if err == nil && result.Epoch == nil {
		return nativeOSDMap{}, errors.New("native OSDMap has no epoch")
	}
	return result, err
}

// nativePoolFields is shared by osd dump and osd pool ls detail. Those
// commands use different keys for the numeric pool ID.
type nativePoolFields struct {
	Stretch            *bool   `json:"is_stretch_pool"`
	PeeringBuckets     *int    `json:"peering_crush_bucket_count"`
	Name               *string `json:"pool_name"`
	Type               *uint8  `json:"type"`
	Size               *uint8  `json:"size"`
	MinSize            *uint8  `json:"min_size"`
	PGNum              *uint32 `json:"pg_num"`
	PGNumTarget        *uint32 `json:"pg_num_target"`
	PGNumPending       *uint32 `json:"pg_num_pending"`
	PGPlacementNum     *uint32 `json:"pg_placement_num"`
	PGPlacementTarget  *uint32 `json:"pg_placement_num_target"`
	CRUSHRule          *uint8  `json:"crush_rule"`
	AutoscaleMode      *string `json:"pg_autoscale_mode"`
	ErasureCodeProfile *string `json:"erasure_code_profile"`
	Flags              *string `json:"flags_names"`
	MaxBytes           *uint64 `json:"quota_max_bytes"`
	MaxObjects         *uint64 `json:"quota_max_objects"`
}

func (pool nativePoolFields) validIdentity(id *int64) bool {
	return pool.Name != nil && *pool.Name != "" && id != nil && *id >= 0
}

func (pool nativePoolFields) state(id *int64) (PoolState, error) {
	if !pool.validIdentity(id) || pool.Type == nil || pool.Size == nil || *pool.Size == 0 || pool.MinSize == nil || *pool.MinSize == 0 || pool.PGNum == nil || int(*pool.PGNum) < 1 || pool.CRUSHRule == nil || pool.AutoscaleMode == nil || pool.ErasureCodeProfile == nil || pool.Flags == nil || pool.MaxBytes == nil || pool.MaxObjects == nil {
		return PoolState{}, errors.New("incomplete native pool policy")
	}
	kind, err := poolKind(int(*pool.Type))
	if err != nil {
		return PoolState{}, errors.New("incomplete native pool policy")
	}
	result := PoolState{ID: *id, Name: *pool.Name, Type: kind, Size: int(*pool.Size), MinSize: int(*pool.MinSize), PGNum: int(*pool.PGNum),
		CRUSHRuleID: int(*pool.CRUSHRule), CRUSHRule: int(*pool.CRUSHRule), AutoscaleMode: *pool.AutoscaleMode, ErasureCodeProfile: *pool.ErasureCodeProfile,
		Flags: *pool.Flags, Quota: PoolQuota{MaxBytes: *pool.MaxBytes, MaxObjects: *pool.MaxObjects}}
	// Progress fields are optional; an omitted value remains zero.
	for _, field := range []struct {
		value  *uint32
		target *int
	}{{pool.PGNumTarget, &result.PGNumTarget}, {pool.PGNumPending, &result.PGNumPending}, {pool.PGPlacementNum, &result.PGPlacementNum}, {pool.PGPlacementTarget, &result.PGPlacementNumTarget}} {
		if field.value != nil {
			*field.target = int(*field.value)
		}
	}

	return result, nil
}
