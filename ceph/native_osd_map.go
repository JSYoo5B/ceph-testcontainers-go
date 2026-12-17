package ceph

import "errors"

// nativeOSDMap is the shared wire shape for osd dump. Projections check the
// sections they consume so an unrelated optional section can be absent.
type nativeOSDMap struct {
	FSID  *string `json:"fsid"`
	Epoch *uint32 `json:"epoch"`
	Pools *[]struct {
		ID                 *int64  `json:"pool"`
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

func decodeOSDMap(data []byte) (nativeOSDMap, error) {
	var result nativeOSDMap
	err := decodeNativeReport(data, &result)
	if err == nil && result.Epoch == nil {
		return nativeOSDMap{}, errors.New("native OSDMap has no epoch")
	}
	return result, err
}
