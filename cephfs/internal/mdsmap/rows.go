package mdsmap

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// Native is the identity captured when the filesystem was created: its
// native ID and metadata pool. SingleFSOnly requires a sole filesystem
// in each observed map on builds without the MON isolation flag.
type Native struct {
	ID, MetadataPool int64
	SingleFSOnly     bool
}

// Pools is the native pool identity read for one decode: the attached data
// pool IDs and the names of the cluster's pools by ID.
type Pools struct {
	DataPools []int64
	Names     map[int64]string
}

// Scope is what a stopped-MDS or replacement decode establishes about the
// owned filesystem: its attached data pools and their names, the configured
// active and standby counts and the joinable, standby-replay and refuse
// flags.
type Scope struct {
	DataPools                   []int64
	PoolNames                   []string
	Active, Standby             int
	Joinable, Replay, Protected bool
}

// Row is one daemon row of the map, with its laggy mark.
type Row struct {
	Name  *string         `json:"name"`
	GID   *uint64         `json:"gid"`
	Rank  *int            `json:"rank"`
	State *string         `json:"state"`
	Join  *int64          `json:"join_fscid"`
	Laggy json.RawMessage `json:"laggy_since"`
}

// GlobalMap is the document of `fs dump`.
type GlobalMap struct {
	Epoch        uint64 `json:"epoch"`
	FeatureFlags struct {
		EnableMultiple bool `json:"enable_multiple"`
	} `json:"feature_flags"`
	Standbys    *[]Row             `json:"standbys"`
	Filesystems *[]filesystemEntry `json:"filesystems"`
}

// filesystemEntry is one filesystem entry of the global map.
type filesystemEntry struct {
	ID  *int64     `json:"id"`
	Map *mapFields `json:"mdsmap"`
}

// mapFields is the mdsmap of one filesystem entry.
type mapFields struct {
	Epoch    uint64             `json:"epoch"`
	Name     *string            `json:"fs_name"`
	Max      *int               `json:"max_mds"`
	Wanted   *int               `json:"standby_count_wanted"`
	Metadata *int64             `json:"metadata_pool"`
	Data     *[]int64           `json:"data_pools"`
	Info     *map[string]Row    `json:"info"`
	Up       *map[string]uint64 `json:"up"`
	In       *[]int             `json:"in"`
	Failed   *[]int             `json:"failed"`
	Damaged  *[]int             `json:"damaged"`
	Stopped  *[]int             `json:"stopped"`
	Flags    *struct {
		Joinable *bool           `json:"joinable"`
		Replay   *bool           `json:"allow_standby_replay"`
		Refuse   json.RawMessage `json:"refuse_standby_for_another_fs"`
	} `json:"flags_state"`
}

// seen is every daemon and filesystem identity a decoder has met so far in
// the global map; each one may appear once.
type seen struct {
	names   map[string]bool
	gids    map[uint64]bool
	fsNames map[string]bool
	fsIDs   map[int64]bool
}

func newSeen() seen {
	return seen{names: map[string]bool{}, gids: map[uint64]bool{}, fsNames: map[string]bool{}, fsIDs: map[int64]bool{}}
}

// fault is what one shared row or membership check refused; each decoder
// reports it with its own text.
type fault int

const (
	faultNone fault = iota
	// faultForbidden is a row with the name the decode requires absent.
	faultForbidden
	// faultRow is a row that is incomplete, in an unaccepted state or a
	// repeat of a name or GID already seen.
	faultRow
	// faultShape is a filesystem row not under its gid_<GID> key, without a
	// rank or in a standby state, or a standby row with a rank or another state.
	faultShape
	// faultUp is an up slot that names no row of its rank, or a
	// standby-replay row.
	faultUp
	// faultSlot is a row other than a standby-replay one that does not hold
	// its up slot.
	faultSlot
)

// admitRow checks one daemon row: complete, in an accepted state, not named
// forbidden and not a repeat of a name or GID already seen. It records an
// admitted row. Only a complete row can be faultForbidden.
func admitRow(s seen, row Row, forbidden string) fault {
	if row.Name == nil || !naming.PoolResource.MatchString(*row.Name) || row.GID == nil || *row.GID == 0 || row.Rank == nil ||
		row.State == nil || !StateAccepted(*row.State) || row.Join == nil || *row.Join < -1 || s.names[*row.Name] || s.gids[*row.GID] {
		return faultRow
	}
	s.names[*row.Name], s.gids[*row.GID] = true, true
	if *row.Name == forbidden {
		return faultForbidden
	}
	return faultNone
}

// admitStandby is admitRow for the global standby list, whose rows have no
// rank and are ordinary standbys; another row is faultShape.
func admitStandby(s seen, row Row, forbidden string) fault {
	f := admitRow(s, row, forbidden)
	if f != faultRow && (*row.Rank != -1 || *row.State != "up:standby") {
		return faultShape
	}
	return f
}

// admitIdentity checks one filesystem entry's identity and records it: a
// non-negative ID and a name, both unique, and an info map.
func admitIdentity(s seen, entry filesystemEntry) bool {
	m := entry.Map
	if entry.ID == nil || *entry.ID < 0 || m == nil || m.Name == nil || *m.Name == "" || s.fsIDs[*entry.ID] || s.fsNames[*m.Name] || m.Info == nil {
		return false
	}
	s.fsIDs[*entry.ID], s.fsNames[*m.Name] = true, true
	return true
}

// admitRanks checks the rank membership of one filesystem whose identity was
// admitted: every info row admitted under its gid_<GID> key with a rank and
// not in a standby state, every up slot naming such a row of its rank that
// is not standby-replay, and every other row holding its up slot. A nil up
// map is faultUp. A forbidden name in a complete row is reported before the up
// slots are checked, because the row alone proves it.
func admitRanks(s seen, m *mapFields, forbidden string) fault {
	if m.Up == nil {
		return faultUp
	}
	result := faultNone
	for key, row := range *m.Info {
		switch admitRow(s, row, forbidden) {
		case faultRow:
			return faultRow
		case faultForbidden:
			result = faultForbidden
		}
		if key != "gid_"+strconv.FormatUint(*row.GID, 10) || *row.Rank < 0 || *row.State == "up:boot" || *row.State == "up:standby" {
			return faultShape
		}
	}
	if result != faultNone {
		return result
	}
	for key, gid := range *m.Up {
		text, ok := strings.CutPrefix(key, "mds_")
		rank, err := strconv.Atoi(text)
		row, found := (*m.Info)["gid_"+strconv.FormatUint(gid, 10)]
		if !ok || err != nil || rank < 0 || text != strconv.Itoa(rank) || gid == 0 || !found || *row.Rank != rank || *row.State == "up:standby-replay" {
			return faultUp
		}
	}
	for _, row := range *m.Info {
		if *row.State != "up:standby-replay" && (*m.Up)["mds_"+strconv.Itoa(*row.Rank)] != *row.GID {
			return faultSlot
		}
	}
	return faultNone
}

// policyComplete reports whether the owned filesystem entry has every field
// that checkPolicy compares. A MON without the isolation flag omits it.
func policyComplete(m *mapFields, native *Native) bool {
	return m.Metadata != nil && m.Data != nil && m.Max != nil && m.Wanted != nil && m.Flags != nil &&
		m.Flags.Joinable != nil && m.Flags.Replay != nil &&
		(native.SingleFSOnly && m.Flags.Refuse == nil || slices.Contains([]string{"true", "false"}, string(m.Flags.Refuse)))
}

// checkPolicy reports whether the owned filesystem entry, which must be
// policyComplete, keeps the identity captured at creation, the attached data
// pools and the given max_mds, standby_count_wanted and standby-replay policy,
// with the filesystem joinable and protected by either the MON flag or a
// verified sole FS.
func checkPolicy(id int64, m *mapFields, native *Native, dataPools []int64, active, standby int, replay bool) bool {
	return id == native.ID && *m.Metadata == native.MetadataPool && slices.Equal(*m.Data, dataPools) &&
		*m.Max == active && *m.Wanted == standby && *m.Flags.Joinable && *m.Flags.Replay == replay &&
		(native.SingleFSOnly && m.Flags.Refuse == nil || !native.SingleFSOnly && string(m.Flags.Refuse) == "true")
}

// LacksStandbyIsolation reports whether data describes filesystem without the
// flag that keeps its standbys from another filesystem. MONs of an older
// release omit the flag.
func LacksStandbyIsolation(data []byte, filesystem string) bool {
	native, err := DecodeGlobal(data)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(*native.Filesystems, func(entry filesystemEntry) bool {
		m := entry.Map
		return m != nil && m.Name != nil && *m.Name == filesystem && m.Flags != nil && m.Flags.Refuse == nil
	})
}

// ranksListed reports whether the entry lists every rank set.
func ranksListed(m *mapFields) bool {
	return m.Up != nil && m.In != nil && m.Failed != nil && m.Damaged != nil && m.Stopped != nil
}

// retiredRanksOnly reports whether every rank that a filesystem with a policy
// checked by checkPolicy and ranksListed lists as stopped was retired by a reduction of
// max_mds. The MON keeps such a rank in the list for good: it is at or above
// max_mds, in neither the in set nor the up map, and listed once. A stopped
// rank below max_mds is one that the filesystem should run.
func retiredRanksOnly(m *mapFields) bool {
	for i, rank := range *m.Stopped {
		_, up := (*m.Up)["mds_"+strconv.Itoa(rank)]
		if rank < *m.Max || up || slices.Contains(*m.In, rank) || slices.Contains((*m.Stopped)[:i], rank) {
			return false
		}
	}
	return true
}

// foreignStandbyCanJoin reports whether an admitted standby that is not the
// owned filesystem's own could join it: it follows any filesystem, follows
// the owned one, or follows a filesystem the map does not hold.
func foreignStandbyCanJoin(s seen, row Row, owned int64) bool {
	return *row.Join == -1 || *row.Join == owned || !s.fsIDs[*row.Join]
}

// poolFault is what scopePoolNames refused; each decoder reports it with its
// own text.
type poolFault int

const (
	poolNone poolFault = iota
	// poolInvalid is a negative or repeated data pool ID.
	poolInvalid
	// poolUnavailable is a data pool ID with no pool name.
	poolUnavailable
)

// scopePoolNames returns the names of the attached data pools in order. It
// refuses a negative or repeated data pool ID and one without a name.
func scopePoolNames(dataPools []int64, names map[int64]string) ([]string, poolFault) {
	var out []string
	seenPools := map[int64]bool{}
	for _, id := range dataPools {
		if id < 0 || seenPools[id] {
			return nil, poolInvalid
		}
		seenPools[id] = true
		name, ok := names[id]
		if !ok {
			return nil, poolUnavailable
		}
		out = append(out, name)
	}
	return out, poolNone
}

// DecodeJSON strictly decodes one native document: it rejects duplicate
// fields, aliases of known fields, nesting beyond the shared limit and
// trailing documents. It never returns the raw decode error, since native
// auth input can contain credentials.
func DecodeJSON(data []byte, value any) error {
	if strictjson.Decode(data, value, strictjson.Options{MaxBytes: 4 << 20}) != nil {
		return errors.New("invalid native JSON")
	}
	return nil
}

// IdentityPresent strictly decodes one `auth ls` document and reports
// whether it lists entity. Every listed entity name must be present, trimmed
// and unique.
func IdentityPresent(data []byte, entity string) (bool, error) {
	var auth struct {
		Entities *[]struct {
			Entity *string `json:"entity"`
		} `json:"auth_dump"`
	}
	if DecodeJSON(data, &auth) != nil || auth.Entities == nil {
		return false, errors.New("decode the native identity names")
	}
	names := map[string]bool{}
	for _, entry := range *auth.Entities {
		if entry.Entity == nil || *entry.Entity == "" || strings.TrimSpace(*entry.Entity) != *entry.Entity || names[*entry.Entity] {
			return false, errors.New("native identity names are incomplete or duplicated")
		}
		names[*entry.Entity] = true
	}
	return names[entity], nil
}

// DecodeGlobal requires both filesystems and standbys lists in fs dump.
// CephFS setup, MDS and watch readers share this rule and check additional
// topology fields for their own operations. The ceph package's MGR module
// protection check separately reads only filesystems.
func DecodeGlobal(data []byte) (GlobalMap, error) {
	var native GlobalMap
	if strictjson.Decode(data, &native, strictjson.Options{}) != nil || native.Filesystems == nil || native.Standbys == nil {
		return GlobalMap{}, errors.New("decode FSMap: invalid document or missing filesystems or standbys")
	}
	return native, nil
}
