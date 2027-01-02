package multisite

import (
	"encoding/json"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// periodVersion identifies one committed version of a realm's period: a
// same-master commit keeps the ID and advances the epoch, a promotion forks a
// new ID.
type periodVersion struct{ id, epoch string }

func periodVersionOf(period map[string]any) periodVersion {
	id, _ := period["id"].(string)
	epoch, _ := period["epoch"].(json.Number)
	return periodVersion{id: id, epoch: epoch.String()}
}

// rgwTopologyPeriod is the part of a committed period that the topology
// checks read: realm, master zone and zonegroup, and each zonegroup's zones
// and endpoints. version identifies it and is not validated.
type rgwTopologyPeriod struct {
	version                              periodVersion
	RealmID, MasterZone, MasterZonegroup string
	PeriodMap                            struct{ Zonegroups []rgwTopologyZonegroup }
}

type rgwTopologyZonegroup struct {
	ID, Name, MasterZone string
	Endpoints            []string
	Zones                []rgwTopologyZone
}

type rgwTopologyZone struct {
	ID, Name  string
	Endpoints []string
}

var errInvalidTopologyPeriod = errors.New("invalid committed RGW topology period")

// decodeRGWTopologyPeriod reads a committed period by exact member name. A
// member of the wrong type, a zonegroup or zone that is not an object, or a
// period without realm, master zone or zonegroup list is invalid.
func decodeRGWTopologyPeriod(data []byte) (*rgwTopologyPeriod, error) {
	document, err := syncJSON(data)
	if err != nil {
		return nil, errInvalidTopologyPeriod
	}
	doc := nativeDoc(document)
	period := rgwTopologyPeriod{version: periodVersionOf(document)}
	var ok [3]bool
	period.RealmID, ok[0] = doc.text("realm_id")
	period.MasterZone, ok[1] = doc.text("master_zone")
	period.MasterZonegroup, ok[2] = doc.text("master_zonegroup")
	groups, isList := doc.object("period_map")["zonegroups"].([]any)
	if ok != [3]bool{true, true, true} || !isList || period.RealmID == "" || period.MasterZone == "" {
		return nil, errInvalidTopologyPeriod
	}
	period.PeriodMap.Zonegroups = make([]rgwTopologyZonegroup, 0, len(groups))
	for _, value := range groups {
		object, isObject := value.(map[string]any)
		if !isObject {
			return nil, errInvalidTopologyPeriod
		}
		group, err := decodeRGWTopologyZonegroup(object)
		if err != nil {
			return nil, err
		}
		period.PeriodMap.Zonegroups = append(period.PeriodMap.Zonegroups, group)
	}
	return &period, nil
}

// decodeZonegroupDocument is the decoder of a `zonegroup get` document,
// which decides zone membership: decodeRGWTopologyZonegroup over a document
// that repeats no member, with an identity for the zonegroup and each zone.
func decodeZonegroupDocument(data []byte) (rgwTopologyZonegroup, error) {
	if strictjson.Check(data, strictjson.Options{}) != nil {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	document, err := syncJSON(data)
	if err != nil {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	group, err := decodeRGWTopologyZonegroup(document)
	if err != nil || group.ID == "" || group.Name == "" {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	for _, zone := range group.Zones {
		if zone.ID == "" || zone.Name == "" {
			return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
		}
	}
	return group, nil
}

func decodeRGWTopologyZonegroup(doc nativeDoc) (rgwTopologyZonegroup, error) {
	var group rgwTopologyZonegroup
	var ok [4]bool
	group.ID, ok[0] = doc.text("id")
	group.Name, ok[1] = doc.text("name")
	group.MasterZone, ok[2] = doc.text("master_zone")
	group.Endpoints, ok[3] = doc.texts("endpoints")
	zones, isList := doc["zones"].([]any)
	if ok != [4]bool{true, true, true, true} || !isList && doc["zones"] != nil {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	for _, value := range zones {
		object, isObject := value.(map[string]any)
		if !isObject {
			return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
		}
		zone := nativeDoc(object)
		var entry rgwTopologyZone
		var zoneOK [3]bool
		entry.ID, zoneOK[0] = zone.text("id")
		entry.Name, zoneOK[1] = zone.text("name")
		entry.Endpoints, zoneOK[2] = zone.texts("endpoints")
		if zoneOK != [3]bool{true, true, true} {
			return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
		}
		group.Zones = append(group.Zones, entry)
	}
	return group, nil
}
