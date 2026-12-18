//go:build all || integration

package rgw_test

import (
	"encoding/json"
	"errors"
	"fmt"
)

type rawIdentity struct {
	Pool, OID, Locator string
}

type rawExtent struct {
	rawIdentity
	Offset, Size int64
}

type versionReceipt struct {
	Bucket              rgwBucketStats
	Key, Version, Shard string
	Objects             []rawExtent
}

func (r versionReceipt) indexKey() string {
	// RGW's object instance row, distinct from OLH and version listing rows.
	return "\x801000_" + r.Key + "\x00i" + r.Version
}

func parseVersionManifest(data []byte, pool string, size int64) ([]rawExtent, error) {
	var manifest struct {
		Size    int64
		Objects []struct {
			Index, Offset, Size *int64
			Raw                 struct {
				Pool, OID string
				Loc       *string
			} `json:"raw_obj"`
		}
	}
	if err := json.Unmarshal(data, &manifest); err != nil || size <= 0 || manifest.Size != size || len(manifest.Objects) == 0 || len(manifest.Objects) > 8 {
		return nil, errors.New("invalid manifest size or object count")
	}
	var objects []rawExtent
	seen := map[rawIdentity]bool{}
	var offset int64
	var index int64
	for i, o := range manifest.Objects {
		if o.Index == nil || o.Offset == nil || o.Size == nil || o.Raw.Pool != pool || o.Raw.OID == "" || o.Raw.Loc == nil || *o.Raw.Loc != "" {
			return nil, fmt.Errorf("incomplete or unsupported entry %d", i)
		}
		id := rawIdentity{o.Raw.Pool, o.Raw.OID, *o.Raw.Loc}
		// A multipart head can name a separate object with no data.
		emptyHead := i == 0 && *o.Index == -1 && *o.Size == 0
		if !emptyHead {
			if *o.Index != index || *o.Size <= 0 {
				return nil, fmt.Errorf("invalid stripe %d", i)
			}
			index++
		}
		if *o.Offset != offset || *o.Size > size-offset || seen[id] {
			return nil, fmt.Errorf("overlapping or missing stripe at entry %d", i)
		}
		seen[id] = true
		objects = append(objects, rawExtent{id, offset, *o.Size})
		offset += *o.Size
	}
	if offset != size {
		return nil, errors.New("incomplete manifest coverage")
	}
	return objects, nil
}

type rawSet map[rawIdentity]bool

func parseDeferred(data []byte) (rawSet, error) {
	var chains []struct {
		Tag  string
		Objs []struct {
			Pool, OID     string
			Key, Instance *string
		}
	}
	if err := json.Unmarshal(data, &chains); err != nil || chains == nil || len(chains) > 16 {
		return nil, errors.New("incomplete or oversized GC listing")
	}
	queued := rawSet{}
	for _, chain := range chains {
		if chain.Tag == "" || len(chain.Objs) == 0 || len(chain.Objs) > 16 {
			return nil, errors.New("invalid GC chain")
		}
		for _, o := range chain.Objs {
			if o.Pool == "" || o.OID == "" || o.Key == nil || *o.Key != "" || o.Instance == nil || *o.Instance != "" {
				return nil, errors.New("incomplete GC identity or unsupported locator")
			}
			queued[rawIdentity{o.Pool, o.OID, *o.Key}] = true
		}
	}
	return queued, nil
}

func (set rawSet) matches(objects []rawExtent) int {
	n := 0
	for _, obj := range objects {
		if set[obj.rawIdentity] {
			n++
		}
	}
	return n
}

type versionSample struct{ queued, present rawSet }

func (s versionSample) drained(source, copyOfSource, unrelated versionReceipt) bool {
	return s.queued != nil && s.queued.matches(source.Objects) == 0 && s.queued.matches(unrelated.Objects) == 0 &&
		s.present.matches(unrelated.Objects) == 0 && s.present.matches(source.Objects) == len(source.Objects)-1 &&
		!s.present[source.Objects[0].rawIdentity] && s.present.matches(copyOfSource.Objects) == len(copyOfSource.Objects)
}
