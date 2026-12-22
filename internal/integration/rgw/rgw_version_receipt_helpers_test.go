//go:build all || integration

package rgw_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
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

// Simple uploads use a stripe number. Multipart tails use .part or .part_stripe.
var legacyTail = regexp.MustCompile(`^(?:\.(\d+)(?:_(\d+))?|(\d+))$`)

type legacyStripe struct {
	oid          string
	part, stripe int
}

func legacyObjectOrder(oid, prefix string) (legacyStripe, error) {
	_, suffix, ok := strings.Cut(oid, prefix)
	m := legacyTail.FindStringSubmatch(suffix)
	if !ok || m == nil {
		return legacyStripe{}, fmt.Errorf("unsupported tail %q", oid)
	}
	part, stripe := 0, 0
	var err error
	if m[1] != "" {
		part, err = strconv.Atoi(m[1])
		if err != nil || part == 0 {
			return legacyStripe{}, fmt.Errorf("invalid part in %q", oid)
		}
	}
	if m[2]+m[3] != "" {
		stripe, err = strconv.Atoi(m[2] + m[3])
		if err != nil || stripe == 0 {
			return legacyStripe{}, fmt.Errorf("invalid stripe in %q", oid)
		}
	}
	return legacyStripe{oid, part, stripe}, nil
}

// The bare key is the current pointer. Only RGW's exact version rows
// identify the head and the tails, which may be shared with a copy.
func legacyVersionObjects(list []byte, r versionReceipt, prefix string) ([]legacyStripe, error) {
	head := r.Bucket.Marker + "__:" + r.Version + "_" + r.Key
	target := r.Key + "[" + r.Version + "]"
	var objects []legacyStripe
	seen := map[string]bool{}
	for _, line := range strings.Split(string(list), "\n") {
		fields := strings.Split(line, "|")
		if len(fields) != 3 || fields[1] != r.Bucket.Bucket || fields[2] != target {
			continue
		}
		oid := fields[0]
		if seen[oid] || len(objects) >= 8 {
			return nil, errors.New("duplicate or excessive version objects")
		}
		seen[oid] = true
		if oid == head {
			objects = append(objects, legacyStripe{oid, -1, 0})
			continue
		}
		tail, err := legacyObjectOrder(oid, prefix)
		if err != nil {
			return nil, err
		}
		objects = append(objects, tail)
	}
	if !seen[head] {
		return nil, errors.New("missing version head")
	}
	sort.Slice(objects, func(i, j int) bool {
		a, b := objects[i], objects[j]
		if a.part != b.part {
			return a.part < b.part
		}
		return a.stripe < b.stripe
	})
	return objects, nil
}

func parseLegacyVersion(data, list []byte, r versionReceipt, pool string, size int64, stat func(string) (int64, error)) ([]rawExtent, error) {
	var info struct {
		Size     int64
		Manifest struct {
			Size     int64           `json:"obj_size"`
			Head     *int64          `json:"head_size"`
			Explicit json.RawMessage `json:"explicit_objs"`
			Prefix   string
			Rules    []struct {
				Val struct {
					Override string `json:"override_prefix"`
				}
			}
		}
	}
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, err
	}
	m := info.Manifest
	if size <= 0 || info.Size != size || m.Size != size || m.Head == nil || m.Prefix == "" {
		return nil, errors.New("unsupported object stat manifest")
	}
	// Quincy encodes booleans as JSON strings.
	if string(m.Explicit) != "false" && string(m.Explicit) != `"false"` {
		return nil, errors.New("expected an implicit object manifest")
	}
	for _, rule := range m.Rules {
		if rule.Val.Override != "" {
			return nil, errors.New("unsupported stripe prefix override")
		}
	}
	objects, err := legacyVersionObjects(list, r, m.Prefix)
	if err != nil {
		return nil, err
	}
	var extents []rawExtent
	var offset int64
	for i, obj := range objects {
		if i > 0 && objects[i-1].part == obj.part && objects[i-1].stripe == obj.stripe {
			return nil, errors.New("ambiguous stripe order")
		}
		n, err := stat(obj.oid)
		if err != nil {
			return nil, err
		}
		if n < 0 || n > size-offset || (i == 0 && n != *m.Head) || (i > 0 && n == 0) {
			return nil, fmt.Errorf("invalid size %d at entry %d", n, i)
		}
		extents = append(extents, rawExtent{rawIdentity{pool, obj.oid, ""}, offset, n})
		offset += n
	}
	if offset != size {
		return nil, errors.New("incomplete legacy manifest coverage")
	}
	return extents, nil
}
