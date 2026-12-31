package rbd

import (
	"context"
	"errors"
	"io/fs"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"
)

// ImageMembership describes three independent facts about the pinned image.
// Empty strings mean no corresponding entry in the observed directories.
type ImageMembership struct {
	// ActiveName is the current name of the pinned ID, even after a rename.
	ActiveName string
	// TrashName is the name recorded in trash for the pinned ID.
	TrashName string
	// OccupantID is the active ID at the original name, possibly a replacement.
	OccupantID string
}

// Membership samples the active and trash directories twice, checking IDs
// against the directory keys. It opens only the pinned image when active and
// the active occupant of its original name. A missing active directory,
// inconsistent listing or change in the selected records returns no result. A
// trash directory that Ceph has not created yet is empty. Empty ActiveName
// and TrashName establish absence from the sampled sets only. Decide separately
// whether trash is acceptable. No observation proves reclamation of storage.
//
//purpose:observation
func (p *ImagePin) Membership(ctx context.Context) (*ImageMembership, error) {
	var result ImageMembership
	err := p.observe(ctx, func(r imageReader) error {
		first, err := r.membership()
		if err != nil {
			return err
		}
		second, err := r.membership()
		if err != nil {
			return err
		}
		if first != second {
			return errors.New("RBD membership changed during observation")
		}
		result = first
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (r imageReader) membership() (ImageMembership, error) {
	var result ImageMembership
	var names []string
	if err := r.query(&names, "ls"); err != nil {
		return result, err
	}
	active, err := r.keys("rbd_directory")
	if err != nil {
		return result, err
	}
	if err := validateActive(active, names); err != nil {
		return result, err
	}

	if active["name_"+r.image.Name] {
		result.OccupantID, err = r.lookup(r.image.Name)
		if err != nil {
			return result, err
		}
		if !active["id_"+result.OccupantID] {
			return result, errors.New("RBD occupant missing from directory")
		}
	}
	if active["id_"+r.image.ImageID] {
		var byID imageRecord
		if err := r.query(&byID, "info", "--image-id", r.image.ImageID); err != nil {
			return result, err
		}
		if byID.Format != 2 || byID.ID != r.image.ImageID || !active["name_"+byID.Name] {
			return result, errors.New("RBD image ID disagrees with active directory")
		}
		id := result.OccupantID
		if byID.Name != r.image.Name {
			id, err = r.lookup(byID.Name)
			if err != nil {
				return result, err
			}
		}
		if id != r.image.ImageID || (result.OccupantID == id) != (byID.Name == r.image.Name) {
			return result, errors.New("inconsistent RBD image name and ID")
		}
		result.ActiveName = byID.Name
	}

	var records []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := r.query(&records, "trash", "ls", "--all"); err != nil {
		return result, err
	}
	// Some releases create rbd_trash only with the first trash entry. Any
	// record listed above still needs its key, so absence cannot hide one.
	trash, err := r.keys("rbd_trash")
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return result, err
	}
	for _, row := range records {
		key := "id_" + row.ID
		if !imageIDPattern.MatchString(row.ID) || !resourcename.Valid(row.Name, resourcename.Name) || !trash[key] || active[key] {
			return result, errors.New("incomplete or conflicting RBD trash entry")
		}
		delete(trash, key)
		if row.ID == r.image.ImageID {
			result.TrashName = row.Name
		}
	}
	if len(trash) != 0 {
		return result, errors.New("incomplete RBD trash listing")
	}
	return result, nil
}

// The short listing does not open headers. Match every listed name and
// count its reverse key before using the ID index for a negative answer.
func validateActive(keys map[string]bool, names []string) error {
	count := 0
	for key := range keys {
		if id, ok := strings.CutPrefix(key, "id_"); ok && imageIDPattern.MatchString(id) {
			count++
		}
	}
	expected := 2 * len(names)
	if keys["state"] {
		expected++
	}
	if count != len(names) || len(keys) != expected {
		return errors.New("incomplete RBD active directory")
	}
	seen := make(map[string]bool)
	for _, name := range names {
		if !resourcename.Valid(name, resourcename.Name) || seen[name] || !keys["name_"+name] {
			return errors.New("invalid RBD active image listing")
		}
		seen[name] = true
	}
	return nil
}
