package rbd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"
)

// SnapshotIdentity identifies a user snapshot. Compare the entire value to
// require both the original IDs and the original names.
type SnapshotIdentity struct {
	Image      ImageIdentity
	Name       string
	SnapshotID uint64
}

// Snapshot captures a user snapshot of the image at its original name.
// It checks the image ID around the snapshot listing and refuses a missing
// snapshot or ambiguous listing. The name follows InitPool's rules.
//
//purpose:observation
func (p *ImagePin) Snapshot(ctx context.Context, name string) (*SnapshotIdentity, error) {
	if err := resourcename.Check("snapshot", name); err != nil {
		return nil, servicehook.Invalid(err)
	}
	var snap *SnapshotIdentity
	err := p.observe(ctx, func(r imageReader) error {
		var err error
		snap, err = r.snapshot(name)
		return err
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

func (r imageReader) snapshot(name string) (*SnapshotIdentity, error) {
	if err := r.checkImage(); err != nil {
		return nil, err
	}
	var rows []struct {
		ID   uint64 `json:"id"`
		Name string `json:"name"`
	}
	if err := r.query(&rows, "snap", "ls", "--image", r.image.Name); err != nil {
		return nil, err
	}
	ids := make(map[uint64]bool)
	names := make(map[string]uint64)
	for _, row := range rows {
		if !validSnapID(row.ID) || ids[row.ID] || row.Name == "" || names[row.Name] != 0 {
			return nil, errors.New("incomplete or ambiguous RBD snapshot listing")
		}
		ids[row.ID] = true
		names[row.Name] = row.ID
	}
	if names[name] == 0 {
		return nil, errors.New("RBD user snapshot is absent")
	}
	if err := r.checkImage(); err != nil {
		return nil, err
	}
	return &SnapshotIdentity{Image: r.image, Name: name, SnapshotID: names[name]}, nil
}

func validSnapID(id uint64) bool { return id > 0 && id <= 0xfffffffffffffffd }

// ImageHead describes the pinned image at its original name. A nil Parent
// on a successful read means this head has no parent. Older snapshots of
// the image may still depend on one.
type ImageHead struct {
	Image  ImageIdentity
	Parent *SnapshotIdentity
}

// Head reads the current relationship independently of any earlier source
// capture. Compare Parent with the result of Snapshot before flattening,
// then call Head on the same pin afterwards. A different resolvable parent
// is returned as observed. A replaced child (ceph.ErrInvalidRequest), a
// missing child, an inaccessible or trashed parent, conflicting records or
// unsupported header encoding returns no head. A missing parent field in
// rbd info alone never establishes detachment.
//
//purpose:observation
func (p *ImagePin) Head(ctx context.Context) (*ImageHead, error) {
	var head ImageHead
	err := p.observe(ctx, func(r imageReader) error {
		first, err := r.readHead()
		if err != nil {
			return err
		}
		head.Image = r.image
		if first != nil {
			head.Parent, err = r.resolveParent(first)
			if err != nil {
				return err
			}
		}
		last, err := r.readHead()
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(first, last) {
			return errors.New("RBD head relationship changed during observation")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &head, nil
}

type parentRecord struct {
	Pool      string  `json:"pool"`
	Namespace *string `json:"pool_namespace"`
	Image     string  `json:"image"`
	ID        string  `json:"id"`
	Snapshot  string  `json:"snapshot"`
	Trash     *bool   `json:"trash"`
	Overlap   *uint64 `json:"overlap"`
}

type headParent struct {
	parentRecord
	poolID     int64
	snapshotID uint64
}

func (r imageReader) readHead() (*headParent, error) {
	var info struct {
		imageRecord
		Size   *uint64       `json:"size"`
		Prefix string        `json:"block_name_prefix"`
		Parent *parentRecord `json:"parent"`
	}
	if err := r.query(&info, "info", "--image", r.image.Name); err != nil {
		return nil, err
	}
	if info.ID != r.image.ImageID || info.Name != r.image.Name || info.Format != 2 {
		return nil, servicehook.Invalid(errors.New("pinned RBD head identity changed"))
	}
	if info.Size == nil || info.Prefix == "" {
		return nil, errors.New("incomplete RBD head")
	}
	link, err := r.headerParent()
	if err != nil {
		return nil, err
	}
	parent := info.Parent
	if parent == nil && link == nil {
		return nil, nil
	}
	if link == nil || parent == nil || parent.Trash == nil || *parent.Trash || parent.Namespace == nil || parent.Overlap == nil ||
		*parent.Namespace != link.namespace || parent.ID != link.imageID || *parent.Overlap != link.overlap ||
		!resourcename.Valid(parent.Pool, resourcename.Portable) || !resourcename.Valid(parent.Image, resourcename.Portable) ||
		!resourcename.Valid(parent.Snapshot, resourcename.Portable) {
		return nil, errors.New("unresolved or inconsistent RBD head parent")
	}
	return &headParent{*parent, link.poolID, link.snapshotID}, nil
}

func (r imageReader) resolveParent(link *headParent) (*SnapshotIdentity, error) {
	r.image = ImageIdentity{FSID: r.image.FSID, Pool: link.Pool, PoolID: link.poolID, Namespace: *link.Namespace, Name: link.Image, ImageID: link.ID}
	if err := r.checkPool(); err != nil {
		return nil, err
	}
	if err := r.checkNamespace(); err != nil {
		return nil, err
	}
	snap, err := r.snapshot(link.Snapshot)
	if err != nil {
		return nil, fmt.Errorf("resolve RBD head parent: %w", err)
	}
	if snap.SnapshotID != link.snapshotID {
		return nil, errors.New("RBD parent snapshot ID differs from the child header")
	}
	if err := r.checkNamespace(); err != nil {
		return nil, err
	}
	if err := r.checkPool(); err != nil {
		return nil, err
	}
	return snap, nil
}

// rbd info can omit parent on a failed lookup and does not give the
// snapshot ID. Read the child's own header even for an apparently flat head.
func (r imageReader) headerParent() (*headerLink, error) {
	header := "rbd_header." + r.image.ImageID
	keys, err := r.keys(header)
	if err != nil {
		return nil, err
	}
	if !keys["size"] || !keys["order"] || !keys["features"] || !keys["object_prefix"] {
		return nil, errors.New("incomplete RBD header key listing")
	}
	if !keys["parent"] {
		return nil, nil
	}
	args := append([]string{"rados"}, r.scope()...)
	data, err := r.run(append(args, "getomapval", header, "parent", "/dev/stdout")...)
	if err != nil {
		return nil, fmt.Errorf("read RBD parent key: %w", err)
	}
	return decodeHeaderLink(data)
}

type headerLink struct {
	poolID              int64
	namespace, imageID  string
	snapshotID, overlap uint64
}

// cls_rbd_parent (Ceph v20.2.6, src/cls/rbd/cls_rbd.h). Version 1 has
// no namespace. Version 2 can retain the spec for child snapshots without
// a head overlap. A present zero overlap is distinct from an absent one.
func decodeHeaderLink(data []byte) (*headerLink, error) {
	bad := errors.New("unsupported or malformed RBD parent key")
	if len(data) < 6 || (data[0] != 1 && data[0] != 2) || data[1] != data[0] || uint64(binary.LittleEndian.Uint32(data[2:])) != uint64(len(data)-6) {
		return nil, bad
	}
	buf := bytes.NewReader(data[6:])
	read := func(v any) bool { return binary.Read(buf, binary.LittleEndian, v) == nil }
	readString := func(dst *string) bool {
		var n uint32
		if !read(&n) || n > 128 || int(n) > buf.Len() {
			return false
		}
		raw := make([]byte, n)
		if !read(raw) {
			return false
		}
		*dst = string(raw)
		return true
	}
	var link headerLink
	if !read(&link.poolID) || link.poolID < 0 || data[0] == 2 && !readString(&link.namespace) ||
		link.namespace != "" && !resourcename.Valid(link.namespace, resourcename.Portable) ||
		!readString(&link.imageID) || !imageIDPattern.MatchString(link.imageID) || !read(&link.snapshotID) || !validSnapID(link.snapshotID) {
		return nil, bad
	}
	if data[0] == 2 {
		present, err := buf.ReadByte()
		if err != nil || present > 1 {
			return nil, bad
		}
		if present == 0 {
			if buf.Len() != 0 {
				return nil, bad
			}
			return nil, nil
		}
	}
	if !read(&link.overlap) || buf.Len() != 0 {
		return nil, bad
	}
	return &link, nil
}
