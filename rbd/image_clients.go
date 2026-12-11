package rbd

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/lockcookie"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"
)

// ImageWatcher is one client watching an image header. Address is the
// client's IP:port/nonce, the same form BlocklistEntries reports. A client
// that stops answering keeps its watch until the OSD's
// osd_client_watch_timeout expires, 30 seconds by default.
type ImageWatcher struct {
	Address  string
	ClientID uint64
	Cookie   uint64
}

// ImageLock is one lock on an image header. Managed marks the lock librbd
// takes for the exclusive-lock feature; its ID carries the owner's watch
// cookie. Other locks are advisory locks added through rbd lock add.
type ImageLock struct {
	// ID is the lock ID; for a managed lock it is "auto <watch cookie>".
	ID string
	// Locker is the owner's entity name, such as client.4235.
	Locker string
	// Address is the owner's IP:port/nonce, the form that
	// override.AddBlocklist takes.
	Address string
	// Managed reports an exclusive header lock with the librbd internal tag
	// and an encoded watch cookie. Advisory IDs may use the same spelling.
	Managed bool
}

// ImageClientStatus reports an image's watchers and locks. The two lists
// come from separate native reads, so a lock handoff between them can show a
// new owner without its watch or the reverse; poll for a stable answer.
type ImageClientStatus struct {
	// ImageID is the image's ID, read before and after the watchers; empty
	// for a format 1 image, which has none.
	ImageID  string
	Watchers []ImageWatcher
	Locks    []ImageLock
}

// ExclusiveOwner returns the managed exclusive lock, or nil if no client
// holds it.
//
//purpose:observation
func (status *ImageClientStatus) ExclusiveOwner() *ImageLock {
	if status == nil {
		return nil
	}
	for i := range status.Locks {
		if status.Locks[i].Managed {
			return &status.Locks[i]
		}
	}
	return nil
}

// ImageClients reads which clients watch an image and which hold its
// locks, including clients outside this fixture. Namespace is empty for the
// default namespace. Pool, namespace and image names follow the rules of
// InitPool's pool names. It reads native state only and grants no ownership.
// The image's ID is read before and after its watchers, and a name that
// changed images between the two reads is an error. When the lock read
// fails after the watchers were read, the status returned with the error
// holds the ID and the watchers, without locks.
//
//purpose:observation
func ImageClients(ctx context.Context, c *ceph.Container, pool, namespace, image string) (*ImageClientStatus, error) {
	if c == nil {
		return nil, errNilCluster
	}
	return imageClients(ctx, c, pool, namespace, image)
}

func imageClients(ctx context.Context, c *ceph.Container, pool, namespace, image string) (*ImageClientStatus, error) {
	if err := resourcename.Check("pool", pool); err != nil {
		return nil, servicehook.Invalid(err)
	}
	if namespace != "" {
		if err := resourcename.Check("namespace", namespace); err != nil {
			return nil, servicehook.Invalid(err)
		}
	}
	if err := resourcename.Check("image", image); err != nil {
		return nil, servicehook.Invalid(err)
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return nil, err
	}
	defer servicehook.Unlock(c)
	if err := controlReady(ctx, c); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	spec := []string{"--pool", pool, "--image", image, "--format", "json"}
	if namespace != "" {
		spec = append(spec, "--namespace", namespace)
	}
	name := imageSpec(pool, namespace, image)
	header := func() (string, string, error) {
		info, err := servicehook.ClientCommand(ctx, c, append([]string{"rbd", "info"}, spec...)...)
		if err != nil {
			return "", "", fmt.Errorf("read header of RBD image %s: %w", name, err)
		}
		id, header, err := imageHeader(info, image)
		if err != nil {
			return "", "", fmt.Errorf("identify header of RBD image %s: %w", name, err)
		}
		return id, header, nil
	}
	id, before, err := header()
	if err != nil {
		return nil, err
	}
	watcherData, err := servicehook.ClientCommand(ctx, c, append([]string{"rbd", "status"}, spec...)...)
	if err != nil {
		return nil, fmt.Errorf("read watchers of RBD image %s: %w", name, err)
	}
	watchers, err := parseImageWatchers(watcherData)
	if err != nil {
		return nil, err
	}
	if _, after, err := header(); err != nil {
		return nil, err
	} else if after != before {
		return nil, fmt.Errorf("RBD image %s changed from header %s to %s while its watchers were read", name, before, after)
	}
	status := &ImageClientStatus{ImageID: id, Watchers: watchers}
	args := []string{"rados", "--pool", pool, "--format", "json"}
	if namespace != "" {
		args = append(args, "--namespace", namespace)
	}
	lockData, err := servicehook.ClientCommand(ctx, c, append(args, "lock", "info", before, "rbd_lock")...)
	if err != nil {
		return status, fmt.Errorf("read locks of RBD image %s: %w", name, err)
	}
	if status.Locks, err = parseImageLocks(lockData); err != nil {
		return status, err
	}
	return status, nil
}

// nativeIdentity is the strict decoding policy for the native documents that
// identify an image's header and clients: a repeated or case-variant known key
// and a null known field are refused, unrelated fields are allowed.
var nativeIdentity = strictjson.Options{MaxBytes: 4 << 20, RejectNull: true}

// imageHeader is the ID and the header object of an image from its rbd info
// document; a format 1 image has no ID.
func imageHeader(data []byte, image string) (string, string, error) {
	var info struct {
		Format int    `json:"format"`
		ID     string `json:"id"`
	}
	if err := strictjson.Decode(data, &info, nativeIdentity); err != nil {
		return "", "", err
	}
	switch info.Format {
	case 1:
		return "", image + ".rbd", nil
	case 2:
		if info.ID != "" {
			return info.ID, "rbd_header." + info.ID, nil
		}
	}
	return "", "", errors.New("missing or unsupported RBD image header identity")
}

func imageSpec(pool, namespace, image string) string {
	if namespace == "" {
		return pool + "/" + image
	}
	return pool + "/" + namespace + "/" + image
}

// parseImageWatchers requires every watcher identity field to be present:
// a missing client or cookie is incomplete data, not an observed zero.
func parseImageWatchers(data []byte) ([]ImageWatcher, error) {
	var native struct {
		Watchers []struct {
			Address *string `json:"address"`
			Client  *uint64 `json:"client"`
			Cookie  *uint64 `json:"cookie"`
		} `json:"watchers"`
	}
	if strictjson.Decode(data, &native, nativeIdentity) != nil || native.Watchers == nil {
		return nil, errors.New("decode RBD image watchers")
	}
	watchers := []ImageWatcher{}
	for _, watcher := range native.Watchers {
		if watcher.Address == nil || *watcher.Address == "" || watcher.Client == nil || *watcher.Client == 0 || watcher.Cookie == nil {
			return nil, errors.New("RBD image watcher lacks its client identity")
		}
		watchers = append(watchers, ImageWatcher{Address: *watcher.Address, ClientID: *watcher.Client, Cookie: *watcher.Cookie})
	}
	return watchers, nil
}

func parseImageLocks(data []byte) ([]ImageLock, error) {
	var native struct {
		Name    string  `json:"name"`
		Type    string  `json:"type"`
		Tag     *string `json:"tag"`
		Lockers []struct {
			ID      string `json:"cookie"`
			Locker  string `json:"name"`
			Address string `json:"addr"`
		} `json:"lockers"`
	}
	if strictjson.Decode(data, &native, nativeIdentity) != nil || native.Name != "rbd_lock" || native.Tag == nil || native.Lockers == nil {
		return nil, errors.New("decode RBD header lock")
	}
	switch native.Type {
	case "exclusive", "exclusive-ephemeral":
		if len(native.Lockers) > 1 {
			return nil, errors.New("exclusive RBD header lock has multiple owners")
		}
	case "none":
		if len(native.Lockers) != 0 {
			return nil, errors.New("unlocked RBD header has lockers")
		}
	case "shared":
	default:
		return nil, fmt.Errorf("unknown RBD header lock type %q", native.Type)
	}
	locks := []ImageLock{}
	for _, lock := range native.Lockers {
		if lock.ID == "" || lock.Locker == "" || lock.Address == "" {
			return nil, errors.New("RBD image lock lacks its owner identity")
		}
		locks = append(locks, ImageLock{ID: lock.ID, Locker: lock.Locker, Address: lock.Address, Managed: native.Type == "exclusive" && *native.Tag == "internal" && lockcookie.Valid(lock.ID)})
	}
	return locks, nil
}
