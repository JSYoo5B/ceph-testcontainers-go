package rbd

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/watch"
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
	// ImageID is the image's ID, which rbd info reported for the name; the
	// watchers and the locks are read from the header object of that ID.
	// It is empty for a format 1 image, whose header is named after it.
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
// The name is resolved once, to the image's ID; the watchers and the locks
// are then read from that ID's header object, so they are the clients of the
// image that ImageID names. When the lock read fails after the watchers were
// read, the status returned with the error holds the ID and the watchers,
// without locks.
//
//purpose:observation
func ImageClients(ctx context.Context, c *ceph.Container, pool, namespace, image string) (*ImageClientStatus, error) {
	if c == nil {
		return nil, errNilCluster
	}
	return imageClients(ctx, c, pool, namespace, image)
}

func imageClients(ctx context.Context, c *ceph.Container, pool, namespace, image string) (*ImageClientStatus, error) {
	return readImageClients(ctx, c, pool, namespace, image, nil)
}

func readImageClients(ctx context.Context, c *ceph.Container, pool, namespace, image string, pin *clientIdentity) (*ImageClientStatus, error) {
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
	if pin != nil {
		if err := pin.checkPool(ctx, c, pool); err != nil {
			return nil, err
		}
	}
	resolve := func() (string, string, error) {
		info, err := servicehook.ClientCommand(ctx, c, append([]string{"rbd", "info"}, spec...)...)
		if err != nil {
			if pin != nil && errors.Is(err, fs.ErrNotExist) {
				err = watch.Fatal(err)
			}
			return "", "", fmt.Errorf("read header of RBD image %s: %w", name, err)
		}
		id, header, err := imageHeader(info, image)
		if err != nil {
			return "", "", fmt.Errorf("identify header of RBD image %s: %w", name, err)
		}
		if pin != nil {
			if err := pin.checkImage(id); err != nil {
				return "", "", err
			}
		}
		return id, header, nil
	}
	id, header, err := resolve()
	if err != nil {
		return nil, err
	}
	status, err := readHeaderClients(ctx, c, pool, namespace, name, id, header)
	if pin != nil {
		// A missing header alone does not establish loss of the named image.
		// Recheck even on partial reads before deciding whether to continue.
		_, _, identityErr := resolve()
		poolErr := pin.checkPool(ctx, c, pool)
		if err != nil || identityErr != nil || poolErr != nil {
			return nil, errors.Join(err, identityErr, poolErr)
		}
	}
	return status, err
}

func readHeaderClients(ctx context.Context, c *ceph.Container, pool, namespace, name, id, header string) (*ImageClientStatus, error) {
	// The watchers and the locks are read from the header object of the
	// image ID that rbd info reported, never through the name again.
	args := []string{"rados", "--pool", pool}
	if namespace != "" {
		args = append(args, "--namespace", namespace)
	}
	watcherData, err := servicehook.ClientCommand(ctx, c, append(slices.Clone(args), "listwatchers", header)...)
	if err != nil {
		return nil, fmt.Errorf("read watchers of RBD image %s: %w", name, err)
	}
	watchers, err := parseHeaderWatchers(string(watcherData))
	if err != nil {
		return nil, err
	}
	status := &ImageClientStatus{ImageID: id, Watchers: watchers}
	lockData, err := servicehook.ClientCommand(ctx, c, append(args, "--format", "json", "lock", "info", header, "rbd_lock")...)
	if err != nil {
		return status, fmt.Errorf("read locks of RBD image %s: %w", name, err)
	}
	if status.Locks, err = parseImageLocks(lockData); err != nil {
		return status, err
	}
	return status, nil
}

// parseHeaderWatchers reads the rados listwatchers lines of a header,
// "watcher=172.19.0.6:0/3461995546 client.4193 cookie=187650986454688";
// rados prints them as text whatever --format says. Every identity field
// must be present: a missing client or cookie is incomplete data.
func parseHeaderWatchers(output string) ([]ImageWatcher, error) {
	watchers := []ImageWatcher{}
	for line := range strings.SplitSeq(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return nil, errors.New("decode RBD image watchers: unexpected line")
		}
		address, okAddress := strings.CutPrefix(fields[0], "watcher=")
		client, okClient := strings.CutPrefix(fields[1], "client.")
		cookie, okCookie := strings.CutPrefix(fields[2], "cookie=")
		id, idErr := strconv.ParseUint(client, 10, 64)
		value, cookieErr := strconv.ParseUint(cookie, 10, 64)
		if !okAddress || !okClient || !okCookie || address == "" || idErr != nil || cookieErr != nil || id == 0 {
			return nil, errors.New("RBD image watcher lacks its client identity")
		}
		watchers = append(watchers, ImageWatcher{Address: address, ClientID: id, Cookie: value})
	}
	return watchers, nil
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
