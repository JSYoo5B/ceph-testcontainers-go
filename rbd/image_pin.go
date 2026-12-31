package rbd

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"
)

// ImageIdentity identifies one format 2 image and the names at capture.
// An empty Namespace denotes the default namespace.
type ImageIdentity struct {
	FSID      string
	Pool      string
	PoolID    int64
	Namespace string
	Name      string
	ImageID   string
}

// ImagePin retains an identity for read-only observations on its original
// cluster. It neither owns the image nor prevents changes by other clients.
type ImagePin struct {
	cluster *ceph.Container
	image   ImageIdentity
}

// Identity returns a copy of the identity captured by PinImage.
//
//purpose:observation
func (p *ImagePin) Identity() ImageIdentity { return p.image }

// PinImage resolves an active format 2 image twice within the same FSID,
// pool ID and namespace. Names follow InitPool's rules. Use "" for the
// default namespace. A namespace has no generation ID. Do not remove and
// recreate it during a test. All pin operations use separate native reads,
// bounded by the startup timeout and 4 MiB per output stream. A change and
// reversal between reads can go undetected.
//
//purpose:observation
func PinImage(ctx context.Context, c *ceph.Container, pool, namespace, image string) (*ImagePin, error) {
	if c == nil {
		return nil, errNilCluster
	}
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
	p := &ImagePin{cluster: c, image: ImageIdentity{Pool: pool, Namespace: namespace, Name: image}}
	err := p.observe(ctx, func(r imageReader) error {
		id, err := r.lookup(image)
		if err != nil {
			return err
		}
		p.image = r.image
		p.image.ImageID = id
		r.image = p.image
		return r.checkImage()
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

type imageReader struct {
	ctx     context.Context
	cluster *ceph.Container
	image   ImageIdentity
}

func (p *ImagePin) observe(ctx context.Context, read func(imageReader) error) error {
	if p == nil || p.cluster == nil {
		return servicehook.Invalid(errors.New("missing RBD image pin"))
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(p.cluster))
	defer cancel()
	if err := servicehook.LockTopology(ctx, p.cluster); err != nil {
		return err
	}
	defer servicehook.Unlock(p.cluster)
	if err := controlReady(ctx, p.cluster); err != nil {
		return err
	}
	r := imageReader{ctx, p.cluster, p.image}
	if err := r.checkPool(); err != nil {
		return err
	}
	if err := r.checkNamespace(); err != nil {
		return err
	}
	if err := read(r); err != nil {
		return err
	}
	if err := r.checkNamespace(); err != nil {
		return err
	}
	if err := r.checkPool(); err != nil {
		return err
	}
	return ctx.Err()
}

func (r imageReader) run(args ...string) ([]byte, error) {
	return servicehook.BoundedClientCommand(r.ctx, r.cluster, nativeIdentity.MaxBytes, args...)
}

func (r *imageReader) checkPool() error {
	data, err := r.run("ceph", "osd", "dump", "--format", "json")
	if err != nil {
		return fmt.Errorf("read RBD pool map: %w", err)
	}
	pin := clientIdentity{fsid: r.image.FSID, poolID: r.image.PoolID}
	if err := pin.checkPoolMap(data, r.image.Pool); err != nil {
		return err
	}
	r.image.FSID, r.image.PoolID = pin.fsid, pin.poolID
	return nil
}

func (r imageReader) checkNamespace() error {
	if r.image.Namespace == "" {
		return nil
	}
	var rows []struct {
		Name string `json:"name"`
	}
	data, err := r.run("rbd", "namespace", "list", "--pool", r.image.Pool, "--format", "json")
	if err != nil {
		return fmt.Errorf("list RBD namespaces: %w", err)
	}
	if err := strictjson.Decode(data, &rows, nativeIdentity); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, row := range rows {
		if row.Name == "" || seen[row.Name] {
			return errors.New("invalid RBD namespace listing")
		}
		seen[row.Name] = true
	}
	if !seen[r.image.Namespace] {
		return servicehook.Invalid(errors.New("pinned RBD namespace is absent"))
	}
	return nil
}

func (r imageReader) scope() []string {
	args := []string{"--pool", r.image.Pool}
	if r.image.Namespace != "" {
		args = append(args, "--namespace", r.image.Namespace)
	}
	return args
}

func (r imageReader) query(dst any, args ...string) error {
	cmd := append([]string{"rbd"}, args...)
	cmd = append(cmd, r.scope()...)
	data, err := r.run(append(cmd, "--format", "json")...)
	if err != nil {
		return fmt.Errorf("rbd %s: %w", args[0], err)
	}
	if !utf8.Valid(data) {
		return errors.New("invalid RBD text")
	}
	if err := strictjson.Decode(data, dst, nativeIdentity); err != nil {
		return fmt.Errorf("decode rbd %s: %w", args[0], err)
	}
	return nil
}

var imageIDPattern = regexp.MustCompile(`^[a-zA-Z0-9]+$`)

type imageRecord struct {
	Format int    `json:"format"`
	Name   string `json:"name"`
	ID     string `json:"id"`
}

func (r imageReader) lookup(name string) (string, error) {
	var info imageRecord
	if err := r.query(&info, "info", "--image", name); err != nil {
		return "", err
	}
	if info.Format != 2 || info.Name != name || !imageIDPattern.MatchString(info.ID) {
		return "", errors.New("missing or inconsistent format 2 RBD identity")
	}
	return info.ID, nil
}

func (r imageReader) checkImage() error {
	id, err := r.lookup(r.image.Name)
	if err != nil {
		return err
	}
	if id != r.image.ImageID {
		return servicehook.Invalid(errors.New("pinned RBD image was replaced"))
	}
	return nil
}

// listomapkeys writes one key per line. Refuse duplicate or broken lines.
// The supervisor checks completeness even when truncation ends on a newline.
func (r imageReader) keys(object string) (map[string]bool, error) {
	args := append([]string{"rados"}, r.scope()...)
	data, err := r.run(append(args, "listomapkeys", object)...)
	if err != nil {
		return nil, fmt.Errorf("read %s keys: %w", object, err)
	}
	keys := make(map[string]bool)
	for line := range strings.SplitAfterSeq(string(data), "\n") {
		if line == "" {
			continue
		}
		key, ok := strings.CutSuffix(line, "\n")
		if !ok || key == "" || keys[key] {
			return nil, errors.New("invalid RBD object key listing")
		}
		keys[key] = true
	}
	return keys, nil
}
