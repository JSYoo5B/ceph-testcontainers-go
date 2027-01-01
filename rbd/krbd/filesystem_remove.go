package krbd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// removeImage removes the image that Run created, by its ID, after its
// mapping is gone. rbd moves an image to the trash only by name, so it moves
// the owned image under the name that its ID has right now and requires the
// owned ID in the trash afterwards; it removes the trash entry by that ID.
// What it cannot tie to the fixture's own operation it reports and leaves:
// an image under the reserved name after a create whose outcome is unknown,
// and the owned image after a move whose outcome the owned ID in the trash
// did not confirm. It never restores or removes another entry.
func (c *Container) removeImage(ctx context.Context) (err error) {
	const op = "remove the filesystem image"
	o := &c.owned
	if !o.started || o.removed {
		return nil
	}
	if o.kept != nil {
		return o.kept
	}
	defer func() {
		if errors.Is(err, kernelclient.ErrUnresolved) {
			o.kept = err
		}
	}()
	if o.uncertain {
		if err := c.resolveCreate(ctx, op); err != nil || o.removed {
			return err
		}
	}
	p := c.Prepared
	trash, err := c.trash(ctx, op, p.Pool, p.Namespace)
	if err != nil {
		return err
	}
	if o.removed {
		return nil
	}
	if !slices.ContainsFunc(trash, func(e trashEntry) bool { return e.ID == p.ID }) {
		if err := c.trashOwned(ctx, op); err != nil || o.removed {
			return err
		}
	}
	o.moving = ""
	removed, err := c.rbd(ctx, op, append(append([]string{"trash", "rm"}, poolArgs(p.Pool, p.Namespace)...), "--image-id", p.ID)...)
	if err != nil {
		return err
	}
	if removed.ExitCode != 0 {
		return fmt.Errorf("%w; the image stays in the trash", rbdFailure(op, "trash rm "+p.ID, removed))
	}
	o.removed = true
	return nil
}

// resolveCreate ties the image under the reserved name to the fixture after
// a create whose image ID Run did not read. Only a create that reported
// success makes the image there the fixture's; after a create whose outcome
// is unknown or failed, an image or a partial entry under the reserved name
// is reported and kept.
func (c *Container) resolveCreate(ctx context.Context, op string) error {
	o, p := &c.owned, c.Prepared
	spec := imageSpec(p.Pool, p.Namespace, o.reserved)
	found, err := c.findImage(ctx, op, p.Pool, p.Namespace, o.reserved, "")
	if err != nil {
		return err
	}
	if found != nil && o.succeeded {
		return c.claim(op, found)
	}
	if found != nil {
		return retained(op, "the create of %s has no known outcome, and the image %s under that name cannot be tied to it", spec, found.ID)
	}
	listed, err := c.rbd(ctx, op, append([]string{"ls"}, poolArgs(p.Pool, p.Namespace)...)...)
	if err != nil {
		return err
	}
	if missingImageScope(listed, p.Pool, p.Namespace) {
		o.uncertain, o.removed = false, true
		return nil
	}
	if listed.ExitCode != 0 {
		return rbdFailure(op, "ls", listed)
	}
	if slices.Contains(strings.Fields(string(listed.Stdout)), o.reserved) {
		return retained(op, "the name %s is listed without an image that rbd info opens, as an interrupted create leaves it, and no ID ties it to the fixture", spec)
	}
	o.uncertain, o.removed = false, true
	return nil
}

type trashEntry struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// trash lists the trash of a pool namespace.
func (c *Container) trash(ctx context.Context, op, pool, namespace string) ([]trashEntry, error) {
	listed, err := c.rbd(ctx, op, append([]string{"trash", "ls", "--format", "json"}, poolArgs(pool, namespace)...)...)
	if err != nil {
		return nil, err
	}
	if missingImageScope(listed, pool, namespace) {
		c.owned.removed = true
		return nil, nil
	}
	var entries []trashEntry
	if listed.ExitCode != 0 {
		return nil, rbdFailure(op, "trash ls", listed)
	}
	if err := json.Unmarshal(listed.Stdout, &entries); err != nil {
		return nil, fmt.Errorf("decode rbd trash ls: %w", err)
	}

	return entries, nil
}

// trashMoveFailure classifies an rbd trash mv that exited nonzero. librbd
// refuses with EBUSY before it moves anything, such as while the kernel
// client's watch outlives the unmap briefly, so the image stays where it was
// and the move is retried until expired. Any other failure can come after
// librbd added the trash entry and before it removed the image's name, so
// the move has no known outcome. known reports whether the outcome is known.
func trashMoveFailure(op, spec, id string, moved supervised.Result, expired bool) (retry, known bool, err error) {
	if moved.ExitCode != ebusy {
		return false, false, retained(op, "rbd trash mv %s exited %d: %s; the move of the fixture's image %s has no known outcome and may have left its trash entry; trash entries of that name were not restored",
			spec, moved.ExitCode, lastLine(moved.Stderr), id)
	}
	if expired {
		return false, true, fmt.Errorf("%w; the image %s stays", rbdFailure(op, "trash mv "+spec, moved), id)
	}
	return true, true, nil
}

// trashOwned moves the owned image to the trash under the name that its ID
// has now, and requires the owned ID in the trash afterwards: the move of
// that name then moved the owned image. A move whose outcome is unknown, or
// one after which the owned ID is not in the trash, cannot be attributed:
// it may have moved another image that took the name. The image and every
// trash entry then stay as they are, and this and every later call report
// it.
func (c *Container) trashOwned(ctx context.Context, op string) error {
	o, p := &c.owned, c.Prepared
	current, err := c.findImage(ctx, op, p.Pool, p.Namespace, "", p.ID)
	if err != nil {
		return err
	}
	if current == nil {
		o.removed = true
		return nil
	}
	if o.moving != "" {
		return retained(op, "an earlier move of %s to the trash has no known outcome, and the fixture's image %s is %s; trash entries of that name were not restored",
			imageSpec(p.Pool, p.Namespace, o.moving), p.ID, current.Name)
	}
	spec := imageSpec(p.Pool, p.Namespace, current.Name)
	deadline := time.Now().Add(time.Minute)
	for {
		o.moving = current.Name
		moved, err := c.rbd(ctx, op, "trash", "mv", spec)
		if err != nil {
			return err
		}
		if moved.ExitCode == 0 {
			break
		}
		retry, known, err := trashMoveFailure(op, spec, p.ID, moved, time.Now().After(deadline))
		if known {
			o.moving = ""
		}
		if !retry {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", op, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	after, err := c.trash(ctx, op, p.Pool, p.Namespace)
	if err != nil {
		return err
	}
	if o.removed {
		return nil
	}
	if !slices.ContainsFunc(after, func(e trashEntry) bool { return e.ID == p.ID }) {
		return retained(op, "rbd trash mv %s moved an image other than the fixture's %s; trash entries of that name were not restored", spec, p.ID)
	}
	return nil
}
