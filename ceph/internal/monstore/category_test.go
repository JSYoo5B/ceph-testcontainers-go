package monstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// Every failed Docker call of a store record gets the category of a read or
// of a dispatched change and keeps the original error.
func TestStoreFailuresAreClassified(t *testing.T) {
	boom := errors.New("the engine does not answer")
	read, dispatched := errors.New("read"), errors.New("dispatched")
	mark := func(kind error) func(context.Context, error) error {
		return func(_ context.Context, err error) error {
			if err == nil {
				return nil
			}
			return fmt.Errorf("%w: %w", kind, err)
		}
	}
	noClient := func(context.Context) (volumeDocker, error) { return nil, boom }
	create := func(r *Volume) error { return r.Create(t.Context()) }
	inspect := func(r *Volume) error { return r.inspect(t.Context()) }
	offline := func(r *Volume) error {
		r.Attachment, r.Endpoint = nil, &Endpoint{}
		_, err := r.OfflineVolume(t.Context())
		return err
	}
	release := func(r *Volume) error {
		r.Attachment = nil
		return r.release(t.Context(), false)
	}
	for _, tc := range []struct {
		name string
		call func(*Volume) error
		fail func(*Volume, *dockerFake)
		kind error
	}{
		{"create client", create, func(r *Volume, _ *dockerFake) { r.newClient = noClient }, read},
		{"create", create, func(_ *Volume, d *dockerFake) { d.createErr = boom }, dispatched},
		{"inspect client", inspect, func(r *Volume, _ *dockerFake) { r.newClient = noClient }, read},
		{"inspect", inspect, func(_ *Volume, d *dockerFake) { d.inspectErr = boom }, read},
		{"offline list", offline, func(_ *Volume, d *dockerFake) { d.listErr = boom }, read},
		{"offline close", offline, func(_ *Volume, d *dockerFake) { d.closeErr = boom }, read},
		{"release client", release, func(r *Volume, _ *dockerFake) { r.newClient = noClient }, read},
		{"release inspect", release, func(_ *Volume, d *dockerFake) { d.inspectErr = boom }, read},
		{"release remove", release, func(_ *Volume, d *dockerFake) { d.removeErr = boom }, dispatched},
		{"release close", release, func(_ *Volume, d *dockerFake) { d.closeErr = boom }, read},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, r, d := monStoreBoundFixture(t)
			if tc.name == "create" || tc.name == "create client" {
				r.Phase, r.createRequested, r.createdAt = Planned, false, ""
			}
			r.ClassifyRead, r.ClassifyDispatched = mark(read), mark(dispatched)
			tc.fail(r, d)
			if err := tc.call(r); !errors.Is(err, tc.kind) || !errors.Is(err, boom) {
				t.Fatalf("got %v, want the category %v", err, tc.kind)
			}
		})
	}
}
