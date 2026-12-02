package clockimage

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/containerd/errdefs"
)

// clockFiles returns file bytes or a transport failure to exercise only the
// distinction between missing image content and an inconclusive read.
//
//testdouble:unit-substitute
type clockFiles struct{ failure error }

func (f clockFiles) CopyFileFromContainer(context.Context, string) (io.ReadCloser, error) {
	if f.failure != nil {
		return nil, f.failure
	}
	return io.NopCloser(strings.NewReader("file")), nil
}

func TestReadFilesDistinguishesMissingContentFromTransportFailure(t *testing.T) {
	transport := errors.New("transport disconnected")
	for _, test := range []struct {
		err     error
		missing bool
	}{{errdefs.ErrNotFound, true}, {transport, false}, {nil, false}} {
		manifest, interposer, err := ReadFiles(t.Context(), clockFiles{test.err})
		if errors.Is(err, ErrCapability) != test.missing {
			t.Fatalf("failure %v image category=%v", test.err, err)
		}
		if test.err == transport && !errors.Is(err, transport) {
			t.Fatalf("transport cause lost: %v", err)
		}
		if test.err == nil && (string(manifest) != "file" || string(interposer) != "file" || err != nil) {
			t.Fatalf("files not read: %q %q %v", manifest, interposer, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := ReadFiles(ctx, clockFiles{errdefs.ErrNotFound}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrCapability) {
		t.Fatalf("cancellation became missing content: %v", err)
	}
}
