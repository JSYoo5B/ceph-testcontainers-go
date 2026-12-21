package ceph

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Model only the two files and failure boundaries of a single service.
type adminFiles struct {
	testcontainers.Container
	live, stage, path, fail string
	cancel                  context.CancelFunc
}

func (a *adminFiles) AdminTarget(name string) testcontainers.Container {
	if name == "mds.a" {
		return a
	}
	return nil
}

func (a *adminFiles) CopyToContainer(_ context.Context, data []byte, path string, mode int64) error {
	if mode != 0600 || path == serviceAdminPath {
		panic("unsafe staging")
	}
	a.path, a.stage = path, string(data)
	if a.fail == "copy" {
		return errors.New("private copy error")
	}
	if a.cancel != nil {
		a.cancel()
	}
	return nil
}

func (a *adminFiles) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if ctx.Err() != nil {
		return 1, nil, ctx.Err()
	}
	if a.fail == args[0] {
		return 13, strings.NewReader("private output"), nil
	}
	switch args[0] {
	case "sh":
		return 0, strings.NewReader(a.live), nil
	case "ceph":
		if args[4] != a.path {
			panic("wrong keyring")
		}
	case "mv":
		if args[2] != a.path || args[3] != serviceAdminPath {
			panic("wrong destination")
		}
		a.live = a.stage
		if a.fail == "ack" {
			return 1, nil, errors.New("private ack")
		}
	case "rm":
		if args[2] != a.path {
			panic("wrong cleanup")
		}
		a.stage = ""
	default:
		panic("unexpected command")
	}
	return 0, nil, nil
}

func TestRefreshServiceAdminKeyring(t *testing.T) {
	c := &Container{}
	c.settings.startupTimeout = time.Minute
	files := &adminFiles{live: "old"}
	c.extensions.getOrCreate("fixture", func() any { return files })
	g := c.serviceAdminGeneration()
	entry := []byte("private next")
	c.bootstrap.recordKeyring(entry)
	refresh := func(ctx context.Context) error { return c.RefreshServiceAdminKeyring(ctx, "mds.a") }
	g.begin([]byte("old"), entry)
	if !errors.Is(refresh(t.Context()), ErrInvalidRequest) {
		t.Fatal("accepted incomplete adoption")
	}
	g.ready = true
	if !errors.Is(c.RefreshServiceAdminKeyring(t.Context(), "removed"), ErrInvalidRequest) {
		t.Fatal("accepted removed service")
	}
	for _, tc := range []struct {
		fail string
		want error
	}{
		{"copy", ErrEnvironmentUnavailable}, {"cancel", context.Canceled}, {"ceph", ErrNativeFailure}, {"mv", ErrNativeFailure}, {"ack", ErrEnvironmentUnavailable}, {"custom", ErrInvalidRequest},
	} {
		t.Run(tc.fail, func(t *testing.T) {
			files.fail, files.live = tc.fail, "old"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.fail == "cancel" {
				files.cancel = cancel
			}
			if tc.fail == "custom" {
				files.live = "custom"
			}
			want := files.live
			if tc.fail == "ack" {
				want = string(entry)
			}
			err := refresh(ctx)
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "private") || files.live != want || files.stage != "" {
				t.Fatal("unsafe failure or wrong file state")
			}
			files.fail, files.cancel = "", nil
			if tc.fail == "custom" {
				return
			}
			if err := refresh(t.Context()); err != nil || files.live != string(entry) || files.stage != "" {
				t.Fatal("retry did not install verified generation")
			}
		})
	}
}
