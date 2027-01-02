package harness

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// metadataPolicyControl provides explicit native fields to the independent
// original-process policy capture, including omitted and null fields.
type metadataPolicyControl struct {
	testcontainers.Container
	fsid, filesystem string
}

func (c metadataPolicyControl) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	a := args[3:]
	var text string
	switch {
	case slices.Equal(a, []string{"fsid"}):
		text = c.fsid
	case len(a) == 5 && a[0] == "fs" && a[1] == "get":
		text = c.filesystem
	default:
		return 0, nil, fmt.Errorf("unexpected capture command %q", args)
	}
	var stream bytes.Buffer
	header := [8]byte{1}
	binary.BigEndian.PutUint32(header[4:], uint32(len(text)))
	stream.Write(header[:])
	stream.WriteString(text)
	return 0, bytes.NewReader(stream.Bytes()), nil
}

func TestCephFSOriginalProcessCaptureMetadataPoolZero(t *testing.T) {
	for _, side := range []int{0, 1} {
		for _, field := range []string{`"metadata_pool":0`, `"metadata_pool":7`, `"metadata_pool":-1`, `"metadata_pool":null`, ""} {
			t.Run(fmt.Sprintf("%d/%s", side, field), func(t *testing.T) {
				replies := [2]string{`{"mdsmap":{"metadata_pool":7}}`, `{"mdsmap":{"metadata_pool":9}}`}
				replies[side] = `{"mdsmap":{` + field + `}}`
				p := CephFSOriginalProcessPolicy{
					Source:        &ceph.Container{Container: metadataPolicyControl{fsid: "source-fsid", filesystem: replies[0]}},
					Destination:   &ceph.Container{Container: metadataPolicyControl{fsid: "destination-fsid", filesystem: replies[1]}},
					SourceFS:      &cephfs.Filesystem{FilesystemName: "source"},
					DestinationFS: &cephfs.Filesystem{FilesystemName: "destination"},
				}
				err := p.Capture(t.Context())
				valid := field == `"metadata_pool":0` || field == `"metadata_pool":7`
				if (err == nil) != valid {
					t.Fatalf("capture field %q: %v", field, err)
				}
				if field == `"metadata_pool":0` && p.Pools[side] != 0 {
					t.Fatalf("zero pool changed: %v", p.Pools)
				}
			})
		}
	}
}

// dirmapReply answers the one dirmap command with a fixed result.
type dirmapReply struct {
	testcontainers.Container
	code           int
	stdout, stderr string
}

func (c dirmapReply) Exec(ctx context.Context, _ []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	var stream bytes.Buffer
	for kind, text := range []string{1: c.stdout, 2: c.stderr} {
		if text == "" {
			continue
		}
		header := [8]byte{byte(kind)}
		binary.BigEndian.PutUint32(header[4:], uint32(len(text)))
		stream.Write(header[:])
		stream.WriteString(text)
	}
	return c.code, &stream, nil
}

// TestCephFSOriginalProcessDirmap tells a directory that is still tracked
// from a lookup that failed.
func TestCephFSOriginalProcessDirmap(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	tracked := dirmapReply{stdout: `{"state":"mapped"}`}
	absent := dirmapReply{code: 2, stderr: "Error ENOENT: directory /exports is not tracked\n"}
	denied := dirmapReply{code: 13, stderr: "Error EACCES: access denied\n"}
	for name, tc := range map[string]struct {
		ctx     context.Context
		reply   dirmapReply
		tracked bool
		want    string
		cause   error
	}{
		"tracked as wanted":   {ctx: t.Context(), reply: tracked, tracked: true},
		"untracked as wanted": {ctx: t.Context(), reply: absent},
		"still tracked":       {ctx: t.Context(), reply: tracked, want: `the original directory /exports is still tracked: {"state":"mapped"}`},
		"missing":             {ctx: t.Context(), reply: absent, tracked: true, want: "look up the mapping of the directory /exports"},
		"refused lookup":      {ctx: t.Context(), reply: denied, want: "look up the mapping of the directory /exports"},
		"canceled lookup":     {ctx: canceled, reply: tracked, want: "look up the mapping of the directory /exports", cause: context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			p := CephFSOriginalProcessPolicy{Source: &ceph.Container{Container: tc.reply}, SourceFS: &cephfs.Filesystem{FilesystemName: "source"}}
			p.Directory = "/exports"
			err := p.checkDirmap(tc.ctx, tc.tracked)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.HasPrefix(err.Error(), tc.want) || strings.Contains(err.Error(), "%!") {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Fatalf("%v does not wrap %v", err, tc.cause)
			}
		})
	}
}
