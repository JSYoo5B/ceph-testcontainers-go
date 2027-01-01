package rgw_test

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestPlacementPollOptionAbsent(t *testing.T) {
	const (
		metaPoll = "rgw_meta_sync_poll_interval"
		dataPoll = "rgw_data_sync_poll_interval"
		lease    = "rgw_sync_lease_period"
	)
	enoent := func(reason string) error {
		return &ceph.NativeFailure{Program: "ceph", ExitCode: 2, Errno: "ENOENT", Reason: reason}
	}
	unknownKey := func(option string) error { return enoent("Error ENOENT: unrecognized key '" + option + "'") }
	bare := enoent("Error ENOENT:")
	refused := &ceph.NativeFailure{Program: "ceph", ExitCode: 13, Errno: "EACCES", Reason: "Error EACCES: access denied"}
	interrupted := errors.New("exec interrupted")
	const quincy = "rgw_sync_lease_period\nrgw_sync_log_trim_interval\n"
	for _, test := range []struct {
		name    string
		option  string
		get     error
		list    string
		listErr error
		absent  bool
	}{
		{name: "named unknown key", option: metaPoll, get: unknownKey(metaPoll), listErr: interrupted, absent: true},
		{name: "bare ENOENT, meta poll not listed", option: metaPoll, get: bare, list: quincy, absent: true},
		{name: "bare ENOENT, data poll not listed", option: dataPoll, get: bare, list: quincy, absent: true},
		{name: "bare ENOENT, option listed", option: metaPoll, get: bare, list: quincy + metaPoll + "\n"},
		{name: "bare ENOENT, empty list", option: metaPoll, get: bare},
		{name: "bare ENOENT, list without the lease option", option: metaPoll, get: bare, list: "fsid\n"},
		{name: "bare ENOENT, list failed", option: metaPoll, get: bare, list: quincy, listErr: interrupted},
		{name: "another unknown key", option: metaPoll, get: unknownKey(dataPoll), list: quincy},
		{name: "another missing resource", option: metaPoll, get: enoent("Error ENOENT: unrecognized pool 'data'"), list: quincy},
		{name: "another errno", option: metaPoll, get: refused, list: quincy},
		{name: "no native failure", option: metaPoll, get: interrupted, list: quincy},
		{name: "mandatory lease, named", option: lease, get: unknownKey(lease), list: quincy},
		{name: "mandatory lease, bare", option: lease, get: bare, list: "fsid\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := placementPollOptionAbsent(test.option, test.get, func() ([]byte, error) { return []byte(test.list), test.listErr })
			if test.absent {
				if err != nil {
					t.Fatalf("absent option was refused: %v", err)
				}
				return
			}
			if !errors.Is(err, test.get) {
				t.Fatalf("error = %v, want the config get failure %v", err, test.get)
			}
		})
	}
}
