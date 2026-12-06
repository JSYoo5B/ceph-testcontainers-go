package mgrimage

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// moduleSource supplies one native metadata snapshot or its query error. It
// tests classification only; it provides no evidence about a real image.
type moduleSource struct {
	modules []ceph.MGRModuleState
	err     error
}

func (s moduleSource) MGRModules(context.Context) ([]ceph.MGRModuleState, error) {
	return s.modules, s.err
}

func TestCheckDashboardUsesNativeMetadata(t *testing.T) {
	queryFailure := errors.New("query failed")
	for _, test := range []struct {
		name    string
		modules []ceph.MGRModuleState
		err     error
		want    error
	}{
		{"runnable", []ceph.MGRModuleState{{Name: "dashboard", Available: true, CanRun: true}}, nil, nil},
		{"module absent", []ceph.MGRModuleState{{Name: "volumes", Available: true, CanRun: true}}, nil, ceph.ErrImageCapability},
		{"metadata absent", []ceph.MGRModuleState{{Name: "dashboard", CanRun: true}}, nil, ceph.ErrImageCapability},
		{"dependency missing", []ceph.MGRModuleState{{Name: "dashboard", Available: true, ErrorString: "missing dependency"}}, nil, ceph.ErrImageCapability},
		{"query failed", nil, queryFailure, queryFailure},
		{"canceled", nil, context.Canceled, context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := CheckDashboard(t.Context(), moduleSource{test.modules, test.err})
			if !errors.Is(err, test.want) {
				t.Fatalf("CheckDashboard() = %v, want %v", err, test.want)
			}
		})
	}
}
