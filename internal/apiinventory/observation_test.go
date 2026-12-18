package apiinventory_test

import (
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	fsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/quiesce"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
)

func TestObservationConventions(t *testing.T) {
	for _, event := range []any{
		ceph.HealthWatchEvent{}, ceph.OSDWatchEvent{}, ceph.PoolPGWatchEvent{}, ceph.MonitorWatchEvent{}, ceph.ManagerWatchEvent{},
		cephfs.MDSWatchEvent{}, fsmirror.DirectoryWatchEvent{}, quiesce.SetWatchEvent{}, session.WatchEvent{}, snapschedule.LeaseWatchEvent{}, subvolume.CloneWatchEvent{},
		rbd.ImageClientsWatchEvent{}, rbdmirror.ImageWatchEvent{}, rbdmirror.ReceiverWatchEvent{},
		multisite.SyncWatchEvent{}, multisite.BucketPolicyWatchEvent{}, multisite.BucketSyncWatchEvent{}, notification.QueueWatchEvent{},
	} {
		field := reflect.ValueOf(event).FieldByName("Payload")
		if field.Kind() != reflect.Pointer || !field.IsNil() {
			t.Errorf("%T lacks a nullable Payload", event)
		}
	}
	for _, watch := range []any{rbd.WatchImageClients, notification.WatchTopicQueue} {
		if reflect.TypeOf(watch).In(2) != reflect.TypeFor[ceph.WatchConfig]() {
			t.Errorf("%T must take cfg after the parent", watch)
		}
	}
	for _, daemon := range []any{ceph.MonitorContainer{}, ceph.ManagerContainer{}, cephfs.MDS{}, fsmirror.Daemon{}, rbdmirror.Daemon{}, rgw.Gateway{}} {
		if reflect.ValueOf(daemon).FieldByName("DaemonName").Kind() != reflect.String {
			t.Errorf("%T lacks DaemonName", daemon)
		}
	}
	for _, report := range []any{capture.Report{}, override.DebugLevelReceipt{}} {
		field, ok := reflect.TypeOf(report).FieldByName("SchemaVersion")
		if !ok || field.Tag.Get("json") != "schema_version" {
			t.Errorf("%T lacks an archive schema version", report)
		}
	}
}
