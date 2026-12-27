package notification

import (
	"context"
	_ "embed"
	"errors"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

//go:embed legacy_stats.py
var legacyStatsScript string

// readLegacyStats reads the queue in the notification pool of the zone that the
// gateway runs in. The configured scope cannot select it: on Reef, zone get
// with a realm but no zone reads the default realm's zone. The caller holds the
// owning cluster's mutex.
func readLegacyStats(ctx context.Context, g *gwbase.Core, target testcontainers.Container, queue string) ([]byte, error) {
	scope, err := g.RuntimeScope(ctx)
	if err != nil {
		return nil, err
	}
	data, err := g.CommandIn(ctx, target, scope, "zone", "get")
	if err != nil {
		return nil, err
	}
	var zone struct {
		Pool string `json:"notif_pool"`
	}
	if strictjson.Decode(data, &zone, strictjson.Options{}) != nil || zone.Pool == "" {
		return nil, errors.New("missing RGW notification pool")
	}
	pool, namespace, _ := strings.Cut(zone.Pool, ":")
	if pool == "" || queue == "" {
		return nil, errMalformedTopic
	}
	return g.PythonIn(ctx, target, legacyStatsScript, pool, namespace, queue)
}
