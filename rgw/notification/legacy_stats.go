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

func readLegacyStats(ctx context.Context, g *gwbase.Core, target testcontainers.Container, queue string) ([]byte, error) {
	data, err := g.AdminCommandIn(ctx, target, "zone", "get")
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
