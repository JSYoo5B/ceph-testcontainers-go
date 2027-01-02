package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

func readConfiguration(ctx context.Context, run cliQuery) ([]ConfigEntry, error) {
	return readConfigSnapshot(ctx, run, "")
}

// Before writing the first module option, check that its exact identity
// will be observable even if the MON omits the manager in JSON.
func readConfigSnapshot(ctx context.Context, run cliQuery, pendingName string) ([]ConfigEntry, error) {
	data, err := runConfigCommand(ctx, run, "dump", "--format", "json")
	if err != nil {
		return nil, err
	}
	entries, err := decodeConfigRows(data)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(pendingName, "mgr/") || slices.ContainsFunc(entries, func(e ConfigEntry) bool {
		return strings.HasPrefix(e.Name, "mgr/") && strings.Count(e.Name, "/") == 2
	}) {
		plain, err := runConfigCommand(ctx, run, "dump", "--format", "plain")
		if err != nil {
			return nil, err
		}
		if err := resolveConfigNames(entries, string(plain)); err != nil {
			return nil, err
		}
	}
	if err := validateConfigEntries(entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// runConfigCommand runs `ceph config ...` and redacts a native failure; the
// native output can contain stored values. A cancelled context is reported as
// the context error.
func runConfigCommand(ctx context.Context, run cliQuery, args ...string) ([]byte, error) {
	data, err := run(ctx, append([]string{"config"}, args...)...)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("Ceph configuration command: %w", ctx.Err())
		}
		return nil, quiet(errors.New("Ceph configuration command failed; native output is redacted"), err)
	}
	return data, nil
}
