package dashboard

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// configKey is one config-key entry that Start replaced.
type configKey struct {
	replacedValue
}

// configKeyValue reads a config-key entry and whether it exists.
func configKeyValue(ctx context.Context, c *ceph.Container, name string) ([]byte, bool, error) {
	value, err := c.Ceph(ctx, "config-key", "get", name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", name, err)
	}
	return value, true, nil
}

func readConfigKey(ctx context.Context, c *ceph.Container, name string) (*configKey, error) {
	value, found, err := configKeyValue(ctx, c, name)
	if err != nil {
		return nil, err
	}
	return &configKey{replacedValue{name: name, existed: found, previous: value}}, nil
}

// restore puts the prior entry back, or removes an entry that did not exist
// before Start, when the stored entry is still the one Start installed.
func (k *configKey) restore(ctx context.Context, c *ceph.Container) error {
	return k.replacedValue.restore(ctx,
		func(ctx context.Context) ([]byte, bool, error) { return configKeyValue(ctx, c, k.name) },
		func(ctx context.Context) error {
			_, err := c.Ceph(ctx, "config-key", "rm", k.name)
			return err
		},
		func(ctx context.Context, previous []byte) error {
			return runWithInput(ctx, c, "restore "+k.name, previous, "config-key", "set", k.name, "-i", "-")
		})
}

// multiclusterState is the module's multi-cluster record before Start. The
// module can write it with the session token at login. Restore removes a new
// record with positive evidence that it belongs to the owned account.
type multiclusterState struct {
	existed bool
}

const multiclusterOption = "mgr/dashboard/MULTICLUSTER_CONFIG"

func readMulticluster(ctx context.Context, c *ceph.Container) (*multiclusterState, error) {
	_, found, err := multiclusterValue(ctx, c)
	if err != nil {
		return nil, err
	}
	return &multiclusterState{existed: found}, nil
}

func multiclusterValue(ctx context.Context, c *ceph.Container) (string, bool, error) {
	return managerOption(ctx, c, multiclusterOption)
}

// managerOption reads the unmasked mgr entry that the module commands write.
// Decode locally to distinguish an absent option from an explicitly empty
// value and to reject ambiguous unmasked entries before restoring a setting.
func managerOption(ctx context.Context, c *ceph.Container, name string) (string, bool, error) {
	data, err := c.Ceph(ctx, "config", "dump", "--format", "json")
	if err != nil {
		return "", false, err
	}
	var entries []struct {
		Section string  `json:"section"`
		Mask    string  `json:"mask"`
		Name    string  `json:"name"`
		Value   *string `json:"value"`
	}
	if err := strictjson.Decode(data, &entries, strictjson.Options{RejectNull: true}); err != nil || entries == nil {
		return "", false, errors.New("decode config dump")
	}
	var value *string
	for _, entry := range entries {
		if entry.Section == "mgr" && entry.Mask == "" && entry.Name == name {
			if value != nil || entry.Value == nil {
				return "", false, errors.New("invalid stored manager configuration entry")
			}
			value = entry.Value
		}
	}
	if value == nil {
		return "", false, nil
	}
	return *value, true, nil
}

func (m *multiclusterState) restore(ctx context.Context, c *ceph.Container, username string) error {
	if m.existed {
		return nil
	}
	value, found, err := multiclusterValue(ctx, c)
	if err != nil || !found {
		return err
	}
	if !onlyUser(value, username) {
		return nil
	}
	if _, err := c.Ceph(ctx, "config", "rm", "mgr", multiclusterOption); err != nil {
		return fmt.Errorf("remove the dashboard multi-cluster record: %w", err)
	}
	return nil
}

// onlyUser requires the owned account in the current user and in every row
// of a nonempty cluster configuration.
func onlyUser(value, username string) bool {
	var record struct {
		CurrentUser string `json:"current_user"`
		Config      map[string][]struct {
			User string `json:"user"`
		} `json:"config"`
	}
	if strictjson.Decode([]byte(value), &record, strictjson.Options{RejectNull: true}) != nil ||
		username == "" || record.CurrentUser != username || len(record.Config) == 0 {
		return false
	}
	for _, clusters := range record.Config {
		if len(clusters) == 0 {
			return false
		}
		for _, cluster := range clusters {
			if cluster.User != username {
				return false
			}
		}
	}
	return true
}
