package ceph

import (
	"context"
	"errors"
	"fmt"
)

// StretchModeStatus reports the OSDMap flags and the monmap tiebreaker.
// Degraded remains true during recovery until Ceph clears both flags.
type StretchModeStatus struct {
	Enabled    bool
	Degraded   bool
	Recovering bool
	Tiebreaker string
}

// StretchModeStatus reads two successive native maps through the control CLI.
// Place the CLI in the tiebreaker zone to observe either data site outage.
//
//purpose:observation
func (o *Observer) StretchModeStatus(ctx context.Context) (StretchModeStatus, error) {
	c, err := o.resolve()
	if err != nil {
		return StretchModeStatus{}, err
	}
	return lockedRead(ctx, c, c.stretchModeStatus)
}

// WaitForStretchDegraded waits for degraded mode outside recovery, bounded
// by ctx and the startup timeout. Disabled mode returns ErrInvalidRequest.
//
//purpose:observation
func (o *Observer) WaitForStretchDegraded(ctx context.Context) error {
	return o.waitStretch(ctx, true)
}

// WaitForStretchHealthy waits for both flags to clear, bounded by ctx and
// the startup timeout. Disabled mode returns ErrInvalidRequest.
// Call WaitForClean separately to wait for active and clean PGs.
//
//purpose:observation
func (o *Observer) WaitForStretchHealthy(ctx context.Context) error {
	return o.waitStretch(ctx, false)
}

func (o *Observer) waitStretch(ctx context.Context, degraded bool) error {
	c, err := o.resolve()
	if err != nil {
		return err
	}
	return c.lockedPoll(ctx, func(ctx context.Context) (bool, error, error) {
		s, err := c.stretchModeStatus(ctx)
		if err != nil {
			return false, err, nil
		}
		if !s.Enabled {
			return false, nil, invalidRequest("stretch mode is disabled")
		}
		return s.Degraded == degraded && !s.Recovering, nil, nil
	})
}

type stretchMonMap struct {
	Enabled    *bool  `json:"stretch_mode"`
	Tiebreaker string `json:"tiebreaker_mon"`
	Strategy   int    `json:"election_strategy"`
	Mons       []struct {
		Name     string `json:"name"`
		Location []struct {
			Key   string `json:"key"`
			Value string `json:"val"`
		} `json:"crush_location"`
	} `json:"mons"`
}

func readStretchMonMap(ctx context.Context, conn cephConn) (stretchMonMap, error) {
	var mon stretchMonMap
	data, err := conn.ceph(ctx, "mon", "dump", "--format", "json")
	if err != nil {
		return mon, err
	}
	if err := decodeInventory(data, &mon); err != nil {
		return mon, fmt.Errorf("decode stretch monmap: %w", err)
	}
	return mon, nil
}

func (mon stretchMonMap) checkRemoval(name string) error {
	if mon.Enabled == nil || !*mon.Enabled || mon.Tiebreaker == "" {
		return invalidRequest("cannot verify stretch mode membership")
	}
	if name == mon.Tiebreaker {
		return invalidRequest("stretch mode requires tiebreaker monitor %q", name)
	}
	zones := make(map[string]string)
	for _, member := range mon.Mons {
		for _, location := range member.Location {
			if location.Key == "zone" {
				zones[member.Name] = location.Value
			}
		}
	}
	for other, zone := range zones {
		if other != name && other != mon.Tiebreaker && zone != "" && zone == zones[name] {
			return nil
		}
	}
	return invalidRequest("stretch mode requires another monitor in the same zone before removing %q", name)
}

func (c *Container) stretchMaps(ctx context.Context) (stretchMonMap, nativeOSDMap, error) {
	mon, err := readStretchMonMap(ctx, c.conn())
	if err != nil {
		return mon, nativeOSDMap{}, err
	}
	data, err := c.conn().ceph(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return mon, nativeOSDMap{}, err
	}
	osd, err := decodeOSDMap(data)
	return mon, osd, err
}

func (c *Container) stretchModeStatus(ctx context.Context) (StretchModeStatus, error) {
	mon, osd, err := c.stretchMaps(ctx)
	if err != nil {
		return StretchModeStatus{}, err
	}
	return mon.status(osd)
}

func (mon stretchMonMap) status(osd nativeOSDMap) (StretchModeStatus, error) {
	s := osd.Stretch
	if mon.Enabled == nil || s == nil || s.Enabled == nil || s.Degraded == nil || s.Recovering == nil || *mon.Enabled != *s.Enabled || (*s.Enabled && mon.Tiebreaker == "") {
		return StretchModeStatus{}, errors.New("incomplete or inconsistent stretch mode maps")
	}
	return StretchModeStatus{Enabled: *s.Enabled, Degraded: *s.Degraded != 0, Recovering: *s.Recovering != 0, Tiebreaker: mon.Tiebreaker}, nil
}
