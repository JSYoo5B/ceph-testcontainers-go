package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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
		Name     string           `json:"name"`
		Location monCRUSHLocation `json:"crush_location"`
	} `json:"mons"`
}

type monCRUSHLevel struct {
	Key   string `json:"key"`
	Value string `json:"val"`
}

// monCRUSHLocation reads both forms of a MON's crush_location. Reef, Squid
// before 19.2.4 and Tentacle before 20.2.3 print a string such as
// "{zone=a}". Later patches print an array of key and val objects.
type monCRUSHLocation []monCRUSHLevel

func (l *monCRUSHLocation) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || data[0] != '"' {
		if err := json.Unmarshal(data, (*[]monCRUSHLevel)(l)); err != nil {
			return err
		}
		if slices.ContainsFunc(*l, func(level monCRUSHLevel) bool { return level.Key == "" || level.Value == "" }) {
			return errors.New("malformed MON CRUSH location")
		}
		return nil
	}
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	body, opened := strings.CutPrefix(text, "{")
	body, closed := strings.CutSuffix(body, "}")
	if !opened || !closed {
		return errors.New("malformed MON CRUSH location")
	}
	*l = nil
	if body == "" {
		return nil
	}
	for _, level := range strings.Split(body, ",") {
		key, value, ok := strings.Cut(level, "=")
		if !ok || key == "" || value == "" {
			return errors.New("malformed MON CRUSH location")
		}
		*l = append(*l, monCRUSHLevel{key, value})
	}
	return nil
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
	// A location may repeat a key. A MON with conflicting zones gets the empty
	// zone, which matches no other MON.
	zones := make(map[string]string)
	for _, member := range mon.Mons {
		for _, location := range member.Location {
			if location.Key != "zone" {
				continue
			}
			zone := location.Value
			if known, ok := zones[member.Name]; ok && known != zone {
				zone = ""
			}
			zones[member.Name] = zone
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
