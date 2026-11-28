package ceph

import (
	"context"
	"errors"
	"math"
	"strconv"
)

// FullRatios are global OSDMap utilization thresholds, expressed as fractions
// of capacity. These are separate from central configuration and pool quotas.
// Native OSDMap storage uses float32; observations retain its normalized value.
type FullRatios struct {
	NearFull, BackfillFull, Full float64
}

// FullRatioSnapshot is one native OSDMap observation. Epoch is not a generation
// for these thresholds: unrelated OSDMap changes can advance it too. The values
// describe map policy, not whether any OSD has reported the corresponding state.
type FullRatioSnapshot struct {
	FSID   string
	Epoch  uint32
	Ratios FullRatios
}

// fullRatiosSession is the observation session of the full ratios, which
// override.SetFullRatios also writes through.
type fullRatiosSession struct {
	observationSession
}

// fullRatiosSession captures the session. The caller holds the topology
// lock; the reads never switch to a replacement control handle.
func (c *Container) fullRatiosSession(ctx context.Context) (fullRatiosSession, error) {
	session, err := c.observationSession(ctx, "full ratios")
	return fullRatiosSession{session}, err
}

// FSID returns the cluster identity that the session captured.
func (session fullRatiosSession) FSID() string { return session.fsid }

// Read reads the three thresholds and the map epoch, guarded by the captured
// identity before and after the read.
func (session fullRatiosSession) Read(ctx context.Context) (FullRatioSnapshot, error) {
	if err := session.checkFSID(ctx); err != nil {
		return FullRatioSnapshot{}, err
	}
	data, err := session.query(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return FullRatioSnapshot{}, err
	}
	snapshot, err := decodeFullRatios(data, session.fsid)
	if err != nil || ctx.Err() != nil {
		return FullRatioSnapshot{}, session.decodeFailed(ctx, err)
	}
	if err := session.checkFSID(ctx); err != nil {
		return FullRatioSnapshot{}, err
	}
	return snapshot, nil
}

// SetRatio sets one of the thresholds "nearfull", "backfillfull" or "full".
func (session fullRatiosSession) SetRatio(ctx context.Context, name string, value float64) error {
	switch name {
	case "nearfull", "backfillfull", "full":
	default:
		return invalidRequest("unknown full ratio %q", name)
	}
	return overrideMutation(ctx, session.control, session.bound, "osd", "set-"+name+"-ratio", strconv.FormatFloat(value, 'g', -1, 64))
}

// CheckIdentity refuses a cluster whose original bootstrap identity is not fsid.
func (session fullRatiosSession) CheckIdentity(ctx context.Context, fsid string) error {
	if session.fsid != fsid {
		return clientOperationError(ctx, "full ratios override original bootstrap identity changed", nil)
	}
	return nil
}

func decodeFullRatios(data []byte, fsid string) (FullRatioSnapshot, error) {
	var native struct {
		FSID         *string  `json:"fsid"`
		Epoch        *uint32  `json:"epoch"`
		NearFull     *float64 `json:"nearfull_ratio"`
		BackfillFull *float64 `json:"backfillfull_ratio"`
		Full         *float64 `json:"full_ratio"`
	}
	if err := decodeNativeReport(data, &native); err != nil || native.FSID == nil || *native.FSID != fsid || native.Epoch == nil || native.NearFull == nil || native.BackfillFull == nil || native.Full == nil {
		return FullRatioSnapshot{}, errors.New("incomplete native full ratios")
	}
	ratios := FullRatios{NearFull: *native.NearFull, BackfillFull: *native.BackfillFull, Full: *native.Full}
	for _, ratio := range []float64{ratios.NearFull, ratios.BackfillFull, ratios.Full} {
		if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
			return FullRatioSnapshot{}, errors.New("invalid native full ratio")
		}
	}
	return FullRatioSnapshot{FSID: fsid, Epoch: *native.Epoch, Ratios: ratios}, nil
}
