package ceph

import (
	"context"
	"errors"
	"fmt"
	"math"
)

// OSDCapacity is one osd df row for ID and UUID in cluster FSID.
// Byte fields multiply the reported whole KiB by 1024 without recovering
// sub-KiB precision. UtilizationPercent preserves Ceph's percentage and
// PGs counts placement groups. A nil counter was omitted. Zero available
// bytes is meaningful only with a positive reported total. The breakdown
// can exclude space included in UsedBytes.
type OSDCapacity struct {
	FSID                                  string
	ID                                    int
	UUID                                  string
	TotalBytes, UsedBytes, AvailableBytes *uint64
	DataBytes, OMAPBytes, MetadataBytes   *uint64
	UtilizationPercent                    *float64
	PGs                                   *uint64
}

// Capacity reads the cluster's latest space report for this owned OSD.
// Reporting is asynchronous and may lag writes or a stopped daemon.
// The original OSD must be marked in on both sides of the osd df query.
// An out OSD or a zero total returns an error because Ceph can report
// placeholder zeros when capacity statistics are unavailable.
// These reads cannot detect transient external replacements between them
// or establish when the manager received the counters.
//
//purpose:observation
func (o *OSDContainer) Capacity(ctx context.Context) (OSDCapacity, error) {
	c, err := o.cluster("OSDContainer.Capacity")
	if err != nil {
		return OSDCapacity{}, err
	}
	result, err := lockedRead(ctx, c, func(ctx context.Context) (OSDCapacity, error) {
		if !o.ownedBy(c) {
			return OSDCapacity{}, invalidRequest("capacity requires a current owned OSD")
		}
		s, err := c.observationSession(ctx, "OSD capacity")
		if err != nil {
			return OSDCapacity{}, err
		}
		if err := o.checkCapacityIdentity(ctx, s); err != nil {
			return OSDCapacity{}, err
		}
		data, err := s.query(ctx, "osd", "df", "--format", "json")
		if err != nil {
			return OSDCapacity{}, err
		}
		sample, err := decodeOSDCapacity(data, o.ID)
		if err != nil {
			return OSDCapacity{}, err
		}
		if err := o.checkCapacityIdentity(ctx, s); err != nil {
			return OSDCapacity{}, err
		}
		if err := ctx.Err(); err != nil {
			return OSDCapacity{}, err
		}
		sample.FSID, sample.UUID = s.fsid, o.nativeUUID
		return sample, nil
	})
	return result, oneShotError(err)
}

// The manager's df row identifies the OSD by number alone. Check that
// number against the same pinned cluster and registration on both sides.
func (o *OSDContainer) checkCapacityIdentity(ctx context.Context, s observationSession) error {
	data, err := s.query(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return err
	}
	var identity struct {
		FSID string `json:"fsid"`
		OSDs []struct {
			ID   *int   `json:"osd"`
			UUID string `json:"uuid"`
		} `json:"osds"`
	}
	if err := decodeNativeReport(data, &identity); err != nil {
		return s.decodeFailed(ctx, err)
	}
	if identity.FSID != s.fsid {
		return errors.New("capacity OSDMap does not identify the original cluster")
	}
	dump, err := decodeOSDPolicyDump(data)
	if err != nil {
		return s.decodeFailed(ctx, err)
	}
	state, err := resolveOwnedOSDState(dump, o.ID, registrationOf(o))
	if err != nil {
		return err
	}
	if !state.In {
		return errors.New("capacity unavailable for an out OSD")
	}
	return nil
}

type osdDFRow struct {
	ID          *int     `json:"id"`
	Name        string   `json:"name"`
	Total       *uint64  `json:"kb"`
	Used        *uint64  `json:"kb_used"`
	Available   *uint64  `json:"kb_avail"`
	Data        *uint64  `json:"kb_used_data"`
	OMAP        *uint64  `json:"kb_used_omap"`
	Metadata    *uint64  `json:"kb_used_meta"`
	Utilization *float64 `json:"utilization"`
	PGs         *uint64  `json:"pgs"`
}

func decodeOSDCapacity(data []byte, id int) (OSDCapacity, error) {
	var report struct {
		Nodes []osdDFRow `json:"nodes"`
	}
	if err := decodeNativeReport(data, &report); err != nil {
		return OSDCapacity{}, fmt.Errorf("decode osd df: %w", err)
	}
	var selected *osdDFRow
	for i := range report.Nodes {
		row := &report.Nodes[i]
		if row.ID == nil || *row.ID < 0 || row.Name != fmt.Sprintf("osd.%d", *row.ID) {
			return OSDCapacity{}, errors.New("invalid osd df identity")
		}
		if *row.ID == id {
			if selected != nil {
				return OSDCapacity{}, fmt.Errorf("duplicate osd.%d in osd df", id)
			}
			selected = row
		}
	}
	if selected == nil {
		return OSDCapacity{}, fmt.Errorf("missing osd.%d in osd df", id)
	}
	r := selected
	if r.Total != nil && *r.Total == 0 {
		return OSDCapacity{}, errors.New("capacity unavailable in zero-total osd df row")
	}
	if r.Utilization != nil && (*r.Utilization < 0 || *r.Utilization > 100) {
		return OSDCapacity{}, errors.New("invalid osd df utilization")
	}
	available := false
	for _, n := range []*uint64{r.Total, r.Used, r.Available, r.Data, r.OMAP, r.Metadata} {
		if n != nil {
			if *n > math.MaxUint64/1024 {
				return OSDCapacity{}, errors.New("osd df capacity overflows bytes")
			}
			*n *= 1024
			available = true
		}
	}
	if !available && r.Utilization == nil && r.PGs == nil {
		return OSDCapacity{}, errors.New("empty osd df row")
	}
	return OSDCapacity{
		ID: id, TotalBytes: r.Total, UsedBytes: r.Used, AvailableBytes: r.Available,
		DataBytes: r.Data, OMAPBytes: r.OMAP, MetadataBytes: r.Metadata,
		UtilizationPercent: r.Utilization, PGs: r.PGs,
	}, nil
}
