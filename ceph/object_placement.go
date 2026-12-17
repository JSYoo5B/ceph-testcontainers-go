package ceph

import (
	"context"
	"errors"
	"slices"
)

// ObjectPlacement is one native OSDMap answer for an object in a pool.
// PGID is the mapped PG. RawPGID is the hash-derived identifier before
// mapping, empty if omitted. Up and Acting retain native order and missing
// EC slots (2147483647). Each primary is an explicit OSD ID or -1 if absent.
type ObjectPlacement struct {
	FSID              string
	PoolID            int64
	PoolName          string
	Object, Namespace string
	// Native OSDMap epochs are unsigned 32-bit values.
	OSDMapEpoch              uint32
	PGID, RawPGID            PGID
	Up, Acting               []int
	UpPrimary, ActingPrimary int
}

// TODO(v2): Put namespace before object. Existing calls with two strings
// would compile and silently map a different object.

// ObjectPlacement takes object before namespace. It asks Ceph where object maps at the returned epoch. Pass
// "" for the default namespace. Use valid UTF-8 names without NUL or
// a leading dash. The native reply echoes namespace/object as one string,
// so the original arguments are retained separately.
//
// The map can change immediately. Even an unwritten object maps to a PG.
// Check existence and durability separately through the client. As with
// PGs, avoid concurrent external changes to the pool or cluster identity.
//
//purpose:observation
func (p *Pool) ObjectPlacement(ctx context.Context, object, namespace string) (ObjectPlacement, error) {
	c, err := p.cluster("Pool.ObjectPlacement")
	if err != nil {
		return ObjectPlacement{}, err
	}
	if err := ctx.Err(); err != nil {
		return ObjectPlacement{}, err
	}
	if err := validateExistingPoolName(p.Name); err != nil {
		return ObjectPlacement{}, err
	}
	if err := validateRADOSArgument("object", object, false, radosJSON); err != nil {
		return ObjectPlacement{}, err
	}
	if err := validateRADOSArgument("namespace", namespace, true, radosJSON); err != nil {
		return ObjectPlacement{}, err
	}
	var result ObjectPlacement
	bracket, err := p.observePlacement(ctx, c, "object placement", func(session observationSession, pool PoolState) error {
		args := []string{"osd", "map", pool.Name, object}
		if namespace != "" {
			args = append(args, namespace)
		}
		data, err := session.query(ctx, append(args, "--format", "json")...)
		if err != nil {
			return err
		}
		result, err = decodeObjectPlacement(data, pool, object, namespace)
		if err != nil || ctx.Err() != nil {
			return session.decodeFailed(ctx, err)
		}
		return nil
	})
	if err != nil {
		return ObjectPlacement{}, oneShotError(err)
	}
	result.FSID = bracket.fsid
	return result, nil
}

func decodeObjectPlacement(data []byte, pool PoolState, object, namespace string) (ObjectPlacement, error) {
	var native struct {
		Epoch         *uint32  `json:"epoch"`
		Pool          *string  `json:"pool"`
		ID            *int64   `json:"pool_id"`
		Object        *string  `json:"objname"`
		PG            *string  `json:"pgid"`
		Raw           *string  `json:"raw_pgid"`
		Up            *[]int32 `json:"up"`
		Acting        *[]int32 `json:"acting"`
		UpPrimary     *int32   `json:"up_primary"`
		ActingPrimary *int32   `json:"acting_primary"`
	}
	rendered := object
	if namespace != "" {
		rendered = namespace + "/" + object
	}
	failure := errors.New("incomplete or inconsistent native object mapping")
	if err := decodeNativeReport(data, &native); err != nil ||
		native.Epoch == nil || *native.Epoch == 0 || native.Pool == nil || *native.Pool != pool.Name ||
		native.ID == nil || *native.ID != pool.ID || native.Object == nil || *native.Object != rendered ||
		native.PG == nil || !poolPGIdentity(*native.PG, pool.ID) ||
		native.Up == nil || native.Acting == nil || native.UpPrimary == nil || native.ActingPrimary == nil {
		return ObjectPlacement{}, failure
	}
	result := ObjectPlacement{
		PoolID: pool.ID, PoolName: pool.Name, Object: object, Namespace: namespace,
		OSDMapEpoch: *native.Epoch, PGID: PGID(*native.PG),
		UpPrimary: int(*native.UpPrimary), ActingPrimary: int(*native.ActingPrimary),
	}
	if native.Raw != nil {
		if !poolPGIdentity(*native.Raw, pool.ID) {
			return ObjectPlacement{}, failure
		}
		result.RawPGID = PGID(*native.Raw)
	}
	result.Up = placementSet(*native.Up, result.UpPrimary)
	result.Acting = placementSet(*native.Acting, result.ActingPrimary)
	if result.Up == nil || result.Acting == nil {
		return ObjectPlacement{}, failure
	}
	return result, nil
}

func placementSet(ids []int32, primary int) []int {
	set := make([]int, len(ids))
	for i, id := range ids {
		if id < 0 {
			return nil
		}
		set[i] = int(id)
	}
	if primary != -1 && (primary == 2147483647 || !slices.Contains(set, primary)) {
		return nil
	}
	return set
}
