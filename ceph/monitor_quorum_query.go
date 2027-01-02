package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

const (
	monitorQuorumProcessTimeout = 5 * time.Second
	monitorQuorumStdoutLimit    = 1 << 20
	monitorQuorumStderrLimit    = 64 << 10
)

func queryMonitorQuorum(ctx context.Context, control testcontainers.Container) (QuorumStatus, error) {
	data, err := monitorQuorumCommand(ctx, control)
	if err != nil {
		return QuorumStatus{}, err
	}
	return decodeMonitorQuorum(ctx, data)
}

// nativeQuorumStatus is one decoded quorum_status reply. Pointers keep a
// missing or null field apart from a zero one: status accepts a reply without
// epochs or leader, and report refuses it.
type nativeQuorumStatus struct {
	ElectionEpoch *uint64   `json:"election_epoch"`
	Leader        *string   `json:"quorum_leader_name"`
	QuorumNames   *[]string `json:"quorum_names"`
	MonMap        *struct {
		Epoch *uint64 `json:"epoch"`
		FSID  string  `json:"fsid"`
		Mons  *[]struct {
			Name        *string             `json:"name"`
			PublicAddrs quorumAddressVector `json:"public_addrs"`
		} `json:"mons"`
	} `json:"monmap"`
}

// quorumAddressVector keeps the nonce undecoded: QuorumStatus does not report
// nonces, so a malformed one must not fail its read.
type quorumAddressVector struct {
	Addrvec *[]struct {
		Type  *string         `json:"type"`
		Addr  *string         `json:"addr"`
		Nonce json.RawMessage `json:"nonce"`
	} `json:"addrvec"`
}

// entities applies the checks of nativeAddressVector and refuses a malformed
// nonce like a missing one.
func (v quorumAddressVector) entities() ([]EntityAddress, error) {
	var native nativeAddressVector
	if v.Addrvec != nil {
		entries := make([]nativeAddressEntry, 0, len(*v.Addrvec))
		for _, entry := range *v.Addrvec {
			var nonce *uint32
			if n, err := strconv.ParseUint(string(entry.Nonce), 10, 32); err == nil {
				nonce = new(uint32(n))
			}
			entries = append(entries, nativeAddressEntry{Type: entry.Type, Addr: entry.Addr, Nonce: nonce})
		}
		native.Addrvec = &entries
	}
	return native.entities()
}

// decodeMonitorQuorum validates and decodes the output of one quorum_status
// command.
func decodeMonitorQuorum(ctx context.Context, data []byte) (QuorumStatus, error) {
	native, err := decodeNativeQuorumStatus(data)
	if err != nil {
		return QuorumStatus{}, err
	}
	if err := ctx.Err(); err != nil {
		return QuorumStatus{}, err
	}
	return native.status(), nil
}

// decodeNativeQuorumStatus unmarshals one quorum_status output and checks
// its membership and quorum names.
func decodeNativeQuorumStatus(data []byte) (nativeQuorumStatus, error) {
	var native nativeQuorumStatus
	// Missing/null native arrays are not an observation of an empty membership.
	// Empty arrays remain a valid native observation for quorum wait predicates.
	if err := json.Unmarshal(data, &native); err != nil {
		return nativeQuorumStatus{}, fmt.Errorf("invalid native monitor quorum schema: %w", err)
	}
	if native.QuorumNames == nil || native.MonMap == nil || native.MonMap.Mons == nil {
		return nativeQuorumStatus{}, errors.New("invalid native monitor quorum schema")
	}
	members := make(map[string]bool)
	for _, member := range *native.MonMap.Mons {
		if member.Name == nil || *member.Name == "" || members[*member.Name] {
			return nativeQuorumStatus{}, errors.New("invalid native monitor membership names")
		}
		members[*member.Name] = true
	}
	quorum := make(map[string]bool)
	for _, name := range *native.QuorumNames {
		if !members[name] || quorum[name] {
			return nativeQuorumStatus{}, errors.New("invalid native monitor quorum names")
		}
		quorum[name] = true
	}
	return native, nil
}

// status returns the public form of a validated reply. A missing epoch,
// leader or address field is its zero value.
func (n nativeQuorumStatus) status() QuorumStatus {
	status := QuorumStatus{
		MonMapEpoch:   valueOrZero(n.MonMap.Epoch),
		ElectionEpoch: valueOrZero(n.ElectionEpoch),
		Leader:        valueOrZero(n.Leader),
		QuorumNames:   *n.QuorumNames,
	}
	status.MonMap.FSID = n.MonMap.FSID
	status.MonMap.Mons = make([]quorumMember, len(*n.MonMap.Mons))
	for i, mon := range *n.MonMap.Mons {
		member := &status.MonMap.Mons[i]
		member.Name = *mon.Name
		if mon.PublicAddrs.Addrvec == nil {
			continue
		}
		member.PublicAddrs.Addrvec = slices.Grow(member.PublicAddrs.Addrvec, len(*mon.PublicAddrs.Addrvec))[:len(*mon.PublicAddrs.Addrvec)]
		for j, addr := range *mon.PublicAddrs.Addrvec {
			entry := &member.PublicAddrs.Addrvec[j]
			entry.Type, entry.Addr = valueOrZero(addr.Type), valueOrZero(addr.Addr)
		}
	}
	return status
}

func valueOrZero[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

func monitorQuorumCommand(ctx context.Context, control testcontainers.Container) ([]byte, error) {
	if err := admitControl(ctx, control); err != nil {
		return nil, err
	}
	// The CLI's connection timeout does not bound command discovery, execution
	// or shutdown, so the read runs under the supervisor.
	result, err := supervised.Command(ctx, control, "monitor quorum", monitorQuorumProcessTimeout, monitorQuorumStdoutLimit, monitorQuorumStderrLimit,
		"ceph", "--connect-timeout", "5", "quorum_status", "--format", "json")
	if err != nil {
		return nil, err
	}
	if result.ExitCode != 0 {
		return nil, fmt.Errorf("quorum_status: %w", nativeFailure("ceph", result.ExitCode, result.Stdout, result.Stderr))
	}
	return result.Stdout, nil
}
