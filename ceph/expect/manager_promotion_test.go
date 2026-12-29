package expect

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestManagerPromotionCheckpoints(t *testing.T) {
	sample := func(epoch uint64, active string, gid uint64, standbys ...any) ceph.ManagerStatus {
		m := managerStatus(t, active != "", active, gid, standbys...)
		m.Epoch = epoch
		return m
	}
	base := sample(40, "a", 7, "b", 9, "other", 8, "b", 11, "a", 6)
	moved := sample(43, "b", 9, "b", 11)
	returned := sample(46, "b", 9, "a", 7, "other", 8, "a", 12)
	unavailable := moved
	unavailable.Available = false
	for _, tc := range []struct {
		name          string
		before, after ceph.ManagerStatus
		requireReturn bool
		want          []ManagerPromotionReason
	}{
		{"promoted", base, moved, false, nil},
		{"pending return", base, moved, true, []ManagerPromotionReason{PromotionAbsent}},
		{"fresh return", base, returned, true, nil},
		{"old return", base, sample(44, "b", 9, "a", 7), true, []ManagerPromotionReason{PromotionGID}},
		{"preexisting standby", base, sample(44, "b", 9, "a", 6), true, []ManagerPromotionReason{PromotionGID}},
		{"same name restart", base, sample(44, "b", 11), false, []ManagerPromotionReason{PromotionGID}},
		{"still standby", base, sample(41, "a", 7, "b", 9), true, []ManagerPromotionReason{PromotionRole, PromotionRole}},
		{"no active", base, sample(41, "", 0), false, []ManagerPromotionReason{PromotionAbsent, PromotionUnavailable}},
		{"not ready", base, unavailable, false, []ManagerPromotionReason{PromotionUnavailable}},
		{"unchanged", base, sample(40, "b", 9), false, []ManagerPromotionReason{PromotionEpochUnchanged}},
		{"regression", base, sample(37, "b", 9), false, []ManagerPromotionReason{PromotionEpochRegressed}},
		{"no former active", sample(40, "", 0, "b", 9), moved, false, []ManagerPromotionReason{PromotionAbsent}},
		{"already active", sample(40, "b", 9, "b", 11), moved, false, []ManagerPromotionReason{PromotionRole}},
		{"wrong baseline gid", sample(40, "a", 7, "b", 11), moved, false, []ManagerPromotionReason{PromotionGID}},
		{"wrong name", sample(40, "a", 7, "c", 9), moved, false, []ManagerPromotionReason{PromotionAbsent}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := ManagerPromotion{Standby: "b", StandbyGID: 9, RequireReturn: tc.requireReturn}
			got, err := want.Evaluate(tc.before, tc.after)
			if err != nil || got.Matched != (len(tc.want) == 0) || len(got.Mismatches) != len(tc.want) {
				t.Fatalf("want %v, got %v, %v", tc.want, got, err)
			}
			for i, reason := range tc.want {
				if m := got.Mismatches[i]; m.Reason != reason || m.Want == "" || m.Observed == "" {
					t.Fatalf("want %v, got %v", tc.want, got)
				}
			}
		})
	}
}

func TestManagerPromotionOwnsBothSamples(t *testing.T) {
	before := managerStatus(t, true, "a", 7, "b", 9, "b", 11)
	after := managerStatus(t, true, "b", 15, "b", 14, "b", 13)
	before.Epoch, after.Epoch = 40, 43
	want := ManagerPromotion{Standby: "b", StandbyGID: 9, RequireReturn: true}
	got, err := want.Evaluate(before, after)
	if err != nil || got.Matched || !strings.Contains(got.String(), "active gid 15, standby gids [13 14]") {
		t.Fatalf("%v, %v", got, err)
	}
	slices.Reverse(before.Standbys)
	slices.Reverse(after.Standbys)
	reversed, err := want.Evaluate(before, after)
	if err != nil || !slices.Equal(got.Mismatches, reversed.Mismatches) || got.String() != reversed.String() {
		t.Fatalf("reordered: %v, %v", reversed, err)
	}
	clear(before.Standbys)
	clear(after.Standbys)
	if got.Baseline.Standbys[0].GID != 9 || got.Observed.Standbys[0].GID != 14 || reversed.Baseline.Standbys[0].GID != 11 || reversed.Observed.Standbys[0].GID != 13 {
		t.Fatal("evaluation reordered or shared registrations")
	}
}

func TestManagerPromotionNoVerdict(t *testing.T) {
	good := managerStatus(t, true, "a", 7, "b", 9)
	good.Epoch = 40
	for _, e := range []ManagerPromotion{{Standby: "b"}, {StandbyGID: 9}} {
		if _, err := e.Evaluate(good, good); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("incomplete selector: %v", err)
		}
	}
	e := ManagerPromotion{Standby: "b", StandbyGID: 9}
	for _, bad := range []ceph.ManagerStatus{
		managerStatus(t, true, "a", 0),
		managerStatus(t, true, "", 0),
		managerStatus(t, true, "a", 7, "", 9),
		managerStatus(t, true, "a", 7, "b", 0),
		managerStatus(t, true, "a", 7, "b", 7),
		managerStatus(t, true, "a", 7, "b", 9, "c", 9),
		{}, // A zero sample substituted for a watch gap has no epoch.
	} {
		if bad.Available {
			bad.Epoch = 41
		}
		for _, pair := range [][2]ceph.ManagerStatus{{bad, good}, {good, bad}} {
			got, err := e.Evaluate(pair[0], pair[1])
			if err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched || got.Mismatches != nil {
				t.Fatalf("malformed sample %+v gave %v, %v", bad, got, err)
			}
		}
	}
}
