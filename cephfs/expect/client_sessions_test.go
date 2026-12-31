package expect

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
)

const (
	retainedAddress  = "192.0.2.10:0/3021"
	departingAddress = "192.0.2.11:0/877"
)

func openSession(rank int, id uint64, address string) session.Session {
	return session.Session{Rank: rank, ID: id, Address: address, State: "open", EntityID: "admin", Hostname: "client", PID: "41"}
}

// takeoverSessions are both clients on both ranks.
func takeoverSessions() []session.Session {
	return []session.Session{openSession(0, 4101, retainedAddress), openSession(0, 4102, departingAddress),
		openSession(1, 4101, retainedAddress), openSession(1, 4102, departingAddress)}
}

func sessionEvent(rankOne session.RankHolder, sessions ...session.Session) session.WatchEvent {
	holders := []session.RankHolder{{Rank: 0, Name: "a", GID: 100}, rankOne}
	return session.WatchEvent{Sequence: 5, Kind: ceph.WatchResumed, MaxMDS: 2, Before: holders, After: slices.Clone(holders), Payload: &sessions}
}

var (
	oldRankOne = session.RankHolder{Rank: 1, Name: "b", GID: 101}
	newRankOne = session.RankHolder{Rank: 1, Name: "c", GID: 102}
)

func afterTakeover() ClientSessions {
	return ClientSessions{
		Holders: []session.RankHolder{newRankOne, {Rank: 0, GID: 100}},
		Open: []ClientSession{{1, 4102, departingAddress}, {1, 4101, retainedAddress},
			{0, 4101, retainedAddress}, {0, 4102, departingAddress}},
	}
}

func TestClientSessionsMatchesTheCurrentPayload(t *testing.T) {
	resumed := sessionEvent(newRankOne, takeoverSessions()...)
	resumed.Rebaselined = []int{1}
	// A later sample no longer says that rank 1 was rebaselined.
	settled := sessionEvent(newRankOne, takeoverSessions()...)
	settled.Kind = ceph.WatchChanged
	unrelated := sessionEvent(newRankOne, append(takeoverSessions(), openSession(1, 9000, "192.0.2.90:0/1"))...)
	closing := openSession(0, 9001, "192.0.2.91:0/1")
	closing.State = "closing"
	*unrelated.Payload = append(*unrelated.Payload, closing)
	third := sessionEvent(newRankOne, takeoverSessions()...)
	third.Before = append(third.Before, session.RankHolder{Rank: 2, Name: "d", GID: 103})
	third.After = slices.Clone(third.Before)
	for name, event := range map[string]session.WatchEvent{"rebaselined": resumed, "settled": settled, "unrelated clients": unrelated, "another rank": third} {
		t.Run(name, func(t *testing.T) {
			want := afterTakeover()
			got, err := want.Evaluate(event)
			if err != nil || !got.Matched || got.Sequence != 5 {
				t.Fatalf("%v %v", got, err)
			}
			got.Sessions[0].State, got.Holders[0].GID, got.Expectation.Open[0].ID = "changed", 1, 1
			if (*event.Payload)[0].State != "open" || event.After[0].GID != 100 || !reflect.DeepEqual(want, afterTakeover()) {
				t.Fatal("the result shares a slice with its inputs")
			}
		})
	}
}

func TestClientSessionsReportsEachDifference(t *testing.T) {
	type mismatch = ClientSessionsMismatch
	for name, test := range map[string]struct {
		event session.WatchEvent
		want  []mismatch
	}{
		// Every session is open, but on the daemon that is about to be lost.
		"before the takeover": {sessionEvent(oldRankOne, takeoverSessions()...), []mismatch{
			{ClientSessionsMismatchHolder, 1, 0, "mds.c gid 102", "mds.b gid 101"},
		}},
		"restarted holder": {sessionEvent(session.RankHolder{Rank: 1, Name: "c", GID: 140}, takeoverSessions()...), []mismatch{
			{ClientSessionsMismatchHolder, 1, 0, "mds.c gid 102", "mds.c gid 140"},
		}},
		"no sessions": {sessionEvent(newRankOne), []mismatch{
			{ClientSessionsMismatchMissingSession, 0, 4101, retainedAddress, "no session"},
			{ClientSessionsMismatchMissingSession, 0, 4102, departingAddress, "no session"},
			{ClientSessionsMismatchMissingSession, 1, 4101, retainedAddress, "no session"},
			{ClientSessionsMismatchMissingSession, 1, 4102, departingAddress, "no session"},
		}},
		// Its metadata is that of the client it replaced.
		"replacement client": {sessionEvent(newRankOne, append(takeoverSessions()[:3], openSession(1, 4200, "192.0.2.11:0/901"))...), []mismatch{
			{ClientSessionsMismatchMissingSession, 1, 4102, departingAddress, "no session"},
		}},
		"other nonce": {sessionEvent(newRankOne, append(takeoverSessions()[:3], openSession(1, 4102, "192.0.2.11:0/878"))...), []mismatch{
			{ClientSessionsMismatchAddress, 1, 4102, departingAddress, "192.0.2.11:0/878"},
		}},
		"not open": {sessionEvent(newRankOne, append(takeoverSessions()[:3], session.Session{Rank: 1, ID: 4102, Address: departingAddress, State: "stale"})...), []mismatch{
			{ClientSessionsMismatchState, 1, 4102, "open", "stale"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := afterTakeover().Evaluate(test.event)
			if err != nil || got.Matched || !reflect.DeepEqual(got.Mismatches, test.want) {
				t.Fatalf("error %v\n got %+v\nwant %+v", err, got.Mismatches, test.want)
			}
		})
	}
	t.Run("missing rank", func(t *testing.T) {
		event := sessionEvent(newRankOne, takeoverSessions()[:2]...)
		event.MaxMDS, event.Before, event.After = 1, event.Before[:1], event.After[:1]
		got, err := afterTakeover().Evaluate(event)
		if want := []mismatch{{ClientSessionsMismatchMissingRank, 1, 0, "mds.c gid 102", "no active daemon"}}; err != nil || !reflect.DeepEqual(got.Mismatches, want) {
			t.Fatalf("%+v %v", got.Mismatches, err)
		}
	})
}

func TestClientSessionsRefusesUnusableEvents(t *testing.T) {
	invalidRead := errors.Join(ceph.ErrInvalidRequest, errors.New("read failed"))
	for name, change := range map[string]func(*session.WatchEvent){
		"gap":                func(e *session.WatchEvent) { e.Kind, e.Payload, e.Err = ceph.WatchGap, nil, invalidRead },
		"gap with a payload": func(e *session.WatchEvent) { e.Kind = ceph.WatchGap },
		"failed read":        func(e *session.WatchEvent) { e.Err = invalidRead },
		"no payload":         func(e *session.WatchEvent) { e.Payload = nil },
		"zero":               func(e *session.WatchEvent) { *e = session.WatchEvent{} },
		"unstable ranks":     func(e *session.WatchEvent) { e.Before[1] = oldRankOne },
		"uncovered rank":     func(e *session.WatchEvent) { e.MaxMDS = 3 },
		"repeated rank": func(e *session.WatchEvent) {
			e.Before = append(e.Before, session.RankHolder{Rank: 1, Name: "d", GID: 103})
			e.After = slices.Clone(e.Before)
		},
		"holder without gid": func(e *session.WatchEvent) { e.Before[1].GID, e.After[1].GID = 0, 0 },
		// Four rows, as many as expected, but one client is missing.
		"repeated session":        func(e *session.WatchEvent) { (*e.Payload)[3] = (*e.Payload)[2] },
		"extra repeated session":  func(e *session.WatchEvent) { *e.Payload = append(*e.Payload, (*e.Payload)[2]) },
		"session without state":   func(e *session.WatchEvent) { (*e.Payload)[0].State = "" },
		"session without ID":      func(e *session.WatchEvent) { (*e.Payload)[0].ID = 0 },
		"session without nonce":   func(e *session.WatchEvent) { (*e.Payload)[0].Address = "192.0.2.10:0" },
		"session on another rank": func(e *session.WatchEvent) { (*e.Payload)[0].Rank = 7 },
	} {
		event := sessionEvent(newRankOne, takeoverSessions()...)
		change(&event)
		if got, err := afterTakeover().Evaluate(event); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestClientSessionsRefusesAnInvalidExpectation(t *testing.T) {
	for name, change := range map[string]func(*ClientSessions){
		"zero":                    func(e *ClientSessions) { *e = ClientSessions{} },
		"no session":              func(e *ClientSessions) { e.Open = nil },
		"no holder":               func(e *ClientSessions) { e.Holders = e.Holders[:1] },
		"holder by name only":     func(e *ClientSessions) { e.Holders[0].GID = 0 },
		"negative rank":           func(e *ClientSessions) { e.Holders[0].Rank = -1 },
		"repeated rank":           func(e *ClientSessions) { e.Holders[0].Rank = 0 },
		"one daemon on two ranks": func(e *ClientSessions) { e.Holders[0].GID = 100 },
		"repeated client":         func(e *ClientSessions) { e.Open[0].ID = 4101 },
		"no client ID":            func(e *ClientSessions) { e.Open[0].ID = 0 },
		"no nonce":                func(e *ClientSessions) { e.Open[0].Address = "192.0.2.11:0" },
		"empty nonce":             func(e *ClientSessions) { e.Open[0].Address = "192.0.2.11:0/" },
	} {
		want := afterTakeover()
		change(&want)
		if _, err := want.Evaluate(sessionEvent(newRankOne, takeoverSessions()...)); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestClientSessionsSummary(t *testing.T) {
	got, err := afterTakeover().Evaluate(sessionEvent(oldRankOne, takeoverSessions()[:3]...))
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"want 4 open on [0:gid 100, 1:mds.c gid 102]", "event 5 with 3 sessions", "rank 1 holder: want mds.c gid 102, observed mds.b gid 101",
		"rank 1 client.4102 missing-session: want 192.0.2.11:0/877, observed no session"} {
		if !strings.Contains(got.String(), part) {
			t.Errorf("%q lacks %q", got, part)
		}
	}
}
