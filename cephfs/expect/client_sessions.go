package expect

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// ClientSessions states which original client sessions must be open, and on
// which MDS daemons, in one session.WatchEvent. A test records the sessions
// before a takeover and evaluates an event from after it.
//
// Holders are the ranks and the daemon that must hold each one. GID is
// required, because a daemon that restarted keeps its name. An empty Name is
// not compared. Open are the sessions that must be listed as open, each by its
// rank, client ID and full address. A client with sessions on two ranks needs
// one entry for each. Every rank in Open needs an entry in Holders.
//
// Other ranks and other sessions in the event are ignored, and none of them
// stands in for a session in Open.
//
// The evaluation reads the event's current Payload, not Added, Removed or
// Changed, which leave out a rank that another daemon took over. The event does
// not say which filesystem or clients the watch selected, so watch the intended
// filesystem and, when selecting clients, every client in Open.
//
// A match proves what one sample listed. It proves neither that a session
// stayed open between samples nor that the client's I/O succeeds. A missing
// session proves neither an eviction nor a blocklist entry: a clean unmount
// looks the same.
type ClientSessions struct {
	Holders []session.RankHolder
	Open    []ClientSession
}

// ClientSession identifies one session of a client on one rank. ID and Address
// are those of session.Session, and Address includes the nonce, as in
// "192.0.2.10:0/3021". Without the nonce, another connection of the same host
// could pass for the original one.
type ClientSession struct {
	Rank    int
	ID      uint64
	Address string
}

// ClientSessionsMismatchReason names why an event does not satisfy a
// ClientSessions expectation.
type ClientSessionsMismatchReason string

// The reasons a ClientSessionsEvaluation reports.
const (
	// ClientSessionsMismatchMissingRank: no daemon holds the rank. Its
	// sessions are not compared.
	ClientSessionsMismatchMissingRank ClientSessionsMismatchReason = "missing-rank"
	// ClientSessionsMismatchHolder: another daemon holds the rank, such as the
	// previous one in a sample from before the takeover.
	ClientSessionsMismatchHolder ClientSessionsMismatchReason = "holder"
	// ClientSessionsMismatchMissingSession: the rank lists no session of the
	// client.
	ClientSessionsMismatchMissingSession ClientSessionsMismatchReason = "missing-session"
	// ClientSessionsMismatchAddress: the rank lists the client only with
	// another address, so it is another connection.
	ClientSessionsMismatchAddress ClientSessionsMismatchReason = "address"
	// ClientSessionsMismatchState: the session is listed but not open.
	ClientSessionsMismatchState ClientSessionsMismatchReason = "state"
)

// ClientSessionsMismatch is one difference. ClientID is zero for a mismatch of
// the rank itself. Want and Observed are the compared values as text.
type ClientSessionsMismatch struct {
	Reason         ClientSessionsMismatchReason
	Rank           int
	ClientID       uint64
	Want, Observed string
}

// String names the rank, the client, the reason and the compared values.
func (m ClientSessionsMismatch) String() string {
	subject := "rank " + strconv.Itoa(m.Rank)
	if m.ClientID != 0 {
		subject += " client." + strconv.FormatUint(m.ClientID, 10)
	}
	return fmt.Sprintf("%s %s: want %s, observed %s", subject, m.Reason, expectfmt.QuoteEmpty(m.Want), expectfmt.QuoteEmpty(m.Observed))
}

// ClientSessionsEvaluation is the result of evaluating one event. Expectation
// is a copy of what was evaluated. Sequence, Holders and Sessions are copied
// from the event. Mismatches are ordered by rank, the rank itself before its
// sessions by client ID. Matched means there are none.
type ClientSessionsEvaluation struct {
	Expectation ClientSessions
	Sequence    uint64
	Holders     []session.RankHolder
	Sessions    []session.Session
	Mismatches  []ClientSessionsMismatch
	Matched     bool
}

// String summarizes the expectation, the event and at most eight mismatches.
func (e ClientSessionsEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "client sessions want %d open on [%s] in event %d with %d sessions on [%s]: ",
		len(e.Expectation.Open), holdersText(e.Expectation.Holders), e.Sequence, len(e.Sessions), holdersText(e.Holders))
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one event against the expectation. It reads only its
// arguments and performs no query, wait or retry. A mismatch is a result. An
// error means that there is no verdict.
//
// A coherent event without any session is a valid observation, in which every
// expected session is missing. A ceph.WatchGap is an error, because it has no
// observation: check the event's Kind first when gaps are expected, as during a
// takeover.
//
// No sessions, a session on a rank without a holder, a repeated rank, GID or
// client on one rank, a zero GID or client ID, a negative rank and an address
// without a nonce are ceph.ErrInvalidRequest. An event with an error, without a
// payload, with ranks that changed during the sample or do not cover its
// MaxMDS, or with an incomplete or repeated session or one on a rank that it
// does not list is a malformed observation, never a mismatch.
//
//purpose:observation
func (e ClientSessions) Evaluate(observed session.WatchEvent) (ClientSessionsEvaluation, error) {
	if err := e.validate(); err != nil {
		return ClientSessionsEvaluation{}, err
	}
	if observed.Kind == ceph.WatchGap {
		// %v: the read's error must not pass for an invalid expectation.
		return ClientSessionsEvaluation{}, fmt.Errorf("CephFS session event %d is a gap without an observation: %v", observed.Sequence, observed.Err)
	}
	if err := validateSessionEvent(observed); err != nil {
		return ClientSessionsEvaluation{}, fmt.Errorf("malformed CephFS session event %d: %w", observed.Sequence, err)
	}
	result := ClientSessionsEvaluation{Expectation: e.clone(), Sequence: observed.Sequence, Holders: slices.Clone(observed.After), Sessions: slices.Clone(*observed.Payload)}
	for _, want := range result.Expectation.Holders {
		result.Mismatches = append(result.Mismatches, result.Expectation.rankMismatches(want, observed.After, *observed.Payload)...)
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

// rankMismatches compares one rank and the sessions expected on it.
func (e ClientSessions) rankMismatches(want session.RankHolder, holders []session.RankHolder, sessions []session.Session) []ClientSessionsMismatch {
	i := slices.IndexFunc(holders, func(h session.RankHolder) bool { return h.Rank == want.Rank })
	if i < 0 {
		return []ClientSessionsMismatch{{Reason: ClientSessionsMismatchMissingRank, Rank: want.Rank, Want: holderText(want), Observed: "no active daemon"}}
	}
	var out []ClientSessionsMismatch
	if holder := holders[i]; holder.GID != want.GID || want.Name != "" && holder.Name != want.Name {
		out = append(out, ClientSessionsMismatch{Reason: ClientSessionsMismatchHolder, Rank: want.Rank, Want: holderText(want), Observed: holderText(holder)})
	}
	for _, open := range e.Open {
		if open.Rank != want.Rank {
			continue
		}
		mismatch := func(reason ClientSessionsMismatchReason, want, observed string) {
			out = append(out, ClientSessionsMismatch{Reason: reason, Rank: open.Rank, ClientID: open.ID, Want: want, Observed: observed})
		}
		var others []string
		state := ""
		for _, s := range sessions {
			switch {
			case s.Rank != open.Rank || s.ID != open.ID:
			case s.Address == open.Address:
				state = s.State
			default:
				others = append(others, s.Address)
			}
		}
		switch {
		case state == "open":
		case state != "":
			mismatch(ClientSessionsMismatchState, "open", state)
		case len(others) > 0:
			mismatch(ClientSessionsMismatchAddress, open.Address, strings.Join(others, " and "))
		default:
			mismatch(ClientSessionsMismatchMissingSession, open.Address, "no session")
		}
	}
	return out
}

func (e ClientSessions) validate() error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: CephFS client sessions expectation "+format, append([]any{ceph.ErrInvalidRequest}, args...)...)
	}
	if len(e.Open) == 0 {
		return invalid("names no session")
	}
	for i, holder := range e.Holders {
		if holder.Rank < 0 || holder.GID == 0 {
			return invalid("has a holder with rank %d and gid %d", holder.Rank, holder.GID)
		}
		if slices.ContainsFunc(e.Holders[:i], func(h session.RankHolder) bool { return h.Rank == holder.Rank || h.GID == holder.GID }) {
			return invalid("repeats rank %d or gid %d", holder.Rank, holder.GID)
		}
	}
	for i, open := range e.Open {
		switch {
		case open.ID == 0 || !hasNonce(open.Address):
			return invalid("has client.%d with address %q, want an ID and an address with its nonce", open.ID, open.Address)
		case !slices.ContainsFunc(e.Holders, func(h session.RankHolder) bool { return h.Rank == open.Rank }):
			return invalid("has client.%d on rank %d, which has no holder", open.ID, open.Rank)
		case slices.ContainsFunc(e.Open[:i], func(s ClientSession) bool { return s.Rank == open.Rank && s.ID == open.ID }):
			return invalid("repeats client.%d on rank %d", open.ID, open.Rank)
		}
	}
	return nil
}

// validateSessionEvent refuses an event that a session watch cannot report for
// a coherent sample. It looks at every row before any lookup, since an index
// of the rows would hide a repeated one.
func validateSessionEvent(event session.WatchEvent) error {
	switch {
	case event.Err != nil:
		return fmt.Errorf("it has an error: %v", event.Err)
	case event.Payload == nil:
		return errors.New("it has no payload")
	case !slices.Equal(event.Before, event.After):
		return fmt.Errorf("the ranks changed during the sample from [%s] to [%s]", holdersText(event.Before), holdersText(event.After))
	case event.MaxMDS < 1:
		return fmt.Errorf("max_mds is %d", event.MaxMDS)
	}
	ranks, gids := map[int]bool{}, map[uint64]bool{}
	for _, holder := range event.After {
		if holder.Rank < 0 || holder.Name == "" || holder.GID == 0 || ranks[holder.Rank] || gids[holder.GID] {
			return fmt.Errorf("rank %d is incomplete or repeated: %s", holder.Rank, holderText(holder))
		}
		ranks[holder.Rank], gids[holder.GID] = true, true
	}
	for rank := range event.MaxMDS {
		if !ranks[rank] {
			return fmt.Errorf("rank %d of max_mds %d is not active", rank, event.MaxMDS)
		}
	}
	seen := map[ClientSession]bool{}
	for _, s := range *event.Payload {
		key := ClientSession{Rank: s.Rank, ID: s.ID, Address: s.Address}
		switch {
		case s.ID == 0 || s.State == "" || !hasNonce(s.Address):
			return fmt.Errorf("a session on rank %d is incomplete: client.%d %q state %q", s.Rank, s.ID, s.Address, s.State)
		case !ranks[s.Rank]:
			return fmt.Errorf("client.%d is on rank %d, which the event does not list", s.ID, s.Rank)
		case seen[key]:
			return fmt.Errorf("client.%d %s is repeated on rank %d", s.ID, s.Address, s.Rank)
		}
		seen[key] = true
	}
	return nil
}

// hasNonce reports whether address ends in the nonce of a native address.
func hasNonce(address string) bool {
	host, nonce, ok := strings.Cut(address, "/")
	_, err := strconv.ParseUint(nonce, 10, 64)
	return ok && host != "" && err == nil
}

func holderText(h session.RankHolder) string {
	if h.Name == "" {
		return fmt.Sprintf("gid %d", h.GID)
	}
	return fmt.Sprintf("mds.%s gid %d", h.Name, h.GID)
}

func holdersText(holders []session.RankHolder) string {
	parts := make([]string, len(holders))
	for i, h := range holders {
		parts[i] = fmt.Sprintf("%d:%s", h.Rank, holderText(h))
	}
	return strings.Join(parts, ", ")
}

// clone returns e with its own slices, holders by rank and sessions by rank
// and client ID.
func (e ClientSessions) clone() ClientSessions {
	e.Holders, e.Open = slices.Clone(e.Holders), slices.Clone(e.Open)
	slices.SortFunc(e.Holders, func(a, b session.RankHolder) int { return cmp.Compare(a.Rank, b.Rank) })
	slices.SortFunc(e.Open, func(a, b ClientSession) int {
		return cmp.Or(cmp.Compare(a.Rank, b.Rank), cmp.Compare(a.ID, b.ID))
	})
	return e
}
