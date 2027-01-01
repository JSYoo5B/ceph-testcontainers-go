package expect

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/lockcookie"
)

// ExclusiveLock names the state of an image's managed exclusive lock that an
// ImageClients expectation requires.
type ExclusiveLock string

// The lock states an ImageClients expectation can require. The zero value
// does not compare the lock.
const (
	// ExclusiveLockHeld requires a managed exclusive lock.
	ExclusiveLockHeld ExclusiveLock = "held"
	// ExclusiveLockFree requires no managed exclusive lock. Advisory locks
	// added through rbd lock add are not read.
	ExclusiveLockFree ExclusiveLock = "free"
)

// ImageClients states what a test expects of one rbd.ImageClientStatus
// observation of an image.
//
// Lock, when set, requires the managed exclusive lock to be held or free.
// Owner, when set, names the entity (client.4235) that must hold it, and
// OwnerWatches requires the holder's address among the watchers.
// OwnerWatchInstance requires the one watch that the lock names. All three
// need ExclusiveLockHeld. Departed lists addresses, such as a former owner's,
// that must not watch the image. Unwatched requires no watcher at all.
// Watchers and locks that the expectation does not name are not compared, so
// selecting one client leaves unrelated clients alone.
//
// The watcher and lock lists come from separate native reads. During a lock
// handoff an observation can report the new owner without its watch, so an
// owner-watch mismatch is a possible observed state, not proof of a fault;
// the test decides whether and when to read again. A match does not prove
// that the owner can write or that a former owner is fenced.
//
// OwnerWatches does not compare watch cookies: two image handles on the same
// client connection can watch at the same address with different cookies, so
// after a handoff between them the former handle's watch still satisfies it.
// OwnerWatchInstance instead requires a single watcher record with the lock's
// address, nonce included, and the cookie in the managed lock ID. It also
// compares the client ID when the locker is a numeric client entity, which
// both librbd and the kernel client report. It implies OwnerWatches.
type ImageClients struct {
	Lock         ExclusiveLock
	Owner        string
	OwnerWatches bool
	// OwnerWatchInstance requires the watch that the managed lock names.
	OwnerWatchInstance bool
	Departed           []string
	Unwatched          bool
}

// ImageClientsMismatchReason names why an observation does not satisfy an
// ImageClients expectation.
type ImageClientsMismatchReason string

// The reasons an ImageClientsEvaluation reports.
const (
	// ImageClientsMismatchLock: the managed exclusive lock is held although
	// the expectation wants it free, or the reverse. A held expectation then
	// compares neither the owner nor its watch.
	ImageClientsMismatchLock ImageClientsMismatchReason = "lock"
	// ImageClientsMismatchOwner: another entity holds the managed lock. Its
	// watch is then not compared.
	ImageClientsMismatchOwner ImageClientsMismatchReason = "owner"
	// ImageClientsMismatchOwnerWatch: the holder's address is not among the
	// watchers, which a handoff between the two native reads can also show.
	ImageClientsMismatchOwnerWatch ImageClientsMismatchReason = "owner-watch"
	// ImageClientsMismatchOwnerWatchInstance: no watcher record is the watch
	// that the managed lock names. A watch of another handle at the holder's
	// address, or the same cookie at another address, is not that watch. It
	// replaces ImageClientsMismatchOwnerWatch when both are required.
	ImageClientsMismatchOwnerWatchInstance ImageClientsMismatchReason = "owner-watch-instance"
	// ImageClientsMismatchDeparted: an address that must not watch the image
	// still does.
	ImageClientsMismatchDeparted ImageClientsMismatchReason = "departed"
	// ImageClientsMismatchWatched: an Unwatched expectation found watchers.
	ImageClientsMismatchWatched ImageClientsMismatchReason = "watched"
)

// ImageClientsMismatch is one reason an observation does not satisfy an
// expectation. Want and Observed are the compared values as text: "held" or
// "free" for ImageClientsMismatchLock, with the holder's entity name after an
// observed "held by"; entity names for ImageClientsMismatchOwner; the
// holder's address (Want) and the watcher addresses (Observed) for
// ImageClientsMismatchOwnerWatch; the watch that the lock names (Want) and the
// observed watches, separated by commas, each as address, client entity and
// cookie, for ImageClientsMismatchOwnerWatchInstance; the address that still watches (Observed)
// for ImageClientsMismatchDeparted; and the watcher addresses (Observed) for
// ImageClientsMismatchWatched. Watcher addresses are in observation order,
// separated by spaces.
type ImageClientsMismatch struct {
	Reason         ImageClientsMismatchReason
	Want, Observed string
}

// String names the reason and the evaluated values.
func (m ImageClientsMismatch) String() string {
	switch m.Reason {
	case ImageClientsMismatchOwnerWatch:
		return fmt.Sprintf("owner-watch: want %s among watchers [%s]", m.Want, m.Observed)
	case ImageClientsMismatchOwnerWatchInstance:
		return fmt.Sprintf("owner-watch-instance: want %s among watchers [%s]", m.Want, m.Observed)
	case ImageClientsMismatchDeparted:
		return fmt.Sprintf("departed: %s still watches", m.Observed)
	case ImageClientsMismatchWatched:
		return fmt.Sprintf("watched: want no watchers, observed [%s]", m.Observed)
	}
	return fmt.Sprintf("%s: want %s, observed %s", m.Reason, expectfmt.QuoteEmpty(m.Want), expectfmt.QuoteEmpty(m.Observed))
}

// ImageClientsEvaluation is the result of evaluating one observation.
// Expectation and Observed are copies of what was evaluated, so the
// diagnostics describe that observation even when the caller later reuses
// its slices. Mismatches are in the order of the reason constants, departed
// addresses in the order of the expectation; Matched means there are none.
type ImageClientsEvaluation struct {
	Expectation ImageClients
	Observed    rbd.ImageClientStatus
	Mismatches  []ImageClientsMismatch
	Matched     bool
}

// String summarizes the expectation and at most eight mismatches.
func (e ImageClientsEvaluation) String() string {
	var b strings.Builder
	b.WriteString("image clients want")
	x := e.Expectation
	if x.Lock != "" {
		fmt.Fprintf(&b, " lock=%s", x.Lock)
	}
	if x.Owner != "" {
		fmt.Fprintf(&b, " owner=%s", x.Owner)
	}
	if x.OwnerWatches {
		b.WriteString(" owner-watches")
	}
	if x.OwnerWatchInstance {
		b.WriteString(" owner-watch-instance")
	}
	if len(x.Departed) != 0 {
		fmt.Fprintf(&b, " departed=[%s]", strings.Join(x.Departed, " "))
	}
	if x.Unwatched {
		b.WriteString(" unwatched")
	}
	b.WriteString(": ")
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one rbd.ImageClientStatus observation (from
// rbd.ImageClients) against the expectation. It reads only its arguments: no
// query, wait or retry, so a test composes it with its own polling or
// assertion helpers. A mismatch is a result; an error means no verdict. An
// expectation that states nothing, an unknown Lock, an Owner, OwnerWatches
// or OwnerWatchInstance without ExclusiveLockHeld, an Owner that is not a client entity name, an
// empty or repeated Departed address, and Unwatched together with
// OwnerWatches, OwnerWatchInstance or Departed are ceph.ErrInvalidRequest. An observation with a
// watcher lacking its address or client ID, a lock lacking its ID, locker or
// address, a managed lock lacking an encoded watch cookie, or more than one
// managed lock is a malformed observation, never a mismatch. With
// OwnerWatchInstance so is a watcher without a cookie, or two watchers with
// one address and cookie, which leave the watch ambiguous. The result
// shares no slice with its arguments.
//
//purpose:observation
func (e ImageClients) Evaluate(observed rbd.ImageClientStatus) (ImageClientsEvaluation, error) {
	if err := e.validate(); err != nil {
		return ImageClientsEvaluation{}, err
	}
	owner, err := validateImageClientObservation(observed)
	if err != nil {
		return ImageClientsEvaluation{}, err
	}
	if e.OwnerWatchInstance {
		if err := validateWatchInstances(observed.Watchers); err != nil {
			return ImageClientsEvaluation{}, err
		}
	}
	e.Departed = slices.Clone(e.Departed)
	observed.Watchers = slices.Clone(observed.Watchers)
	observed.Locks = slices.Clone(observed.Locks)
	result := ImageClientsEvaluation{Expectation: e, Observed: observed}
	result.Mismatches = e.mismatches(observed, owner)
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func (e ImageClients) validate() error {
	switch e.Lock {
	case "", ExclusiveLockHeld, ExclusiveLockFree:
	default:
		return fmt.Errorf("%w: image clients expectation wants unknown lock state %q", ceph.ErrInvalidRequest, e.Lock)
	}
	if e.Lock == "" && e.Owner == "" && !e.OwnerWatches && !e.OwnerWatchInstance && len(e.Departed) == 0 && !e.Unwatched {
		return fmt.Errorf("%w: image clients expectation states nothing", ceph.ErrInvalidRequest)
	}
	if (e.Owner != "" || e.OwnerWatches || e.OwnerWatchInstance) && e.Lock != ExclusiveLockHeld {
		return fmt.Errorf("%w: image clients expectation names a lock owner without a held lock", ceph.ErrInvalidRequest)
	}
	if e.Owner != "" {
		id, ok := strings.CutPrefix(e.Owner, "client.")
		if !ok || id == "" || strings.ContainsAny(id, " \t\r\n\x00") {
			return fmt.Errorf("%w: image clients expectation wants owner %q that is not a client entity name", ceph.ErrInvalidRequest, e.Owner)
		}
	}
	for i, address := range e.Departed {
		if address == "" || slices.Contains(e.Departed[:i], address) {
			return fmt.Errorf("%w: image clients expectation lists an empty or repeated departed address %q", ceph.ErrInvalidRequest, address)
		}
	}
	if e.Unwatched && (e.OwnerWatches || e.OwnerWatchInstance || len(e.Departed) != 0) {
		return fmt.Errorf("%w: image clients expectation wants no watchers and names watchers", ceph.ErrInvalidRequest)
	}
	return nil
}

// validateImageClientObservation returns the managed lock of a well-formed
// observation, or nil when no client holds it.
func validateImageClientObservation(observed rbd.ImageClientStatus) (*rbd.ImageLock, error) {
	for _, w := range observed.Watchers {
		if w.Address == "" || w.ClientID == 0 {
			return nil, fmt.Errorf("malformed image clients observation: a watcher lacks its address or client ID")
		}
	}
	var owner *rbd.ImageLock
	for i, lock := range observed.Locks {
		if lock.ID == "" || lock.Locker == "" || lock.Address == "" {
			return nil, fmt.Errorf("malformed image clients observation: a lock lacks its ID, locker or address")
		}
		if lock.Managed && !lockcookie.Valid(lock.ID) {
			return nil, fmt.Errorf("malformed image clients observation: lock %q has a managed flag that its ID contradicts", lock.ID)
		}
		if !lock.Managed {
			continue
		}
		if owner != nil {
			return nil, fmt.Errorf("malformed image clients observation: more than one managed lock")
		}
		owner = &observed.Locks[i]
	}
	return owner, nil
}

// validateWatchInstances refuses watchers that do not each identify one watch.
func validateWatchInstances(watchers []rbd.ImageWatcher) error {
	type instance struct {
		address string
		cookie  uint64
	}
	seen := make(map[instance]bool, len(watchers))
	for _, w := range watchers {
		if w.Cookie == 0 {
			return fmt.Errorf("malformed image clients observation: a watcher lacks its cookie")
		}
		key := instance{w.Address, w.Cookie}
		if seen[key] {
			return fmt.Errorf("malformed image clients observation: two watchers have one address and cookie")
		}
		seen[key] = true
	}
	return nil
}

// ownerWatchInstance reports whether one watcher record is the watch that the
// managed lock owner names, and describes that watch.
func ownerWatchInstance(owner *rbd.ImageLock, watchers []rbd.ImageWatcher) (string, bool) {
	cookie, _ := lockcookie.Parse(owner.ID) // validated with the observation
	number, _ := strings.CutPrefix(owner.Locker, "client.")
	client, err := strconv.ParseUint(number, 10, 64)
	found := slices.ContainsFunc(watchers, func(w rbd.ImageWatcher) bool {
		return w.Address == owner.Address && w.Cookie == cookie && (err != nil || w.ClientID == client)
	})
	return watchText(owner.Address, owner.Locker, cookie), found
}

func watchText(address, entity string, cookie uint64) string {
	return fmt.Sprintf("%s %s cookie=%d", address, entity, cookie)
}

func watchInstances(watchers []rbd.ImageWatcher) string {
	texts := make([]string, len(watchers))
	for i, w := range watchers {
		texts[i] = watchText(w.Address, fmt.Sprintf("client.%d", w.ClientID), w.Cookie)
	}
	return strings.Join(texts, ", ")
}

func (e ImageClients) mismatches(observed rbd.ImageClientStatus, owner *rbd.ImageLock) []ImageClientsMismatch {
	var result []ImageClientsMismatch
	watching := func(address string) bool {
		return slices.ContainsFunc(observed.Watchers, func(w rbd.ImageWatcher) bool { return w.Address == address })
	}
	switch {
	case e.Lock == ExclusiveLockHeld && owner == nil:
		result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchLock, Want: string(ExclusiveLockHeld), Observed: string(ExclusiveLockFree)})
	case e.Lock == ExclusiveLockFree && owner != nil:
		result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchLock, Want: string(ExclusiveLockFree), Observed: "held by " + owner.Locker})
	case e.Lock == ExclusiveLockHeld && e.Owner != "" && owner.Locker != e.Owner:
		result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchOwner, Want: e.Owner, Observed: owner.Locker})
	case e.OwnerWatchInstance:
		if want, found := ownerWatchInstance(owner, observed.Watchers); !found {
			result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchOwnerWatchInstance, Want: want, Observed: watchInstances(observed.Watchers)})
		}
	case e.OwnerWatches && !watching(owner.Address):
		result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchOwnerWatch, Want: owner.Address, Observed: watcherAddresses(observed.Watchers)})
	}
	for _, address := range e.Departed {
		if watching(address) {
			result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchDeparted, Observed: address})
		}
	}
	if e.Unwatched && len(observed.Watchers) != 0 {
		result = append(result, ImageClientsMismatch{Reason: ImageClientsMismatchWatched, Observed: watcherAddresses(observed.Watchers)})
	}
	return result
}

func watcherAddresses(watchers []rbd.ImageWatcher) string {
	addresses := make([]string, len(watchers))
	for i, w := range watchers {
		addresses[i] = w.Address
	}
	return strings.Join(addresses, " ")
}
