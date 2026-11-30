package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdcache"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
)

const (
	cacheImageGuidance  = "use a Ceph image as Images.Ceph; the probe needs python3 with ctypes"
	cacheRenameGuidance = "use an engine whose storage driver provides renameat2 RENAME_NOREPLACE, such as overlay2, or mount a filesystem that does at the cache path and the socket directory"
)

// cacheState maps the end of one "reserve" of rbdcache.Script, the
// reservation that rbd.StartImmutableObjectCache makes, onto a check
// state: exit 0 is observed; exit 4, 5 and 6 are judged by
// rbdcache.RenameProbeError as the operation judges them, its
// ceph.ErrEnvironmentUnavailable unavailable and the rest unknown; any other
// exit is unknown.
func cacheState(directory string, result supervised.Report) (State, Kind) {
	switch result.ExitCode {
	case 0:
		return StateObserved, ""
	case 4, 5, 6:
		if errors.Is(rbdcache.RenameProbeError(directory, result), ceph.ErrEnvironmentUnavailable) {
			return StateUnavailable, KindEnvironment
		}
	}
	return StateUnknown, ""
}

// observeImmutableObjectCache reserves, in an idle container without extra
// mounts, the directories that rbd.StartImmutableObjectCache reserves for
// its default cache path and socket, with the operation's own reservation.
func observeImmutableObjectCache(ctx context.Context, probes prober, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	errs := runImmutableObjectCache(ctx, probes, r, image, report)
	return append(errs, r.release(ctx, from)...)
}

func runImmutableObjectCache(ctx context.Context, probes prober, r *resources, image string, report *Report) []error {
	helper, err := r.container(ctx, probes, "immutable-object-cache.helper", image, ceph.WithIdleEntrypoint())
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyImmutableObjectCacheHelperStart, refused, "", cacheImageGuidance)}
	}
	report.set(CheckKeyImmutableObjectCacheHelperStart, StateObserved, "", SourceHelperStart, "", "")
	owner := uuid.NewString()
	pidFile := rbdcache.PIDFile(rbdcache.DefaultSocket, uuid.NewString())
	// The default cache path is absent in a new container, so the lease
	// would create it and stage beside it.
	reservations := rbdcache.Reservations(pidFile, rbdcache.StageDirectory(rbdcache.DefaultPath, pidFile, true))
	var errs []error
	for i, key := range []CheckKey{CheckKeyImmutableObjectCacheSocketDirectory, CheckKeyImmutableObjectCacheCachePath} {
		directory := reservations[i]
		result, err := helper.Run(ctx, "reserve the immutable object cache probe", "sh", "-c", rbdcache.Script, owner, "reserve", directory, "")
		if err != nil || result.TimedOut {
			errs = append(errs, probeFailed(ctx, errors.Join(err, errors.New("the reservation did not complete")), report, key, cacheImageGuidance))
			continue
		}
		switch state, kind := cacheState(directory, result); state {
		case StateObserved:
			report.set(key, state, "", SourceHelperProbe, "", "")
		case StateUnavailable:
			report.set(key, state, kind, SourceHelperProbe, "the container filesystem has no atomic RENAME_NOREPLACE", cacheRenameGuidance)
		default:
			report.set(key, StateUnknown, "", SourceHelperProbe, "the RENAME_NOREPLACE probe did not conclude", cacheImageGuidance)
			errs = append(errs, failure(ceph.ErrNativeFailure, "the RENAME_NOREPLACE probe of %s did not conclude", key))
		}
	}
	return errs
}
